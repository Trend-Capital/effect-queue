import { Cause, Data, Duration, Effect, Layer, Option, Queue, Schema, Stream } from 'effect';
import type { Scope } from 'effect';
import { Rpc, RpcClient, RpcGroup, RpcServer } from 'effect/rpc';
import { Worker } from 'effect/workers';
import type { WorkerError, WorkerRunner } from 'effect/workers';
import type { QueueBackend } from '../backend/queue-backend.service.ts';
import { describeCause } from '../job/job-failure.util.ts';
import { toMillis } from '../job/job-options.util.ts';
import { RetryLaterError, UnrecoverableError } from '../job/job.error.ts';
import type { JobRecord } from '../job/job.type.ts';
import type { JobQueue } from '../queue/job-queue.definition.ts';
import * as JobWorker from '../worker/job.worker.ts';
import type { JobContext, JobHandler, JobWorkerOptions } from '../worker/job.worker.ts';

/** A sandboxed handler failed with an ordinary error, or its worker thread crashed. The job is retried. */
export class SandboxError extends Data.TaggedError('SandboxError')<{
  readonly message: string;
  readonly cause?: unknown;
}> {}

class SandboxJobError extends Schema.TaggedError<SandboxJobError, { readonly brand: unique symbol }>()(
  'SandboxJobError',
  {
    kind: Schema.Literals(['retryable', 'unrecoverable', 'retryLater', 'interrupted']),
    message: Schema.String,
    delayMs: Schema.optional(Schema.Finite),
  },
) {}

const SandboxEvent = Schema.Union([
  Schema.TaggedStruct('Progress', { value: Schema.String }),
  Schema.TaggedStruct('Done', { result: Schema.String }),
]);
type SandboxEvent = typeof SandboxEvent.Type;

/** The protocol between a worker and its sandbox threads. Streams progress, then the encoded result. */
export const SandboxRpcs = RpcGroup.make(
  Rpc.make('Process', {
    payload: { record: Schema.String },
    success: SandboxEvent,
    error: SandboxJobError,
    stream: true,
  }),
);

export type SandboxOptions = {
  /** Worker threads in the pool. Each runs one job at a time. */
  readonly size: number;
};

/**
 * A pool of sandbox threads for `handler`. Provide the platform's worker layer:
 * `BunWorker.layer((id) => new globalThis.Worker(url))` or `NodeWorker.layer((id) => new NodeWorkerThreads.Worker(url))`.
 */
export function layerPool(
  options: SandboxOptions,
): Layer.Layer<RpcClient.Protocol, WorkerError.WorkerError, Worker.WorkerPlatform | Worker.Spawner> {
  return RpcClient.layerProtocolWorker({ size: options.size, concurrency: 1 }).pipe(
    Layer.provide(Layer.effect(Worker.Spawner, Effect.map(Effect.service(Worker.Spawner), reportingExits))),
  );
}

/**
 * Makes a thread that exits count as a thread that failed. Effect's `BunWorker` listens for `error` only, so a
 * thread that ends on its own (`process.exit`) would keep its pool slot, and every later job on it would hang. A
 * web-style worker emits `close` when its thread ends; this re-emits it as the `error` the platform listens for, and
 * the pool replaces the thread. Node's workers have no `addEventListener` and report their own exits.
 */
function reportingExits(spawn: Worker.SpawnerFn): Worker.SpawnerFn {
  return (id) => {
    const worker = spawn(id);
    if (isEventTarget(worker)) {
      worker.addEventListener('close', (event) => {
        const code: unknown = Reflect.get(event, 'code');
        const message = `The worker has exited with code: ${typeof code === 'number' ? code : 'unknown'}`;
        worker.dispatchEvent(Object.assign(new Event('error'), { message }));
      });
    }
    return worker;
  };
}

function isEventTarget(value: unknown): value is EventTarget {
  return (
    typeof value === 'object' &&
    value !== null &&
    typeof Reflect.get(value, 'addEventListener') === 'function' &&
    typeof Reflect.get(value, 'dispatchEvent') === 'function'
  );
}

/**
 * A handler that runs each job in a sandbox thread instead of the worker's own thread, for CPU-heavy or untrusted
 * work. Pass it to `JobWorker.run` or `JobWorker.layer`; the thread runs whatever `serve` was given.
 *
 * Progress reported in the thread reaches the job. A crashed thread fails the job's attempt and is respawned.
 */
export function handler<P extends Schema.Constraint, Res extends Schema.Constraint>(
  queue: JobQueue<P, Res>,
): Effect.Effect<
  JobHandler<P['Type'], Res['Type'], SandboxError | UnrecoverableError | RetryLaterError, Res['DecodingServices']>,
  never,
  RpcClient.Protocol | Scope.Scope
> {
  return Effect.map(
    RpcClient.make(SandboxRpcs),
    (client) => (context: JobContext<P['Type']>) =>
      client.Process({ record: JSON.stringify(context.record) }).pipe(
        Stream.runFoldEffect(
          () => Option.none<string>(),
          (result, event: SandboxEvent) =>
            event._tag === 'Done'
              ? Effect.succeedSome(event.result)
              : context.updateProgress(JSON.parse(event.value)).pipe(Effect.ignore, Effect.as(result)),
        ),
        Effect.flatMap(
          (encoded): Effect.Effect<Res['Type'], SandboxError | UnrecoverableError, Res['DecodingServices']> =>
            Option.isNone(encoded)
              ? Effect.fail(new SandboxError({ message: 'sandbox finished without a result' }))
              : Effect.mapError(
                  queue.decodeResult(encoded.value),
                  (cause) => new UnrecoverableError({ message: `invalid result from sandbox: ${cause.message}` }),
                ),
        ),
        Effect.catchTags({
          SandboxJobError: (error) => fromSandboxJobError(error),
          RpcClientError: (error) =>
            Effect.fail(
              new SandboxError({ message: `sandbox thread failed: ${describeThreadFailure(error)}`, cause: error }),
            ),
        }),
      ),
  );
}

/**
 * Runs `queue`'s jobs in a pool of `size` sandbox threads: `handler` plus `layerPool` plus `JobWorker.layer`, with the
 * worker's concurrency matched to the pool.
 */
export function layer<P extends Schema.Constraint, Res extends Schema.Constraint>(
  queue: JobQueue<P, Res>,
  options: SandboxOptions & JobWorkerOptions<P['Type']>,
): Layer.Layer<
  never,
  WorkerError.WorkerError,
  | QueueBackend
  | Worker.WorkerPlatform
  | Worker.Spawner
  | P['DecodingServices']
  | Res['EncodingServices']
  | Res['DecodingServices']
> {
  return Layer.unwrap(
    Effect.map(handler(queue), (sandboxed) =>
      JobWorker.layer(queue, sandboxed, { concurrency: options.size, ...options }),
    ),
  ).pipe(Layer.provide(layerPool(options)));
}

/**
 * The sandbox thread's side: serves `handler` for `queue`. Provide the platform's runner and launch it from the
 * thread's entry file:
 *
 * ```ts
 * Sandbox.serve(EmailQueue, sendEmail).pipe(Layer.provide(BunWorkerRunner.layer), Layer.launch, BunRuntime.runMain)
 * ```
 */
export function serve<P extends Schema.Constraint, Res extends Schema.Constraint, E, R>(
  queue: JobQueue<P, Res>,
  handle: JobHandler<P['Type'], Res['Type'], E, R>,
): Layer.Layer<
  never,
  WorkerError.WorkerError,
  WorkerRunner.WorkerRunnerPlatform | R | P['DecodingServices'] | Res['EncodingServices']
> {
  const handlers = SandboxRpcs.toLayer(
    Effect.gen(function* () {
      const context = yield* Effect.context<R | P['DecodingServices'] | Res['EncodingServices']>();
      return SandboxRpcs.of({
        Process: ({ record }) =>
          Stream.callback<SandboxEvent, SandboxJobError>(
            (output) =>
              // Every requirement is in `context`; TypeScript cannot reduce the Exclude over a generic R.
              processInSandbox(queue, handle, JSON.parse(record) as JobRecord, output).pipe(
                Effect.provideContext(context),
              ) as Effect.Effect<void>,
          ),
      });
    }),
  );
  // disableFatalDefects: a handler that dies fails only its own job, not every job in flight on the thread.
  return RpcServer.layer(SandboxRpcs, { disableFatalDefects: true }).pipe(
    Layer.provide(handlers),
    Layer.provide(RpcServer.layerProtocolWorkerRunner),
  );
}

function processInSandbox<P extends Schema.Constraint, Res extends Schema.Constraint, E, R>(
  queue: JobQueue<P, Res>,
  handle: JobHandler<P['Type'], Res['Type'], E, R>,
  record: JobRecord,
  output: Queue.Queue<SandboxEvent, SandboxJobError | Cause.Done>,
) {
  return Effect.gen(function* () {
    const payload = yield* Effect.exit(queue.decodePayload(record.data));
    if (payload._tag === 'Failure') {
      Queue.failCauseUnsafe(
        output,
        Cause.fail(
          new SandboxJobError({ kind: 'unrecoverable', message: `invalid payload: ${describeCause(payload.cause)}` }),
        ),
      );
      return;
    }
    const context: JobContext<P['Type']> = {
      id: record.id,
      payload: payload.value,
      attempt: record.attemptsMade + 1,
      maxAttempts: record.options.attempts,
      record,
      updateProgress: (progress) =>
        Effect.sync(() => {
          Queue.offerUnsafe(output, { _tag: 'Progress', value: JSON.stringify(progress) ?? 'null' });
        }),
    };
    // Suspended, so a handler that throws before returning its Effect fails the attempt like any defect.
    const exit = yield* Effect.exit(Effect.suspend(() => handle(context)));
    if (exit._tag === 'Failure') {
      Queue.failCauseUnsafe(output, Cause.fail(toSandboxJobError(exit.cause)));
      return;
    }
    const encoded = yield* Effect.exit(queue.encodeResult(exit.value));
    if (encoded._tag === 'Failure') {
      // As for an inline handler: a result the schema rejects fails the job at once, since a retry cannot fix it.
      Queue.failCauseUnsafe(
        output,
        Cause.fail(
          new SandboxJobError({ kind: 'unrecoverable', message: `invalid result: ${describeCause(encoded.cause)}` }),
        ),
      );
      return;
    }
    Queue.offerUnsafe(output, { _tag: 'Done', result: encoded.value });
    Queue.endUnsafe(output);
  });
}

/**
 * The error's message, followed by its underlying cause when the reason carries one: `BunWorker` only says "An error
 * event was emitted" and puts what the thread threw, or its exit, in the cause.
 */
function describeThreadFailure(error: { readonly message: string; readonly reason: object }): string {
  const cause: unknown = Reflect.get(error.reason, 'cause');
  const detail = typeof cause === 'string' ? cause : cause instanceof Error ? cause.message : '';
  return detail.length === 0 || error.message.includes(detail) ? error.message : `${error.message}: ${detail}`;
}

function toSandboxJobError(cause: Cause.Cause<unknown>): SandboxJobError {
  if (Cause.hasInterruptsOnly(cause)) {
    return new SandboxJobError({ kind: 'interrupted', message: 'interrupted' });
  }
  const error = Option.getOrUndefined(Cause.findErrorOption(cause));
  if (error instanceof RetryLaterError) {
    return new SandboxJobError({
      kind: 'retryLater',
      message: error.reason ?? 'retry later',
      delayMs: toMillis(error.delay) ?? 0,
    });
  }
  if (error instanceof UnrecoverableError) {
    return new SandboxJobError({ kind: 'unrecoverable', message: error.message });
  }
  return new SandboxJobError({ kind: 'retryable', message: describeCause(cause) });
}

function fromSandboxJobError(
  error: SandboxJobError,
): Effect.Effect<never, SandboxError | UnrecoverableError | RetryLaterError> {
  switch (error.kind) {
    case 'interrupted':
      return Effect.interrupt;
    case 'retryLater':
      return Effect.fail(new RetryLaterError({ delay: Duration.millis(error.delayMs ?? 0), reason: error.message }));
    case 'unrecoverable':
      return Effect.fail(new UnrecoverableError({ message: error.message }));
    case 'retryable':
      return Effect.fail(new SandboxError({ message: error.message }));
  }
}
