import {
  Cause,
  Data,
  Deferred,
  Duration,
  Effect,
  Exit,
  identity,
  Latch,
  Layer,
  Option,
  Queue,
  Schema,
  Stream,
} from 'effect';
import type { Scope } from 'effect';
import { Rpc, RpcClient, RpcGroup, RpcServer } from 'effect/rpc';
import type { RpcMessage } from 'effect/rpc';
import { Worker } from 'effect/workers';
import type { WorkerError, WorkerRunner } from 'effect/workers';
import type { QueueBackend } from '../backend/queue-backend.service.ts';
import { describeAs, describeFailure } from '../job/job-error.util.ts';
import { describeCause } from '../job/job-failure.util.ts';
import { DEFAULT_KEEP_LOGS } from '../job/job-history.type.ts';
import type { JobError } from '../job/job-history.type.ts';
import { toMillis } from '../job/job-options.util.ts';
import { RateLimitedError, RetryLaterError, UnrecoverableError, WaitForChildrenError } from '../job/job.error.ts';
import type { JobRecord } from '../job/job.type.ts';
import type { JobQueue } from '../queue/job-queue.definition.ts';
import { capturingLogs, makeLineBuffer, SkippedLines } from '../worker/history.worker.ts';
import type { LineBuffer, LogBatch } from '../worker/history.worker.ts';
import * as JobWorker from '../worker/job.worker.ts';
import type { JobContext, JobHandler, JobWorkerOptions } from '../worker/job.worker.ts';

/** The pause before a killed thread is replaced, so that a shutdown that killed it does not start another one. */
const RESPAWN_DELAY = Duration.millis(100);

/** A sandboxed handler failed with an ordinary error, or its worker thread crashed. The job is retried. */
export class SandboxError extends Data.TaggedError('SandboxError')<{
  readonly message: string;
  readonly cause?: unknown;
}> {}

class SandboxJobError extends Schema.TaggedError<SandboxJobError, { readonly brand: unique symbol }>()(
  'SandboxJobError',
  {
    kind: Schema.Literals([
      'retryable',
      'unrecoverable',
      'retryLater',
      'rateLimited',
      'waitForChildren',
      'interrupted',
    ]),
    /** The failure, or the cause of an `UnrecoverableError`, as JSON, if the queue's `error` schema fits it. */
    error: Schema.optional(Schema.String),
    message: Schema.String,
    delayMs: Schema.optional(Schema.Finite),
    /** The reason of a `RetryLaterError` or `RateLimitedError`, if it has one. */
    reason: Schema.optional(Schema.String),
    /** The key and the children of a `WaitForChildrenError`, as JSON. */
    wait: Schema.optional(Schema.String),
    /** What the handler failed with in the thread, as JSON: a `JobError`, for `getAttempts`. */
    description: Schema.optional(Schema.String),
  },
) {}

const SandboxEvent = Schema.Union([
  Schema.TaggedStruct('Progress', { value: Schema.String }),
  Schema.TaggedStruct('Logs', { lines: Schema.Array(Schema.String), skipped: Schema.Finite }),
  Schema.TaggedStruct('Done', { result: Schema.String }),
]);
type SandboxEvent = typeof SandboxEvent.Type;

/** Holds the place of the lines that wait to be sent, so that a handler that logs faster than they are sent holds few. */
type LogsWaiting = { readonly _tag: 'LogsWaiting' };
type ThreadEvent = Exclude<SandboxEvent, { _tag: 'Logs' }> | LogsWaiting;

/** The protocol between a worker and its sandbox threads. Streams progress and log lines, then the encoded result. */
export const SandboxRpcs = RpcGroup.make(
  Rpc.make('Process', {
    payload: { queue: Schema.String, record: Schema.String },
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
 *
 * A thread whose job is interrupted has Effect's `Worker.CloseTimeout` (5 seconds by default) to end the handler and
 * its finalizers. After that it is killed and replaced, so a handler that never yields cannot keep its thread.
 */
export function layerPool(
  options: SandboxOptions,
): Layer.Layer<RpcClient.Protocol, WorkerError.WorkerError, Worker.WorkerPlatform | Worker.Spawner> {
  return RpcClient.layerProtocolWorker({ size: options.size, concurrency: 1 }).pipe(
    Layer.provide(
      Layer.effect(
        Worker.WorkerPlatform,
        Effect.gen(function* () {
          return killingStuck(yield* Worker.WorkerPlatform, yield* Worker.CloseTimeout);
        }),
      ),
    ),
    Layer.provide(Layer.effect(Worker.Spawner, Effect.map(Effect.service(Worker.Spawner), reportingExits))),
  );
}

/**
 * Makes a thread's `send` of a job last until the thread has ended that job, and kills the thread if it does not do so
 * within `grace` of being interrupted. Effect's pool gives the thread to the next job once `send` returns, and by
 * itself it would do that as soon as the interrupt is sent, whether or not the handler reacts.
 *
 * A killed thread is restarted here. The pool restarts one that crashed, but only after a second, which the next job
 * would spend waiting, with its timeout running.
 */
function killingStuck(
  platform: Worker.WorkerPlatform['Service'],
  grace: Duration.Duration,
): Worker.WorkerPlatform['Service'] {
  return {
    spawn: <O, I>(id: number) =>
      Effect.gen(function* () {
        const spawn = yield* Worker.Spawner;
        let thread: unknown;
        const worker = yield* platform.spawn<O, I | RpcMessage.InterruptEncoded>(id).pipe(
          Effect.provideService(Worker.Spawner, (workerId) => {
            thread = spawn(workerId);
            return thread;
          }),
        );
        const ready = Latch.makeUnsafe();
        const killed = Latch.makeUnsafe();
        // The pool gives a thread one job at a time.
        let job: { readonly requestId: string | number; readonly ended: Deferred.Deferred<void> } | undefined;

        const interrupt = (requestId: string | number, ended: Deferred.Deferred<void>) =>
          Effect.gen(function* () {
            yield* Effect.ignore(worker.send({ _tag: 'Interrupt', requestId }));
            const isEnded = Option.isSome(yield* Effect.timeoutOption(Deferred.await(ended), grace));
            if (!isEnded) {
              yield* Effect.logWarning(
                `Killing a sandbox thread that did not end its job within ${Duration.format(grace)} of being interrupted`,
              );
              kill(thread);
              yield* killed.open;
              yield* Deferred.await(ended);
            }
          });

        const sendJob = (requestId: string | number, send: Effect.Effect<void, WorkerError.WorkerError>) =>
          Effect.suspend(() => {
            const ended = Deferred.makeUnsafe<void>();
            job = { requestId, ended };
            let isSent = false;
            // Until the thread is ready nothing is sent, so a job taken away before then never starts.
            return Effect.raceFirst(ready.await, Deferred.await(ended)).pipe(
              Effect.andThen(
                Effect.suspend(() => {
                  isSent = !Deferred.isDoneUnsafe(ended);
                  return isSent ? send : Effect.void;
                }),
              ),
              Effect.andThen(Deferred.await(ended)),
              Effect.onInterrupt(() => (isSent ? interrupt(requestId, ended) : Effect.void)),
            );
          });

        return {
          send: (message: I, transfers?: ReadonlyArray<unknown>) => {
            const request = message as RpcMessage.FromClientEncoded;
            const send = worker.send(message, transfers);
            return request._tag === 'Request' ? sendJob(request.id, send) : send;
          },
          run: <A, E, R>(
            handle: (message: O) => Effect.Effect<A, E, R>,
            options?: { readonly onSpawn?: Effect.Effect<void> | undefined },
          ) => {
            const untilExit = worker
              .run(
                (message) => {
                  const response = message as RpcMessage.FromServerEncoded;
                  if (
                    response._tag === 'Defect' ||
                    (response._tag === 'Exit' && response.requestId === job?.requestId)
                  ) {
                    endJob();
                  }
                  return handle(message);
                },
                { onSpawn: Effect.andThen(options?.onSpawn ?? Effect.void, ready.open) },
              )
              .pipe(
                Effect.onExit(() =>
                  Effect.sync(() => {
                    ready.closeUnsafe();
                    endJob();
                  }),
                ),
              );
            // Bun reports no error for a thread that was terminated, so a kill is awaited by itself.
            return Effect.raceFirst(untilExit, killed.await).pipe(
              Effect.andThen(killed.close),
              Effect.andThen(Effect.sleep(RESPAWN_DELAY)),
              Effect.forever,
            );
          },
        };

        function endJob() {
          if (job !== undefined) {
            Deferred.doneUnsafe(job.ended, Exit.void);
          }
        }
      }),
  };
}

/** Ends a web-style worker, a Node thread or a child process, whatever it is doing. */
function kill(thread: unknown): void {
  const { terminate, kill: signal } = thread as {
    readonly terminate?: () => unknown;
    readonly kill?: (signal: string) => unknown;
  };
  if (terminate === undefined) {
    signal?.call(thread, 'SIGKILL');
  } else {
    void terminate.call(thread);
  }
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
 * Progress and log lines reported in the thread reach the job, and so does the error that its handler failed with. A
 * crashed thread fails the job's attempt and is respawned.
 */
export function handler<
  P extends Schema.Constraint,
  Res extends Schema.Constraint,
  Err extends Schema.Constraint,
  Store = QueueBackend,
>(
  queue: JobQueue<P, Res, Err, never, never, Store>,
): Effect.Effect<
  JobHandler<
    P['Type'],
    Res['Type'],
    Err['Type'] | SandboxError | UnrecoverableError | RetryLaterError | RateLimitedError | WaitForChildrenError,
    Res['DecodingServices'] | Err['DecodingServices'],
    Store
  >,
  never,
  RpcClient.Protocol | Scope.Scope
> {
  return Effect.map(
    RpcClient.make(SandboxRpcs),
    (client) => (context: JobContext<P['Type'], Store>) =>
      client.Process({ queue: context.queue, record: JSON.stringify(context.record) }).pipe(
        Stream.runFoldEffect(
          () => Option.none<string>(),
          (result, event: SandboxEvent) =>
            event._tag === 'Done'
              ? Effect.succeedSome(event.result)
              : event._tag === 'Logs'
                ? Effect.as(forwardLogs(context.log, event), result)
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
        // Not `catchTags`, which would also look for the tags in what `fromSandboxJobError` fails with: any typed error.
        // oxlint-disable-next-line effecttsgo/multiple-catch-tag -- see above
        Effect.catchTag('RpcClientError', (error) =>
          Effect.fail(
            new SandboxError({ message: `sandbox thread failed: ${describeThreadFailure(error)}`, cause: error }),
          ),
        ),
        Effect.catchTag('SandboxJobError', (error) => fromSandboxJobError(queue, error)),
      ),
  );
}

/**
 * Runs `queue`'s jobs in a pool of `size` sandbox threads: `handler` plus `layerPool` plus `JobWorker.layer`, with the
 * worker's concurrency matched to the pool.
 */
export function layer<
  P extends Schema.Constraint,
  Res extends Schema.Constraint,
  Err extends Schema.Constraint,
  Store = QueueBackend,
>(
  queue: JobQueue<P, Res, Err, never, never, Store>,
  options: SandboxOptions & JobWorkerOptions<P['Type']>,
): Layer.Layer<
  never,
  WorkerError.WorkerError,
  | Store
  | Worker.WorkerPlatform
  | Worker.Spawner
  | P['DecodingServices']
  | Res['EncodingServices']
  | Res['DecodingServices']
  | Err['EncodingServices']
  | Err['DecodingServices']
> {
  return Layer.unwrap(
    Effect.map(handler(queue), (sandboxed) =>
      JobWorker.layer(queue, sandboxed, { ...options, concurrency: options.concurrency ?? options.size }),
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
 *
 * `captureLogs` is the worker's option of that name, which only sees what is logged on the worker's own thread.
 */
export function serve<
  P extends Schema.Constraint,
  Res extends Schema.Constraint,
  Err extends Schema.Constraint,
  E,
  R,
  Store = QueueBackend,
>(
  queue: JobQueue<P, Res, Err, never, never, Store>,
  handle: JobHandler<P['Type'], Res['Type'], E, R, Store>,
  options: Pick<JobWorkerOptions, 'captureLogs'> = {},
): Layer.Layer<
  never,
  WorkerError.WorkerError,
  WorkerRunner.WorkerRunnerPlatform | R | P['DecodingServices'] | Res['EncodingServices'] | Err['EncodingServices']
> {
  const handlers = SandboxRpcs.toLayer(
    Effect.gen(function* () {
      const context = yield* Effect.context<
        R | P['DecodingServices'] | Res['EncodingServices'] | Err['EncodingServices']
      >();
      return SandboxRpcs.of({
        Process: ({ queue: queueName, record }) =>
          Stream.suspend(() => {
            const job = JSON.parse(record) as JobRecord;
            const log = makeLineBuffer(job.options.keepLogs ?? DEFAULT_KEEP_LOGS);
            return Stream.callback<ThreadEvent, SandboxJobError>(
              (output) =>
                // Every requirement is in `context`; TypeScript cannot reduce the Exclude over a generic R.
                processInSandbox(queue, handle, options, queueName, job, log, output).pipe(
                  Effect.provideContext(context),
                ) as Effect.Effect<void>,
            ).pipe(Stream.map((event) => (event._tag === 'LogsWaiting' ? { _tag: 'Logs', ...log.take() } : event)));
          }),
      });
    }),
  );
  // disableFatalDefects: a handler that dies fails only its own job, not every job in flight on the thread.
  return RpcServer.layer(SandboxRpcs, { disableFatalDefects: true }).pipe(
    Layer.provide(handlers),
    Layer.provide(RpcServer.layerProtocolWorkerRunner),
  );
}

function processInSandbox<
  P extends Schema.Constraint,
  Res extends Schema.Constraint,
  Err extends Schema.Constraint,
  E,
  R,
  Store,
>(
  queue: JobQueue<P, Res, Err, never, never, Store>,
  handle: JobHandler<P['Type'], Res['Type'], E, R, Store>,
  { captureLogs = false }: Pick<JobWorkerOptions, 'captureLogs'>,
  queueName: string,
  record: JobRecord,
  waiting: LineBuffer,
  output: Queue.Queue<ThreadEvent, SandboxJobError | Cause.Done>,
) {
  return Effect.gen(function* () {
    const payload = yield* Effect.exit(queue.decodePayload(record.data));
    if (payload._tag === 'Failure') {
      Queue.failCauseUnsafe(
        output,
        Cause.fail(
          new SandboxJobError({
            kind: 'unrecoverable',
            message: `invalid payload: ${describeCause(payload.cause)}`,
            description: packError(payload.cause),
          }),
        ),
      );
      return;
    }
    const log = (line: string) => {
      if (record.options.keepLogs === 0) {
        return;
      }
      if (waiting.isEmpty()) {
        Queue.offerUnsafe(output, { _tag: 'LogsWaiting' });
      }
      waiting.add(line);
    };
    const context: JobContext<P['Type'], Store> = {
      id: record.id,
      queue: queueName,
      store: queue.store,
      payload: payload.value,
      attempt: record.attemptsMade + 1,
      maxAttempts: record.options.attempts,
      record,
      schedule: record.options.schedule,
      updateProgress: (progress) =>
        Effect.sync(() => {
          Queue.offerUnsafe(output, { _tag: 'Progress', value: JSON.stringify(progress) ?? 'null' });
        }),
      log: (line) => Effect.sync(() => log(line)),
    };
    // Suspended, so a handler that throws before returning its Effect fails the attempt like any defect.
    const exit = yield* Effect.exit(
      Effect.suspend(() => handle(context)).pipe(captureLogs ? capturingLogs(log) : identity),
    );
    if (exit._tag === 'Failure') {
      const failure = Option.getOrUndefined(Cause.findErrorOption(exit.cause));
      const typed = yield* queue.encodeError(failure instanceof UnrecoverableError ? failure.cause : failure);
      Queue.failCauseUnsafe(output, Cause.fail(toSandboxJobError(exit.cause, Option.getOrUndefined(typed))));
      return;
    }
    const encoded = yield* Effect.exit(queue.encodeResult(exit.value));
    if (encoded._tag === 'Failure') {
      // As for an inline handler: a result the schema rejects fails the job at once, since a retry cannot fix it.
      Queue.failCauseUnsafe(
        output,
        Cause.fail(
          new SandboxJobError({
            kind: 'unrecoverable',
            message: `invalid result: ${describeCause(encoded.cause)}`,
            description: packError(encoded.cause),
          }),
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

function toSandboxJobError(cause: Cause.Cause<unknown>, typed: string | undefined): SandboxJobError {
  if (Cause.hasInterruptsOnly(cause)) {
    return new SandboxJobError({ kind: 'interrupted', message: 'interrupted' });
  }
  const error = Option.getOrUndefined(Cause.findErrorOption(cause));
  if (error instanceof RetryLaterError || error instanceof RateLimitedError) {
    return new SandboxJobError({
      kind: error instanceof RetryLaterError ? 'retryLater' : 'rateLimited',
      message: 'retry later',
      delayMs: toMillis(error.delay) ?? 0,
      reason: error.reason,
    });
  }
  if (error instanceof WaitForChildrenError) {
    const wait = JSON.stringify({ key: error.key, children: error.children });
    return new SandboxJobError({ kind: 'waitForChildren', message: error.message, wait });
  }
  const description = packError(cause);
  if (error instanceof UnrecoverableError) {
    return new SandboxJobError({ kind: 'unrecoverable', message: error.message, error: typed, description });
  }
  return new SandboxJobError({ kind: 'retryable', message: describeCause(cause), error: typed, description });
}

/** Logs the lines of a thread on the worker's side. */
function forwardLogs(
  log: (line: string, skipped?: SkippedLines) => Effect.Effect<void>,
  { lines, skipped }: LogBatch,
): Effect.Effect<void> {
  return Effect.forEach(lines, (line, i) => (i === 0 ? log(line, new SkippedLines(skipped)) : log(line)), {
    discard: true,
  });
}

function packError(cause: Cause.Cause<unknown>): string | undefined {
  const error = describeFailure(cause);
  return error === undefined ? undefined : JSON.stringify(error);
}

function fromSandboxJobError<Err extends Schema.Constraint>(
  queue: Pick<JobQueue<Schema.Constraint, Schema.Constraint, Err>, 'decodeError'>,
  { delayMs, description, error, kind, message, reason, wait }: SandboxJobError,
): Effect.Effect<
  never,
  Err['Type'] | SandboxError | UnrecoverableError | RetryLaterError | RateLimitedError | WaitForChildrenError,
  Err['DecodingServices']
> {
  if (kind === 'interrupted') {
    return Effect.interrupt;
  }
  if (kind === 'retryLater') {
    return Effect.fail(new RetryLaterError({ delay: Duration.millis(delayMs ?? 0), reason }));
  }
  if (kind === 'rateLimited') {
    return Effect.fail(new RateLimitedError({ delay: Duration.millis(delayMs ?? 0), reason }));
  }
  if (wait !== undefined) {
    const { children, key } = JSON.parse(wait) as Pick<WaitForChildrenError, 'key' | 'children'>;
    return Effect.fail(new WaitForChildrenError({ message, key, children }));
  }
  return Effect.gen(function* () {
    const typed = error === undefined ? Option.none<Err['Type']>() : yield* queue.decodeError(error);
    const thrown = description === undefined ? undefined : (JSON.parse(description) as JobError);
    if (kind === 'unrecoverable') {
      return yield* describeAs(new UnrecoverableError({ message, cause: Option.getOrUndefined(typed) }), thrown);
    }
    // As the handler failed with it, so that the worker stores it and asks `retryable` as for an inline handler.
    const failure: Err['Type'] | SandboxError = Option.getOrElse(typed, () => new SandboxError({ message }));
    return yield* Effect.fail(describeAs(failure, thrown));
  });
}
