import { Cause, Context, Effect, Exit, Layer, Logger, Option, References, Tracer } from 'effect';
import type { Duration, Schema, Scope } from 'effect';
import type { Worker } from 'effect/workers';
import { LockLostError } from '../backend/queue-backend.service.ts';
import type { QueueBackend, QueueBackendError } from '../backend/queue-backend.service.ts';
import { describeCause } from '../job/job-failure.util.ts';
import type { Any as AnyJobType } from '../job/job-type.definition.ts';
import { UnrecoverableError } from '../job/job.error.ts';
import type { RateLimitedError, RetryLaterError, WaitForChildrenError } from '../job/job.error.ts';
import { toTraceContext } from '../job/trace-context.util.ts';
import { envelopeName } from '../queue/job-envelope.util.ts';
import type { JobQueue, JobQueueGroup } from '../queue/job-queue.definition.ts';
import { isCapturing, SkippedLines } from '../worker/history.worker.ts';
import { CurrentRun } from '../worker/internal.worker.ts';
import type { NoOtherHandlers } from '../worker/job-worker.type.ts';
import * as JobWorker from '../worker/job.worker.ts';
import type {
  GroupJobContext,
  JobContext,
  JobGroupWorkerOptions,
  JobHandler,
  JobWorkerOptions,
} from '../worker/job.worker.ts';
import { integerOption, millisOption } from '../worker/worker-options.util.ts';
import { makePool, SandboxPool } from './pool.sandbox.ts';
import type { JobOutcome, PoolOptions, SandboxError } from './pool.sandbox.ts';
import type { ErrorReader } from './sandbox-failure.util.ts';
import { unpackFailure } from './sandbox-failure.util.ts';
import type { ProgressFailure, SandboxJob } from './sandbox-message.type.ts';

export { SandboxPool } from './pool.sandbox.ts';
export type { SandboxPoolState } from './pool.sandbox.ts';
export { serve, serveGroup } from './serve.sandbox.ts';
export type { SandboxGroupHandlers } from './serve.sandbox.ts';

export type SandboxOptions = {
  /** The most threads, or processes, at once. Each runs one job at a time. */
  readonly size: number;
  /**
   * Threads to start with and to keep when there is nothing to do. The others start when jobs need them. Defaults to 1,
   * so that an entry file that does not work fails the layer. With 0 that shows with the first job.
   */
  readonly minSize?: number | undefined;
  /** How long a thread over `minSize` is kept without a job. Defaults to 1 minute. */
  readonly idleTimeout?: Duration.Input | undefined;
  /**
   * How long an interrupted handler has to end, with its finalizers, before its thread is killed and replaced. A handler is
   * interrupted when its job is cancelled or times out, when its lock is lost, and by a shutdown. Defaults to 5 seconds.
   */
  readonly killAfter?: Duration.Input | undefined;
  /** How long an entry file may take until it serves. Defaults to 30 seconds. */
  readonly startTimeout?: Duration.Input | undefined;
  /** Replaces a thread once it has run this many jobs. No limit by default. */
  readonly maxJobsPerThread?: number | undefined;
  /**
   * Replaces a thread that uses more than this many bytes after a job: the heap of a thread, or all the memory of a
   * process. No limit by default. It does not stop a job: for that, give the thread `resourceLimits`, or the process
   * `--max-old-space-size`, where it is made.
   */
  readonly maxMemoryPerThread?: number | undefined;
};

/** What a handler can fail with in a sandbox besides the errors of the queue's `error` schema. */
type SandboxedError = SandboxError | UnrecoverableError | RetryLaterError | RateLimitedError | WaitForChildrenError;

/** The handlers of a group that run in a sandbox. */
export type SandboxedGroupHandlers<T extends AnyJobType, Store = QueueBackend> = {
  readonly [Name in T['name']]: {
    readonly handler: (
      job: GroupJobContext<Extract<T, { readonly name: Name }>, Store>,
    ) => Effect.Effect<
      Extract<T, { readonly name: Name }>['result']['Type'],
      Extract<T, { readonly name: Name }>['error']['Type'] | SandboxedError,
      T['result']['DecodingServices'] | T['error']['DecodingServices']
    >;
  };
};

/** `JobWorkerOptions` for a group whose handlers run in a sandbox, with the `backoff` of each type that has one. */
export type SandboxGroupOptions<T extends AnyJobType> = JobGroupWorkerOptions<T> & {
  readonly backoff?:
    | {
        readonly [Name in T['name']]?: (
          job: Omit<GroupJobContext<Extract<T, { readonly name: Name }>>, 'store'>,
          error: unknown,
        ) => Duration.Input | undefined;
      }
    | undefined;
};

/**
 * A pool of sandbox threads. Provide the platform's worker layer:
 * `BunWorker.layer((id) => new globalThis.Worker(url))` or `NodeWorker.layer((id) => new NodeWorkerThreads.Worker(url))`,
 * or `NodeWorker.layer((id) => ChildProcess.fork(path))` for processes.
 *
 * Throws a RangeError for an invalid option.
 */
export function layerPool(options: SandboxOptions): Layer.Layer<SandboxPool, SandboxError, Worker.Spawner> {
  return Layer.effect(SandboxPool, makePool(resolvePoolOptions(options)));
}

/**
 * A handler that runs each job in a sandbox thread instead of the worker's own thread, for work that is
 * heavy on the CPU or may crash its process: the thread runs whatever `serve` was given. `make` and `layer` use one. Call it yourself with a job that
 * `JobWorker.take` leased.
 *
 * It behaves like the handler in the thread. If its thread ends under it, it fails with a `SandboxError` whose `reason`
 * is `crashed`, which is retried like any other failure. If no thread can be started it fails with a `RetryLaterError`.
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
    Err['Type'] | SandboxedError,
    Res['DecodingServices'] | Err['DecodingServices'],
    Store
  >,
  never,
  SandboxPool
> {
  return Effect.map(
    SandboxPool,
    (pool) => (context: JobContext<P['Type'], Store>) =>
      Effect.flatMap(runJob(pool, queue, context), readResult(queue)),
  );
}

/**
 * `handler` for a group, whose threads run `serveGroup`: one handler for each type. Mix them with others to run only
 * some types in the sandbox: `JobWorker.layerGroup(group, { ...sandboxed, ping: { handler: ping } })`.
 */
export function handlerGroup<T extends AnyJobType, Store = QueueBackend>(
  group: JobQueueGroup<T, never, never, Store>,
): Effect.Effect<SandboxedGroupHandlers<T, Store>, never, SandboxPool> {
  const queue = groupQueue(group);
  return Effect.map(SandboxPool, (pool) => {
    // It is the job's record that goes to the thread, and the payload in it still has its envelope.
    const runTyped = (job: JobContext<unknown, Store>) =>
      runJob(pool, errorsOf(queue), job).pipe(
        Effect.flatMap(readResult(queue)),
        Effect.map(({ result }) => result),
      );
    const handlers: unknown = Object.fromEntries(group.jobs.map(({ name }) => [name, { handler: runTyped }]));
    return handlers as SandboxedGroupHandlers<T, Store>;
  });
}

/**
 * `JobWorker.make` with the queue's handler in a sandbox: a handle on a worker that stops when the scope closes. Its
 * concurrency is the size of the pool, unless `options` has another. Jobs over that size wait for a thread.
 */
export function make<
  P extends Schema.Constraint,
  Res extends Schema.Constraint,
  Err extends Schema.Constraint,
  Store = QueueBackend,
>(
  queue: JobQueue<P, Res, Err, never, never, Store>,
  options: JobWorkerOptions<P['Type']> = {},
): Effect.Effect<JobWorker.JobWorker, never, Scope.Scope | SandboxPool | WorkerServices<P, Err, Store>> {
  return Effect.flatMap(SandboxPool, (pool) =>
    JobWorker.make(
      // Only `backoff` looks at a payload here.
      passingThrough(queue, options.backoff === undefined ? () => Effect.undefined : queue.decodePayload),
      (job) => Effect.map(runJob(pool, queue, job), asResult<Res['Type']>),
      { ...options, concurrency: options.concurrency ?? pool.size },
    ),
  );
}

/** `make` for a group, whose threads run `serveGroup`. */
export function makeGroup<T extends AnyJobType, Store = QueueBackend>(
  group: JobQueueGroup<T, never, never, Store>,
  options: SandboxGroupOptions<T> = {},
): Effect.Effect<JobWorker.JobWorker, never, Scope.Scope | SandboxPool | GroupWorkerServices<T, Store>> {
  const { backoff, ...workerOptions } = options;
  const backoffs = new Map(Object.entries(backoff ?? {}));
  const names = new Set<string>(group.jobs.map((type) => type.name));
  const queue = groupQueue(group);
  const decodePayload = (data: string) => {
    const name = envelopeName(data);
    return name === undefined || !names.has(name) || backoffs.has(name)
      ? queue.decodePayload(data)
      : Effect.succeed({ name, payload: undefined });
  };
  const sandboxed = { ...group, queue: { ...group.queue, ...passingThrough(queue, decodePayload) } };
  return Effect.flatMap(SandboxPool, (pool) => {
    const runTyped = (job: JobContext<unknown, Store>) => Effect.map(runJob(pool, errorsOf(queue), job), asResult);
    const handlers: unknown = Object.fromEntries(
      group.jobs.map(({ name }) => [name, { handler: runTyped, backoff: backoffs.get(name) }]),
    );
    return JobWorker.makeGroup(
      sandboxed,
      handlers as SandboxedGroupHandlers<T, Store> & NoOtherHandlers<T, SandboxedGroupHandlers<T, Store>>,
      { ...workerOptions, concurrency: options.concurrency ?? pool.size },
    );
  });
}

/** Runs `queue`'s jobs in a pool of up to `size` sandbox threads: `layerPool` and `make` in one. */
export function layer<
  P extends Schema.Constraint,
  Res extends Schema.Constraint,
  Err extends Schema.Constraint,
  Store = QueueBackend,
>(
  queue: JobQueue<P, Res, Err, never, never, Store>,
  options: SandboxOptions & JobWorkerOptions<P['Type']>,
): Layer.Layer<never, SandboxError, Worker.Spawner | WorkerServices<P, Err, Store>> {
  return Layer.effectDiscard(make(queue, options)).pipe(Layer.provide(layerPool(options)));
}

/** `layer` for a group, whose threads run `serveGroup`. */
export function layerGroup<T extends AnyJobType, Store = QueueBackend>(
  group: JobQueueGroup<T, never, never, Store>,
  options: SandboxOptions & SandboxGroupOptions<T>,
): Layer.Layer<never, SandboxError, Worker.Spawner | GroupWorkerServices<T, Store>> {
  return Layer.effectDiscard(makeGroup(group, options)).pipe(Layer.provide(layerPool(options)));
}

type WorkerServices<P extends Schema.Constraint, Err extends Schema.Constraint, Store> =
  | Store
  | P['DecodingServices']
  | Err['EncodingServices']
  | Err['DecodingServices'];

type GroupWorkerServices<T extends AnyJobType, Store> =
  | Store
  | T['payload']['DecodingServices']
  | T['error']['EncodingServices']
  | T['error']['DecodingServices'];

/** The queue under a group, as one whose jobs all have the same type: that of the envelope around them. */
function groupQueue<T extends AnyJobType, Store>(
  group: JobQueueGroup<T, never, never, Store>,
): JobQueue<
  (typeof group.queue)['payload'],
  (typeof group.queue)['result'],
  (typeof group.queue)['error'],
  never,
  never,
  Store
> {
  return group.queue;
}

/** Reads the errors of a group's handlers out of the envelope that its queue puts around them. */
function errorsOf<T extends AnyJobType>({
  decodeError,
}: ReturnType<typeof groupQueue<T, unknown>>): ErrorReader<T['error']> {
  return {
    decodeError: (data) =>
      Effect.map(
        decodeError(data),
        Option.map(({ error }) => error),
      ),
  };
}

function readResult<Result, R>({
  decodeResult,
}: {
  readonly decodeResult: (data: string) => Effect.Effect<Result, Schema.SchemaError, R>;
}): (result: string) => Effect.Effect<Result, UnrecoverableError, R> {
  return (result) =>
    Effect.mapError(
      decodeResult(result),
      (cause) => new UnrecoverableError({ message: `invalid result from sandbox: ${cause.message}` }),
    );
}

/** A result as the thread encoded it. The worker only stores it, so there is no use in reading it. */
class EncodedResult {
  public readonly json: string;

  constructor(json: string) {
    this.json = json;
  }
}

/** Passes an encoded result through a worker, to the `encodeResult` of `passingThrough`, as if it were the result. */
function asResult<Result>(json: string): Result {
  const result: unknown = new EncodedResult(json);
  return result as Result;
}

/**
 * The queue for a worker that hands its jobs on: payloads are read by `decodePayload`, and an `EncodedResult` is stored as
 * it is. Reading and writing them is the thread's work, which this one is to be spared.
 */
function passingThrough<
  P extends Schema.Constraint,
  Res extends Schema.Constraint,
  Err extends Schema.Constraint,
  Store = QueueBackend,
>(
  queue: JobQueue<P, Res, Err, never, never, Store>,
  decodePayload: (data: string) => Effect.Effect<unknown, Schema.SchemaError, P['DecodingServices']>,
): JobQueue<P, Res, Err, never, never, Store> {
  return {
    ...queue,
    decodePayload,
    encodeResult: (value: unknown) => {
      // The worker of a group has put its envelope around it.
      const encoded = value instanceof EncodedResult ? value : (value as { readonly result: EncodedResult }).result;
      return Effect.succeed(encoded.json);
    },
  };
}

/** Runs a job in the pool. Its result is as it was encoded in the thread. */
function runJob<Err extends Schema.Constraint, Store>(
  pool: SandboxPool['Service'],
  queue: ErrorReader<Err>,
  context: JobContext<unknown, Store>,
): Effect.Effect<string, Err['Type'] | SandboxedError, Err['DecodingServices']> {
  return Effect.flatMap(
    runInPool(pool, context),
    (outcome): Effect.Effect<string, Err['Type'] | SandboxedError, Err['DecodingServices']> => {
      switch (outcome._tag) {
        case 'Done':
          return Effect.succeed(outcome.result);
        case 'Failed':
          return unpackFailure(queue, outcome.failure);
        case 'Lost':
          return Effect.fail(outcome.error);
      }
    },
  );
}

function runInPool<Store>(
  pool: SandboxPool['Service'],
  context: JobContext<unknown, Store>,
): Effect.Effect<JobOutcome> {
  return Effect.withFiber((fiber) =>
    Effect.callback<JobOutcome>((resume) => {
      const run = Effect.runForkWith(fiber.context);
      const span = Context.getOption(fiber.context, Tracer.ParentSpan);
      const message: SandboxJob = {
        queue: context.queue,
        record: context.record,
        // As where a job is dispatched: without a tracer there is only a trace if the dispatcher had one.
        trace:
          Option.isSome(span) &&
          span.value._tag === 'Span' &&
          (context.record.traceContext !== undefined || fiber.getRef(Tracer.Tracer) !== Tracer.nativeTracer)
            ? toTraceContext(span.value)
            : undefined,
        annotations: plainAnnotations(fiber.getRef(References.CurrentLogAnnotations)),
        isCapturing: isCapturing(fiber.getRef(Logger.CurrentLoggers)) || undefined,
        isMeasuring: pool.isMeasuring || undefined,
      };
      // An attempt starts when a thread takes the job. Until then its timeout does not run.
      const timer = fiber.getRef(CurrentRun)?.timer;
      timer?.pause();
      const ticket = pool.submit({
        message,
        onStart: () => {
          timer?.resume();
        },
        onMessage: (sent) => {
          if (sent[0] === 'logs') {
            const [, lines, skipped] = sent;
            // `log` takes the number of lines that were left out before a line from here.
            const log = context.log as (line: string, skipped?: SkippedLines) => Effect.Effect<void>;
            run(
              Effect.forEach(lines, (line, i) => (i === 0 ? log(line, new SkippedLines(skipped)) : log(line)), {
                discard: true,
              }),
            ).addObserver(() => {
              ticket.send(['more']);
            });
            return;
          }
          const [, call, value] = sent;
          run(context.updateProgress(JSON.parse(value))).addObserver((exit) => {
            const failure = progressFailure(exit);
            ticket.send(failure === undefined ? ['stored', call] : ['stored', call, failure]);
          });
        },
        onEnd: (outcome) => {
          resume(Effect.succeed(outcome));
        },
      });
      return ticket.interrupt;
    }),
  );
}

function progressFailure(exit: Exit.Exit<void, LockLostError | QueueBackendError>): ProgressFailure | undefined {
  if (Exit.isSuccess(exit)) {
    return undefined;
  }
  const error = Cause.squash(exit.cause);
  return { isLockLost: error instanceof LockLostError, message: describeCause(exit.cause) };
}

/** The annotations that can be sent to another thread. */
function plainAnnotations(annotations: Readonly<Record<string, unknown>>): SandboxJob['annotations'] {
  const plain: Record<string, string | number | boolean> = {};
  for (const name in annotations) {
    const value = annotations[name];
    if (typeof value === 'string' || typeof value === 'number' || typeof value === 'boolean') {
      plain[name] = value;
    }
  }
  return plain;
}

function resolvePoolOptions(options: SandboxOptions): PoolOptions {
  const size = integerOption('size', options.size, 1);
  const minSize = integerOption('minSize', options.minSize ?? 1, 0);
  if (minSize > size) {
    throw new RangeError(`Sandbox: minSize must not be more than size, which is ${size}, got ${minSize}`);
  }
  return {
    size,
    minSize,
    idleTimeoutMs: millisOption('idleTimeout', options.idleTimeout, 60_000),
    killAfterMs: millisOption('killAfter', options.killAfter, 5_000, 0),
    startTimeoutMs: millisOption('startTimeout', options.startTimeout, 30_000),
    maxJobsPerThread:
      options.maxJobsPerThread === undefined
        ? Infinity
        : integerOption('maxJobsPerThread', options.maxJobsPerThread, 1),
    maxMemoryPerThread:
      options.maxMemoryPerThread === undefined
        ? Infinity
        : integerOption('maxMemoryPerThread', options.maxMemoryPerThread, 1),
  };
}
