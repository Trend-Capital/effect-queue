import { Cause, Context, Deferred, Effect, Exit, identity, Layer, Option, References, Scope } from 'effect';
import type { Fiber, Schema } from 'effect';
import { WorkerRunner } from 'effect/workers';
import type { WorkerError } from 'effect/workers';
import { LockLostError, QueueBackendError } from '../backend/queue-backend.service.ts';
import type { QueueBackend } from '../backend/queue-backend.service.ts';
import { describeFailure } from '../job/job-error.util.ts';
import { DEFAULT_KEEP_LOGS } from '../job/job-history.type.ts';
import type { Any as AnyJobType } from '../job/job-type.definition.ts';
import { fromTraceContext } from '../job/trace-context.util.ts';
import type { JobQueue, JobQueueGroup } from '../queue/job-queue.definition.ts';
import { dispatchByName, namingOf } from '../worker/group.worker.ts';
import { capturingLogs, makeLineBuffer } from '../worker/history.worker.ts';
import type { LineBuffer } from '../worker/history.worker.ts';
import type {
  GroupJobContext,
  HandlerServices,
  JobContext,
  JobHandler,
  NoOtherHandlers,
} from '../worker/job-worker.type.ts';
import { packFailure, packInvalid } from './sandbox-failure.util.ts';
import type { FromThread, ProgressFailure, SandboxJob, ToThread } from './sandbox-message.type.ts';

/** How long a process may go on without the one that started it, which is well below the time that a job's lock lasts. */
const ORPHAN_GRACE_MS = 2_000;

/** A handler for every job type of a group, by name. The `backoff` of a type is the worker's: see `Sandbox.layerGroup`. */
export type SandboxGroupHandlers<T extends AnyJobType, Store = QueueBackend> = {
  readonly [Name in T['name']]: {
    readonly handler: (
      job: GroupJobContext<Extract<T, { readonly name: Name }>, Store>,
    ) => Effect.Effect<Extract<T, { readonly name: Name }>['result']['Type'], unknown, unknown>;
    readonly backoff?: never;
  };
};

/**
 * The sandbox thread's side: serves `handler` for `queue`. Provide the platform's runner and launch it from the
 * thread's entry file:
 *
 * ```ts
 * Sandbox.serve(EmailQueue, sendEmail).pipe(Layer.provide(BunWorkerRunner.layer), Layer.launch, BunRuntime.runMain)
 * ```
 *
 * A process leaves SIGINT and SIGTERM to the one that started it, which ends it once its job is done: a terminal and
 * some service managers send them to both. It ends within seconds if that one is gone, whatever its handler does.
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
  handler: JobHandler<P['Type'], Res['Type'], E, R, Store>,
): Layer.Layer<
  never,
  WorkerError.WorkerError,
  WorkerRunner.WorkerRunnerPlatform | R | P['DecodingServices'] | Res['EncodingServices'] | Err['EncodingServices']
> {
  return serveAs(queue, handler, (_payload, error) => error);
}

function serveAs<
  P extends Schema.Constraint,
  Res extends Schema.Constraint,
  Err extends Schema.Constraint,
  E,
  R,
  Store,
>(
  queue: JobQueue<P, Res, Err, never, never, Store>,
  handler: JobHandler<P['Type'], Res['Type'], E, R, Store>,
  /** A failure as the queue's `error` schema takes it. */
  toError: (payload: P['Type'], failure: unknown) => unknown,
): Layer.Layer<
  never,
  WorkerError.WorkerError,
  WorkerRunner.WorkerRunnerPlatform | R | P['DecodingServices'] | Res['EncodingServices'] | Err['EncodingServices']
> {
  return Layer.effectDiscard(
    Effect.gen(function* () {
      const platform = yield* WorkerRunner.WorkerRunnerPlatform;
      const runner = yield* platform.start<FromThread, ToThread>();
      const send = (message: FromThread) => {
        runner.sendUnsafe(0, message);
      };
      const context = yield* Effect.context<
        R | P['DecodingServices'] | Res['EncodingServices'] | Err['EncodingServices']
      >();
      const scope = yield* Effect.scope;
      const isClosed = Deferred.makeUnsafe<void>();
      let current: ThreadJob | undefined;

      yield* Effect.acquireRelease(
        Effect.sync(() => guardProcess(send)),
        (release) => Effect.sync(release),
      );
      const layerFiber = yield* Effect.withFiber(Effect.succeed);
      yield* runner
        .run((_port, message) => {
          switch (message[0]) {
            case 'run':
              current = runJob(
                queue,
                handler,
                toError,
                context,
                typeof message[1] === 'string' ? (JSON.parse(message[1]) as SandboxJob) : message[1],
                send,
              );
              break;
            case 'interrupt':
              current?.interrupt();
              break;
            case 'stored':
              current?.onStored(message[1], message[2]);
              break;
            case 'more':
              current?.onMore();
              break;
          }
        })
        .pipe(
          Effect.onExit(() =>
            Effect.suspend(() => {
              Deferred.doneUnsafe(isClosed, Exit.void);
              // If there still is a job, the worker is gone.
              return current?.end ?? Effect.void;
            }),
          ),
          // Ends `Layer.launch`, and with it the thread.
          Effect.ensuring(Effect.sync(() => layerFiber.interruptUnsafe())),
          Effect.forkScoped,
        );
      // Runs before the rest is released. An interrupt that does not come from the worker is a signal to this process.
      yield* Scope.addFinalizerExit(scope, (exit) =>
        Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause) ? Deferred.await(isClosed) : Effect.void,
      );
    }),
  );
}

/** `serve` for a group: each job goes to the handler for its type. Throws a RangeError unless there is one for each. */
export function serveGroup<T extends AnyJobType, Handlers extends SandboxGroupHandlers<T, Store>, Store = QueueBackend>(
  group: JobQueueGroup<T, never, never, Store>,
  handlers: Handlers & NoOtherHandlers<T, Handlers>,
): Layer.Layer<
  never,
  WorkerError.WorkerError,
  | WorkerRunner.WorkerRunnerPlatform
  | HandlerServices<Handlers>
  | T['payload']['DecodingServices']
  | T['result']['EncodingServices']
  | T['error']['EncodingServices']
> {
  const queue: JobQueue<
    (typeof group.queue)['payload'],
    (typeof group.queue)['result'],
    (typeof group.queue)['error'],
    never,
    never,
    Store
  > = group.queue;
  const { nameOf, toError } = namingOf(group);
  return serveAs(queue, dispatchByName(group, handlers).handler, (payload, error) => toError(nameOf(payload), error));
}

/** A job that runs on this thread. Everything but `end` does nothing once it is over. */
type ThreadJob = {
  readonly interrupt: () => void;
  readonly onStored: (call: number, failure: ProgressFailure | undefined) => void;
  readonly onMore: () => void;
  /** Interrupts it and waits for its end. */
  readonly end: Effect.Effect<void>;
};

function runJob<P extends Schema.Constraint, Res extends Schema.Constraint, Err extends Schema.Constraint, E, R, Store>(
  queue: JobQueue<P, Res, Err, never, never, Store>,
  handler: JobHandler<P['Type'], Res['Type'], E, R, Store>,
  toError: (payload: P['Type'], failure: unknown) => unknown,
  context: Context.Context<R | P['DecodingServices'] | Res['EncodingServices'] | Err['EncodingServices']>,
  { annotations, isCapturing, isMeasuring, queue: queueName, record, trace }: SandboxJob,
  send: (message: FromThread) => void,
): ThreadJob {
  const { options } = record;
  const keepLogs = options.keepLogs ?? DEFAULT_KEEP_LOGS;
  let isOver = false;
  /** The lines that wait until the last ones have been dealt with, so that a loop that logs does not fill the memory. */
  let lines: LineBuffer | undefined;
  let isSendingLines = false;
  let calls = 0;
  const progress = new Map<number, (exit: Exit.Exit<void, LockLostError | QueueBackendError>) => void>();

  const sendLines = () => {
    if (lines?.isEmpty() === false) {
      const batch = lines.take();
      isSendingLines = true;
      send(['logs', batch.lines, batch.skipped]);
    }
  };
  const log = (line: string) => {
    if (keepLogs > 0 && !isOver) {
      lines ??= makeLineBuffer(keepLogs);
      lines.add(line);
      if (!isSendingLines) {
        sendLines();
      }
    }
  };
  const updateProgress = (value: unknown) =>
    Effect.callback<void, LockLostError | QueueBackendError>((resume) => {
      const encoded = JSON.stringify(value) ?? 'null';
      if (isOver) {
        resume(Effect.fail(new LockLostError({ jobId: record.id })));
        return;
      }
      const call = ++calls;
      progress.set(call, resume);
      send(['progress', call, encoded]);
    });

  const attempt = Effect.matchCauseEffect(queue.decodePayload(record.data), {
    onFailure: (cause) => {
      // Interrupted is not invalid.
      return Cause.hasInterruptsOnly(cause)
        ? Effect.interrupt
        : Effect.succeed<FromThread>(['failed', packInvalid('payload', cause)]);
    },
    onSuccess: (payload) =>
      // Suspended, so a handler that throws before returning its Effect fails the attempt like any defect.
      Effect.suspend(() =>
        handler({
          id: record.id,
          queue: queueName,
          store: queue.store,
          payload,
          attempt: record.attemptsMade + 1,
          maxAttempts: options.attempts,
          record,
          schedule: options.schedule,
          updateProgress,
          log: (line) => Effect.sync(() => log(line)),
        } satisfies JobContext<P['Type'], Store>),
      ).pipe(
        isCapturing === true ? capturingLogs(log) : identity,
        Effect.matchCauseEffect({
          onFailure: (cause) =>
            Effect.map(
              packFailure((error) => queue.encodeError(toError(payload, error)), cause),
              (failure): FromThread => ['failed', failure],
            ),
          onSuccess: (result) =>
            Effect.matchCause(queue.encodeResult(result), {
              onFailure: (cause): FromThread => ['failed', packInvalid('result', cause)],
              onSuccess: (encoded): FromThread => ['done', encoded],
            }),
        }),
      ),
  }).pipe(
    Effect.withSpan(`sandbox ${queueName}`, {
      parent: Option.getOrUndefined(fromTraceContext(trace)),
      captureStackTrace: false,
      attributes: {
        'messaging.destination.name': queueName,
        'messaging.message.id': record.id,
        'effect_queue.job.attempt': record.attemptsMade + 1,
      },
    }),
  );

  const fiber: Fiber.Fiber<FromThread> = Effect.runForkWith(
    Context.add(context, References.CurrentLogAnnotations, {
      ...Context.get(context, References.CurrentLogAnnotations),
      ...annotations,
    }),
  )(attempt);
  fiber.addObserver((exit) => {
    isOver = true;
    sendLines();
    for (const resume of progress.values()) {
      resume(Exit.fail(new LockLostError({ jobId: record.id })));
    }
    // Only an interrupt leaves it without an answer, or a defect in this file.
    const answer: FromThread = Exit.isSuccess(exit)
      ? exit.value
      : [
          'failed',
          Cause.hasInterruptsOnly(exit.cause)
            ? { kind: 'interrupted', message: 'interrupted' }
            : { kind: 'retryable', message: Cause.pretty(exit.cause), description: describeFailure(exit.cause) },
        ];
    send(isMeasuring === true ? withMemory(answer) : answer);
  });

  return {
    interrupt: () => {
      fiber.interruptUnsafe();
    },
    onStored: (call, failure) => {
      const resume = progress.get(call);
      progress.delete(call);
      resume?.(
        failure === undefined
          ? Exit.void
          : Exit.fail(
              failure.isLockLost
                ? new LockLostError({ jobId: record.id })
                : new QueueBackendError({ message: failure.message }),
            ),
      );
    },
    onMore: () => {
      isSendingLines = false;
      if (!isOver) {
        sendLines();
      }
    },
    end: Effect.suspend(() => {
      fiber.interruptUnsafe();
      return Effect.callback<void>((resume) => {
        fiber.addObserver(() => {
          resume(Effect.void);
        });
      });
    }),
  };
}

function withMemory(answer: FromThread): FromThread {
  switch (answer[0]) {
    case 'done':
      return ['done', answer[1], memoryUsed()];
    case 'failed':
      return ['failed', answer[1], memoryUsed()];
    default:
      return answer;
  }
}

/** The part of `node:worker_threads` that is used here, which this library does not import. */
type WorkerThreads = {
  readonly isMainThread: boolean;
  readonly Worker: new (
    code: string,
    options: { readonly eval: true; readonly workerData: unknown },
  ) => {
    readonly unref: () => void;
    readonly terminate: () => unknown;
  };
};

/** Whether this is a process of its own, and not a thread of the worker's. */
function ownProcess(): { readonly threads: WorkerThreads } | undefined {
  const process = (globalThis as { readonly process?: NodeJS.Process }).process;
  const threads = process?.getBuiltinModule('node:worker_threads') as WorkerThreads | undefined;
  return threads?.isMainThread === true && typeof process?.send === 'function' ? { threads } : undefined;
}

/** The memory of this process, or of this thread's heap if it is one of the worker's. */
function memoryUsed(): number {
  const process = (globalThis as { readonly process?: NodeJS.Process }).process;
  if (process === undefined) {
    return 0;
  }
  if (ownProcess() !== undefined) {
    return process.memoryUsage.rss();
  }
  const { arrayBuffers, external, heapUsed } = process.memoryUsage();
  return heapUsed + Math.max(external, arrayBuffers);
}

/**
 * Reports what ends this thread, keeps signals from ending a process that has a job, and ends a process whose parent is
 * gone. Returns what undoes it.
 */
function guardProcess(send: (message: FromThread) => void): () => void {
  const process = (globalThis as { readonly process?: NodeJS.Process }).process;
  if (process === undefined) {
    return () => undefined;
  }
  const onCrash = (error: unknown) => {
    send(['crashed', describeFailure(Cause.die(error))]);
  };
  // Bun ends for this without telling the monitor. Thrown again, it is an uncaught exception like any.
  const onRejection = (reason: unknown) => {
    if (process.listenerCount('unhandledRejection') === 1) {
      throw reason;
    }
  };
  process.on('uncaughtExceptionMonitor', onCrash);
  process.on('unhandledRejection', onRejection);
  const release = () => {
    process.off('uncaughtExceptionMonitor', onCrash);
    process.off('unhandledRejection', onRejection);
  };
  const own = ownProcess();
  if (own === undefined) {
    return release;
  }

  const ignore = () => undefined;
  process.on('SIGINT', ignore);
  process.on('SIGTERM', ignore);
  // A process that loses its parent is told so, but not while its handler blocks it. A thread of its own can still look.
  const watch = `
    const { workerData } = require('node:worker_threads');
    const parent = process.ppid;
    const timer = setInterval(() => {
      if (process.ppid !== parent) {
        clearInterval(timer);
        setTimeout(() => process.kill(process.pid, 'SIGKILL'), workerData);
      }
    }, 1000);
  `;
  const watcher = new own.threads.Worker(watch, { eval: true, workerData: ORPHAN_GRACE_MS });
  watcher.unref();
  return () => {
    release();
    process.off('SIGINT', ignore);
    process.off('SIGTERM', ignore);
  };
}
