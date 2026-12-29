import { Clock, Effect, Fiber, FiberSet, Layer, Option, Schedule } from 'effect';
import type { Schema } from 'effect';
import { QueueBackend } from '../backend/queue-backend.service.ts';
import type { Any as AnyJobType } from '../job/job-type.definition.ts';
import { envelopeName } from '../queue/job-envelope.util.ts';
import type { JobQueue, JobQueueGroup } from '../queue/job-queue.definition.ts';
import { CANCEL_CHECK_INTERVAL, interruptCancelled } from './cancel.worker.ts';
import { makeClaimLoop } from './claim.worker.ts';
import { abandonable, logBackendError, makeWorkerInternals, STORE_GRACE_MS } from './internal.worker.ts';
import type {
  GroupHandler,
  GroupHandlers,
  GroupJobContext,
  HandlerServices,
  JobContext,
  JobHandler,
  JobNaming,
  JobWorkerOptions,
  NoOtherHandlers,
} from './job-worker.type.ts';
import { holdLocks } from './lock.worker.ts';
import { makeProcessJob } from './process.worker.ts';
import { makeSlots } from './slot.worker.ts';
import { sweepStalled } from './stalled.worker.ts';
import { resolveOptions } from './worker-options.util.ts';

export type {
  GroupHandler,
  GroupHandlers,
  GroupJobContext,
  JobContext,
  JobHandler,
  JobWorkerOptions,
} from './job-worker.type.ts';
export { JobTimeoutError } from './process.worker.ts';
export { JobStalledError } from './stalled.worker.ts';

/**
 * Processes jobs from `queue` until interrupted. On interruption it stops claiming, waits up to `shutdownTimeout`
 * for in-flight jobs, then interrupts the rest, which puts them back without counting an attempt.
 *
 * The handler's outcome decides what happens to the job:
 * - success: completed, with the result encoded by the queue's result schema;
 * - `UnrecoverableError`, a failure that the definition's `retryable` turns down, or a payload or result that its schema
 *   rejects: failed at once;
 * - `RetryLaterError`: released after its delay, without counting the attempt;
 * - interruption: released at once, without counting the attempt;
 * - any other failure or defect: retried with backoff until the job's attempts run out, then failed.
 *
 * A job that is cancelled while it runs is interrupted, and ends cancelled whatever the outcome.
 *
 * Observability: each attempt runs in an `effect-queue.process` span tied to the dispatcher's span (see `trace`),
 * settlements and handler times are recorded as metrics (`JobMetric`), and the cause of every job that fails for
 * good is passed to `ErrorReporter.report`, with `queue`, `workerId` and `jobId` in the fiber's log annotations.
 */
export function run<P extends Schema.Constraint, Res extends Schema.Constraint, Err extends Schema.Constraint, E, R>(
  queue: JobQueue<P, Res, Err>,
  handler: JobHandler<P['Type'], Res['Type'], E, R>,
  options: JobWorkerOptions<P['Type']> = {},
): Effect.Effect<
  never,
  never,
  QueueBackend | R | P['DecodingServices'] | Res['EncodingServices'] | Err['EncodingServices']
> {
  return processQueue(queue, handler, options, undefined);
}

/**
 * `run` for a group: each job goes to the handler for its type, and all types share this worker's concurrency. The
 * group's metrics, logs and spans carry the job type's name.
 *
 * A job of a type that is not in the group is put back for 5 seconds without counting an attempt, with a warning:
 * during a rolling deploy, a newer process may have dispatched it for a newer worker.
 *
 * Throws a RangeError, before it starts, if `handlers` does not have exactly one handler per job type.
 */
export function runGroup<T extends AnyJobType, Handlers extends GroupHandlers<T>>(
  group: JobQueueGroup<T>,
  handlers: Handlers & NoOtherHandlers<T, Handlers>,
  options: Omit<JobWorkerOptions, 'backoff'> = {},
): Effect.Effect<
  never,
  never,
  | QueueBackend
  | HandlerServices<Handlers>
  | T['payload']['DecodingServices']
  | T['result']['EncodingServices']
  | T['error']['EncodingServices']
> {
  type Services = HandlerServices<Handlers>;
  const byName = new Map(Object.entries(handlers) as ReadonlyArray<[string, GroupHandler<T, unknown, Services>]>);
  const names = new Set<string>(group.jobs.map((type) => type.name));
  const missing = [...names].filter((name) => !byName.has(name));
  const extra = [...byName.keys()].filter((name) => !names.has(name));
  if (missing.length + extra.length > 0) {
    const problems = [
      ...missing.map((name) => `no handler for ${name}`),
      ...extra.map((name) => `${name} is not one of its job types`),
    ];
    throw new RangeError(`JobWorker.runGroup(${group.name}): ${problems.join(', ')}`);
  }
  const queue: JobQueue<
    (typeof group.queue)['payload'],
    (typeof group.queue)['result'],
    (typeof group.queue)['error']
  > = group.queue;
  type Payload = (typeof group.queue)['payload']['Type'];
  type Result = (typeof group.queue)['result']['Type'];
  const toGroupContext = (job: JobContext<Payload>): GroupJobContext<T> => ({
    ...job,
    name: job.payload.name,
    payload: job.payload.payload,
  });
  const handle = (job: JobContext<Payload>): Effect.Effect<Result, unknown, Services> => {
    const { name } = job.payload;
    const entry = byName.get(name);
    return entry === undefined
      ? Effect.die(new Error(`no handler for ${name}`))
      : Effect.map(entry.handler(toGroupContext(job)), (result) => ({ name, result }) as Result);
  };
  return processQueue(
    queue,
    handle,
    { ...options, backoff: (job, error) => byName.get(job.payload.name)?.backoff?.(toGroupContext(job), error) },
    {
      nameOf: (payload) => payload.name,
      storedNameOf: envelopeName,
      isKnown: (name) => names.has(name),
      toError: (name, error) => ({ name, error }),
    },
  );
}

function processQueue<P extends Schema.Constraint, Res extends Schema.Constraint, Err extends Schema.Constraint, E, R>(
  queue: JobQueue<P, Res, Err>,
  handler: JobHandler<P['Type'], Res['Type'], E, R>,
  options: JobWorkerOptions<P['Type']>,
  naming: JobNaming<P['Type']> | undefined,
): Effect.Effect<
  never,
  never,
  QueueBackend | R | P['DecodingServices'] | Res['EncodingServices'] | Err['EncodingServices']
> {
  const config = resolveOptions(options);
  return Effect.scoped(
    Effect.gen(function* () {
      const internals = makeWorkerInternals(
        yield* QueueBackend,
        queue.name,
        config,
        yield* Clock.Clock,
        yield* Effect.context(),
      );
      const { backend, inFlight } = internals;
      /** The jobs, and the fiber that claims them. */
      const jobFibers = yield* FiberSet.make<unknown>();
      const annotations = { queue: queue.name, workerId: internals.workerId };
      // For every log line and error report of this fiber and the ones it forks, but not of the scope's finalizers.
      yield* Effect.annotateLogsScoped(annotations);
      const fork = yield* FiberSet.runtime(jobFibers)<
        R | P['DecodingServices'] | Res['EncodingServices'] | Err['EncodingServices']
      >();

      yield* holdLocks(internals);
      yield* abandonable(sweepStalled(internals)).pipe(
        Effect.repeat(Schedule.spaced(config.stalledInterval)),
        Effect.forkScoped,
      );
      yield* abandonable(interruptCancelled(backend, queue.name, inFlight)).pipe(
        Effect.timeoutOption(STORE_GRACE_MS),
        logBackendError('read the cancel requests'),
        Effect.delay(CANCEL_CHECK_INTERVAL),
        (check) => Effect.andThen(internals.awaitJob, check),
        Effect.forever,
        Effect.forkScoped,
      );

      // Finalizers run in reverse order, so this runs before the lock renewal, stalled sweep and cancel checks
      // stop: in-flight jobs get `shutdownTimeout` to finish, and to end once they are interrupted, with their locks
      // still renewed.
      yield* Effect.addFinalizer(() =>
        Effect.gen(function* () {
          const startedAt = internals.monotonicMillis();
          const isDrained = yield* FiberSet.awaitEmpty(jobFibers).pipe(
            Effect.timeoutOption(config.shutdownTimeout),
            Effect.map(Option.isSome),
          );
          if (isDrained) {
            return;
          }
          if (inFlight.size > 0) {
            yield* Effect.logWarning(`Interrupting ${inFlight.size} job(s) still running after the shutdown timeout`);
          }
          const giveUpOverdue = Effect.sync(() => internals.giveUpOverdueCalls(startedAt));
          yield* FiberSet.clear(jobFibers).pipe(
            // Again for the jobs of a claim that was only answered now.
            Effect.andThen(FiberSet.size(jobFibers)),
            Effect.repeat({ until: (left) => left === 0 }),
            Effect.raceFirst(giveUpOverdue.pipe(Effect.repeat(Schedule.spaced('100 millis')))),
          );
        }).pipe(Effect.annotateLogs(annotations)),
      );

      const slots = makeSlots(config.concurrency);
      const processJob = makeProcessJob(internals, slots, queue, handler, options.backoff, naming);
      const claimLoop = yield* makeClaimLoop(internals, slots, (record, job) => fork(processJob(record, job)));

      yield* Effect.logDebug('Worker started');
      // Uninterruptible until the claiming fiber is sure to be stopped: over a store that answers at once it runs jobs
      // before `fork` returns, and one of those may be what stops this worker.
      return yield* Effect.uninterruptibleMask((restore) =>
        Effect.suspend(() => {
          // In the set, so that shutdown waits for the claim under way as for a job, but not for ever.
          const claimer = fork(claimLoop);
          return Effect.ensuring(
            restore(Fiber.join(claimer)),
            Effect.sync(() => claimer.interruptUnsafe()),
          );
        }),
      );
    }),
  );
}

/** `run` as a layer: the worker starts when the layer is built and shuts down gracefully when it is released. */
export function layer<P extends Schema.Constraint, Res extends Schema.Constraint, Err extends Schema.Constraint, E, R>(
  queue: JobQueue<P, Res, Err>,
  handler: JobHandler<P['Type'], Res['Type'], E, R>,
  options: JobWorkerOptions<P['Type']> = {},
): Layer.Layer<
  never,
  never,
  QueueBackend | R | P['DecodingServices'] | Res['EncodingServices'] | Err['EncodingServices']
> {
  return Layer.effectDiscard(Effect.forkScoped(run(queue, handler, options)));
}

/** `runGroup` as a layer: the worker starts when the layer is built and shuts down gracefully when it is released. */
export function layerGroup<T extends AnyJobType, Handlers extends GroupHandlers<T>>(
  group: JobQueueGroup<T>,
  handlers: Handlers & NoOtherHandlers<T, Handlers>,
  options: Omit<JobWorkerOptions, 'backoff'> = {},
): Layer.Layer<
  never,
  never,
  | QueueBackend
  | HandlerServices<Handlers>
  | T['payload']['DecodingServices']
  | T['result']['EncodingServices']
  | T['error']['EncodingServices']
> {
  return Layer.effectDiscard(Effect.forkScoped(runGroup(group, handlers, options)));
}
