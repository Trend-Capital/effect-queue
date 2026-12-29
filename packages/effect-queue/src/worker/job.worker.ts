import { Cause, Clock, Context, Effect, Exit, Fiber, Layer, Option, References, Schedule, Scope, Stream } from 'effect';
import type { Schema } from 'effect';
import type { QueueBackend } from '../backend/queue-backend.service.ts';
import type { Any as AnyJobType } from '../job/job-type.definition.ts';
import { noting } from '../outage.util.ts';
import type { JobQueue, JobQueueGroup } from '../queue/job-queue.definition.ts';
import { cancelRunning, watchCancelRequests } from './cancel.worker.ts';
import { makeClaimer } from './claim.worker.ts';
import type { Claimer } from './claim.worker.ts';
import { dispatchByName, namingOf, toGroupContext } from './group.worker.ts';
import { abandonable, CurrentRun, makeWorkerInternals } from './internal.worker.ts';
import type { InFlight, WorkerInternals } from './internal.worker.ts';
import { JobWorkerStatus } from './job-worker.type.ts';
import type {
  GroupHandlers,
  HandlerServices,
  JobGroupWorkerOptions,
  JobHandler,
  JobNaming,
  JobWorker,
  JobWorkerOptions,
  JobWorkerState,
  NoOtherHandlers,
  SharedConcurrency,
} from './job-worker.type.ts';
import { holdLocks } from './lock.worker.ts';
import { makeProcessJob } from './process.worker.ts';
import { stayListed } from './registry.worker.ts';
import { makeScheduleRunner } from './schedule.worker.ts';
import { logUnsettled, makeSettlement } from './settle.worker.ts';
import { makeSlotPool } from './slot.worker.ts';
import { sweepStalled } from './stalled.worker.ts';
import { integerOption, resolveOptions, slotsFor, WorkerTuning } from './worker-options.util.ts';

export type {
  ActiveJob,
  GroupHandler,
  GroupHandlers,
  GroupJobContext,
  JobContext,
  JobGroupWorkerOptions,
  JobHandler,
  JobWorker,
  JobWorkerOptions,
  JobWorkerState,
  SharedConcurrency,
} from './job-worker.type.ts';
export { take, takeGroup } from './lease.worker.ts';
export type { GroupJobLease, JobLease, LeaseRevocation, TakeOptions } from './lease.worker.ts';

/** The next sweep must not wait for ever for one that gets no answer. */
const MAX_SWEEP_MS = 30_000;

/** What `run` needs of a worker besides what everyone gets. */
type RunningWorker = JobWorker & {
  /** Only ends if a defect stops the claiming. */
  readonly join: Effect.Effect<never>;
};

/**
 * Starts a worker that processes jobs from `queue` until the scope closes, and returns a handle to control it.
 *
 * When the scope closes it stops claiming, waits up to `shutdownTimeout` for in-flight jobs, then interrupts the rest,
 * which puts them back without counting an attempt. A handler may close that scope itself: the worker then waits for its
 * other jobs only, and that handler's outcome is still settled if it returns before its lock lapses.
 *
 * The handler's outcome decides what happens to the job:
 * - success: completed, with the result encoded by the queue's result schema;
 * - `UnrecoverableError`, a failure that the definition's `retryable` turns down, or a payload or result that its schema
 *   rejects: failed at once;
 * - `RetryLaterError`: released after its delay, without counting the attempt;
 * - `RateLimitedError`: released likewise, and the queue's claims are stopped for its delay, or those of the job's lane;
 * - interruption: released at once, without counting the attempt;
 * - any other failure or defect: retried with backoff until the job's attempts run out, then failed.
 *
 * A job that is cancelled while it runs is interrupted, and ends cancelled whatever the outcome.
 *
 * Observability: each attempt runs in a `process <queue>` span tied to the dispatcher's span (see `trace`),
 * settlements and handler times are recorded as metrics (`JobMetric`), and the cause of every job that fails for
 * good is passed to `ErrorReporter.report`, with `queue`, `workerId` and `jobId` in the fiber's log annotations.
 */
export function make<
  P extends Schema.Constraint,
  Res extends Schema.Constraint,
  Err extends Schema.Constraint,
  E,
  R,
  Store = QueueBackend,
>(
  queue: JobQueue<P, Res, Err, never, never, Store>,
  handler: JobHandler<P['Type'], Res['Type'], E, R, Store>,
  options: JobWorkerOptions<P['Type']> = {},
): Effect.Effect<
  JobWorker,
  never,
  Scope.Scope | Store | R | P['DecodingServices'] | Res['EncodingServices'] | Err['EncodingServices']
> {
  return start(queue, handler, options, undefined);
}

/**
 * `make` for a group: each job goes to the handler for its type, and all types share this worker's concurrency. The
 * group's metrics, logs and spans carry the job type's name.
 *
 * A job of a type that is not in the group is put back for 5 seconds without counting an attempt, with a warning:
 * during a rolling deploy, a newer process may have dispatched it for a newer worker.
 *
 * Throws a RangeError, before it starts, if `handlers` does not have exactly one handler per job type.
 */
export function makeGroup<T extends AnyJobType, Handlers extends GroupHandlers<T, Store>, Store = QueueBackend>(
  group: JobQueueGroup<T, never, never, Store>,
  handlers: Handlers & NoOtherHandlers<T, Handlers>,
  options: JobGroupWorkerOptions<T> = {},
): Effect.Effect<JobWorker, never, Scope.Scope | GroupServices<T, Handlers, Store>> {
  return startGroup(group, handlers, options);
}

/** `make`, as an Effect that runs until it is interrupted. */
export function run<
  P extends Schema.Constraint,
  Res extends Schema.Constraint,
  Err extends Schema.Constraint,
  E,
  R,
  Store = QueueBackend,
>(
  queue: JobQueue<P, Res, Err, never, never, Store>,
  handler: JobHandler<P['Type'], Res['Type'], E, R, Store>,
  options: JobWorkerOptions<P['Type']> = {},
): Effect.Effect<never, never, Store | R | P['DecodingServices'] | Res['EncodingServices'] | Err['EncodingServices']> {
  return Effect.scoped(Effect.flatMap(start(queue, handler, options, undefined), ({ join }) => join));
}

/** `makeGroup`, as an Effect that runs until it is interrupted. */
export function runGroup<T extends AnyJobType, Handlers extends GroupHandlers<T, Store>, Store = QueueBackend>(
  group: JobQueueGroup<T, never, never, Store>,
  handlers: Handlers & NoOtherHandlers<T, Handlers>,
  options: JobGroupWorkerOptions<T> = {},
): Effect.Effect<never, never, GroupServices<T, Handlers, Store>> {
  return Effect.scoped(Effect.flatMap(startGroup(group, handlers, options), ({ join }) => join));
}

/** `make` as a layer: the worker starts when the layer is built and shuts down gracefully when it is released. */
export function layer<
  P extends Schema.Constraint,
  Res extends Schema.Constraint,
  Err extends Schema.Constraint,
  E,
  R,
  Store = QueueBackend,
>(
  queue: JobQueue<P, Res, Err, never, never, Store>,
  handler: JobHandler<P['Type'], Res['Type'], E, R, Store>,
  options: JobWorkerOptions<P['Type']> = {},
): Layer.Layer<never, never, Store | R | P['DecodingServices'] | Res['EncodingServices'] | Err['EncodingServices']> {
  return Layer.effectDiscard(make(queue, handler, options));
}

/** `makeGroup` as a layer: the worker starts when the layer is built and shuts down gracefully when it is released. */
export function layerGroup<T extends AnyJobType, Handlers extends GroupHandlers<T, Store>, Store = QueueBackend>(
  group: JobQueueGroup<T, never, never, Store>,
  handlers: Handlers & NoOtherHandlers<T, Handlers>,
  options: JobGroupWorkerOptions<T> = {},
): Layer.Layer<never, never, GroupServices<T, Handlers, Store>> {
  return Layer.effectDiscard(startGroup(group, handlers, options));
}

/**
 * One concurrency for several workers of this process, on any queues: pass it as the `concurrency` of each. Workers that
 * all have jobs waiting take turns.
 */
export function sharedConcurrency(concurrency: number): SharedConcurrency {
  return { slots: makeSlotPool(integerOption('concurrency', concurrency, 1)) };
}

type GroupServices<T extends AnyJobType, Handlers, Store> =
  | Store
  | HandlerServices<Handlers>
  | T['payload']['DecodingServices']
  | T['result']['EncodingServices']
  | T['error']['EncodingServices'];

function startGroup<T extends AnyJobType, Handlers extends GroupHandlers<T, Store>, Store>(
  group: JobQueueGroup<T, never, never, Store>,
  handlers: Handlers,
  options: JobGroupWorkerOptions<T>,
): Effect.Effect<RunningWorker, never, Scope.Scope | GroupServices<T, Handlers, Store>> {
  const { backoff, handler } = dispatchByName(group, handlers);
  const queue: JobQueue<
    (typeof group.queue)['payload'],
    (typeof group.queue)['result'],
    (typeof group.queue)['error'],
    never,
    never,
    Store
  > = group.queue;
  const { onSettled } = options;
  return start(
    queue,
    handler,
    {
      ...options,
      backoff,
      onSettled:
        onSettled &&
        ((job, state, cause) => {
          // That of one of the types, which TypeScript cannot tell from the name in the envelope.
          const typed: unknown = toGroupContext({ ...job, store: group.store });
          onSettled(typed as Parameters<typeof onSettled>[0], state, cause);
        }),
    },
    namingOf(group),
  );
}

function start<P extends Schema.Constraint, Res extends Schema.Constraint, Err extends Schema.Constraint, E, R, Store>(
  queue: JobQueue<P, Res, Err, never, never, Store>,
  handler: JobHandler<P['Type'], Res['Type'], E, R, Store>,
  options: JobWorkerOptions<P['Type']>,
  naming: JobNaming<P['Type']> | undefined,
): Effect.Effect<
  RunningWorker,
  never,
  Scope.Scope | Store | R | P['DecodingServices'] | Res['EncodingServices'] | Err['EncodingServices']
> {
  const resolved = resolveOptions(options);
  return Effect.gen(function* () {
    const config = (yield* WorkerTuning)(resolved, options);
    const internals = makeWorkerInternals(
      yield* Effect.service(queue.store),
      queue.name,
      config,
      yield* Clock.Clock,
      yield* Effect.context(),
    );
    const annotations = {
      queue: queue.name,
      workerId: internals.workerId,
      ...(config.name === undefined ? {} : { workerName: config.name }),
    };
    // For every log line and error report of the worker, from here on by the fibers it forks.
    return yield* Effect.annotateLogs(setUp(internals), annotations);
  });

  function setUp(internals: WorkerInternals) {
    return Effect.gen(function* () {
      const { backend, config, inFlight } = internals;
      const scope = yield* Effect.scope;

      yield* holdLocks(internals);
      yield* noting(backend, { isSteady: true }, (caller) =>
        Effect.repeat(
          Effect.timeoutOption(abandonable(sweepStalled(internals, caller)), MAX_SWEEP_MS),
          Schedule.spaced(config.stalledInterval),
        ),
      ).pipe(Effect.forkScoped);
      yield* Effect.forkScoped(watchCancelRequests(internals));

      const schedules = makeScheduleRunner(internals);
      yield* Effect.forkScoped(schedules.run);

      const slots = slotsFor(options.concurrency);
      const settlement = makeSettlement(internals, queue, options.backoff, naming, slots.leaveUnconfirmed);
      const processJob = makeProcessJob(internals, queue, handler, settlement, naming, options.onSettled);
      const context = yield* Effect.context<
        R | P['DecodingServices'] | Res['EncodingServices'] | Err['EncodingServices']
      >();
      const annotations = yield* References.CurrentLogAnnotations;
      // A context per job costs less than an Effect around each that provides the same.
      const forkFor = (job: InFlight, work: ReturnType<typeof processJob>) => {
        const jobContext = context.pipe(
          Context.add(References.CurrentLogAnnotations, { ...annotations, jobId: job.id }),
          Context.add(CurrentRun, job),
        );
        return Effect.runForkWith(jobContext)(work);
      };
      const putBack = (job: InFlight) =>
        settlement.release(job, 0, undefined).pipe(
          Effect.catch((error) => logUnsettled(job, error)),
          Effect.asVoid,
          Effect.uninterruptible,
        );
      const claimer = yield* makeClaimer(
        internals,
        slots,
        options.startPaused ?? false,
        schedules.note,
        (job) => forkFor(job, processJob(job)),
        (job) => forkFor(job, putBack(job)),
      );

      let claiming: Fiber.Fiber<never> | undefined;
      let hasEnded = false;
      let isStopping = false;
      const state = (): JobWorkerState => {
        const jobs = claimer.jobs();
        return {
          status:
            isStopping || hasEnded
              ? hasEnded && jobs.length === 0
                ? JobWorkerStatus.STOPPED
                : JobWorkerStatus.STOPPING
              : claimer.isPaused()
                ? JobWorkerStatus.PAUSED
                : JobWorkerStatus.RUNNING,
          concurrency: slots.concurrency(),
          active: jobs.filter((job) => !job.hasLeftSlot).length,
        };
      };

      yield* stayListed(internals, state);
      yield* Effect.acquireRelease(
        Effect.sync(() => slots.watchers.add(internals.notify)),
        () => Effect.sync(() => slots.watchers.delete(internals.notify)),
      );

      // Finalizers run in reverse order, so this runs before the lock renewal, stalled sweep, cancel checks and heartbeat stop:
      // in-flight jobs get `shutdownTimeout` to finish, and to end once they are interrupted, with their locks still
      // renewed. Added to the scope as it is, for `shutDown` to see the context of whoever closes it.
      yield* Scope.addFinalizer(
        scope,
        Effect.suspend(() => {
          isStopping = true;
          internals.notify();
          // By itself: the loop only ends once its claim is answered, and until then others would go on claiming.
          claimer.stop();
          claiming?.interruptUnsafe();
          return shutDown(internals, claimer, () => claiming === undefined || hasEnded).pipe(
            Effect.provideService(References.CurrentLogAnnotations, annotations),
          );
        }),
      );

      yield* Effect.logDebug('Worker started');
      // In one step with noting its fiber, and claiming only after it: over a store that answers at once it runs jobs
      // right away, and one of those may be what stops this worker.
      const fiber = yield* Effect.sync(() => {
        const forked = Effect.runForkWith(context)(Effect.andThen(Effect.yieldNow, claimer.loop));
        claiming = forked;
        forked.addObserver((exit) => {
          hasEnded = true;
          internals.notify();
          if (Exit.isFailure(exit) && !Cause.hasInterruptsOnly(exit.cause)) {
            Effect.runForkWith(context)(
              Effect.logFatal('The worker stopped, and processes no more jobs, because of a defect', exit.cause),
            );
          }
        });
        if (isStopping) {
          // It was made in a scope that had closed already.
          forked.interruptUnsafe();
        }
        return forked;
      });

      const worker: RunningWorker = {
        id: internals.workerId,
        name: config.name,
        queue: queue.name,
        pause: claimer.pause,
        resume: claimer.resume,
        setConcurrency: (concurrency) => {
          integerOption('concurrency', concurrency, 1);
          return Effect.sync(() => {
            slots.setConcurrency(concurrency);
          });
        },
        activeJobs: Effect.sync(() =>
          claimer
            .jobs()
            .filter((job) => !job.hasLeftSlot)
            .map(({ id, name, record }) => ({
              id,
              name,
              attempt: record.attemptsMade + 1,
              startedAt: record.processedAt ?? record.createdAt,
            })),
        ),
        cancel: (id, cancelOptions) =>
          cancelRunning(inFlight, id, Effect.provideService(queue.cancel(id, cancelOptions), queue.store, backend)),
        awaitIdle: claimer.awaitIdle(() => hasEnded),
        state: Effect.sync(state),
        changes: Stream.paginate(undefined as JobWorkerState | undefined, (last) =>
          Effect.map(
            internals.until(() => !isSameState(state(), last)),
            () => {
              const now = state();
              return [[now], now.status === JobWorkerStatus.STOPPED ? Option.none() : Option.some(now)] as const;
            },
          ),
        ),
        join: Fiber.join(fiber),
      };
      return worker;
    });
  }
}

/**
 * Waits up to `shutdownTimeout` for the jobs and the claim under way, then interrupts them and waits on. A claim or a
 * settlement that the store does not answer is given up after a while.
 */
function shutDown(internals: WorkerInternals, claimer: Claimer, hasEnded: () => boolean): Effect.Effect<void> {
  return Effect.withFiber((closer) => {
    const own = closer.getRef(CurrentRun);
    // A handler that closes its own worker cannot be waited for: it waits for this.
    const others = () => claimer.jobs().filter((job) => job !== own);
    const awaitEnd = internals.until(() => hasEnded() && others().length === 0);
    const startedAt = internals.monotonicMillis();
    return Effect.gen(function* () {
      const isDrained = yield* Effect.timeoutOption(awaitEnd, internals.config.shutdownTimeout);
      if (Option.isSome(isDrained)) {
        return;
      }
      const running = others();
      if (running.length > 0) {
        yield* Effect.logWarning(`Interrupting ${running.length} job(s) still running after the shutdown timeout`);
      }
      claimer.interruptJobs(running);
      yield* internals.withinGrace(awaitEnd, startedAt);
    }).pipe(Effect.andThen(claimer.passOnWake), Effect.asVoid);
  });
}

function isSameState(state: JobWorkerState, last: JobWorkerState | undefined): boolean {
  return state.status === last?.status && state.concurrency === last.concurrency && state.active === last.active;
}
