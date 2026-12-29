import { Clock, Deferred, Duration, Effect, Exit, Fiber, Option, Scope, Semaphore } from 'effect';
import type { Schema } from 'effect';
import { LockLostError } from '../backend/queue-backend.service.ts';
import type { QueueBackend, QueueBackendError, QueueBackendShape, Waiter } from '../backend/queue-backend.service.ts';
import type { Any as AnyJobType } from '../job/job-type.definition.ts';
import type { JobState } from '../job/job.type.ts';
import { storeCaller } from '../outage.util.ts';
import type { StoreCaller } from '../outage.util.ts';
import type { JobQueue, JobQueueGroup } from '../queue/job-queue.definition.ts';
import { watchCancelRequests } from './cancel.worker.ts';
import { FAILED_CLAIM, sendClaim } from './claim.worker.ts';
import type { ClaimAnswer } from './claim.worker.ts';
import { namingOf, toGroupContext } from './group.worker.ts';
import { abandonable, makeWorkerInternals, runBy, STORE_GRACE_MS, toInFlight } from './internal.worker.ts';
import type { InFlight, WorkerInternals } from './internal.worker.ts';
import type { GroupJobContext, JobContext, JobNaming, JobWorkerOptions } from './job-worker.type.ts';
import { awaitRateLimit } from './limits.worker.ts';
import { holdLocks } from './lock.worker.ts';
import { makeOpenJob } from './process.worker.ts';
import { logUnsettled, makeSettlement } from './settle.worker.ts';
import type { Settlement } from './settle.worker.ts';
import { sweepStalled } from './stalled.worker.ts';
import { awaitWork, openWaiter, passWakeOn } from './waiter.worker.ts';
import { millisOption, resolveOptions, WorkerTuning } from './worker-options.util.ts';

export type TakeOptions<Payload = unknown> = Pick<
  JobWorkerOptions<Payload>,
  | 'name'
  | 'lockDuration'
  | 'lockRenewInterval'
  | 'stalledInterval'
  | 'maxStalledCount'
  | 'maxAttemptsStarted'
  | 'limiter'
  | 'removeOnComplete'
  | 'removeOnFail'
  | 'backoff'
> & {
  /** How long to wait for a job if none is ready. By default it does not wait. */
  readonly waitFor?: Duration.Input | undefined;
};

/** Why a leased job is no longer its holder's to work on. */
export type LeaseRevocation = 'lock-lost' | 'cancelled';

/**
 * A job that is held until it is settled, by one of `complete`, `fail` and `release`. Each answers with the state it
 * left the job in, which is `CANCELLED` if the job was to be cancelled, and fails with `LockLostError` if the job is
 * no longer held: it was settled before, or its lock was lost. With a `QueueBackendError` it is still held.
 */
export type JobLease<Payload, Result, ResultServices = never, ErrorServices = never, Store = QueueBackend> = JobContext<
  Payload,
  Store
> & {
  /** Fails with a `SchemaError` if the result does not fit the queue's schema. The job is still held then. */
  readonly complete: (
    result: Result,
  ) => Effect.Effect<JobState, Schema.SchemaError | LockLostError | QueueBackendError, ResultServices>;
  /**
   * Does with the job what a worker does when its handler fails with `error`: it is retried after its backoff while it
   * has attempts left, or failed for good.
   */
  readonly fail: (error: unknown) => Effect.Effect<JobState, LockLostError | QueueBackendError, ErrorServices>;
  /** Puts the job back, at once or after `delay`, without counting the attempt. */
  readonly release: (options?: {
    readonly delay?: Duration.Input | undefined;
    readonly reason?: string | undefined;
  }) => Effect.Effect<JobState, LockLostError | QueueBackendError>;
  /** Returns once there is no more point in working on the job. Race the work with it. */
  readonly awaitRevoked: Effect.Effect<LeaseRevocation>;
};

/** A lease of a job of one of a group's types. Tell them apart by `name`. */
export type GroupJobLease<T extends AnyJobType, Store = QueueBackend> = T extends AnyJobType
  ? GroupJobContext<T, Store> &
      Omit<
        JobLease<
          T['payload']['Type'],
          T['result']['Type'],
          T['result']['EncodingServices'],
          T['error']['EncodingServices']
        >,
        keyof JobContext<unknown>
      >
  : never;

/** When the stalled jobs of a queue were last looked after here, by the monotonic clock. */
type LastSweep = { readonly at: number; readonly caller: StoreCaller };
const lastSweeps = new WeakMap<QueueBackendShape, Map<string, LastSweep>>();

/**
 * Takes one job of the queue, for a loop of your own: `None` if there is none. The job is held, with its lock renewed,
 * until it is settled or the scope closes.
 *
 * A scope that closes with the job unsettled puts it back, without counting the attempt. If it closes with a failure
 * the job counts as failed with that, like one whose handler failed.
 *
 * Takers look after the queue as workers do: jobs with a payload that does not decode are failed and skipped, and a
 * queue that only has takers has its stalled jobs recovered, as long as somebody takes from it.
 */
export function take<
  P extends Schema.Constraint,
  Res extends Schema.Constraint,
  Err extends Schema.Constraint,
  Store = QueueBackend,
>(
  queue: JobQueue<P, Res, Err, never, never, Store>,
  options: TakeOptions<P['Type']> = {},
): Effect.Effect<
  Option.Option<JobLease<P['Type'], Res['Type'], Res['EncodingServices'], Err['EncodingServices'], Store>>,
  QueueBackendError,
  Scope.Scope | Store | P['DecodingServices'] | Res['EncodingServices'] | Err['EncodingServices']
> {
  return takeJob(queue, options, undefined);
}

/** `take` for a group: a job of any of its types. One of a type that is not in the group is put back, as by a worker. */
export function takeGroup<T extends AnyJobType, Store = QueueBackend>(
  group: JobQueueGroup<T, never, never, Store>,
  options: Omit<TakeOptions, 'backoff'> = {},
): Effect.Effect<
  Option.Option<GroupJobLease<T, Store>>,
  QueueBackendError,
  | Scope.Scope
  | Store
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
  return Effect.map(
    takeJob(queue, options, namingOf(group)),
    Option.map(
      (lease) =>
        ({
          ...toGroupContext<T, Store>(lease),
          complete: (result: T['result']['Type']) =>
            lease.complete({ name: lease.payload.name, result } as (typeof group.queue)['result']['Type']),
          fail: lease.fail,
          release: lease.release,
          awaitRevoked: lease.awaitRevoked,
        }) as GroupJobLease<T, Store>,
    ),
  );
}

function takeJob<P extends Schema.Constraint, Res extends Schema.Constraint, Err extends Schema.Constraint, Store>(
  queue: JobQueue<P, Res, Err, never, never, Store>,
  options: TakeOptions<P['Type']>,
  naming: JobNaming<P['Type']> | undefined,
) {
  const resolved = resolveOptions(options);
  const waitMs = millisOption('waitFor', options.waitFor, 0, 0);
  return Effect.gen(function* () {
    const internals = makeWorkerInternals(
      yield* Effect.service(queue.store),
      queue.name,
      (yield* WorkerTuning)(resolved, options),
      yield* Clock.Clock,
      yield* Effect.context(),
    );
    const settlement = makeSettlement(internals, queue, options.backoff, naming);
    const openJob = makeOpenJob(internals, queue, settlement, naming);
    const annotations = {
      queue: queue.name,
      workerId: internals.workerId,
      ...(resolved.name === undefined ? {} : { workerName: resolved.name }),
    };
    const parent = yield* Effect.scope;
    return yield* Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        // What looks after the job goes with it, and not only when the taker's scope closes.
        const scope = yield* Scope.fork(parent);
        const claimer = yield* makeSingleClaimer(internals, settlement, waitMs, scope, restore);
        const search = Effect.gen(function* () {
          yield* Scope.provide(holdLocks(internals), scope);
          yield* Effect.forkIn(watchCancelRequests(internals), scope);
          for (;;) {
            const job = yield* claimer.next;
            if (job === undefined) {
              return Option.none();
            }
            const context = yield* Effect.catch(openJob(job, restore), (error) =>
              Effect.as(logUnsettled(job, error), undefined),
            ).pipe(Effect.annotateLogs({ jobId: job.id }));
            if (context !== undefined && !job.isLockLost) {
              yield* claimer.release;
              return Option.some(yield* makeLease(internals, queue, settlement, scope, job, context, annotations));
            }
            internals.inFlight.delete(job.id);
            // For whoever wants to interrupt this, in between.
            yield* restore(Effect.yieldNow);
          }
        });
        return yield* Effect.onExit(search, (exit) =>
          Exit.isSuccess(exit) && Option.isSome(exit.value) ? Effect.void : Scope.close(scope, Exit.void),
        );
      }),
    ).pipe(Effect.annotateLogs(annotations));
  });
}

type Restore = <A, E, R>(effect: Effect.Effect<A, E, R>) => Effect.Effect<A, E, R>;

/** Claims one job after another, and waits up to `waitMs` in all if there is none. */
function makeSingleClaimer(
  internals: WorkerInternals,
  settlement: Pick<Settlement<never, never>, 'release'>,
  waitMs: number,
  scope: Scope.Scope,
  restore: Restore,
) {
  const { backend, config, inFlight, monotonicMillis, notify, queue, workerId } = internals;
  const deadline = monotonicMillis() + waitMs;
  /** It looks again this often, also for jobs that have stalled meanwhile. */
  const sliceMs = Math.min(config.blockTimeoutMs, Math.max(10, Duration.toMillis(config.stalledInterval)));
  let claims = 0;

  return Effect.map(Scope.fork(scope), (waiting) => {
    let waiter: Waiter | undefined;

    const listen = (millis: number) =>
      Effect.gen(function* () {
        waiter ??= yield* openWaiter(backend, queue, waiting);
        yield* awaitWork(waiter, Math.ceil(millis));
      });

    /** Nobody is left to take the job of this claim, whenever it is answered. */
    const putBack = (claim: Fiber.Fiber<Option.Option<ClaimAnswer>, QueueBackendError>, token: string) =>
      Effect.gen(function* () {
        const answer = yield* Effect.option(Fiber.join(claim));
        const { jobs, lapsesAt } = Option.getOrElse(Option.flatten(answer), () => FAILED_CLAIM);
        const [record] = jobs;
        if (record === undefined) {
          return yield* passWakeOn(backend, queue);
        }
        const job = toInFlight(record, token, lapsesAt);
        yield* Effect.catch(settlement.release(job, 0, undefined), (error) => logUnsettled(job, error));
      });

    const claimOne = Effect.gen(function* () {
      const token = `${workerId}:${++claims}`;
      const claim = yield* Effect.forkDetach(sendClaim(internals, token, 1), { startImmediately: true });
      const answer = yield* restore(Fiber.join(claim)).pipe(
        Effect.onInterrupt(() =>
          Effect.flatMap(Effect.forkDetach(putBack(claim, token), { startImmediately: true }), (fiber) =>
            Effect.timeoutOption(Fiber.await(fiber), STORE_GRACE_MS),
          ),
        ),
      );
      const { jobs, lapsesAt, result } = Option.getOrThrow(answer);
      const [record] = jobs;
      return { job: record === undefined ? undefined : toInFlight(record, token, lapsesAt), result };
    });

    const next = Effect.gen(function* () {
      for (;;) {
        yield* restore(sweepIfDue(internals));
        const { job, result } = yield* claimOne;
        if (job !== undefined) {
          inFlight.set(job.id, job);
          notify();
          return job;
        }
        const nextDelayedInMs =
          result?._tag === 'Empty' || result?._tag === 'AtCapacity' ? result.nextDelayedInMs : undefined;
        const left = deadline - monotonicMillis();
        if (left <= 0) {
          if (nextDelayedInMs !== undefined) {
            // The store may have told nobody else of that job.
            yield* passWakeOn(backend, queue);
          }
          return undefined;
        }
        const wait =
          result?._tag !== 'RateLimited'
            ? listen(Math.min(left, sliceMs, nextDelayedInMs ?? Infinity))
            : result.isQueueWide === true
              ? awaitRateLimit(listen, Math.min(left, result.retryInMs), sliceMs)
              : Effect.sleep(Math.min(left, result.retryInMs));
        yield* restore(wait).pipe(Effect.onInterrupt(() => passWakeOn(backend, queue)));
      }
    });

    return { next, release: Scope.close(waiting, Exit.void) };
  });
}

/** Looks after the queue's stalled jobs, unless this process has done so within the interval. */
function sweepIfDue(internals: WorkerInternals): Effect.Effect<void> {
  return Effect.suspend(() => {
    const { backend, config, monotonicMillis, queue } = internals;
    const sweeps = lastSweeps.get(backend) ?? new Map<string, LastSweep>();
    lastSweeps.set(backend, sweeps);
    const now = monotonicMillis();
    const last = sweeps.get(queue);
    if (last !== undefined && now - last.at < Duration.toMillis(config.stalledInterval)) {
      return Effect.void;
    }
    const caller = last?.caller ?? storeCaller(backend, { isSteady: false });
    sweeps.set(queue, { at: now, caller });
    return Effect.asVoid(Effect.timeoutOption(abandonable(sweepStalled(internals, caller)), STORE_GRACE_MS));
  });
}

function makeLease<P extends Schema.Constraint, Res extends Schema.Constraint, Err extends Schema.Constraint, Store>(
  internals: WorkerInternals,
  queue: JobQueue<P, Res, Err, never, never, Store>,
  settlement: Settlement<P['Type'], Res['EncodingServices'] | Err['EncodingServices']>,
  scope: Scope.Closeable,
  job: InFlight,
  context: JobContext<P['Type'], Store>,
  workerAnnotations: Readonly<Record<string, string>>,
) {
  const { currentTimeMillis, inFlight, metricsOf } = internals;
  const annotations = {
    ...workerAnnotations,
    jobId: job.id,
    ...(job.name === undefined ? {} : { jobName: job.name }),
  };
  const startedAt = currentTimeMillis();
  const isRevoked = Deferred.makeUnsafe<LeaseRevocation>();
  runBy(job, {
    interruptUnsafe: () => {
      Deferred.doneUnsafe(isRevoked, Exit.succeed(job.isLockLost ? 'lock-lost' : 'cancelled'));
    },
  });
  // One settlement at a time: what the second is told depends on how the first went.
  const turn = Semaphore.makeUnsafe(1);
  let isSettled = false;

  const settleWith = <E, R>(settle: Effect.Effect<JobState, E, R>) =>
    Effect.onExit(settle, (exit) =>
      Effect.suspend(() => {
        job.isSettling = false;
        if (Exit.isFailure(exit) && !job.isLockLost) {
          // The settlement closed its log. What is logged from here on starts another.
          job.log = undefined;
          return Effect.void;
        }
        isSettled = true;
        inFlight.delete(job.id);
        metricsOf(job.name).ran(currentTimeMillis() - startedAt);
        return Scope.close(scope, Exit.void);
      }),
    );

  const settleOnce = <E, R>(settle: Effect.Effect<JobState, E, R>) =>
    Effect.suspend((): Effect.Effect<JobState, E | LockLostError, R> =>
      isSettled ? Effect.fail(new LockLostError({ jobId: job.id })) : settleWith(settle),
    ).pipe((next) => turn.withPermit(next), Effect.uninterruptible, Effect.annotateLogs(annotations));

  const lease: JobLease<P['Type'], Res['Type'], Res['EncodingServices'], Err['EncodingServices'], Store> = {
    ...context,
    complete: (result) =>
      Effect.flatMap(queue.encodeResult(result), (encoded) => settleOnce(settlement.complete(job, encoded))),
    fail: (error) => settleOnce(settlement.settle(job, Exit.fail(error), context)),
    release: ({ delay, reason } = {}) =>
      settleOnce(settlement.release(job, millisOption('delay', delay, 0, 0), reason)),
    awaitRevoked: Deferred.await(isRevoked),
  };

  return Effect.gen(function* () {
    const services = yield* Effect.context<Res['EncodingServices'] | Err['EncodingServices']>();
    yield* Scope.addFinalizerExit(scope, (exit) =>
      Effect.suspend(() => {
        // Whoever has the job now settles it, if its lock was lost.
        if (isSettled || job.isLockLost) {
          return Effect.void;
        }
        const settle = Exit.isFailure(exit)
          ? settlement.settle(job, exit, context)
          : settlement.release(job, 0, undefined);
        const settleLast = Effect.suspend(() => (isSettled ? Effect.void : settleWith(settle)));
        return internals.withinGrace(turn.withPermit(settleLast));
      }).pipe(
        Effect.catch((error) => logUnsettled(job, error)),
        Effect.annotateLogs(annotations),
        Effect.provideContext(services),
      ),
    );
    return lease;
  });
}
