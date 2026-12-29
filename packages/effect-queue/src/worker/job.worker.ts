import {
  Cause,
  Clock,
  Data,
  Duration,
  Effect,
  ErrorReporter,
  Exit,
  Fiber,
  FiberSet,
  Formatter,
  Layer,
  Metric,
  Option,
  Random,
  Result,
  Schedule,
  Scope,
} from 'effect';
import type { Schema } from 'effect';
import { QueueBackend, QueueBackendError } from '../backend/queue-backend.service.ts';
import type { ClaimResult, Limiter, LockLostError, Waiter } from '../backend/queue-backend.service.ts';
import { backoffDelay } from '../job/backoff.util.ts';
import { describeCause } from '../job/job-failure.util.ts';
import { generateJobId } from '../job/job-id.util.ts';
import { count } from '../job/job-metric.util.ts';
import { toMillis } from '../job/job-options.util.ts';
import type { Any as AnyJobType } from '../job/job-type.definition.ts';
import { RetryLaterError, UnrecoverableError } from '../job/job.error.ts';
import { jobDuration, JobOutcome, jobsSettled, jobsStalled, jobWait, StalledOutcome } from '../job/job.metric.ts';
import { JobState } from '../job/job.type.ts';
import type { JobRecord } from '../job/job.type.ts';
import { fromTraceContext } from '../job/trace-context.util.ts';
import { envelopeName } from '../queue/job-envelope.util.ts';
import type { JobQueue, JobQueueGroup } from '../queue/job-queue.definition.ts';
import { CANCEL_CHECK_INTERVAL, interruptCancelled } from './cancel.worker.ts';

const BACKEND_RETRY_DELAY = Duration.seconds(1);
/**
 * How much longer than it should take the worker waits for a store that may have gone silent: a connection can stay
 * open and never answer again. Only where waiting on would hold something up: a shutdown, or an idle worker's wait.
 */
const STORE_GRACE_MS = 5_000;
/** How long a job of a type this worker does not know is put back for, so that a worker that knows it can take it. */
const UNKNOWN_JOB_DELAY_MS = 5_000;

/** The states each outcome leaves a job in, unless the job was to be cancelled. */
const SETTLED_STATES: Readonly<Record<JobOutcome, ReadonlyArray<JobState>>> = {
  [JobOutcome.COMPLETED]: [JobState.COMPLETED],
  [JobOutcome.FAILED]: [JobState.FAILED],
  [JobOutcome.RETRIED]: [JobState.WAITING, JobState.DELAYED],
  [JobOutcome.RELEASED]: [JobState.WAITING, JobState.DELAYED],
  [JobOutcome.CANCELLED]: [JobState.CANCELLED],
};

/** What became of a job whose settlement left it in a finished state, which need not be the one that was asked for. */
const FINISHED_OUTCOMES: Partial<Record<JobState, JobOutcome>> = {
  [JobState.COMPLETED]: JobOutcome.COMPLETED,
  [JobState.FAILED]: JobOutcome.FAILED,
  [JobState.CANCELLED]: JobOutcome.CANCELLED,
};

/** What a handler sees for the job it is processing. */
export type JobContext<Payload> = {
  readonly id: string;
  readonly payload: Payload;
  /** 1 on the first attempt. Releases (`RetryLaterError`, shutdown) do not count. */
  readonly attempt: number;
  readonly maxAttempts: number;
  readonly record: JobRecord;
  /** Stores progress (any JSON value) on the job and emits a progress event. */
  readonly updateProgress: (progress: unknown) => Effect.Effect<void, QueueBackendError | LockLostError>;
};

export type JobHandler<Payload, Result, E, R> = (job: JobContext<Payload>) => Effect.Effect<Result, E, R>;

export type JobWorkerOptions<Payload = unknown> = {
  /** Jobs processed at once by this worker. Defaults to 1. */
  readonly concurrency?: number | undefined;
  /** How long a claim holds its lock without renewal. Defaults to 30 seconds. */
  readonly lockDuration?: Duration.Input | undefined;
  /** How often held locks are renewed. Defaults to a third of `lockDuration`. */
  readonly lockRenewInterval?: Duration.Input | undefined;
  /** How often the stalled-job sweep runs, across all workers of the queue. Defaults to 30 seconds. */
  readonly stalledInterval?: Duration.Input | undefined;
  /** Stalls a job survives before it is failed. Defaults to 1. */
  readonly maxStalledCount?: number | undefined;
  /** Claims allowed per window, across every worker on the queue. */
  readonly limiter?: { readonly max: number; readonly duration: Duration.Input } | undefined;
  /** Longest idle wait before polling again. Defaults to 5 seconds. */
  readonly blockTimeout?: Duration.Input | undefined;
  /** How long shutdown waits for in-flight jobs before interrupting them. Defaults to 30 seconds. */
  readonly shutdownTimeout?: Duration.Input | undefined;
  /**
   * Longest a single attempt may run. A handler that overruns is interrupted and the attempt fails with
   * `JobTimeoutError`, which is retried like any other failure. No limit by default.
   */
  readonly timeout?: Duration.Input | undefined;
  /**
   * How long to wait before retrying a failed attempt, for delays the job's own `backoff` cannot express. `job.attempt`
   * is the attempt that failed, and `error` its failure or defect. Return undefined to use the job's `backoff`; that
   * also happens, with an error logged, if this throws or returns an invalid delay. It is not called when there is no
   * attempt left, or for `UnrecoverableError` and `RetryLaterError`.
   */
  readonly backoff?: ((job: JobContext<Payload>, error: unknown) => Duration.Input | undefined) | undefined;
  /**
   * How each attempt's `effect-queue.process` span relates to the span that dispatched the job. `'link'` (the
   * default) starts a new trace with a link back to the dispatcher, as OpenTelemetry recommends for messaging: a
   * delayed or retried job may run long after the request that dispatched it. `'parent'` continues the
   * dispatcher's trace instead.
   */
  readonly trace?: 'link' | 'parent' | undefined;
};

/** What a group's handler sees: the job, with its type's name. `record.data` is the group's stored form. */
export type GroupJobContext<T extends AnyJobType> = JobContext<T['payload']['Type']> & { readonly name: T['name'] };

export type GroupHandler<T extends AnyJobType, E, R> = {
  readonly handler: (job: GroupJobContext<T>) => Effect.Effect<T['result']['Type'], E, R>;
  /** `JobWorkerOptions.backoff`, for this job type. */
  readonly backoff?: ((job: GroupJobContext<T>, error: unknown) => Duration.Input | undefined) | undefined;
};

/** A handler for every job type of a group, by name. */
export type GroupHandlers<T extends AnyJobType> = {
  readonly [Name in T['name']]: GroupHandler<Extract<T, { readonly name: Name }>, unknown, unknown>;
};

/** Makes a handler for a name that is not in the group a type error. */
type NoOtherHandlers<T extends AnyJobType, Handlers> = {
  readonly [Name in Exclude<keyof Handlers, T['name']>]: never;
};

type HandlerServices<Handlers> = {
  readonly [Name in keyof Handlers]: Handlers[Name] extends {
    readonly handler: (job: never) => Effect.Effect<unknown, unknown, infer R>;
  }
    ? R
    : never;
}[keyof Handlers];

/** What a group adds to processing its queue. */
type JobNaming<Payload> = {
  /** The job type's name, for metrics, logs and spans. */
  readonly nameOf: (payload: Payload) => string;
  /** The name of the job type in `data`, for a payload that does not decode. */
  readonly storedNameOf: (data: string) => string | undefined;
  /** Whether this worker has a handler for the job type. */
  readonly isKnown: (name: string) => boolean;
};

/** The handler ran longer than the worker's `timeout`. */
export class JobTimeoutError extends Data.TaggedError('JobTimeoutError')<{
  readonly message: string;
}> {}

/** Reported to `ErrorReporter` when the stalled sweep fails a job that stalled more than `maxStalledCount` times. */
export class JobStalledError extends Data.TaggedError('JobStalledError')<{
  readonly message: string;
  readonly queue: string;
  readonly jobId: string;
}> {}

type ResolvedOptions = {
  readonly concurrency: number;
  readonly lockMs: number;
  readonly renewInterval: Duration.Duration;
  readonly stalledInterval: Duration.Duration;
  readonly maxStalledCount: number;
  readonly limiter: Limiter | undefined;
  readonly blockTimeoutMs: number;
  readonly shutdownTimeout: Duration.Duration;
  readonly timeout: Duration.Duration | undefined;
  readonly trace: 'link' | 'parent';
};

type InFlight = {
  readonly id: string;
  readonly token: string;
  /** When its lock must have lapsed, by the monotonic clock, unless a renewal is confirmed before. */
  lapsesAt: number;
  /** Set when the lock was lost, so the job is abandoned rather than settled. */
  isLockLost: boolean;
  /** The handler is done with it, and the store is being told the outcome. */
  isSettling: boolean;
  /** Its slot is free for another job. */
  hasLeftSlot: boolean;
  /** It left its slot before the store confirmed its completion. */
  isUnconfirmed: boolean;
  /** The job type's name, once the payload is read. Undefined for a queue that is not a group. */
  name: string | undefined;
  fiber: Fiber.Fiber<unknown> | undefined;
};

/** A call to the store that is not interrupted, only given up. */
type StoreCall = {
  readonly startedAt: number;
  /** Ends the wait for its answer. */
  readonly giveUp: () => void;
};

/**
 * Processes jobs from `queue` until interrupted. On interruption it stops claiming, waits up to `shutdownTimeout`
 * for in-flight jobs, then interrupts the rest, which puts them back without counting an attempt.
 *
 * The handler's outcome decides what happens to the job:
 * - success: completed, with the result encoded by the queue's result schema;
 * - `UnrecoverableError`, or a payload or result that its schema rejects: failed at once;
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
export function run<P extends Schema.Constraint, Res extends Schema.Constraint, E, R>(
  queue: JobQueue<P, Res>,
  handler: JobHandler<P['Type'], Res['Type'], E, R>,
  options: JobWorkerOptions<P['Type']> = {},
): Effect.Effect<never, never, QueueBackend | R | P['DecodingServices'] | Res['EncodingServices']> {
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
  QueueBackend | HandlerServices<Handlers> | T['payload']['DecodingServices'] | T['result']['EncodingServices']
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
  const queue: JobQueue<(typeof group.queue)['payload'], (typeof group.queue)['result']> = group.queue;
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
    },
  );
}

function processQueue<P extends Schema.Constraint, Res extends Schema.Constraint, E, R>(
  queue: JobQueue<P, Res>,
  handler: JobHandler<P['Type'], Res['Type'], E, R>,
  options: JobWorkerOptions<P['Type']>,
  naming: JobNaming<P['Type']> | undefined,
): Effect.Effect<never, never, QueueBackend | R | P['DecodingServices'] | Res['EncodingServices']> {
  const config = resolveOptions(options);
  return Effect.scoped(
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const workerId = generateJobId();
      let claims = 0;
      const inFlight = new Map<string, InFlight>();
      /** The jobs, and the fiber that claims them. */
      const jobFibers = yield* FiberSet.make<unknown>();
      const annotations = { queue: queue.name, workerId };
      // For every log line and error report of this fiber and the ones it forks, but not of the scope's finalizers.
      yield* Effect.annotateLogsScoped(annotations);

      // What every job needs is read once and called directly: an Effect around each of these costs more than the call.
      const context = yield* Effect.context<R | P['DecodingServices'] | Res['EncodingServices']>();
      const clock = yield* Clock.Clock;
      const monotonicMillis = () => Number(clock.monotonicTimeNanosUnsafe()) / 1e6;
      const forkJob = yield* FiberSet.runtime(jobFibers)<R | P['DecodingServices'] | Res['EncodingServices']>();

      /** The claim under way, by its token, and the settlements under way, by their job. */
      const storeCalls = new Map<string | InFlight, StoreCall>();

      /**
       * Runs a call that must not be interrupted, in a fiber of its own so that the wait for it can be given up, which
       * returns None. Only for uninterruptible regions. `onSent` runs once the call is under way.
       */
      const callStore = <A, E2>(key: string | InFlight, call: Effect.Effect<A, E2>, onSent?: () => void) =>
        Effect.withFiber((caller) =>
          Effect.callback<Option.Option<A>, E2>((resume) => {
            const startedAt = monotonicMillis();
            const fiber = Effect.runForkWith(caller.context)(call);
            storeCalls.set(key, {
              startedAt,
              giveUp: () => {
                storeCalls.delete(key);
                resume(Effect.succeedNone);
                fiber.interruptUnsafe();
              },
            });
            fiber.addObserver((exit) => {
              storeCalls.delete(key);
              resume(Exit.map(exit, Option.some));
            });
            onSent?.();
          }),
        );

      /** Another worker may own the job by now: interrupts its handler, or stops waiting for its settlement. */
      const loseLock = (job: InFlight, message: string) =>
        Effect.gen(function* () {
          job.isLockLost = true;
          storeCalls.get(job)?.giveUp();
          if (job.isSettling) {
            return;
          }
          yield* Effect.logWarning(message).pipe(Effect.annotateLogs({ jobId: job.id }));
          if (job.fiber !== undefined) {
            yield* Fiber.interrupt(job.fiber).pipe(Effect.forkDetach);
          }
        });

      const renewLocks = Effect.gen(function* () {
        const held = [...inFlight.values()].filter((job) => !job.isLockLost);
        const sentAt = monotonicMillis();
        const lostIds = new Set(yield* backend.extendLocks(queue.name, held, config.lockMs));
        for (const job of held) {
          if (!lostIds.has(job.id)) {
            job.lapsesAt = Math.max(job.lapsesAt, sentAt + config.lockMs);
          } else if (!job.isLockLost && !job.isSettling) {
            // A job that is being settled may just have been, which also ends its lock. Its settlement will say.
            yield* loseLock(job, 'Lost the lock on a running job; interrupting it');
          }
        }
      }).pipe(logBackendError('renew locks'));
      // A renewal that gets no answer does not hold up the next, which may go over another connection. Three at most
      // are under way: after `lockMs` an answer is of no use.
      yield* Effect.gen(function* () {
        const renewal = yield* abandonable(renewLocks).pipe(Effect.timeoutOption(config.lockMs), Effect.forkChild);
        yield* Effect.sleep(config.renewInterval);
        yield* Fiber.await(renewal).pipe(
          Effect.timeoutOption(Math.max(0, config.lockMs / 3 - Duration.toMillis(config.renewInterval))),
        );
      }).pipe(Effect.forever, Effect.forkScoped);

      // The store is not needed to know that a lock has lapsed, and may be out of reach when it does.
      yield* Effect.gen(function* () {
        const checkMs = Math.max(1, config.lockMs / 10);
        let notBefore = 0;
        for (;;) {
          const now = monotonicMillis();
          let wakeAt = now + checkMs;
          for (const job of [...inFlight.values()].filter((held) => !held.isLockLost)) {
            const lapsesAt = Math.max(job.lapsesAt, notBefore);
            if (lapsesAt > now) {
              wakeAt = Math.min(wakeAt, lapsesAt);
            } else {
              yield* loseLock(
                job,
                'The lock on a running job lapsed without an answer from the store; interrupting it',
              );
            }
          }
          yield* Effect.sleep(Math.ceil(wakeAt - now));
          const wokeAt = monotonicMillis();
          if (wokeAt - wakeAt > checkMs) {
            // The process was held up, so a renewal may have been answered that nobody has read yet.
            notBefore = wokeAt + checkMs;
          }
        }
      }).pipe(Effect.forkScoped);

      const sweepStalled = backend
        .recoverStalled(queue.name, {
          maxStalledCount: config.maxStalledCount,
          intervalMs: Duration.toMillis(config.stalledInterval),
        })
        .pipe(
          Effect.tap(({ cancelled, failed, requeued }) =>
            requeued.length + failed.length + cancelled.length === 0
              ? Effect.void
              : Effect.gen(function* () {
                  yield* Effect.logWarning('Recovered stalled jobs').pipe(
                    Effect.annotateLogs({ requeued, failed, cancelled }),
                  );
                  yield* count(jobsStalled, { queue: queue.name, outcome: StalledOutcome.REQUEUED }, requeued.length);
                  yield* count(jobsStalled, { queue: queue.name, outcome: StalledOutcome.FAILED }, failed.length);
                  yield* count(jobsStalled, { queue: queue.name, outcome: StalledOutcome.CANCELLED }, cancelled.length);
                  for (const jobId of failed) {
                    const error = new JobStalledError({
                      message: `job ${jobId} stalled more than ${config.maxStalledCount} time(s)`,
                      queue: queue.name,
                      jobId,
                    });
                    yield* ErrorReporter.report(Cause.fail(error)).pipe(Effect.annotateLogs({ jobId }));
                  }
                }),
          ),
          logBackendError('recover stalled jobs'),
        );
      yield* abandonable(sweepStalled).pipe(Effect.repeat(Schedule.spaced(config.stalledInterval)), Effect.forkScoped);

      yield* abandonable(interruptCancelled(backend, queue.name, inFlight)).pipe(
        Effect.timeoutOption(STORE_GRACE_MS),
        logBackendError('read the cancel requests'),
        Effect.repeat(Schedule.spaced(CANCEL_CHECK_INTERVAL)),
        Effect.forkScoped,
      );

      // Finalizers run in reverse order, so this runs before the lock renewal, stalled sweep and cancel checks
      // stop: in-flight jobs get `shutdownTimeout` to finish, and to end once they are interrupted, with their locks still
      // renewed.
      yield* Effect.addFinalizer(() =>
        Effect.gen(function* () {
          const startedAt = monotonicMillis();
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
          const giveUpOverdue = Effect.sync(() => {
            const now = monotonicMillis();
            for (const call of [...storeCalls.values()]) {
              if (now - Math.max(call.startedAt, startedAt) >= STORE_GRACE_MS) {
                call.giveUp();
              }
            }
          });
          yield* FiberSet.clear(jobFibers).pipe(
            // Again for the jobs of a claim that was only answered now.
            Effect.andThen(FiberSet.size(jobFibers)),
            Effect.repeat({ until: (left) => left === 0 }),
            Effect.raceFirst(giveUpOverdue.pipe(Effect.repeat(Schedule.spaced('100 millis')))),
          );
        }).pipe(Effect.annotateLogs(annotations)),
      );

      // Kept, because a metric looks up its series again for every new set of attributes.
      const metricsOf = memoize((name: string | undefined) => {
        const attributes = name === undefined ? { queue: queue.name } : { queue: queue.name, job: name };
        return {
          wait: Metric.withAttributes(jobWait, attributes),
          duration: Metric.withAttributes(jobDuration, attributes),
          settled: memoize((outcome: JobOutcome) => Metric.withAttributes(jobsSettled, { ...attributes, outcome })),
        };
      });

      let freeSlots = config.concurrency;
      let onFreeSlot: (() => void) | undefined;
      const releaseSlots = (count: number) => {
        freeSlots += count;
        const wake = onFreeSlot;
        onFreeSlot = undefined;
        wake?.();
      };
      const awaitFreeSlot = Effect.callback<void>((resume) => {
        if (freeSlots > 0) {
          resume(Effect.void);
          return;
        }
        // Jobs that finish together leave their slots one by one, so the others get a turn to: one claim can fill them all.
        onFreeSlot = () => resume(config.concurrency > 1 ? Effect.yieldNow : Effect.void);
      });

      /** Completed jobs that left their slot before the store confirmed it. */
      let unconfirmed = 0;
      const leaveSlot = (job: InFlight) => {
        if (!job.hasLeftSlot) {
          job.hasLeftSlot = true;
          releaseSlots(1);
        }
      };

      const processJob = (record: JobRecord, token: string, job: InFlight) =>
        Effect.uninterruptibleMask((restore) =>
          Effect.gen(function* () {
            const decoded = yield* Effect.exit(restore(queue.decodePayload(record.data)));
            job.name = Exit.isSuccess(decoded) ? naming?.nameOf(decoded.value) : naming?.storedNameOf(record.data);
            const metrics = metricsOf(job.name);
            if (record.attemptsStarted === 1 && record.processedAt !== undefined) {
              const dueAt = record.processAt ?? record.createdAt;
              metrics.wait.updateUnsafe(Math.max(0, record.processedAt - dueAt), context);
            }
            if (Exit.isFailure(decoded)) {
              if (Cause.hasInterruptsOnly(decoded.cause)) {
                return yield* settle(record, token, job, decoded, undefined);
              }
              if (job.name !== undefined && naming?.isKnown(job.name) === false) {
                return yield* releaseUnknown(record, token, job, job.name);
              }
              return yield* settleFailure(
                record,
                token,
                job,
                `invalid payload: ${describeCause(decoded.cause)}`,
                decoded.cause,
              ).pipe(annotateJobName(job));
            }
            const jobContext: JobContext<P['Type']> = {
              id: record.id,
              payload: decoded.value,
              attempt: record.attemptsMade + 1,
              maxAttempts: record.options.attempts,
              record,
              updateProgress: (progress) =>
                backend.updateProgress(queue.name, {
                  id: record.id,
                  token,
                  progress: JSON.stringify(progress) ?? 'null',
                }),
            };
            const startedAt = clock.currentTimeMillisUnsafe();
            const exit = yield* Effect.exit(
              restore(
                // Suspended, so a handler that throws before returning its Effect fails the attempt like any defect.
                withTimeout(
                  Effect.suspend(() => handler(jobContext)),
                  config.timeout,
                ).pipe(
                  Effect.withSpan('effect-queue.process', processSpanOptions(record, jobContext.attempt, job.name)),
                  annotateJobName(job),
                ),
              ),
            );
            metrics.duration.updateUnsafe(clock.currentTimeMillisUnsafe() - startedAt, context);
            yield* settle(record, token, job, exit, jobContext).pipe(annotateJobName(job));
          }),
        ).pipe(Effect.annotateLogs({ jobId: record.id }));

      const settle = (
        record: JobRecord,
        token: string,
        job: InFlight,
        exit: Exit.Exit<unknown, unknown>,
        context: JobContext<P['Type']> | undefined,
      ): Effect.Effect<void, never, Res['EncodingServices']> =>
        Effect.gen(function* () {
          if (job.isLockLost) {
            return;
          }
          const lock = { id: record.id, token };
          if (Exit.isSuccess(exit)) {
            const encoded = yield* Effect.exit(queue.encodeResult(exit.value));
            if (Exit.isFailure(encoded)) {
              return yield* settleFailure(
                record,
                token,
                job,
                `invalid result: ${describeCause(encoded.cause)}`,
                encoded.cause,
              );
            }
            yield* settleAs(
              JobOutcome.COMPLETED,
              record,
              job,
              () =>
                backend.complete(queue.name, {
                  ...lock,
                  result: encoded.value,
                  retention: record.options.removeOnComplete,
                }),
              () => {
                // The next job need not wait for the answer: a round trip saved per job, and one script on Redis. Not while
                // the store is so slow that every slot has one outstanding.
                if (unconfirmed < config.concurrency) {
                  unconfirmed++;
                  job.isUnconfirmed = true;
                  leaveSlot(job);
                }
              },
            );
            return;
          }
          if (Cause.hasInterruptsOnly(exit.cause)) {
            return yield* settleAs(JobOutcome.RELEASED, record, job, () =>
              backend.retry(queue.name, { ...lock, delayMs: 0, reason: undefined, isAttempt: false }),
            );
          }
          const error = Option.getOrUndefined(Cause.findErrorOption(exit.cause));
          if (error instanceof RetryLaterError) {
            return yield* settleAs(JobOutcome.RELEASED, record, job, () =>
              backend.retry(queue.name, {
                ...lock,
                // An invalid delay must not leave the job unsettled; release it at once instead.
                delayMs: toMillis(error.delay) ?? 0,
                reason: error.reason,
                isAttempt: false,
              }),
            );
          }
          const reason = describeCause(exit.cause);
          const attempt = record.attemptsMade + 1;
          if (error instanceof UnrecoverableError || attempt >= record.options.attempts) {
            return yield* settleFailure(record, token, job, reason, exit.cause);
          }
          const customMs = context === undefined ? undefined : yield* customBackoff(context, exit.cause);
          const delayMs = customMs ?? backoffDelay(record.options.backoff, attempt, yield* Random.next);
          return yield* settleAs(JobOutcome.RETRIED, record, job, () =>
            backend.retry(queue.name, { ...lock, delayMs, reason, isAttempt: true }),
          );
        });

      /** Milliseconds from the worker's `backoff` option, or undefined when the job's own backoff applies. */
      const customBackoff = (context: JobContext<P['Type']>, cause: Cause.Cause<unknown>) =>
        Effect.gen(function* () {
          const input = options.backoff?.(context, Cause.squash(cause));
          if (input === undefined) {
            return undefined;
          }
          const delayMs = toMillis(input);
          if (delayMs === undefined) {
            yield* Effect.logError(`The backoff function returned an invalid delay: ${Formatter.format(input)}`);
          }
          return delayMs;
        }).pipe(
          // A bug in it must not leave the job unsettled.
          Effect.catchDefect((defect) => Effect.as(Effect.logError('The backoff function threw', defect), undefined)),
        );

      /**
       * Tells the store what became of a job. The job is still tracked while this retries, so its lock keeps being
       * renewed. Giving up leaves it to the stalled sweep, which runs the handler again. Returns what the
       * store made of it, or undefined if it is not settled.
       */
      const settleAs = (
        outcome: JobOutcome,
        record: JobRecord,
        job: InFlight,
        settlement: () => Effect.Effect<JobState, QueueBackendError | LockLostError>,
        onSent?: () => void,
      ): Effect.Effect<JobOutcome | undefined> =>
        Effect.gen(function* () {
          if (job.isLockLost) {
            return undefined;
          }
          job.isSettling = true;
          let isAnswerMissing = false;
          const attempt = Effect.suspend(settlement);
          // Built only when it is needed: the first try is all that nearly every job takes.
          const settled = Effect.catchTag(attempt, 'QueueBackendError', () => {
            isAnswerMissing = true;
            return attempt.pipe(
              // An earlier try may have settled the job, which ended the lock, with only its answer lost.
              Effect.catchTag('LockLostError', (error) =>
                Effect.flatMap(
                  settledState(outcome, record),
                  Option.match({ onNone: () => Effect.fail(error), onSome: Effect.succeed }),
                ),
              ),
              Effect.retry({
                schedule: Schedule.exponential('200 millis'),
                times: 4,
                while: (error) => error._tag === 'QueueBackendError',
              }),
              Effect.delay('100 millis'),
            );
          });
          const answer = yield* Effect.result(callStore(job, settled, onSent));
          if (Result.isSuccess(answer) && Option.isSome(answer.success)) {
            const stored = FINISHED_OUTCOMES[answer.success.value] ?? outcome;
            metricsOf(job.name).settled(stored).updateUnsafe(1, context);
            return stored;
          }
          if (job.isLockLost || (Result.isFailure(answer) && answer.failure._tag === 'LockLostError')) {
            yield* Effect.logWarning(
              isAnswerMissing && !job.isLockLost
                ? 'Could not settle the job: its lock was lost, or an earlier try that got no answer settled it'
                : 'Could not settle the job: its lock was lost',
            );
          } else if (Result.isFailure(answer)) {
            yield* Effect.logError('Could not settle the job; the stalled sweep will recover it', answer.failure);
          } else {
            yield* Effect.logWarning(
              'Shutting down without an answer from the store on settling the job; the stalled sweep will recover it',
            );
          }
          return undefined;
        });

      /**
       * The job's state, if the store has the job as this claim of it would have left it. Any other end of the claim
       * shows: the stalled sweep and the next claim are counted on the job. None if it cannot be known, as for a deleted
       * job.
       */
      const settledState = (outcome: JobOutcome, claimed: JobRecord) =>
        Effect.map(
          backend.getJob(queue.name, claimed.id),
          Option.flatMap((job) =>
            (SETTLED_STATES[outcome].includes(job.state) || job.state === JobState.CANCELLED) &&
            job.createdAt === claimed.createdAt &&
            job.attemptsStarted === claimed.attemptsStarted &&
            job.stalledCount === claimed.stalledCount
              ? Option.some(job.state)
              : Option.none(),
          ),
        );

      /**
       * Fails the job for good. Only once the store has it as failed is the cause reported: it may be cancelled instead,
       * and a lost lock means it is not ours.
       */
      const settleFailure = (
        record: JobRecord,
        token: string,
        job: InFlight,
        reason: string,
        cause: Cause.Cause<unknown>,
      ) =>
        settleAs(JobOutcome.FAILED, record, job, () =>
          backend.fail(queue.name, { id: record.id, token, reason, retention: record.options.removeOnFail }),
        ).pipe(Effect.flatMap((stored) => (stored === JobOutcome.FAILED ? ErrorReporter.report(cause) : Effect.void)));

      /** Puts back a job of a type that is not in the group, for a worker that has its handler. */
      const releaseUnknown = (record: JobRecord, token: string, job: InFlight, jobName: string) =>
        Effect.logWarning('No handler for this type of job; putting it back').pipe(
          Effect.annotateLogs({ jobName }),
          Effect.andThen(
            settleAs(JobOutcome.RELEASED, record, job, () =>
              backend.retry(queue.name, {
                id: record.id,
                token,
                delayMs: UNKNOWN_JOB_DELAY_MS,
                reason: `no handler for job type ${jobName}`,
                isAttempt: false,
              }),
            ),
          ),
        );

      const annotateJobName =
        (job: InFlight) =>
        <A, E2, R2>(effect: Effect.Effect<A, E2, R2>): Effect.Effect<A, E2, R2> =>
          job.name === undefined ? effect : Effect.annotateLogs(effect, { jobName: job.name });

      const processSpanOptions = (record: JobRecord, attempt: number, jobName: string | undefined) => {
        const dispatcher = Option.getOrUndefined(fromTraceContext(record.traceContext));
        return {
          kind: 'consumer' as const,
          // It would only show this file.
          captureStackTrace: false,
          attributes: { queue: queue.name, jobId: record.id, attempt, ...(jobName === undefined ? {} : { jobName }) },
          // A root, or it would join the trace of whatever span the worker was started in.
          ...(dispatcher === undefined
            ? { root: true }
            : config.trace === 'parent'
              ? { parent: dispatcher }
              : { root: true, links: [{ span: dispatcher, attributes: {} }] }),
        };
      };

      const startJob = (record: JobRecord, token: string, lapsesAt: number) => {
        const job: InFlight = {
          id: record.id,
          token,
          lapsesAt,
          isLockLost: false,
          isSettling: false,
          hasLeftSlot: false,
          isUnconfirmed: false,
          name: undefined,
          fiber: undefined,
        };
        inFlight.set(record.id, job);
        job.fiber = forkJob(processJob(record, token, job));
        job.fiber.addObserver(() => {
          // Only its own entry: this worker may have claimed the job again since, after this claim's lock lapsed.
          if (inFlight.get(record.id) === job) {
            inFlight.delete(record.id);
          }
          if (job.isUnconfirmed) {
            unconfirmed--;
          }
          leaveSlot(job);
        });
      };

      const waiter = yield* makeResilientWaiter(backend, queue.name);

      /**
       * Claims a job for every free slot, so that one round trip to the store can fill them all. Uninterruptible, so
       * shutdown can never land between claiming a job and tracking it. Returns undefined if the claim failed.
       */
      const claim = Effect.uninterruptible(
        Effect.gen(function* () {
          const count = freeSlots;
          freeSlots = 0;
          const token = `${workerId}:${++claims}`;
          const sentAt = monotonicMillis();
          const answer = yield* callStore(
            token,
            backend.claim(queue.name, { token, lockMs: config.lockMs, limiter: config.limiter, count }),
          ).pipe(
            Effect.catchTag('QueueBackendError', (error) =>
              Effect.as(Effect.logError('Failed to claim a job', error), Option.some(undefined)),
            ),
          );
          if (Option.isNone(answer)) {
            yield* Effect.logWarning(
              'Shutting down without an answer from the store on a claim; the stalled sweep will recover what it claimed',
            );
          }
          const result: ClaimResult | undefined = Option.getOrUndefined(answer);
          let jobs: ReadonlyArray<JobRecord> = result?._tag === 'Claimed' ? result.jobs : [];
          let lapsesAt = sentAt + config.lockMs;
          const answeredAt = monotonicMillis();
          if (jobs.length > 0 && answeredAt - sentAt >= config.lockMs / 3) {
            const renewed = yield* renewLate(jobs, token);
            if (renewed !== undefined) {
              jobs = renewed;
              lapsesAt = answeredAt + config.lockMs;
            }
          }
          for (const record of jobs) {
            const earlier = inFlight.get(record.id);
            // One that is being settled ends by itself: the store may have settled it, and been given its id again since.
            if (earlier !== undefined && !earlier.isSettling) {
              // The store gave this worker a job it still runs: the earlier claim's lock lapsed, and the renewal that
              // would have said so has not run or could not reach the store. That handler no longer owns the job.
              yield* loseLock(earlier, 'Claimed a job this worker was still running; interrupting the earlier run');
            }
            startJob(record, token, lapsesAt);
          }
          if (jobs.length < count) {
            releaseSlots(count - jobs.length);
          }
          return result;
        }),
      );

      /**
       * After a slow claim the locks may lapse very soon, or seem past when the claim only reached the store late. So
       * they are renewed before the jobs start. Returns the jobs that are still held, or undefined if it failed.
       */
      const renewLate = (records: ReadonlyArray<JobRecord>, token: string) =>
        backend
          .extendLocks(
            queue.name,
            records.map(({ id }) => ({ id, token })),
            config.lockMs,
          )
          .pipe(
            (call) => callStore(token, call),
            Effect.map((answer) =>
              Option.match(answer, {
                onNone: () => undefined,
                onSome: (lostIds) => records.filter(({ id }) => !lostIds.includes(id)),
              }),
            ),
            Effect.catchTag('QueueBackendError', (error) =>
              Effect.as(Effect.logError('Failed to renew locks', error), undefined),
            ),
          );

      const claimNext = Effect.gen(function* () {
        yield* awaitFreeSlot;
        const result = yield* claim;
        switch (result?._tag) {
          case undefined:
            return yield* Effect.sleep(BACKEND_RETRY_DELAY);
          case 'Claimed':
            return;
          case 'RateLimited':
            return yield* Effect.sleep(Duration.millis(result.retryInMs));
          case 'Paused':
            return yield* waiter.await(config.blockTimeoutMs);
          case 'Empty':
            return yield* waiter.await(Math.min(config.blockTimeoutMs, result.nextDelayedInMs ?? Infinity));
        }
      });

      yield* Effect.logDebug('Worker started');
      // Uninterruptible until the claiming fiber is sure to be stopped: over a store that answers at once it runs jobs
      // before `forkJob` returns, and one of those may be what stops this worker.
      return yield* Effect.uninterruptibleMask((restore) =>
        Effect.suspend(() => {
          // In the set, so that shutdown waits for the claim under way as for a job, but not for ever.
          const claimer = forkJob(Effect.forever(claimNext));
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
export function layer<P extends Schema.Constraint, Res extends Schema.Constraint, E, R>(
  queue: JobQueue<P, Res>,
  handler: JobHandler<P['Type'], Res['Type'], E, R>,
  options: JobWorkerOptions<P['Type']> = {},
): Layer.Layer<never, never, QueueBackend | R | P['DecodingServices'] | Res['EncodingServices']> {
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
  QueueBackend | HandlerServices<Handlers> | T['payload']['DecodingServices'] | T['result']['EncodingServices']
> {
  return Layer.effectDiscard(Effect.forkScoped(runGroup(group, handlers, options)));
}

/** Validates worker options. Throws a RangeError for a misconfigured worker, before it starts. */
function resolveOptions<Payload>(options: JobWorkerOptions<Payload>): ResolvedOptions {
  const millis = (name: string, input: Duration.Input | undefined, fallback: number, minimum = 1): number => {
    if (input === undefined) {
      return fallback;
    }
    const value = toMillis(input);
    if (value === undefined || value < minimum) {
      throw new RangeError(
        `JobWorker: ${name} must be a finite duration of at least ${minimum}ms, got ${Formatter.format(input)}`,
      );
    }
    return value;
  };
  const integer = (name: string, value: number, minimum: number): number => {
    if (!Number.isSafeInteger(value) || value < minimum) {
      throw new RangeError(`JobWorker: ${name} must be an integer of at least ${minimum}, got ${value}`);
    }
    return value;
  };
  const lockMs = millis('lockDuration', options.lockDuration, 30_000);
  const timeoutMs = options.timeout === undefined ? undefined : millis('timeout', options.timeout, 0);
  return {
    concurrency: integer('concurrency', options.concurrency ?? 1, 1),
    lockMs,
    renewInterval: Duration.millis(millis('lockRenewInterval', options.lockRenewInterval, Math.ceil(lockMs / 3))),
    stalledInterval: Duration.millis(millis('stalledInterval', options.stalledInterval, 30_000)),
    maxStalledCount: integer('maxStalledCount', options.maxStalledCount ?? 1, 0),
    limiter:
      options.limiter === undefined
        ? undefined
        : {
            max: integer('limiter.max', options.limiter.max, 1),
            durationMs: millis('limiter.duration', options.limiter.duration, 1_000),
          },
    blockTimeoutMs: millis('blockTimeout', options.blockTimeout, 5_000, 10),
    shutdownTimeout: Duration.millis(millis('shutdownTimeout', options.shutdownTimeout, 30_000, 0)),
    timeout: timeoutMs === undefined ? undefined : Duration.millis(timeoutMs),
    trace: options.trace ?? 'link',
  };
}

function withTimeout<A, E, R>(
  effect: Effect.Effect<A, E, R>,
  timeout: Duration.Duration | undefined,
): Effect.Effect<A, E | JobTimeoutError, R> {
  if (timeout === undefined) {
    return effect;
  }
  return Effect.timeoutOrElse(effect, {
    duration: timeout,
    orElse: () => Effect.fail(new JobTimeoutError({ message: `attempt timed out after ${Duration.format(timeout)}` })),
  });
}

/** A waiter that reconnects: a dropped blocking connection is replaced instead of stopping the worker. */
function makeResilientWaiter(
  backend: QueueBackend['Service'],
  queue: string,
): Effect.Effect<{ readonly await: (timeoutMs: number) => Effect.Effect<void> }, never, Scope.Scope> {
  return Effect.gen(function* () {
    const parent = yield* Effect.scope;
    let current: { readonly waiter: Waiter; readonly scope: Scope.Closeable } | undefined;

    const acquire = Effect.gen(function* () {
      if (current !== undefined) {
        return current.waiter;
      }
      const scope = yield* Scope.fork(parent);
      const waiter = yield* backend.waiter(queue).pipe(
        Scope.provide(scope),
        Effect.onError(() => Scope.close(scope, Exit.void)),
      );
      current = { waiter, scope };
      return waiter;
    });

    const discard = Effect.suspend(() => {
      const stale = current;
      current = undefined;
      return stale === undefined ? Effect.void : Scope.close(stale.scope, Exit.void);
    });

    return {
      await: (timeoutMs: number) =>
        acquire.pipe(
          Effect.flatMap((waiter) =>
            Effect.timeoutOrElse(waiter.await(timeoutMs), {
              duration: timeoutMs + STORE_GRACE_MS,
              orElse: () => Effect.fail(new QueueBackendError({ message: 'The store did not end a wait in time' })),
            }),
          ),
          Effect.catchTag('QueueBackendError', (error) =>
            Effect.logError('Waiting for work failed; reconnecting', error).pipe(
              Effect.andThen(discard),
              Effect.andThen(Effect.sleep(BACKEND_RETRY_DELAY)),
            ),
          ),
        ),
    };
  });
}

function logBackendError<A, R>(action: string) {
  return (effect: Effect.Effect<A, QueueBackendError, R>): Effect.Effect<void, never, R> =>
    effect.pipe(
      Effect.asVoid,
      Effect.catchTag('QueueBackendError', (error) => Effect.logError(`Failed to ${action}`, error)),
    );
}

function memoize<Key, Value>(make: (key: Key) => Value): (key: Key) => Value {
  const values = new Map<Key, Value>();
  return (key) => {
    const known = values.get(key);
    if (known !== undefined) {
      return known;
    }
    const value = make(key);
    values.set(key, value);
    return value;
  };
}

/**
 * Runs a call to the store in a fiber of its own, so that whoever waits for it can be interrupted at once. Interrupting the call itself can take seconds, because a client
 * may wait for the store there too. That goes on in the background.
 */
function abandonable<A, E, R>(call: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> {
  return Effect.uninterruptibleMask((restore) =>
    Effect.flatMap(Effect.forkDetach(call, { startImmediately: true }), (fiber) =>
      restore(
        Effect.callback<A, E>((resume) => {
          fiber.addObserver(resume);
          return Effect.sync(() => fiber.interruptUnsafe());
        }),
      ),
    ),
  );
}
