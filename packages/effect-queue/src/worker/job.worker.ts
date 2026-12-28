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
  Semaphore,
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

const BACKEND_RETRY_DELAY = Duration.seconds(1);
/**
 * How much longer than it should take the worker waits for a store that may have gone silent: a connection can stay
 * open and never answer again. Only where waiting on would hold something up: a shutdown, or an idle worker's wait.
 */
const STORE_GRACE_MS = 5_000;
/** How long a job of a type this worker does not know is put back for, so that a worker that knows it can take it. */
const UNKNOWN_JOB_DELAY_MS = 5_000;

/** The states each outcome leaves a job in. */
const SETTLED_STATES: Readonly<Record<JobOutcome, ReadonlyArray<JobState>>> = {
  [JobOutcome.COMPLETED]: [JobState.COMPLETED],
  [JobOutcome.FAILED]: [JobState.FAILED],
  [JobOutcome.RETRIED]: [JobState.WAITING, JobState.DELAYED],
  [JobOutcome.RELEASED]: [JobState.WAITING, JobState.DELAYED],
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
      const slots = yield* Semaphore.make(config.concurrency);
      /** The jobs, and the claim under way. */
      const jobFibers = yield* FiberSet.make<unknown>();
      const annotations = { queue: queue.name, workerId };
      // For every log line and error report of this fiber and the ones it forks, but not of the scope's finalizers.
      yield* Effect.annotateLogsScoped(annotations);

      /** The claim under way, by its token, and the settlements under way, by their job. */
      const storeCalls = new Map<string | InFlight, StoreCall>();

      /** Runs a call that must not be interrupted. Returns None if it is given up. */
      const callStore = <A, E2, R2>(key: string | InFlight, call: Effect.Effect<A, E2, R2>) =>
        Effect.flatMap(monotonicMillis, (startedAt) =>
          abandonable(call, (giveUp) => storeCalls.set(key, { startedAt, giveUp })).pipe(
            Effect.ensuring(Effect.sync(() => storeCalls.delete(key))),
          ),
        );

      /** Another worker may own the job by now: interrupts its handler, or stops waiting for its settlement. */
      const loseLock = (job: InFlight, message: string) =>
        Effect.gen(function* () {
          job.isLockLost = true;
          storeCalls.get(job)?.giveUp();
          if (job.isSettling) {
            return;
          }
          yield* Effect.logWarning(message).pipe(Effect.annotateLogs({ ...annotations, jobId: job.id }));
          if (job.fiber !== undefined) {
            yield* Fiber.interrupt(job.fiber).pipe(Effect.forkDetach);
          }
        });

      const renewLocks = Effect.gen(function* () {
        const held = [...inFlight.values()].filter((job) => !job.isLockLost);
        const sentAt = yield* monotonicMillis;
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
          const now = yield* monotonicMillis;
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
          const wokeAt = yield* monotonicMillis;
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
          Effect.tap(({ failed, requeued }) =>
            requeued.length + failed.length === 0
              ? Effect.void
              : Effect.gen(function* () {
                  yield* Effect.logWarning('Recovered stalled jobs').pipe(Effect.annotateLogs({ requeued, failed }));
                  yield* count(jobsStalled, { queue: queue.name, outcome: StalledOutcome.REQUEUED }, requeued.length);
                  yield* count(jobsStalled, { queue: queue.name, outcome: StalledOutcome.FAILED }, failed.length);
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

      // Finalizers run in reverse order, so this runs before the lock renewal and stalled sweep stop: in-flight jobs get
      // `shutdownTimeout` to finish, and to end once they are interrupted, with their locks still renewed.
      yield* Effect.addFinalizer(() =>
        Effect.gen(function* () {
          const startedAt = yield* monotonicMillis;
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
          const giveUpOverdue = Effect.map(monotonicMillis, (now) => {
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

      const metricAttributes = (job: InFlight): Record<string, string> =>
        job.name === undefined ? { queue: queue.name } : { queue: queue.name, job: job.name };

      const processJob = (record: JobRecord, token: string, job: InFlight) =>
        Effect.uninterruptibleMask((restore) =>
          Effect.gen(function* () {
            const decoded = yield* Effect.exit(restore(queue.decodePayload(record.data)));
            job.name = Exit.isSuccess(decoded) ? naming?.nameOf(decoded.value) : naming?.storedNameOf(record.data);
            if (record.attemptsStarted === 1 && record.processedAt !== undefined) {
              const dueAt = record.processAt ?? record.createdAt;
              yield* Metric.update(
                Metric.withAttributes(jobWait, metricAttributes(job)),
                Math.max(0, record.processedAt - dueAt),
              );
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
            const context: JobContext<P['Type']> = {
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
            const startedAt = yield* Clock.currentTimeMillis;
            const exit = yield* Effect.exit(
              restore(
                // Suspended, so a handler that throws before returning its Effect fails the attempt like any defect.
                withTimeout(
                  Effect.suspend(() => handler(context)),
                  config.timeout,
                ).pipe(
                  Effect.withSpan('effect-queue.process', processSpanOptions(record, context.attempt, job.name)),
                  annotateJobName(job),
                ),
              ),
            );
            const finishedAt = yield* Clock.currentTimeMillis;
            yield* Metric.update(Metric.withAttributes(jobDuration, metricAttributes(job)), finishedAt - startedAt);
            yield* settle(record, token, job, exit, context).pipe(annotateJobName(job));
          }),
        ).pipe(
          Effect.annotateLogs({ jobId: record.id }),
          Effect.ensuring(
            Effect.suspend(() => {
              // Only its own entry: this worker may have claimed the job again since, after this claim's lock lapsed.
              if (inFlight.get(record.id) === job) {
                inFlight.delete(record.id);
              }
              return slots.release(1);
            }),
          ),
        );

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
            return yield* settleAs(JobOutcome.COMPLETED, record, job, () =>
              backend.complete(queue.name, {
                ...lock,
                result: encoded.value,
                retention: record.options.removeOnComplete,
              }),
            );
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
       * renewed. Giving up leaves it to the stalled sweep, which runs the handler again. Returns whether it is settled.
       */
      const settleAs = (
        outcome: JobOutcome,
        record: JobRecord,
        job: InFlight,
        settlement: () => Effect.Effect<void, QueueBackendError | LockLostError>,
      ): Effect.Effect<boolean> =>
        Effect.gen(function* () {
          if (job.isLockLost) {
            return false;
          }
          job.isSettling = true;
          let isAnswerMissing = false;
          const exit = yield* Effect.suspend(settlement).pipe(
            Effect.tapErrorTag('QueueBackendError', () =>
              Effect.sync(() => {
                isAnswerMissing = true;
              }),
            ),
            // An earlier try may have settled the job, which ended the lock, with only its answer lost.
            Effect.catchTag('LockLostError', (error) =>
              Effect.flatMap(isAnswerMissing ? wasSettledAs(outcome, record) : Effect.succeed(false), (wasSettled) =>
                wasSettled ? Effect.void : Effect.fail(error),
              ),
            ),
            Effect.retry({
              schedule: Schedule.exponential('100 millis'),
              times: 5,
              while: (error) => error._tag === 'QueueBackendError',
            }),
            (call) => callStore(job, call),
            Effect.result,
          );
          if (Result.isSuccess(exit) && Option.isSome(exit.success)) {
            yield* count(jobsSettled, { ...metricAttributes(job), outcome });
            return true;
          }
          if (job.isLockLost || (Result.isFailure(exit) && exit.failure._tag === 'LockLostError')) {
            yield* Effect.logWarning(
              isAnswerMissing && !job.isLockLost
                ? 'Could not settle the job: its lock was lost, or an earlier try that got no answer settled it'
                : 'Could not settle the job: its lock was lost',
            );
          } else if (Result.isFailure(exit)) {
            yield* Effect.logError('Could not settle the job; the stalled sweep will recover it', exit.failure);
          } else {
            yield* Effect.logWarning(
              'Shutting down without an answer from the store on settling the job; the stalled sweep will recover it',
            );
          }
          return false;
        });

      /**
       * Whether the store has the job as this claim of it would have left it. Any other end of the claim shows: the
       * stalled sweep and the next claim are counted on the job. False if it cannot be known, as for a deleted job.
       */
      const wasSettledAs = (outcome: JobOutcome, claimed: JobRecord) =>
        Effect.map(
          backend.getJob(queue.name, claimed.id),
          Option.exists(
            (job) =>
              SETTLED_STATES[outcome].includes(job.state) &&
              job.createdAt === claimed.createdAt &&
              job.attemptsStarted === claimed.attemptsStarted &&
              job.stalledCount === claimed.stalledCount,
          ),
        );

      /** Fails the job for good. Only once the store accepts it is the cause reported: a lost lock means it is not ours. */
      const settleFailure = (
        record: JobRecord,
        token: string,
        job: InFlight,
        reason: string,
        cause: Cause.Cause<unknown>,
      ) =>
        settleAs(JobOutcome.FAILED, record, job, () =>
          backend.fail(queue.name, { id: record.id, token, reason, retention: record.options.removeOnFail }),
        ).pipe(Effect.flatMap((isSettled) => (isSettled ? ErrorReporter.report(cause) : Effect.void)));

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
          attributes: { queue: queue.name, jobId: record.id, attempt, ...(jobName === undefined ? {} : { jobName }) },
          // A root, or it would join the trace of whatever span the worker was started in.
          ...(dispatcher === undefined
            ? { root: true }
            : config.trace === 'parent'
              ? { parent: dispatcher }
              : { root: true, links: [{ span: dispatcher, attributes: {} }] }),
        };
      };

      const startJob = (record: JobRecord, token: string, lapsesAt: number) =>
        Effect.gen(function* () {
          const earlier = inFlight.get(record.id);
          if (earlier !== undefined) {
            // The store gave this worker a job it still runs: the earlier claim's lock lapsed, and the renewal that
            // would have said so has not run or could not reach the store. That handler no longer owns the job.
            yield* loseLock(earlier, 'Claimed a job this worker was still running; interrupting the earlier run');
          }
          const job: InFlight = {
            id: record.id,
            token,
            lapsesAt,
            isLockLost: false,
            isSettling: false,
            name: undefined,
            fiber: undefined,
          };
          inFlight.set(record.id, job);
          job.fiber = yield* FiberSet.run(jobFibers, processJob(record, token, job));
        });

      const waiter = yield* makeResilientWaiter(backend, queue.name);

      /**
       * Claims up to `count` jobs, one slot each, and gives back the slots it could not fill. Uninterruptible, so
       * shutdown can never land between claiming a job and tracking it. Returns undefined if the claim failed.
       */
      const claim = (count: number) =>
        Effect.uninterruptible(
          Effect.gen(function* () {
            const token = `${workerId}:${++claims}`;
            const sentAt = yield* monotonicMillis;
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
            const jobs = result?._tag === 'Claimed' ? yield* confirmLate(result.jobs, token, sentAt) : [];
            for (const { lapsesAt, record } of jobs) {
              yield* startJob(record, token, lapsesAt);
            }
            if (jobs.length < count) {
              yield* slots.release(count - jobs.length);
            }
            return result;
          }).pipe(Effect.annotateLogs(annotations)),
        );

      /**
       * The claimed jobs, with when their locks lapse. After a slow claim that may be very soon, or seem past when the
       * claim only reached the store late, so the locks are renewed before the jobs start.
       */
      const confirmLate = (records: ReadonlyArray<JobRecord>, token: string, sentAt: number) =>
        Effect.gen(function* () {
          const claimed = records.map((record) => ({ record, lapsesAt: sentAt + config.lockMs }));
          const now = yield* monotonicMillis;
          if (now - sentAt < config.lockMs / 3) {
            return claimed;
          }
          const lostIds = yield* backend
            .extendLocks(
              queue.name,
              records.map(({ id }) => ({ id, token })),
              config.lockMs,
            )
            .pipe(
              (call) => callStore(token, call),
              Effect.map(Option.getOrUndefined),
              Effect.catchTag('QueueBackendError', (error) =>
                Effect.as(Effect.logError('Failed to renew locks', error), undefined),
              ),
            );
          return lostIds === undefined
            ? claimed
            : claimed
                .filter(({ record }) => !lostIds.includes(record.id))
                .map(({ record }) => ({ record, lapsesAt: now + config.lockMs }));
        });

      const claimNext: Effect.Effect<void, never, R | P['DecodingServices'] | Res['EncodingServices']> = Effect.gen(
        function* () {
          yield* slots.take(1);
          // Every other free slot joins this claim, so one round trip to the store can fill them all.
          let count = 1;
          while (count < config.concurrency && (yield* slots.takeIfAvailable(1))) {
            count++;
          }
          // In the set, so that shutdown waits for it as for a job, but not for ever.
          const result = yield* Effect.flatMap(FiberSet.run(jobFibers, claim(count)), Fiber.join);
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
        },
      );

      yield* Effect.logDebug('Worker started');
      return yield* Effect.forever(claimNext);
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

/** Monotonic, so that a corrected system clock neither ends locks early nor keeps them. */
const monotonicMillis = Effect.map(Clock.monotonicTimeNanos, (nanos) => Number(nanos) / 1e6);

/**
 * Runs a call to the store in a fiber of its own, so that whoever waits for it can stop at once: by interruption, or
 * with None through the function given to `onStart`. Interrupting the call itself can take seconds, because a client
 * may wait for the store there too. That goes on in the background.
 */
function abandonable<A, E, R>(
  call: Effect.Effect<A, E, R>,
  onStart?: (giveUp: () => void) => void,
): Effect.Effect<Option.Option<A>, E, R> {
  return Effect.uninterruptibleMask((restore) =>
    Effect.flatMap(Effect.forkDetach(call, { startImmediately: true }), (fiber) =>
      restore(
        Effect.callback<Option.Option<A>, E>((resume) => {
          fiber.addObserver((exit) => resume(Exit.map(exit, Option.some)));
          onStart?.(() => {
            resume(Effect.succeedNone);
            fiber.interruptUnsafe();
          });
          return Effect.sync(() => fiber.interruptUnsafe());
        }),
      ),
    ),
  );
}
