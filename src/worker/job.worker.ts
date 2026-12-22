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
  Layer,
  Metric,
  Option,
  Random,
  Schedule,
  Scope,
  Semaphore,
} from 'effect';
import type { Schema } from 'effect';
import { QueueBackend } from '../backend/queue-backend.service.ts';
import type {
  ClaimResult,
  Limiter,
  LockLostError,
  Waiter,
  QueueBackendError,
} from '../backend/queue-backend.service.ts';
import { backoffDelay } from '../job/backoff.util.ts';
import { describeCause } from '../job/job-failure.util.ts';
import { generateJobId } from '../job/job-id.util.ts';
import { count } from '../job/job-metric.util.ts';
import { toMillis } from '../job/job-options.util.ts';
import { RetryLaterError, UnrecoverableError } from '../job/job.error.ts';
import { jobDuration, JobOutcome, jobsSettled, jobsStalled, jobWait, StalledOutcome } from '../job/job.metric.ts';
import type { JobRecord } from '../job/job.type.ts';
import { fromTraceContext } from '../job/trace-context.util.ts';
import type { JobQueue } from '../queue/job-queue.definition.ts';

const BACKEND_RETRY_DELAY = Duration.seconds(1);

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

export type JobWorkerOptions = {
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
   * How each attempt's `effect-queue.process` span relates to the span that dispatched the job. `'link'` (the
   * default) starts a new trace with a link back to the dispatcher, as OpenTelemetry recommends for messaging: a
   * delayed or retried job may run long after the request that dispatched it. `'parent'` continues the
   * dispatcher's trace instead.
   */
  readonly trace?: 'link' | 'parent' | undefined;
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
  /** Set when the lock was lost, so the job is abandoned rather than settled. */
  isLockLost: boolean;
  fiber: Fiber.Fiber<void> | undefined;
};

/**
 * Processes jobs from `queue` until interrupted. On interruption it stops claiming, waits up to `shutdownTimeout`
 * for in-flight jobs, then interrupts the rest, which puts them back without counting an attempt.
 *
 * The handler's outcome decides what happens to the job:
 * - success: completed, with the result encoded by the queue's result schema;
 * - `UnrecoverableError`, or a payload that fails to decode: failed at once;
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
  options: JobWorkerOptions = {},
): Effect.Effect<never, never, QueueBackend | R | P['DecodingServices'] | Res['EncodingServices']> {
  const config = resolveOptions(options);
  return Effect.scoped(
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const workerId = generateJobId();
      let claims = 0;
      const inFlight = new Map<string, InFlight>();
      const slots = yield* Semaphore.make(config.concurrency);
      const jobFibers = yield* FiberSet.make<void>();
      const annotations = { queue: queue.name, workerId };

      const renewLocks = Effect.gen(function* () {
        const held = [...inFlight.values()].filter((job) => !job.isLockLost);
        const lostIds = yield* backend.extendLocks(queue.name, held, config.lockMs);
        for (const id of lostIds) {
          const job = inFlight.get(id);
          if (job !== undefined) {
            job.isLockLost = true;
            yield* Effect.logWarning('Lost the lock on a running job; interrupting it').pipe(
              Effect.annotateLogs({ jobId: id }),
            );
            if (job.fiber !== undefined) {
              yield* Fiber.interrupt(job.fiber).pipe(Effect.forkDetach);
            }
          }
        }
      }).pipe(logBackendError('renew locks'));
      yield* renewLocks.pipe(Effect.repeat(Schedule.spaced(config.renewInterval)), Effect.forkScoped);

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
          Effect.annotateLogs(annotations),
        );
      yield* sweepStalled.pipe(Effect.repeat(Schedule.spaced(config.stalledInterval)), Effect.forkScoped);

      // Finalizers run in reverse order, so this runs before the lock renewal and stalled sweep stop and before the
      // FiberSet interrupts whatever is left: in-flight jobs get `shutdownTimeout` to finish, with locks still renewed.
      yield* Effect.addFinalizer(() =>
        Effect.gen(function* () {
          const isDrained = yield* FiberSet.awaitEmpty(jobFibers).pipe(
            Effect.timeoutOption(config.shutdownTimeout),
            Effect.map(Option.isSome),
          );
          if (!isDrained) {
            yield* Effect.logWarning(`Interrupting ${inFlight.size} job(s) still running after the shutdown timeout`);
          }
        }).pipe(Effect.annotateLogs(annotations)),
      );

      const metricAttributes = { queue: queue.name };

      const processJob = (record: JobRecord, token: string, job: InFlight) =>
        Effect.uninterruptibleMask((restore) =>
          Effect.gen(function* () {
            if (record.attemptsStarted === 1 && record.processedAt !== undefined) {
              const dueAt = record.processAt ?? record.createdAt;
              yield* Metric.update(
                Metric.withAttributes(jobWait, metricAttributes),
                Math.max(0, record.processedAt - dueAt),
              );
            }
            const decoded = yield* Effect.exit(restore(queue.decodePayload(record.data)));
            if (Exit.isFailure(decoded)) {
              if (Cause.hasInterruptsOnly(decoded.cause)) {
                return yield* settle(record, token, job, decoded);
              }
              return yield* settleFailure(
                record,
                token,
                `invalid payload: ${describeCause(decoded.cause)}`,
                decoded.cause,
              );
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
                ).pipe(Effect.withSpan('effect-queue.process', processSpanOptions(record, context.attempt))),
              ),
            );
            const finishedAt = yield* Clock.currentTimeMillis;
            yield* Metric.update(Metric.withAttributes(jobDuration, metricAttributes), finishedAt - startedAt);
            yield* settle(record, token, job, exit);
          }),
        ).pipe(
          Effect.annotateLogs({ ...annotations, jobId: record.id }),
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
                `invalid result: ${describeCause(encoded.cause)}`,
                encoded.cause,
              );
            }
            return yield* backend
              .complete(queue.name, { ...lock, result: encoded.value, retention: record.options.removeOnComplete })
              .pipe(countSettled(JobOutcome.COMPLETED));
          }
          if (Cause.hasInterruptsOnly(exit.cause)) {
            return yield* backend
              .retry(queue.name, { ...lock, delayMs: 0, reason: undefined, isAttempt: false })
              .pipe(countSettled(JobOutcome.RELEASED));
          }
          const error = Option.getOrUndefined(Cause.findErrorOption(exit.cause));
          if (error instanceof RetryLaterError) {
            return yield* backend
              .retry(queue.name, {
                ...lock,
                // An invalid delay must not leave the job unsettled; release it at once instead.
                delayMs: toMillis(error.delay) ?? 0,
                reason: error.reason,
                isAttempt: false,
              })
              .pipe(countSettled(JobOutcome.RELEASED));
          }
          const reason = describeCause(exit.cause);
          const attempt = record.attemptsMade + 1;
          if (error instanceof UnrecoverableError || attempt >= record.options.attempts) {
            return yield* settleFailure(record, token, reason, exit.cause);
          }
          const delayMs = backoffDelay(record.options.backoff, attempt, yield* Random.next);
          return yield* backend
            .retry(queue.name, { ...lock, delayMs, reason, isAttempt: true })
            .pipe(countSettled(JobOutcome.RETRIED));
        }).pipe(logSettlementError);

      const countSettled =
        (outcome: JobOutcome) =>
        <E>(effect: Effect.Effect<void, E>): Effect.Effect<void, E> =>
          Effect.tap(effect, () => count(jobsSettled, { ...metricAttributes, outcome }));

      /** Fails the job for good. Only once the store accepts it is the cause reported: a lost lock means it is not ours. */
      const settleFailure = (record: JobRecord, token: string, reason: string, cause: Cause.Cause<unknown>) =>
        backend.fail(queue.name, { id: record.id, token, reason, retention: record.options.removeOnFail }).pipe(
          countSettled(JobOutcome.FAILED),
          Effect.tap(() => ErrorReporter.report(cause)),
          logSettlementError,
        );

      const processSpanOptions = (record: JobRecord, attempt: number) => {
        const dispatcher = Option.getOrUndefined(fromTraceContext(record.traceContext));
        return {
          kind: 'consumer' as const,
          attributes: { queue: queue.name, jobId: record.id, attempt },
          ...(dispatcher === undefined
            ? {}
            : config.trace === 'parent'
              ? { parent: dispatcher }
              : { links: [{ span: dispatcher, attributes: {} }] }),
        };
      };

      const startJob = (record: JobRecord, token: string) =>
        Effect.gen(function* () {
          const earlier = inFlight.get(record.id);
          if (earlier !== undefined) {
            // The store gave this worker a job it still runs: the earlier claim's lock lapsed, and the renewal that
            // would have said so has not run or could not reach the store. That handler no longer owns the job.
            earlier.isLockLost = true;
            yield* Effect.logWarning('Claimed a job this worker was still running; interrupting the earlier run').pipe(
              Effect.annotateLogs({ ...annotations, jobId: record.id }),
            );
            if (earlier.fiber !== undefined) {
              yield* Fiber.interrupt(earlier.fiber).pipe(Effect.forkDetach);
            }
          }
          const job: InFlight = { id: record.id, token, isLockLost: false, fiber: undefined };
          inFlight.set(record.id, job);
          job.fiber = yield* FiberSet.run(jobFibers, processJob(record, token, job));
        });

      const waiter = yield* makeResilientWaiter(backend, queue.name);

      /**
       * Claims up to `count` jobs, one slot each, and gives back the slots it could not fill. Uninterruptible, so
       * shutdown can never land between claiming a job and tracking it.
       */
      const claim = (count: number) =>
        Effect.uninterruptible(
          Effect.gen(function* () {
            const token = `${workerId}:${++claims}`;
            const result: ClaimResult = yield* backend
              .claim(queue.name, { token, lockMs: config.lockMs, limiter: config.limiter, count })
              .pipe(
                Effect.catchTag('QueueBackendError', (error) =>
                  Effect.logError('Failed to claim a job', error).pipe(
                    Effect.andThen(Effect.sleep(BACKEND_RETRY_DELAY)),
                    Effect.as<ClaimResult>({ _tag: 'Empty', nextDelayedInMs: 0 }),
                  ),
                ),
              );
            const jobs = result._tag === 'Claimed' ? result.jobs : [];
            for (const job of jobs) {
              yield* startJob(job, token);
            }
            if (jobs.length < count) {
              yield* slots.release(count - jobs.length);
            }
            return result;
          }),
        );

      const claimNext: Effect.Effect<void, never, R | P['DecodingServices'] | Res['EncodingServices']> = Effect.gen(
        function* () {
          yield* slots.take(1);
          // Every other free slot joins this claim, so one round trip to the store can fill them all.
          let count = 1;
          while (count < config.concurrency && (yield* slots.takeIfAvailable(1))) {
            count++;
          }
          const result = yield* claim(count);
          switch (result._tag) {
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

      yield* Effect.logDebug('Worker started').pipe(Effect.annotateLogs(annotations));
      return yield* Effect.forever(claimNext);
    }),
  );
}

/** `run` as a layer: the worker starts when the layer is built and shuts down gracefully when it is released. */
export function layer<P extends Schema.Constraint, Res extends Schema.Constraint, E, R>(
  queue: JobQueue<P, Res>,
  handler: JobHandler<P['Type'], Res['Type'], E, R>,
  options: JobWorkerOptions = {},
): Layer.Layer<never, never, QueueBackend | R | P['DecodingServices'] | Res['EncodingServices']> {
  return Layer.effectDiscard(Effect.forkScoped(run(queue, handler, options)));
}

/** Validates worker options. Throws a RangeError for a misconfigured worker, before it starts. */
function resolveOptions(options: JobWorkerOptions): ResolvedOptions {
  const millis = (name: string, input: Duration.Input | undefined, fallback: number, minimum = 1): number => {
    if (input === undefined) {
      return fallback;
    }
    const value = toMillis(input);
    if (value === undefined || value < minimum) {
      throw new RangeError(
        `JobWorker: ${name} must be a finite duration of at least ${minimum}ms, got ${String(input)}`,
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
          Effect.flatMap((waiter) => waiter.await(timeoutMs)),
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

function logSettlementError<R>(
  effect: Effect.Effect<void, QueueBackendError | LockLostError, R>,
): Effect.Effect<void, never, R> {
  return effect.pipe(
    // The job is still tracked while this retries, so its lock keeps being renewed. Giving up leaves it to the
    // stalled sweep, which runs the handler again.
    Effect.retry({
      schedule: Schedule.exponential('100 millis'),
      times: 5,
      while: (error) => error._tag === 'QueueBackendError',
    }),
    Effect.catchTags({
      LockLostError: () => Effect.logWarning('Could not settle the job: its lock was lost'),
      QueueBackendError: (error) =>
        Effect.logError('Could not settle the job; the stalled sweep will recover it', error),
    }),
  );
}
