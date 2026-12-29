import { Cause, Effect, ErrorReporter, Exit, Formatter, Option, Random, Result, Schedule } from 'effect';
import type { Schema } from 'effect';
import type { LockLostError, QueueBackendError } from '../backend/queue-backend.service.ts';
import { backoffDelay } from '../job/backoff.util.ts';
import { describeCause } from '../job/job-failure.util.ts';
import { toMillis } from '../job/job-options.util.ts';
import { RetryLaterError, UnrecoverableError } from '../job/job.error.ts';
import { JobOutcome } from '../job/job.metric.ts';
import { JobState } from '../job/job.type.ts';
import type { JobRecord } from '../job/job.type.ts';
import type { JobQueue } from '../queue/job-queue.definition.ts';
import type { InFlight, WorkerInternals } from './internal.worker.ts';
import type { JobContext, JobNaming, JobWorkerOptions } from './job-worker.type.ts';
import type { Slots } from './slot.worker.ts';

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

/** How a worker tells the store what became of a job. All of it is for uninterruptible regions. */
export function makeSettlement<
  P extends Schema.Constraint,
  Res extends Schema.Constraint,
  Err extends Schema.Constraint,
>(
  internals: WorkerInternals,
  slots: Slots,
  queue: JobQueue<P, Res, Err>,
  backoff: JobWorkerOptions<P['Type']>['backoff'],
  naming: JobNaming<P['Type']> | undefined,
) {
  const { backend, callStore, metricsOf } = internals;

  /** Settles a job by its handler's exit. `context` is undefined if the handler never ran. */
  const settle = (
    record: JobRecord,
    job: InFlight,
    exit: Exit.Exit<unknown, unknown>,
    context: JobContext<P['Type']> | undefined,
  ): Effect.Effect<void, never, Res['EncodingServices'] | Err['EncodingServices']> =>
    Effect.gen(function* () {
      if (job.isLockLost) {
        return;
      }
      const lock = { id: record.id, token: job.token };
      if (Exit.isSuccess(exit)) {
        const encoded = yield* Effect.exit(queue.encodeResult(exit.value));
        if (Exit.isFailure(encoded)) {
          return yield* settleFailure(record, job, `invalid result: ${describeCause(encoded.cause)}`, encoded.cause);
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
          () => slots.leaveUnconfirmed(job),
        );
        return;
      }
      if (Cause.hasInterruptsOnly(exit.cause)) {
        return yield* release(record, job, 0, undefined);
      }
      const error = Option.getOrUndefined(Cause.findErrorOption(exit.cause));
      if (error instanceof RetryLaterError) {
        // An invalid delay must not leave the job unsettled; release it at once instead.
        return yield* release(record, job, toMillis(error.delay) ?? 0, error.reason);
      }
      const reason = describeCause(exit.cause);
      const attempt = record.attemptsMade + 1;
      const isLast = error instanceof UnrecoverableError || attempt >= record.options.attempts;
      const cause = error instanceof UnrecoverableError ? error.cause : error;
      const failure = job.name === undefined || cause === undefined ? cause : naming?.toError(job.name, cause);
      // Only looked at where it matters: on the last attempt it is stored, and before that it may end the job.
      const typed =
        failure !== undefined && (isLast || queue.retryable !== undefined)
          ? yield* queue.encodeError(failure)
          : Option.none();
      if (isLast || (Option.isSome(typed) && !(yield* isRetryable(failure)))) {
        return yield* settleFailure(record, job, reason, exit.cause, Option.getOrUndefined(typed));
      }
      const customMs = context === undefined ? undefined : yield* customBackoff(context, exit.cause);
      const delayMs = customMs ?? backoffDelay(record.options.backoff, attempt, yield* Random.next);
      yield* settleAs(JobOutcome.RETRIED, record, job, () =>
        backend.retry(queue.name, { ...lock, delayMs, reason, isAttempt: true }),
      );
    });

  /** Asks the definition about a failure that fits its `error` schema. */
  const isRetryable = (failure: unknown) =>
    Effect.sync(() => queue.retryable?.(failure) !== false).pipe(
      // A bug in it must not leave the job unsettled, nor fail one that may still succeed.
      Effect.catchDefect((defect) => Effect.as(Effect.logError('The retryable function threw', defect), true)),
    );

  /** Milliseconds from the worker's `backoff` option, or undefined when the job's own backoff applies. */
  const customBackoff = (context: JobContext<P['Type']>, cause: Cause.Cause<unknown>) =>
    Effect.gen(function* () {
      const input = backoff?.(context, Cause.squash(cause));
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
        metricsOf(job.name).settledAs(stored);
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

  /** Puts the job back without counting the attempt. */
  const release = (record: JobRecord, job: InFlight, delayMs: number, reason: string | undefined) =>
    settleAs(JobOutcome.RELEASED, record, job, () =>
      backend.retry(queue.name, { id: record.id, token: job.token, delayMs, reason, isAttempt: false }),
    ).pipe(Effect.asVoid);

  /**
   * Fails the job for good. Only once the store has it as failed is the cause reported: it may be cancelled instead,
   * and a lost lock means it is not ours.
   */
  const settleFailure = (
    record: JobRecord,
    job: InFlight,
    reason: string,
    cause: Cause.Cause<unknown>,
    error?: string,
  ) =>
    settleAs(JobOutcome.FAILED, record, job, () =>
      backend.fail(queue.name, {
        id: record.id,
        token: job.token,
        reason,
        error,
        retention: record.options.removeOnFail,
      }),
    ).pipe(Effect.flatMap((stored) => (stored === JobOutcome.FAILED ? ErrorReporter.report(cause) : Effect.void)));

  /** Puts back a job of a type that is not in the group, for a worker that has its handler. */
  const releaseUnknown = (record: JobRecord, job: InFlight, jobName: string) =>
    Effect.logWarning('No handler for this type of job; putting it back').pipe(
      Effect.annotateLogs({ jobName }),
      Effect.andThen(release(record, job, UNKNOWN_JOB_DELAY_MS, `no handler for job type ${jobName}`)),
    );

  return { settle, settleFailure, releaseUnknown };
}
