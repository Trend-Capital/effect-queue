import { Cause, Effect, ErrorReporter, Exit, Formatter, Option, Random, Schedule } from 'effect';
import type { Schema } from 'effect';
import type { AttemptNote } from '../backend/contract/history.type.ts';
import { LockLostError, QueueBackendError } from '../backend/queue-backend.service.ts';
import { nameOf } from '../backend/queue-store.definition.ts';
import { countDispatched } from '../flow/prepared-flow.util.ts';
import { backoffDelay } from '../job/backoff.util.ts';
import { describeFailure, errorOf } from '../job/job-error.util.ts';
import { describeCause, quickToRead } from '../job/job-failure.util.ts';
import type { JobError } from '../job/job-history.type.ts';
import { toMillis } from '../job/job-options.util.ts';
import { RateLimitedError, RetryLaterError, UnrecoverableError, WaitForChildrenError } from '../job/job.error.ts';
import { JobOutcome } from '../job/job.metric.ts';
import { DEFAULT_JOB_OPTIONS, JobState } from '../job/job.type.ts';
import type { JobReference, Retention } from '../job/job.type.ts';
import { toNewChildren } from '../link/stand-in.util.ts';
import { InvalidJobOptionsError } from '../queue/invalid-job-options.error.ts';
import type { JobQueue } from '../queue/job-queue.definition.ts';
import { MAX_RATE_LIMIT_MS } from '../queue/limits.queue.ts';
import { SilentStoreError, STORE_GRACE_MS } from './internal.worker.ts';
import type { InFlight, WorkerInternals } from './internal.worker.ts';
import type { SettledJobContext, JobNaming, JobWorkerOptions } from './job-worker.type.ts';

/** How long a job of a type this worker does not know is put back for, so that a worker that knows it can take it. */
const UNKNOWN_JOB_DELAY_MS = 5_000;

/** The states each outcome leaves a job in, unless the job was to be cancelled. */
const SETTLED_STATES: Readonly<Record<JobOutcome, ReadonlyArray<JobState>>> = {
  [JobOutcome.COMPLETED]: [JobState.COMPLETED],
  [JobOutcome.FAILED]: [JobState.FAILED],
  [JobOutcome.RETRIED]: [JobState.WAITING, JobState.DELAYED],
  [JobOutcome.RELEASED]: [JobState.WAITING, JobState.DELAYED],
  // Not waiting if all its children are done, and failed if one that counts has failed.
  [JobOutcome.SUSPENDED]: [JobState.WAITING_CHILDREN, JobState.WAITING, JobState.FAILED],
  [JobOutcome.CANCELLED]: [JobState.CANCELLED],
};

/** What became of a job whose settlement left it in a finished state, which need not be the one that was asked for. */
const FINISHED_OUTCOMES: Partial<Record<JobState, JobOutcome>> = {
  [JobState.COMPLETED]: JobOutcome.COMPLETED,
  [JobState.FAILED]: JobOutcome.FAILED,
  [JobState.CANCELLED]: JobOutcome.CANCELLED,
};

/** The store never answered a settlement, and the wait for it was given up. */
export class SettlementAbandonedError extends QueueBackendError {}

/** The state that a settlement left its job in, as the store has it. */
export type Settled = Effect.Effect<JobState, QueueBackendError | LockLostError>;

export type Settlement<Payload, Services> = {
  /** Settles a job by the exit of its handler. `context` is undefined if the handler never ran. */
  readonly settle: (
    job: InFlight,
    exit: Exit.Exit<unknown, unknown>,
    context: SettledJobContext<Payload> | undefined,
  ) => Effect.Effect<JobState, QueueBackendError | LockLostError, Services>;
  /** Completes a job with a result that is encoded already. `onSent` runs once that is on its way to the store. */
  readonly complete: (job: InFlight, result: string, onSent?: () => void) => Settled;
  /** Fails a job for good. */
  readonly fail: (job: InFlight, reason: string, cause: Cause.Cause<unknown>) => Settled;
  /**
   * Puts a job back without counting the attempt, and stops the queue's claims for `rateLimitMs` (none by default), or
   * those of the job's lane for `laneLimitMs`.
   * `tag` is that of the error that asks for it, if one does.
   */
  readonly release: (
    job: InFlight,
    delayMs: number,
    reason: string | undefined,
    options?: { readonly tag?: string; readonly rateLimitMs?: number; readonly laneLimitMs?: number },
  ) => Settled;
  /** Puts back a job of a type that is not in the group, for a worker that has its handler. */
  readonly releaseUnknown: (job: InFlight, jobName: string) => Settled;
};

/**
 * How a worker tells the store what became of a job. All of it is for uninterruptible regions. `onCompletionSent` runs
 * once the completion of a job is on its way to the store.
 */
export function makeSettlement<
  P extends Schema.Constraint,
  Res extends Schema.Constraint,
  Err extends Schema.Constraint,
  Store,
>(
  { backend, callStore, config, metricsOf, monotonicMillis, workerId }: WorkerInternals,
  queue: JobQueue<P, Res, Err, never, never, Store>,
  backoff: JobWorkerOptions<P['Type']>['backoff'],
  naming: JobNaming<P['Type']> | undefined,
  onCompletionSent?: (job: InFlight) => void,
): Settlement<P['Type'], Res['EncodingServices'] | Err['EncodingServices']> {
  /** What to record of a run that did not complete. Undefined if the job wants nothing recorded. */
  const noteOf = ({ record }: InFlight, describe: () => JobError | undefined): AttemptNote | undefined =>
    record.options.recordAttempts === 'none' ? undefined : { worker: workerId, error: describe() };

  /** The same for a run that did what it was to do, which is only recorded if the job asks for all of them. */
  const noteOfSuccess = ({ record }: InFlight): AttemptNote | undefined =>
    record.options.recordAttempts === 'all' ? { worker: workerId } : undefined;

  const settle: Settlement<P['Type'], Res['EncodingServices'] | Err['EncodingServices']>['settle'] = (
    job,
    exit,
    context,
  ) => {
    if (Exit.isSuccess(exit)) {
      const { value } = exit;
      return Effect.matchCauseEffect(Effect.interruptible(queue.encodeResult(value)), {
        onFailure: (cause) => (Cause.hasInterruptsOnly(cause) ? encodeAgain(job, value) : failResult(job, cause)),
        onSuccess: (result) => completeWith(job, result),
      });
    }
    const { cause } = exit;
    if (Cause.hasInterruptsOnly(cause)) {
      return release(job, 0, undefined);
    }
    const error = Option.getOrUndefined(Cause.findErrorOption(cause));
    if (error instanceof RetryLaterError) {
      // An invalid delay must not leave the job unsettled; release it at once instead.
      return release(job, toMillis(error.delay) ?? 0, error.reason, { tag: error._tag });
    }
    if (error instanceof RateLimitedError) {
      // The same: with an invalid delay nothing is stopped.
      const stopMs = Math.min(toMillis(error.delay) ?? 0, MAX_RATE_LIMIT_MS);
      if (error.scope !== 'lane') {
        return release(job, 0, error.reason, { tag: error._tag, rateLimitMs: stopMs });
      }
      const hasLane = job.record.options.lane !== undefined;
      return release(job, hasLane ? 0 : stopMs, error.reason, { tag: error._tag, laneLimitMs: hasLane ? stopMs : 0 });
    }
    return error instanceof WaitForChildrenError
      ? suspend(job, error, context)
      : failAttempt(job, error, cause, context);
  };

  const completeWith = (job: InFlight, result: string) =>
    complete(job, result, onCompletionSent && (() => onCompletionSent(job)));

  const failResult = (job: InFlight, cause: Cause.Cause<unknown>) =>
    fail(job, `invalid result: ${describeCause(cause)}`, cause);

  /**
   * A schema can take its time to encode a result, or never end. An interrupt of the job meanwhile, by a shutdown or a
   * cancellation, does not drop the result: it is encoded once more, with a few seconds for that. If they are not enough,
   * the job is put back.
   */
  const encodeAgain = (job: InFlight, value: Res['Type']) =>
    Effect.gen(function* () {
      const encoding = Effect.timeoutOption(Effect.exit(queue.encodeResult(value)), STORE_GRACE_MS);
      const encoded = Option.getOrUndefined(Option.flatten(yield* callStore(job, encoding)));
      if (encoded !== undefined) {
        return yield* Exit.isSuccess(encoded) ? completeWith(job, encoded.value) : failResult(job, encoded.cause);
      }
      if (!job.isLockLost) {
        yield* Effect.logWarning('The result of the job was not encoded in time; putting the job back');
      }
      return yield* release(job, 0, undefined);
    });

  /** Fails a job, or retries it if it has attempts left and the failure is worth another one. */
  const failAttempt = (
    job: InFlight,
    error: unknown,
    cause: Cause.Cause<unknown>,
    context: SettledJobContext<P['Type']> | undefined,
  ): Effect.Effect<JobState, QueueBackendError | LockLostError, Err['EncodingServices']> => {
    const attempt = job.record.attemptsMade + 1;
    const isLast = error instanceof UnrecoverableError || attempt >= job.record.options.attempts;
    const failure = failureOf(job, error);
    // Only looked at where it matters: on the last attempt it is stored, and before that it may end the job.
    if (failure === undefined || (!isLast && queue.retryable === undefined)) {
      return isLast ? fail(job, describeCause(cause), cause) : retry(job, attempt, cause, context);
    }
    return Effect.gen(function* () {
      // For a shutdown to give up. The failure is told without its details then.
      const typed = Option.flatten(yield* callStore(job, queue.encodeError(failure)));
      return yield* isLast || (Option.isSome(typed) && !(yield* isRetryable(failure)))
        ? fail(job, describeCause(cause), cause, Option.getOrUndefined(typed))
        : retry(job, attempt, cause, context);
    });
  };

  /** What a handler failed with, as the queue's `error` schema takes it. */
  const failureOf = (job: InFlight, error: unknown): unknown => {
    const failure = error instanceof UnrecoverableError ? error.cause : error;
    return job.name === undefined || failure === undefined ? failure : naming?.toError(job.name, failure);
  };

  /** Asks the definition about a failure that fits its `error` schema. */
  const isRetryable = (failure: unknown) =>
    Effect.sync(() => queue.retryable?.(failure) !== false).pipe(
      // A bug in it must not leave the job unsettled, nor fail one that may still succeed.
      Effect.catchDefect((defect) => Effect.as(Effect.logError('The retryable function threw', defect), true)),
    );

  const complete = (job: InFlight, result: string, onSent?: () => void) =>
    send(
      JobOutcome.COMPLETED,
      job,
      () =>
        backend.complete(queue.name, {
          id: job.id,
          token: job.token,
          result,
          retention: retentionOf(job, 'removeOnComplete'),
          note: noteOfSuccess(job),
        }),
      onSent,
    );

  // The cause is reported once the store has the job as failed, and only then: it may be cancelled instead, and a lost
  // lock means it is not ours.
  const fail = (job: InFlight, reason: string, cause: Cause.Cause<unknown>, error?: string) => {
    const note = noteOf(job, () => describeFailure(cause));
    return Effect.tap(
      send(JobOutcome.FAILED, job, () =>
        backend.fail(queue.name, {
          id: job.id,
          token: job.token,
          reason,
          error,
          retention: retentionOf(job, 'removeOnFail'),
          note,
        }),
      ),
      (state) => (state === JobState.FAILED ? ErrorReporter.report(quickToRead(cause)) : Effect.void),
    );
  };

  // Without a reason or a tag it was interrupted.
  const release: Settlement<P['Type'], Res['EncodingServices'] | Err['EncodingServices']>['release'] = (
    job,
    delayMs,
    reason,
    { laneLimitMs, rateLimitMs, tag } = {},
  ) =>
    send(JobOutcome.RELEASED, job, () =>
      backend.retry(queue.name, {
        id: job.id,
        token: job.token,
        delayMs,
        reason,
        isAttempt: false,
        rateLimitMs,
        laneLimitMs,
        note: noteOf(job, () => ((reason ?? tag) === undefined ? undefined : errorOf(reason ?? '', tag))),
      }),
    );

  /**
   * Adds the children a handler asked for, and ends its claim until they are done. If one of their ids exists the job is
   * still held, and the attempt fails.
   */
  const suspend = (
    job: InFlight,
    { children, key }: WaitForChildrenError,
    context: SettledJobContext<P['Type']> | undefined,
  ) => {
    let conflict: JobReference | undefined;
    // Once, because a stand-in for a child in another store gets a new id each time.
    const newChildren = toNewChildren(nameOf(queue.store), children);
    const suspension = send(JobOutcome.SUSPENDED, job, () =>
      Effect.flatMap(
        backend.suspend(queue.name, {
          id: job.id,
          token: job.token,
          key,
          children: newChildren,
          note: noteOfSuccess(job),
        }),
        (result): Effect.Effect<JobState | undefined> => {
          if (result._tag === 'Settled') {
            return Effect.succeed(result.state);
          }
          conflict = result;
          return Effect.undefined;
        },
      ),
    );
    return Effect.flatMap(suspension, (state) => {
      if (state !== undefined) {
        const isAdded = state === JobState.WAITING_CHILDREN || state === JobState.WAITING;
        return Effect.as(isAdded ? countDispatched(children) : Effect.void, state);
      }
      const error = new InvalidJobOptionsError({
        message: `the child job ${conflict?.id} on ${conflict?.queue} exists already`,
      });
      return failAttempt(job, error, Cause.fail(error), context);
    });
  };

  const releaseUnknown = (job: InFlight, jobName: string) =>
    Effect.logWarning('No handler for this type of job; putting it back').pipe(
      Effect.annotateLogs({ jobName }),
      Effect.andThen(release(job, UNKNOWN_JOB_DELAY_MS, `no handler for job type ${jobName}`)),
    );

  const retry = (
    job: InFlight,
    attempt: number,
    cause: Cause.Cause<unknown>,
    context: SettledJobContext<P['Type']> | undefined,
  ) =>
    Effect.gen(function* () {
      const customMs = context === undefined ? undefined : yield* customBackoff(context, cause);
      const delayMs = customMs ?? backoffDelay(job.record.options.backoff, attempt, yield* Random.next);
      const note = noteOf(job, () => describeFailure(cause));
      return yield* send(JobOutcome.RETRIED, job, () =>
        backend.retry(queue.name, {
          id: job.id,
          token: job.token,
          delayMs,
          reason: describeCause(cause),
          isAttempt: true,
          note,
        }),
      );
    });

  /** Milliseconds from the worker's `backoff` option, or undefined when the job's own backoff applies. */
  const customBackoff = (context: SettledJobContext<P['Type']>, cause: Cause.Cause<unknown>) =>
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

  /** The job's own retention, unless nobody chose one and this worker has a default. */
  const retentionOf = ({ record }: InFlight, option: 'removeOnComplete' | 'removeOnFail'): Retention => {
    const own = record.options[option];
    const fallback = config[option];
    return fallback !== undefined && isSameRetention(own, DEFAULT_JOB_OPTIONS[option]) ? fallback : own;
  };

  /**
   * Tells the store what became of a job, and tries again if that fails. The job is still tracked meanwhile, so its lock
   * keeps being renewed. A job that is not settled in the end is left to the stalled sweep, which runs it again. A
   * settlement that gives undefined was refused, and the job is still held.
   */
  const send = <Answer extends JobState | undefined>(
    outcome: JobOutcome,
    job: InFlight,
    settlement: () => Effect.Effect<JobState | Answer, QueueBackendError | LockLostError>,
    onSent?: () => void,
  ): Effect.Effect<JobState | Answer, QueueBackendError | LockLostError> =>
    Effect.suspend(() => {
      if (job.isLockLost) {
        return Effect.fail(new LockLostError({ jobId: job.id }));
      }
      job.isSettling = true;
      const attempt = Effect.suspend(settlement);
      const tryAgain = () => {
        job.isAnswerMissing = true;
        return attempt.pipe(
          // An earlier try may have settled the job, which ended the lock, with only its answer lost.
          Effect.catchTag('LockLostError', (error) =>
            Effect.flatMap(
              settledState(outcome, job),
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
      };
      const attempts = job.isAnswerMissing ? tryAgain() : Effect.catchTag(attempt, 'QueueBackendError', tryAgain);
      // The last lines of its log first, while its lock is still held.
      const call = job.log === undefined || job.log.isStored() ? attempts : Effect.andThen(job.log.flush, attempts);
      // Its lock may be renewed over other connections for as long as this one is silent.
      const onLate = () => Effect.void;
      const sent = Effect.catchIf(
        callStore(job, call, { onSent, onLate }),
        (error) => error instanceof SilentStoreError && !job.isLockLost,
        () => callStore(job, Effect.suspend(tryAgain), { onLate }),
      );
      return Effect.flatMap(sent, (answer) => {
        if (Option.isSome(answer)) {
          const state = answer.value;
          if (state !== undefined) {
            metricsOf(job.name).settledAs(FINISHED_OUTCOMES[state] ?? outcome);
          }
          return Effect.succeed(state);
        }
        return Effect.fail(
          job.isLockLost
            ? new LockLostError({ jobId: job.id })
            : new SettlementAbandonedError({ message: 'The store did not answer a settlement in time' }),
        );
      });
    });

  /**
   * The state that an earlier try has left the job in, if that settled it. The store may have the job as this claim of it
   * would have left it. Any other end of the claim shows: the stalled sweep and the next claim are counted on the job. One
   * that is gone, or runs again without having stalled, was settled too, unless the lock can have lapsed.
   */
  const settledState = (outcome: JobOutcome, { isCancelled, lapsesAt, record: claimed }: InFlight) =>
    Effect.suspend(() => {
      const isStillHeld = monotonicMillis() < lapsesAt;
      return Effect.map(backend.getJob(queue.name, claimed.id), (found) => {
        const job = Option.getOrUndefined(found);
        const hasMovedOn =
          job?.createdAt !== claimed.createdAt ||
          (job.stalledCount === claimed.stalledCount && job.attemptsStarted > claimed.attemptsStarted);
        if (hasMovedOn) {
          const [state] = isCancelled ? [JobState.CANCELLED] : SETTLED_STATES[outcome];
          return isStillHeld ? Option.fromUndefinedOr(state) : Option.none();
        }
        return (SETTLED_STATES[outcome].includes(job.state) || job.state === JobState.CANCELLED) &&
          job.attemptsStarted === claimed.attemptsStarted &&
          job.stalledCount === claimed.stalledCount
          ? Option.some(job.state)
          : Option.none();
      });
    });

  return { settle, complete, fail, release, releaseUnknown };
}

/** Says why a job could not be settled. A worker does no more about it: the stalled sweep will. */
export function logUnsettled(job: InFlight, error: QueueBackendError | LockLostError): Effect.Effect<void> {
  if (error._tag === 'LockLostError') {
    return Effect.logWarning(
      job.isAnswerMissing && !job.isLockLost
        ? 'Could not settle the job: its lock was lost, or an earlier try that got no answer settled it'
        : 'Could not settle the job: its lock was lost',
    );
  }
  return error instanceof SettlementAbandonedError
    ? Effect.logWarning(
        'Shutting down without an answer from the store on settling the job; the stalled sweep will recover it',
      )
    : Effect.logError('Could not settle the job; the stalled sweep will recover it', error);
}

function isSameRetention(left: Retention, right: Retention): boolean {
  return typeof left === 'object' && typeof right === 'object'
    ? left.count === right.count && left.age === right.age
    : left === right;
}
