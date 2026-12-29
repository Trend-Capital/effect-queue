import { Data } from 'effect';
import type { Duration } from 'effect';
import type { PreparedFlow } from '../flow/prepared-flow.util.ts';

/** Fail a handler with this to fail the job at once, without spending its remaining attempts. */
export class UnrecoverableError extends Data.TaggedError('UnrecoverableError')<{
  readonly message: string;
  readonly cause?: unknown;
}> {}

/**
 * Fail a handler with this to put the job back after `delay` without counting the attempt: the right response to a
 * rate limit or an open circuit breaker, where the job itself is fine.
 */
export class RetryLaterError extends Data.TaggedError('RetryLaterError')<{
  readonly delay: Duration.Input;
  readonly reason?: string | undefined;
}> {}

/**
 * Fail a handler with this when the service it calls answers "too many requests, come back in `delay`". It puts the job
 * back without counting the attempt, and in the same step stops the whole queue for `delay`, on every worker: the other
 * jobs would get the same answer. `RetryLaterError` is for when only this job has to wait.
 *
 * With `scope: 'lane'` it stops only the lane of the job, for a service that counts by tenant. Without a lane, only the job
 * itself has to wait then.
 */
export class RateLimitedError extends Data.TaggedError('RateLimitedError')<{
  readonly delay: Duration.Input;
  /** What stops: the `queue`, which is the default, or the `lane` of the job. */
  readonly scope?: 'queue' | 'lane' | undefined;
  readonly reason?: string | undefined;
}> {}

/**
 * `JobFlow.runChildren` and `JobFlow.waitForChildren` fail a handler with this to end its run. The worker adds the children
 * and has the job wait for them, without counting an attempt. So let it through, where a handler catches errors.
 */
export class WaitForChildrenError extends Data.TaggedError('WaitForChildrenError')<{
  readonly message: string;
  /** The key of the wait. */
  readonly key: string;
  readonly children: ReadonlyArray<PreparedFlow>;
}> {}

/** `awaitResult`: the job failed for good, with an error that the `error` schema of its definition does not have. */
export class JobFailedError extends Data.TaggedError('JobFailedError')<{
  /** The job's `failedReason`. */
  readonly message: string;
  readonly jobId: string;
}> {}

/** `awaitResult`: the job was cancelled. */
export class JobCancelledError extends Data.TaggedError('JobCancelledError')<{
  readonly message: string;
  readonly jobId: string;
  /** What was given to `cancel`. */
  readonly reason: string | undefined;
}> {}

/** `awaitResult`: the job was removed before it had finished, on its own or with its whole queue. */
export class JobRemovedError extends Data.TaggedError('JobRemovedError')<{
  readonly message: string;
  readonly jobId: string;
}> {}

/** `awaitResult`: there is no such job. It never existed, or was deleted before the call. */
export class JobNotFoundError extends Data.TaggedError('JobNotFoundError')<{
  readonly message: string;
  readonly jobId: string;
}> {}

/** `awaitResult`: the job had not finished in time. It goes on, unless the caller asked for something else. */
export class AwaitTimeoutError extends Data.TaggedError('AwaitTimeoutError')<{
  readonly message: string;
  readonly jobId: string;
}> {}
