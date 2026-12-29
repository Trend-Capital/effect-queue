import { Data } from 'effect';
import type { Duration } from 'effect';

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
 */
export class RateLimitedError extends Data.TaggedError('RateLimitedError')<{
  readonly delay: Duration.Input;
  readonly reason?: string | undefined;
}> {}
