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
