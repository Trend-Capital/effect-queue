import { Duration, Option } from 'effect';
import type { Backoff, Retention, StoredJobOptions } from './job.type.ts';

/**
 * Why `options` cannot be stored, or undefined when they can. Backends receive these values as Redis arguments that
 * must be integers, so fractions and negatives are rejected here rather than half-applied there.
 */
export function invalidJobOptions(options: StoredJobOptions): string | undefined {
  if (!isCount(options.attempts) || options.attempts < 1) {
    return `attempts must be an integer of at least 1, got ${options.attempts}`;
  }
  return (
    invalidBackoff(options.backoff) ??
    invalidRetention('removeOnComplete', options.removeOnComplete) ??
    invalidRetention('removeOnFail', options.removeOnFail)
  );
}

function invalidBackoff(backoff: Backoff): string | undefined {
  if (backoff.type !== 'fixed' && backoff.type !== 'exponential') {
    return `backoff.type must be 'fixed' or 'exponential', got ${String(backoff.type)}`;
  }
  if (!isMillis(backoff.delay)) {
    return `backoff.delay must be a finite, non-negative number of milliseconds, got ${backoff.delay}`;
  }
  if (backoff.maxDelay !== undefined && !isMillis(backoff.maxDelay)) {
    return `backoff.maxDelay must be a finite, non-negative number of milliseconds, got ${backoff.maxDelay}`;
  }
  if (backoff.jitter !== undefined && !(backoff.jitter >= 0 && backoff.jitter <= 1)) {
    return `backoff.jitter must be in [0, 1], got ${backoff.jitter}`;
  }
  return undefined;
}

function invalidRetention(name: string, retention: Retention): string | undefined {
  if (typeof retention === 'boolean') {
    return undefined;
  }
  if (retention.count !== undefined && !isCount(retention.count)) {
    return `${name}.count must be a non-negative integer, got ${retention.count}`;
  }
  if (retention.age !== undefined && !isCount(retention.age)) {
    return `${name}.age must be a non-negative integer number of milliseconds, got ${retention.age}`;
  }
  return undefined;
}

/** Milliseconds in `input`, rounded up, or undefined when it is not a valid, finite, non-negative duration. */
export function toMillis(input: Duration.Input): number | undefined {
  // Duration reads NaN as zero, which would turn a miscalculated delay into "run now".
  if (typeof input === 'number' && Number.isNaN(input)) {
    return undefined;
  }
  const millis = Option.map(Duration.fromInput(input), Duration.toMillis);
  return Option.isSome(millis) && isMillis(millis.value) ? Math.ceil(millis.value) : undefined;
}

function isCount(value: number): boolean {
  return Number.isSafeInteger(value) && value >= 0;
}

function isMillis(value: number): boolean {
  return Number.isFinite(value) && value >= 0;
}
