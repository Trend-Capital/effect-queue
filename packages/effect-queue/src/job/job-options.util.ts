import { DateTime, Duration, Formatter, Option } from 'effect';
import { ATTEMPT_RECORDINGS } from './job-history.type.ts';
import { invalidJobId } from './job-id.util.ts';
import type {
  Backoff,
  BackoffOptions,
  Deduplication,
  DeduplicationMode,
  JobDefaults,
  Retention,
  RetentionOptions,
  StoredJobOptions,
} from './job.type.ts';

const DEDUPLICATION_MODES: ReadonlyArray<DeduplicationMode> = ['until-finished', 'throttle', 'debounce', 'keep-last'];

/** `options` over `defaults`, as they are stored. Check the result with `invalidJobOptions`. */
export function toStoredOptions(defaults: StoredJobOptions, options: JobDefaults): StoredJobOptions {
  return {
    attempts: options.attempts ?? defaults.attempts,
    backoff: options.backoff === undefined ? defaults.backoff : toBackoff(options.backoff),
    removeOnComplete: toRetention(options.removeOnComplete) ?? defaults.removeOnComplete,
    removeOnFail: toRetention(options.removeOnFail) ?? defaults.removeOnFail,
    removeOnCancel: toRetention(options.removeOnCancel) ?? defaults.removeOnCancel,
    recordAttempts: options.recordAttempts ?? defaults.recordAttempts,
    keepLogs: options.keepLogs ?? defaults.keepLogs,
    timeoutMs: options.timeout === undefined ? defaults.timeoutMs : millisOrNaN(options.timeout),
  };
}

function toBackoff({ delay, maxDelay, ...backoff }: BackoffOptions): Backoff {
  return {
    ...backoff,
    delay: millisOrNaN(delay),
    ...(maxDelay === undefined ? {} : { maxDelay: millisOrNaN(maxDelay) }),
  };
}

export function toRetention(retention: RetentionOptions): Retention;
export function toRetention(retention: RetentionOptions | undefined): Retention | undefined;
export function toRetention(retention: RetentionOptions | undefined): Retention | undefined {
  return typeof retention !== 'object' || retention.age === undefined
    ? (retention as Retention | undefined)
    : { ...retention, age: millisOrNaN(retention.age) };
}

/** An invalid duration becomes a number that the checks below refuse. */
function millisOrNaN(input: Duration.Input): number {
  return toMillis(input) ?? Number.NaN;
}

/**
 * Why `options` cannot be stored, or undefined when they can. Backends receive these values as Redis arguments that
 * must be integers, so fractions and negatives are rejected here rather than half-applied there.
 */
export function invalidJobOptions(options: StoredJobOptions): string | undefined {
  if (!isCount(options.attempts) || options.attempts < 1) {
    return `attempts must be an integer of at least 1, got ${options.attempts}`;
  }
  if (options.timeoutMs !== undefined && (!isCount(options.timeoutMs) || options.timeoutMs < 1)) {
    return 'timeout must be a valid, finite duration of at least 1 millisecond';
  }
  return (
    invalidBackoff(options.backoff) ??
    invalidRetention('removeOnComplete', options.removeOnComplete) ??
    invalidRetention('removeOnFail', options.removeOnFail) ??
    (options.removeOnCancel === undefined ? undefined : invalidRetention('removeOnCancel', options.removeOnCancel)) ??
    invalidHistory(options) ??
    (options.lane === undefined ? undefined : invalidLane(options.lane))
  );
}

/** Why `deduplication` cannot be used, or undefined when it can. */
export function invalidDeduplication(deduplication: Deduplication): string | undefined {
  const invalidId = invalidJobId(deduplication.id);
  if (invalidId !== undefined) {
    return `deduplication.id: ${invalidId.replace('jobId', 'it')}`;
  }
  const { mode = 'until-finished' } = deduplication;
  if (!DEDUPLICATION_MODES.includes(mode)) {
    return `deduplication.mode must be one of ${DEDUPLICATION_MODES.join(', ')}, got ${Formatter.format(mode)}`;
  }
  if (deduplication.mode === 'throttle') {
    const ttlMs = toMillis(deduplication.ttl);
    if (ttlMs === undefined || ttlMs < 1) {
      return `deduplication.ttl must be a finite duration of at least 1ms, got ${Formatter.format(deduplication.ttl)}`;
    }
  }
  if (deduplication.mode === 'debounce' && !['first', 'last', undefined].includes(deduplication.payload)) {
    return `deduplication.payload must be 'first' or 'last', got ${Formatter.format(deduplication.payload)}`;
  }
  return undefined;
}

/** Why `lane` cannot name a lane, or undefined when it can. */
export function invalidLane(lane: string): string | undefined {
  return invalidJobId(lane)?.replace('jobId', 'lane');
}

function invalidHistory({ keepLogs = 0, recordAttempts = 'failed' }: StoredJobOptions): string | undefined {
  if (!ATTEMPT_RECORDINGS.includes(recordAttempts)) {
    return `recordAttempts must be one of ${ATTEMPT_RECORDINGS.join(', ')}, got ${Formatter.format(recordAttempts)}`;
  }
  return isCount(keepLogs) ? undefined : `keepLogs must be a non-negative integer, got ${keepLogs}`;
}

function invalidBackoff(backoff: Backoff): string | undefined {
  if (backoff.type !== 'fixed' && backoff.type !== 'exponential') {
    return `backoff.type must be 'fixed' or 'exponential', got ${String(backoff.type)}`;
  }
  if (!isMillis(backoff.delay)) {
    return 'backoff.delay must be a valid, finite duration';
  }
  if (backoff.maxDelay !== undefined && !isMillis(backoff.maxDelay)) {
    return 'backoff.maxDelay must be a valid, finite duration';
  }
  if (backoff.jitter !== undefined && !(backoff.jitter >= 0 && backoff.jitter <= 1)) {
    return `backoff.jitter must be in [0, 1], got ${backoff.jitter}`;
  }
  return undefined;
}

export function invalidRetention(name: string, retention: Retention): string | undefined {
  if (typeof retention === 'boolean') {
    return undefined;
  }
  if (retention.count !== undefined && !isCount(retention.count)) {
    return `${name}.count must be a non-negative integer, got ${retention.count}`;
  }
  if (retention.age !== undefined && !isCount(retention.age)) {
    return `${name}.age must be a valid, finite duration`;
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

/** Epoch milliseconds, or undefined when `at` is not a valid date. */
export function toEpochMillis(at: Date | DateTime.DateTime): number | undefined {
  const millis = at instanceof Date ? at.getTime() : DateTime.isDateTime(at) ? DateTime.toEpochMillis(at) : NaN;
  return Number.isFinite(millis) ? millis : undefined;
}

export function isCount(value: number): boolean {
  return Number.isSafeInteger(value) && value >= 0;
}

function isMillis(value: number): boolean {
  return Number.isFinite(value) && value >= 0;
}
