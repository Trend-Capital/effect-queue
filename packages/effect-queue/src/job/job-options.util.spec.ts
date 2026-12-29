import { describe, expect, it } from '@effect/vitest';
import { Duration } from 'effect';
import { invalidJobOptions, toMillis, toStoredOptions } from './job-options.util.ts';
import type { JobDefaults, StoredJobOptions } from './job.type.ts';

const VALID: StoredJobOptions = {
  attempts: 3,
  backoff: { type: 'exponential', delay: 1_000, maxDelay: 60_000, jitter: 0.25 },
  removeOnComplete: { count: 10, age: 60_000 },
  removeOnFail: true,
};

describe('toStoredOptions', () => {
  it('stores every duration in milliseconds, however it was given', () => {
    const options = toStoredOptions(VALID, {
      backoff: { type: 'exponential', delay: '2 seconds', maxDelay: Duration.minutes(1), jitter: 0 },
      removeOnComplete: { count: 5, age: '1 hour' },
      removeOnFail: { age: Duration.days(7) },
      removeOnCancel: { age: 1.5 },
      timeout: '1 minute',
    });
    expect(options).toEqual({
      attempts: 3,
      backoff: { type: 'exponential', delay: 2_000, maxDelay: 60_000, jitter: 0 },
      removeOnComplete: { count: 5, age: 3_600_000 },
      removeOnFail: { age: 604_800_000 },
      removeOnCancel: { age: 2 },
      timeoutMs: 60_000,
    });
  });

  it.each([
    [{ backoff: { type: 'fixed', delay: 'soon' } }, 'backoff.delay'],
    [{ backoff: { type: 'fixed', delay: 1, maxDelay: Duration.infinity } }, 'backoff.maxDelay'],
    [{ removeOnComplete: { age: 'a week' } }, 'removeOnComplete.age'],
    [{ removeOnFail: { age: -1 } }, 'removeOnFail.age'],
    [{ timeout: Number.NaN }, 'timeout'],
  ])('turns an invalid duration into options that are refused: %j', (options, field) => {
    expect(invalidJobOptions(toStoredOptions(VALID, options as JobDefaults))).toMatch(field);
  });
});

describe('invalidJobOptions', () => {
  it('accepts valid options', () => {
    expect(invalidJobOptions(VALID)).toBeUndefined();
  });

  it.each([
    ['fractional attempts', { ...VALID, attempts: 1.5 }, 'attempts'],
    ['a zero timeout', { ...VALID, timeoutMs: 0 }, 'timeout'],
    ['a fractional timeout', { ...VALID, timeoutMs: 1.5 }, 'timeout'],
    ['a NaN timeout', { ...VALID, timeoutMs: Number.NaN }, 'timeout'],
    ['zero attempts', { ...VALID, attempts: 0 }, 'attempts'],
    ['a NaN backoff delay', { ...VALID, backoff: { type: 'fixed', delay: Number.NaN } }, 'backoff.delay'],
    ['a negative max delay', { ...VALID, backoff: { type: 'fixed', delay: 1, maxDelay: -1 } }, 'backoff.maxDelay'],
    ['jitter above 1', { ...VALID, backoff: { type: 'fixed', delay: 1, jitter: 2 } }, 'backoff.jitter'],
    ['a fractional retention count', { ...VALID, removeOnComplete: { count: 1.5 } }, 'removeOnComplete.count'],
    ['a negative retention count', { ...VALID, removeOnFail: { count: -1 } }, 'removeOnFail.count'],
    ['a fractional retention age', { ...VALID, removeOnFail: { age: 0.5 } }, 'removeOnFail.age'],
    ['NaN attempts', { ...VALID, attempts: Number.NaN }, 'attempts'],
    ['infinite attempts', { ...VALID, attempts: Number.POSITIVE_INFINITY }, 'attempts'],
    ['negative attempts', { ...VALID, attempts: -1 }, 'attempts'],
    ['attempts beyond the safe integers', { ...VALID, attempts: 2 ** 53 }, 'attempts'],
    ['an unknown backoff type', { ...VALID, backoff: { type: 'linear', delay: 1 } }, 'backoff.type'],
    ['a missing backoff type', { ...VALID, backoff: { delay: 1 } }, 'backoff.type'],
    ['a negative backoff delay', { ...VALID, backoff: { type: 'fixed', delay: -1 } }, 'backoff.delay'],
    ['an infinite backoff delay', { ...VALID, backoff: { type: 'exponential', delay: Infinity } }, 'backoff.delay'],
    [
      'an infinite max delay',
      { ...VALID, backoff: { type: 'fixed', delay: 1, maxDelay: Infinity } },
      'backoff.maxDelay',
    ],
    ['a NaN max delay', { ...VALID, backoff: { type: 'fixed', delay: 1, maxDelay: Number.NaN } }, 'backoff.maxDelay'],
    ['jitter below 0', { ...VALID, backoff: { type: 'fixed', delay: 1, jitter: -0.1 } }, 'backoff.jitter'],
    ['NaN jitter', { ...VALID, backoff: { type: 'fixed', delay: 1, jitter: Number.NaN } }, 'backoff.jitter'],
    ['a NaN retention count', { ...VALID, removeOnComplete: { count: Number.NaN } }, 'removeOnComplete.count'],
    ['an infinite retention count', { ...VALID, removeOnFail: { count: Infinity } }, 'removeOnFail.count'],
    ['a negative retention age', { ...VALID, removeOnComplete: { age: -1 } }, 'removeOnComplete.age'],
    ['an infinite retention age', { ...VALID, removeOnFail: { age: Infinity } }, 'removeOnFail.age'],
    ['an unknown kind of attempts to record', { ...VALID, recordAttempts: 'some' }, 'recordAttempts'],
    ['a negative number of log lines', { ...VALID, keepLogs: -1 }, 'keepLogs'],
    ['a fractional number of log lines', { ...VALID, keepLogs: 1.5 }, 'keepLogs'],
    ['infinitely many log lines', { ...VALID, keepLogs: Infinity }, 'keepLogs'],
  ] as const)('rejects %s', (_, options, field) => {
    expect(invalidJobOptions(options as StoredJobOptions)?.startsWith(field)).toBe(true);
  });

  it.each([
    ['a single attempt', { ...VALID, attempts: 1 }],
    ['a zero backoff delay', { ...VALID, backoff: { type: 'fixed', delay: 0 } }],
    ['a fractional backoff delay', { ...VALID, backoff: { type: 'exponential', delay: 0.5, maxDelay: 10.5 } }],
    ['jitter at its bounds', { ...VALID, backoff: { type: 'fixed', delay: 1, jitter: 0 } }],
    ['jitter of 1', { ...VALID, backoff: { type: 'fixed', delay: 1, jitter: 1 } }],
    ['a zero retention count and age', { ...VALID, removeOnComplete: { count: 0, age: 0 } }],
    ['an empty retention object', { ...VALID, removeOnFail: {} }],
    ['all attempts recorded and no log', { ...VALID, recordAttempts: 'all', keepLogs: 0 }],
    ['boolean retention', { ...VALID, removeOnComplete: true, removeOnFail: false }],
  ] as const)('accepts %s', (_, options) => {
    expect(invalidJobOptions(options as StoredJobOptions)).toBeUndefined();
  });

  it('reports the first invalid field only', () => {
    const reason = invalidJobOptions({
      attempts: 0,
      backoff: { type: 'fixed', delay: -1 },
      removeOnComplete: { count: -1 },
      removeOnFail: { age: -1 },
    });
    expect(reason).toMatch(/^attempts/);
    expect(reason).toContain('got 0');
  });
});

describe('toMillis', () => {
  it('rounds a fractional duration up to whole milliseconds', () => {
    expect(toMillis('333.3 millis')).toBe(334);
    expect(toMillis('1 second')).toBe(1_000);
  });

  it('rejects invalid, infinite and negative durations', () => {
    expect(toMillis('soon' as never)).toBeUndefined();
    expect(toMillis('Infinity')).toBeUndefined();
    expect(toMillis(-5)).toBeUndefined();
    expect(toMillis(Infinity)).toBeUndefined();
    expect(toMillis(Duration.infinity)).toBeUndefined();
    expect(toMillis('' as never)).toBeUndefined();
    expect(toMillis('5 parsecs' as never)).toBeUndefined();
  });

  // Regression: Duration reads NaN as zero, so a NaN delay or timeout used to pass as "0 ms".
  it('rejects NaN', () => {
    expect(toMillis(Number.NaN)).toBeUndefined();
  });

  it('reads numbers as milliseconds', () => {
    expect(toMillis(0)).toBe(0);
    expect(toMillis(250)).toBe(250);
    expect(toMillis(0.1)).toBe(1);
  });

  it('reads Duration values and every unit of a duration string', () => {
    expect(toMillis(Duration.zero)).toBe(0);
    expect(toMillis(Duration.millis(1_500))).toBe(1_500);
    expect(toMillis(Duration.seconds(2))).toBe(2_000);
    expect(toMillis(Duration.minutes(1.5))).toBe(90_000);
    expect(toMillis('0 millis')).toBe(0);
    expect(toMillis('1.5 seconds')).toBe(1_500);
    expect(toMillis('2 minutes')).toBe(120_000);
    expect(toMillis('1 hour')).toBe(3_600_000);
    expect(toMillis('1 day')).toBe(86_400_000);
  });

  it('rounds sub-millisecond durations up to one millisecond', () => {
    expect(toMillis(Duration.micros(1n))).toBe(1);
    expect(toMillis(Duration.nanos(1_500_000n))).toBe(2);
    expect(toMillis('0.5 millis')).toBe(1);
  });
});
