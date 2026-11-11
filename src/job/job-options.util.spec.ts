import { describe, expect, it } from 'bun:test';
import { invalidJobOptions, toMillis } from './job-options.util.ts';
import type { StoredJobOptions } from './job.type.ts';

const VALID: StoredJobOptions = {
  attempts: 3,
  backoff: { type: 'exponential', delay: 1_000, maxDelay: 60_000, jitter: 0.25 },
  removeOnComplete: { count: 10, age: 60_000 },
  removeOnFail: true,
};

describe('invalidJobOptions', () => {
  it('accepts valid options', () => {
    expect(invalidJobOptions(VALID)).toBeUndefined();
  });

  it.each([
    ['fractional attempts', { ...VALID, attempts: 1.5 }, 'attempts'],
    ['zero attempts', { ...VALID, attempts: 0 }, 'attempts'],
    ['a NaN backoff delay', { ...VALID, backoff: { type: 'fixed', delay: Number.NaN } }, 'backoff.delay'],
    ['a negative max delay', { ...VALID, backoff: { type: 'fixed', delay: 1, maxDelay: -1 } }, 'backoff.maxDelay'],
    ['jitter above 1', { ...VALID, backoff: { type: 'fixed', delay: 1, jitter: 2 } }, 'backoff.jitter'],
    ['a fractional retention count', { ...VALID, removeOnComplete: { count: 1.5 } }, 'removeOnComplete.count'],
    ['a negative retention count', { ...VALID, removeOnFail: { count: -1 } }, 'removeOnFail.count'],
    ['a fractional retention age', { ...VALID, removeOnFail: { age: 0.5 } }, 'removeOnFail.age'],
  ] as const)('rejects %s', (_, options, field) => {
    expect(invalidJobOptions(options as StoredJobOptions)).toStartWith(field);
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
  });
});
