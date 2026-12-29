import { describe, expect, it } from '@effect/vitest';
import { delayFrom, dueCode, splitBatch, whole } from './backend.util.ts';

describe('whole', () => {
  it('rounds up, and has a largest number that is written without an exponent', () => {
    expect([0, 0.2, 5, -3, -Infinity, Number.NaN].map(whole)).toEqual([0, 1, 5, 0, 0, 0]);
    expect(String(whole(1e25))).toBe('4503599627370496');
    expect(whole(Infinity)).toBe(whole(1e25));
    expect(Number.isSafeInteger(Date.now() + whole(Infinity))).toBe(true);
  });
});

describe('dueCode', () => {
  it('is a delay, or a point in time below zero', () => {
    expect(dueCode({ delayMs: 10.5 })).toBe(11);
    expect(dueCode({ delayMs: 10, atMs: 1_000 })).toBe(-1_000);
    expect(dueCode({ delayMs: 10, atMs: -5 })).toBe(0);
    expect(delayFrom(dueCode({ delayMs: 0, atMs: 1_000 }), 400)).toBe(600);
  });
});

describe('splitBatch', () => {
  const split = (sizes: ReadonlyArray<number>, maxCount = 3) => splitBatch(sizes, maxCount, (size) => size);

  it('keeps the order and bounds the number', () => {
    expect(split([])).toEqual([]);
    expect(split([1, 2, 3])).toEqual([[1, 2, 3]]);
    expect(split([1, 2, 3, 4])).toEqual([[1, 2, 3], [4]]);
  });

  it('bounds the size, and lets one that is larger go alone', () => {
    expect(split([600_000, 400_000, 1])).toEqual([[600_000, 400_000], [1]]);
    expect(split([5, 2_000_000, 5])).toEqual([[5], [2_000_000], [5]]);
  });
});
