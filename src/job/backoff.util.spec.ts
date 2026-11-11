import { describe, expect, it } from 'bun:test';
import { backoffDelay } from './backoff.util.ts';

describe('backoffDelay', () => {
  it('waits the same delay every attempt for fixed backoff', () => {
    expect([1, 2, 5].map((attempt) => backoffDelay({ type: 'fixed', delay: 100 }, attempt, 0))).toEqual([
      100, 100, 100,
    ]);
  });

  it('doubles the delay each attempt for exponential backoff', () => {
    const backoff = { type: 'exponential', delay: 100 } as const;
    expect([1, 2, 3, 4].map((attempt) => backoffDelay(backoff, attempt, 0))).toEqual([100, 200, 400, 800]);
  });

  it('caps the delay at maxDelay', () => {
    expect(backoffDelay({ type: 'exponential', delay: 100, maxDelay: 250 }, 5, 0)).toBe(250);
  });

  it('shortens the delay by up to the jitter fraction', () => {
    const backoff = { type: 'fixed', delay: 1_000, jitter: 0.5 } as const;
    expect(backoffDelay(backoff, 1, 0)).toBe(1_000);
    expect(backoffDelay(backoff, 1, 0.5)).toBe(750);
    expect(backoffDelay(backoff, 1, 0.9)).toBe(550);
  });
});
