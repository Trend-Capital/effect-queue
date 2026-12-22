import { describe, expect, it } from '@effect/vitest';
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

  it('treats attempt 0 like the first attempt', () => {
    expect(backoffDelay({ type: 'exponential', delay: 100 }, 0, 0)).toBe(100);
    expect(backoffDelay({ type: 'exponential', delay: 100 }, 1, 0)).toBe(100);
    expect(backoffDelay({ type: 'fixed', delay: 100 }, 0, 0)).toBe(100);
  });

  it('retries at once for a zero delay, whatever the attempt', () => {
    expect([1, 2, 10].map((attempt) => backoffDelay({ type: 'exponential', delay: 0 }, attempt, 0.5))).toEqual([
      0, 0, 0,
    ]);
    expect(backoffDelay({ type: 'fixed', delay: 0, jitter: 1 }, 3, 0.5)).toBe(0);
  });

  it('leaves the delay alone without jitter, or with zero jitter', () => {
    expect(backoffDelay({ type: 'fixed', delay: 1_000 }, 1, 0.99)).toBe(1_000);
    expect(backoffDelay({ type: 'fixed', delay: 1_000, jitter: 0 }, 1, 0.99)).toBe(1_000);
  });

  it('keeps a fully jittered delay between zero and the whole delay', () => {
    const backoff = { type: 'exponential', delay: 1_000, jitter: 1 } as const;
    expect(backoffDelay(backoff, 3, 0)).toBe(4_000);
    expect(backoffDelay(backoff, 3, 0.5)).toBe(2_000);
    for (const random of [0, 0.1, 0.37, 0.5, 0.9, 0.999_999]) {
      const delay = backoffDelay(backoff, 3, random);
      expect(delay).toBeGreaterThanOrEqual(0);
      expect(delay).toBeLessThanOrEqual(4_000);
    }
  });

  it('keeps a partly jittered delay within its fraction of the delay', () => {
    const backoff = { type: 'exponential', delay: 1_000, jitter: 0.25 } as const;
    for (const random of [0, 0.25, 0.5, 0.75, 0.999_999]) {
      const delay = backoffDelay(backoff, 2, random);
      expect(delay).toBeGreaterThanOrEqual(1_500);
      expect(delay).toBeLessThanOrEqual(2_000);
    }
  });

  it('clamps jitter outside [0, 1]', () => {
    expect(backoffDelay({ type: 'fixed', delay: 1_000, jitter: 5 }, 1, 0.5)).toBe(500);
    expect(backoffDelay({ type: 'fixed', delay: 1_000, jitter: -1 }, 1, 0.5)).toBe(1_000);
  });

  it('applies jitter after the maxDelay cap', () => {
    expect(backoffDelay({ type: 'exponential', delay: 100, maxDelay: 1_000, jitter: 0.5 }, 10, 0.5)).toBe(750);
  });

  it('caps a fixed delay and a first attempt above maxDelay', () => {
    expect(backoffDelay({ type: 'fixed', delay: 5_000, maxDelay: 1_000 }, 1, 0)).toBe(1_000);
    expect(backoffDelay({ type: 'exponential', delay: 5_000, maxDelay: 1_000 }, 1, 0)).toBe(1_000);
  });

  it('stays at maxDelay for attempt numbers that overflow a double', () => {
    const backoff = { type: 'exponential', delay: 1_000, maxDelay: 300_000 } as const;
    expect(backoffDelay(backoff, 64, 0)).toBe(300_000);
    expect(backoffDelay(backoff, 5_000, 0)).toBe(300_000);
    expect(backoffDelay({ ...backoff, jitter: 0.25 }, 5_000, 0.5)).toBe(262_500);
  });

  it('returns a whole number of milliseconds', () => {
    expect(backoffDelay({ type: 'fixed', delay: 333, jitter: 0.333 }, 1, 0.777)).toBe(247);
    for (const random of [0.111, 0.333, 0.618, 0.9]) {
      expect(Number.isInteger(backoffDelay({ type: 'exponential', delay: 33.3, jitter: 0.7 }, 4, random))).toBe(true);
    }
  });
});
