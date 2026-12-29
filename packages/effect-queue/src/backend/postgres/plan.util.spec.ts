import { describe, expect, it } from '@effect/vitest';
import { makePlans } from './plan.util.ts';

describe('makePlans', () => {
  it('leaves statements as they are while they are fast', () => {
    const plans = makePlans();
    plans.note(5, 0);
    expect(plans.current('SELECT 1')).toBe('SELECT 1');
  });

  it('gives them another text when one is slow, and waits longer each time that does not help', () => {
    const plans = makePlans();
    const texts = [0, 1, 999, 1_000, 2_999, 3_000].map((at) => {
      plans.note(50, at);
      return plans.current('SELECT 1');
    });
    expect(texts).toEqual([1, 1, 1, 2, 2, 3].map((number) => `SELECT 1 /* ${number} */`));
  });

  it('waits a short time again after it has been fast for long', () => {
    const plans = makePlans();
    plans.note(50, 0);
    plans.note(50, 2_000);
    plans.note(50, 100_000);
    plans.note(50, 101_000);
    expect(plans.current('')).toBe(' /* 4 */');
  });
});
