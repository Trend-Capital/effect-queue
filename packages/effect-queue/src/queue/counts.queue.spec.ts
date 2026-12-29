import { describe, expect, it } from '@effect/vitest';
import { NO_ENDED } from '../backend/counts.util.ts';
import { toMinuteCounts } from './counts.queue.ts';

const MINUTE = 60_000;
const COUNTS = { now: 100.5 * MINUTE, keepMs: 60 * MINUTE, total: NO_ENDED };

describe('toMinuteCounts', () => {
  it('fills the minutes in which nothing ended, up to the current one', () => {
    const { minutes } = toMinuteCounts(
      { ...COUNTS, since: 0, completeFrom: 0, minutes: [{ minute: 98, ...NO_ENDED, completed: 3 }] },
      3 * MINUTE,
    );
    expect(minutes).toEqual([
      { startsAt: 97 * MINUTE, ...NO_ENDED, isPartial: false },
      { startsAt: 98 * MINUTE, ...NO_ENDED, completed: 3, isPartial: false },
      { startsAt: 99 * MINUTE, ...NO_ENDED, isPartial: false },
      { startsAt: 100 * MINUTE, ...NO_ENDED, isPartial: true },
    ]);
  });

  it('begins with the minute in which the counting began, which is not whole', () => {
    const { minutes } = toMinuteCounts(
      { ...COUNTS, since: 98.2 * MINUTE, completeFrom: 98.2 * MINUTE, minutes: [] },
      60 * MINUTE,
    );
    expect(minutes.map(({ isPartial, startsAt }) => [startsAt / MINUTE, isPartial])).toEqual([
      [98, true],
      [99, false],
      [100, true],
    ]);
  });

  it('has no more than what is kept', () => {
    const { minutes } = toMinuteCounts(
      { ...COUNTS, keepMs: MINUTE, since: 0, completeFrom: 0, minutes: [] },
      60 * MINUTE,
    );
    expect(minutes).toHaveLength(2);
  });
});
