import { describe, expect, it } from '@effect/vitest';
import { compareCodePoints, pageStart, scheduleJobId } from './schedule.util.ts';

describe('scheduleJobId', () => {
  it('differs for every schedule and due time, also when an id looks like that of a run', () => {
    expect(scheduleJobId('nightly', 60_000)).toBe('nightly:60000');
    expect(scheduleJobId('nightly:60000', 1)).not.toBe(scheduleJobId('nightly', 60_000));
  });
});

describe('pageStart', () => {
  it.each([
    [250, 100, 0, 0],
    [250, 100, 0.5, 75],
    [250, 100, 1, 150],
    [80, 100, 1, 0],
    [0, 100, 1, 0],
  ])('of %i schedules in pages of %i, spread %d, is %i', (count, limit, spread, start) => {
    expect(pageStart(count, limit, spread)).toBe(start);
  });
});

describe('compareCodePoints', () => {
  it('sorts by code point, which UTF-16 order is not beyond the basic plane', () => {
    const ids = ['b', 'a', 'ab', '', '\u{1F600}', '\uFFFD', 'B', 'é'];
    expect(ids.toSorted(compareCodePoints)).toEqual(['', 'B', 'a', 'ab', 'b', 'é', '\uFFFD', '\u{1F600}']);
  });
});
