import { describe, expect, it } from '@effect/vitest';
import { condense, sumSeries, toSeries } from './activity.util.ts';
import type { Bucket } from './api.type.ts';

const MINUTE = 60_000;
const NOW = 1_000 * 120 * MINUTE + 61 * MINUTE + 5_000;

const minute = (startsAt: number, completed: number, failed = 0, cancelled = 0) => ({
  startsAt,
  completed,
  failed,
  cancelled,
});

describe('counts over time', () => {
  it('go in buckets that end with the current minute', () => {
    const thisMinute = NOW - 5_000;
    const counts = {
      since: NOW - 90 * MINUTE,
      keepFor: 30 * MINUTE,
      minutes: [
        minute(thisMinute - 60 * MINUTE, 100),
        minute(thisMinute - 59 * MINUTE, 1),
        minute(thisMinute, 2, 3, 4),
      ],
    };
    const hour = toSeries(counts as unknown as Parameters<typeof toSeries>[0], 60, 1, NOW);
    expect(hour.buckets).toHaveLength(60);
    expect(hour.buckets[0]).toEqual([1, 0, 0]);
    expect(hour.buckets.at(-1)).toEqual([2, 3, 4]);
    expect(hour.startsAt + 59 * MINUTE).toBe(thisMinute);
    expect(hour.countedFrom).toBe(NOW - 30 * MINUTE);

    const wide = toSeries(counts as unknown as Parameters<typeof toSeries>[0], 360, 5, NOW);
    expect(wide.startsAt % (5 * MINUTE)).toBe(0);
    expect(wide.buckets).toHaveLength(72);
    expect(wide.buckets.at(-1)).toEqual([2, 3, 4]);
  });

  it('are added up by their time, not their place', () => {
    const series = (startsAt: number, buckets: ReadonlyArray<Bucket>, countedFrom: number) => ({
      startsAt,
      bucketMs: MINUTE,
      buckets,
      countedFrom,
    });
    const early = series(
      0,
      [
        [1, 0, 0],
        [2, 0, 0],
        [3, 1, 0],
      ],
      50,
    );
    const late = series(
      MINUTE,
      [
        [10, 0, 0],
        [20, 0, 0],
        [30, 0, 1],
      ],
      20,
    );
    expect(sumSeries([early, late])).toEqual(
      series(
        MINUTE,
        [
          [12, 0, 0],
          [23, 1, 0],
          [30, 0, 1],
        ],
        20,
      ),
    );
    expect(sumSeries([])).toBeUndefined();
  });

  it('are made shorter from the newest back', () => {
    expect(
      condense(
        [
          [1, 1, 1],
          [2, 0, 0],
          [3, 0, 0],
          [4, 0, 1],
          [5, 0, 0],
        ],
        2,
      ),
    ).toEqual([
      [1, 1, 1],
      [5, 0, 0],
      [9, 0, 1],
    ]);
  });
});
