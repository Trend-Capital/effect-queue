import type { MinuteCounts } from '@trendcapital/effect-queue';
import type { ActivitySeries, Bucket } from './api.type.ts';

const MINUTE_MS = 60_000;

/** The stretches of time that the page offers, in minutes, with how many of those go in one bar. */
export const RANGES: ReadonlyMap<number, number> = new Map([
  [60, 1],
  [360, 5],
  [1_440, 15],
  [10_080, 120],
]);

/**
 * The counts of the last `minutes`, `bucketMinutes` to a bucket. Buckets begin at multiples of their length, so that they
 * hold the same minutes from one read to the next, and the last one has the current minute.
 */
export function toSeries(counts: MinuteCounts, minutes: number, bucketMinutes: number, now: number): ActivitySeries {
  const bucketMs = bucketMinutes * MINUTE_MS;
  const length = Math.ceil(minutes / bucketMinutes);
  const startsAt = (Math.floor(now / bucketMs) - length + 1) * bucketMs;
  const buckets = Array.from({ length }, (): [number, number, number] => [0, 0, 0]);
  for (const { cancelled, completed, failed, startsAt: at } of counts.minutes) {
    const bucket = buckets[Math.floor((at - startsAt) / bucketMs)];
    if (bucket !== undefined) {
      bucket[0] += completed;
      bucket[1] += failed;
      bucket[2] += cancelled;
    }
  }
  return { startsAt, bucketMs, buckets, countedFrom: Math.max(counts.since, now - counts.keepFor) };
}

/** Adds up series of the same range that were read together. */
export function sumSeries(all: ReadonlyArray<ActivitySeries>): ActivitySeries | undefined {
  const last = all.reduce<ActivitySeries | undefined>(
    (latest, series) => (latest === undefined || series.startsAt > latest.startsAt ? series : latest),
    undefined,
  );
  if (last === undefined) {
    return undefined;
  }
  const buckets = last.buckets.map((_, i): Bucket => {
    const sum: [number, number, number] = [0, 0, 0];
    for (const { bucketMs, buckets: counted, startsAt } of all) {
      const bucket = counted[i + (last.startsAt - startsAt) / bucketMs];
      sum[0] += bucket?.[0] ?? 0;
      sum[1] += bucket?.[1] ?? 0;
      sum[2] += bucket?.[2] ?? 0;
    }
    return sum;
  });
  return { ...last, buckets, countedFrom: Math.min(...all.map(({ countedFrom }) => countedFrom)) };
}

/** Puts every `size` buckets into one, from the newest back. */
export function condense(buckets: ReadonlyArray<Bucket>, size: number): ReadonlyArray<Bucket> {
  const condensed: Array<Bucket> = [];
  for (let end = buckets.length; end > 0; end -= size) {
    const sum: [number, number, number] = [0, 0, 0];
    for (const [completed, failed, cancelled] of buckets.slice(Math.max(0, end - size), end)) {
      sum[0] += completed;
      sum[1] += failed;
      sum[2] += cancelled;
    }
    condensed.unshift(sum);
  }
  return condensed;
}
