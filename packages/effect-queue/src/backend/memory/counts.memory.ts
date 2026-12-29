import type { CountOperations, EndedCounts } from '../contract/counts.type.ts';
import { firstMinute, firstToRead, minuteOf, NO_ENDED } from '../counts.util.ts';
import type { MemoryInternals } from './internal.memory.ts';

/** The counts of a queue. The minutes are in the order in which they began. */
export type MemoryCounts = {
  readonly since: number;
  completeFrom: number;
  keepMs: number;
  total: EndedCounts;
  readonly minutes: Map<number, EndedCounts>;
};

export function countOperations({ withQueue }: MemoryInternals): CountOperations {
  return {
    keepMinuteCounts: (name, keepMs) =>
      withQueue(name, (state, now) => {
        if (keepMs === undefined) {
          state.counts = undefined;
        } else if (state.counts === undefined) {
          state.counts = { keepMs, since: now, completeFrom: now, total: NO_ENDED, minutes: new Map() };
        } else {
          const kept = Math.min(state.counts.keepMs, keepMs);
          state.counts.completeFrom = Math.max(state.counts.completeFrom, now - kept);
          dropMinutes(state.counts, firstMinute(now, kept));
          state.counts.keepMs = keepMs;
        }
      }),

    getMinuteCounts: (name, lastMs) =>
      withQueue(name, ({ counts }, now) => {
        if (counts === undefined) {
          return undefined;
        }
        const first = firstToRead({ now, keepMs: counts.keepMs }, lastMs);
        const minutes = [...counts.minutes].filter(([minute]) => minute >= first);
        return { ...counts, now, minutes: minutes.map(([minute, ended]) => ({ minute, ...ended })) };
      }),
  };
}

/** Counts a job that ended. */
export function countEnded(counts: MemoryCounts, state: keyof EndedCounts, now: number): void {
  const minute = minuteOf(now);
  const ended = counts.minutes.get(minute);
  if (ended === undefined) {
    dropMinutes(counts, firstMinute(now, counts.keepMs));
  }
  counts.minutes.set(minute, plusOne(ended ?? NO_ENDED, state));
  counts.total = plusOne(counts.total, state);
}

function plusOne(ended: EndedCounts, state: keyof EndedCounts): EndedCounts {
  return { ...ended, [state]: ended[state] + 1 };
}

/** Deletes the minutes before `first`. */
function dropMinutes({ minutes }: Pick<MemoryCounts, 'minutes'>, first: number): void {
  for (const minute of minutes.keys()) {
    if (minute >= first) {
      return;
    }
    minutes.delete(minute);
  }
}
