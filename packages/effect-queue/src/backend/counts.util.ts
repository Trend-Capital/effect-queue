import { QueueEventType } from '../job/job.type.ts';
import type { EndedCounts, StoredCounts } from './contract/counts.type.ts';

export const MINUTE_MS = 60_000;
export const NO_ENDED: EndedCounts = { completed: 0, failed: 0, cancelled: 0 };

/** Whether an event says that a job ended. Every way for a job to end records one of these, once. */
export function isEnd(
  type: QueueEventType,
): type is QueueEventType.COMPLETED | QueueEventType.FAILED | QueueEventType.CANCELLED {
  return type === QueueEventType.COMPLETED || type === QueueEventType.FAILED || type === QueueEventType.CANCELLED;
}

export function minuteOf(at: number): number {
  return Math.floor(at / MINUTE_MS);
}

/** The first of the minutes to keep, at a time. The current minute comes on top of the ones that `keepMs` holds. */
export function firstMinute(now: number, keepMs: number): number {
  return minuteOf(now - keepMs);
}

/** What to read for the last `lastMs`: the first minute, if any of it is kept. */
export function firstToRead({ keepMs, now }: Pick<StoredCounts, 'now' | 'keepMs'>, lastMs: number): number {
  return firstMinute(now, Math.min(keepMs, lastMs));
}
