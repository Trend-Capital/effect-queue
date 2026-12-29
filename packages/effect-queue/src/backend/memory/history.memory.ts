import type { JobLogLine } from '../../job/job-history.type.ts';
import type { HistoryOperations } from '../contract/history.type.ts';
import type { MemoryInternals } from './internal.memory.ts';

export function historyOperations({ withLock, withQueue }: MemoryInternals): HistoryOperations {
  return {
    getAttempts: (name, id) => withQueue(name, (state) => [...(state.jobs.get(id)?.attempts ?? [])]),

    appendLogs: (name, { keep, lines, skipped = 0, ...lock }) =>
      withLock(name, lock, (_, job, now) => {
        const { dropped = 0, lines: earlier = [] } = job.log ?? {};
        const added = lines.map((text): JobLogLine => ({ text, at: now, attempt: job.attemptsStarted }));
        const kept = [...(skipped > 0 ? [] : earlier), ...added].slice(-keep);
        job.log = { lines: kept, dropped: dropped + skipped + earlier.length + added.length - kept.length };
      }),

    getLogs: (name, id, { limit, offset }) =>
      withQueue(name, (state) => {
        const { dropped = 0, lines = [] } = state.jobs.get(id)?.log ?? {};
        return { lines: lines.slice(offset, offset + limit), total: lines.length, dropped };
      }),

    clearLogs: (name, id) =>
      withQueue(name, (state) => {
        const job = state.jobs.get(id);
        if (job !== undefined) {
          job.log = undefined;
        }
      }),
  };
}
