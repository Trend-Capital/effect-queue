import { Effect } from 'effect';
import { JobState, QueueEventType } from '../../job/job.type.ts';
import type { OverviewOperations, StoredOverview } from '../contract/overview.type.ts';
import { countsBy } from '../overview.util.ts';
import { emit, jobsIn } from './internal.memory.ts';
import type { MemoryInternals, MemoryQueue } from './internal.memory.ts';

export function overviewOperations({ queues, withQueue }: MemoryInternals): OverviewOperations {
  return {
    getQueues: Effect.sync(() =>
      [...queues.values()]
        .filter(isUsed)
        .map(({ name }) => name)
        .sort(),
    ),
    getOverviews: (names) =>
      Effect.forEach(names, (name) => withQueue(name, (state, now) => overviewOf(name, state, now))),
    publishEvent: (name, { detail, jobId }) =>
      withQueue(name, (state, now) => emit(state, QueueEventType.CUSTOM, jobId, detail, now)),
  };
}

/** A queue is made as soon as anyone asks for it, so what it has says whether it is one. */
function isUsed(state: MemoryQueue): boolean {
  return (
    state.jobs.size > 0 ||
    state.events.length > 0 ||
    state.schedules.size > 0 ||
    state.version !== undefined ||
    state.isPaused ||
    Object.keys(state.limits).length > 0 ||
    state.lanes.byName.size > 0 ||
    state.counts !== undefined
  );
}

function overviewOf(queue: string, state: MemoryQueue, now: number): StoredOverview {
  const { counts, isPaused, limits, version } = state;
  const due = state.delayed[0]?.processAt ?? now;
  const oldest = jobsIn(state, JobState.WAITING).reduce(
    (first, job) => Math.min(first, Math.max(job.createdAt, job.processAt ?? 0, job.processedAt ?? 0)),
    Math.min(now, due),
  );
  return {
    queue,
    counts: countsBy((jobState) => (jobState === JobState.ACTIVE ? state.active.size : jobsIn(state, jobState).length)),
    isPaused,
    limits,
    oldestWaitingMs: now - oldest,
    ended: counts === undefined ? undefined : { since: counts.since, keepMs: counts.keepMs, total: counts.total },
    version,
  };
}
