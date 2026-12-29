import { JobState } from '../../job/job.type.ts';
import type { CancelOperations, CancelResult } from '../contract/cancel.type.ts';
import { cancelJob, descendantsOf, detach, liveKey } from './internal.memory.ts';
import type { MemoryInternals, MemoryQueue, StoredJob } from './internal.memory.ts';

export function cancelOperations({ withQueue }: MemoryInternals): CancelOperations {
  return {
    cancel: (name, id, { children = false, reason }) =>
      withQueue(name, (state, now) => {
        const job = state.jobs.get(id);
        if (job === undefined) {
          return 'not-found';
        }
        // The jobs below it are found first: cancelling a job may delete it.
        const below = children ? descendantsOf(state, job) : [];
        // From the top, so that a parent is not failed by the children that are cancelled with it.
        const result = cancel(state, job, reason, now);
        for (const descendant of below) {
          cancel(descendant.state, descendant.job, reason, now);
        }
        return result;
      }),

    cancelByDeduplication: (name, key, { reason }) =>
      withQueue(name, (state, now) => {
        const job = state.jobs.get(liveKey(state, key, now)?.jobId ?? '');
        // A throttle key outlives its job, whose id may belong to another job by now.
        return job?.deduplicationId === key ? cancel(state, job, reason, now) : 'not-found';
      }),

    getCancelRequests: (name) =>
      withQueue(name, (state) => [...state.active].filter((id) => state.jobs.get(id)?.cancelReason !== undefined)),
  };
}

function cancel(state: MemoryQueue, job: StoredJob, reason: string | undefined, now: number): CancelResult {
  if (job.finishedAt !== undefined) {
    return 'finished';
  }
  if (job.state === JobState.ACTIVE) {
    job.cancelReason ??= reason ?? '';
    return 'requested';
  }
  detach(state, job);
  cancelJob(state, job, reason ?? '', now);
  return 'cancelled';
}
