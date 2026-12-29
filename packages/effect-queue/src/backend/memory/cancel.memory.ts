import { JobState } from '../../job/job.type.ts';
import type { CancelOperations, CancelResult } from '../contract/cancel.type.ts';
import { packCancel } from '../link.util.ts';
import {
  cancelJob,
  descendantsOf,
  detach,
  detachJobs,
  isCarriedOver,
  liveKey,
  placeDue,
  release,
} from './internal.memory.ts';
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
        const jobs = [{ state, job }, ...(children ? descendantsOf(state, job) : [])];
        detachJobs(
          jobs.filter((each) => isIdle(each.job)),
          now,
        );
        // From the top, so that a parent is not failed by the children that are cancelled with it.
        const [result = 'not-found'] = jobs.map((each) => cancel(each.state, each.job, reason, now));
        return result;
      }),

    cancelByDeduplication: (name, key, { reason }) =>
      withQueue(name, (state, now) => {
        const job = state.jobs.get(liveKey(state, key, now)?.jobId ?? '');
        // A throttle key outlives its job, whose id may belong to another job by now.
        if (job?.deduplicationId !== key) {
          return 'not-found';
        }
        if (isIdle(job)) {
          detach(state, job, now);
        }
        return cancel(state, job, reason, now);
      }),

    getCancelRequests: (name) =>
      withQueue(name, (state) => [...state.active].filter((id) => state.jobs.get(id)?.cancelReason !== undefined)),
  };
}

/** Whether a cancellation ends the job at once. */
function isIdle(job: StoredJob): boolean {
  return job.finishedAt === undefined && job.state !== JobState.ACTIVE;
}

/** Cancels a job, which is in no list any more if it is idle. */
function cancel(state: MemoryQueue, job: StoredJob, reason: string | undefined, now: number): CancelResult {
  if (job.finishedAt !== undefined) {
    return 'finished';
  }
  if (isCarriedOver(state, job)) {
    release(state, job, now);
    detach(state, job, now);
    job.progress = packCancel(reason ?? '');
    placeDue(state, job, 0, now);
    return 'requested';
  }
  if (job.state === JobState.ACTIVE) {
    job.cancelReason ??= reason ?? '';
    return 'requested';
  }
  cancelJob(state, job, reason ?? '', now);
  return 'cancelled';
}
