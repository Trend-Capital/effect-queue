import { JobState } from '../job/job.type.ts';
import type { JobCounts } from '../job/job.type.ts';

/** Queues read at once by a store that reads them one by one. */
export const QUEUE_READS = 16;

export function countsBy(count: (state: JobState) => number): JobCounts {
  return {
    [JobState.WAITING]: count(JobState.WAITING),
    [JobState.DELAYED]: count(JobState.DELAYED),
    [JobState.ACTIVE]: count(JobState.ACTIVE),
    [JobState.COMPLETED]: count(JobState.COMPLETED),
    [JobState.FAILED]: count(JobState.FAILED),
    [JobState.WAITING_CHILDREN]: count(JobState.WAITING_CHILDREN),
    [JobState.CANCELLED]: count(JobState.CANCELLED),
  };
}
