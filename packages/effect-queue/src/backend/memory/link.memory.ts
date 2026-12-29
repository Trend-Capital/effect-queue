import { JobState } from '../../job/job.type.ts';
import type { LinkOperations } from '../contract/link.type.ts';
import { claimStored, detach, toRecord } from './internal.memory.ts';
import type { MemoryInternals } from './internal.memory.ts';
import { joinActive } from './lane-ring.memory.ts';

export function linkOperations({ withQueue }: MemoryInternals): LinkOperations {
  return {
    claimJobs: (name, ids, { lockMs, token }) =>
      withQueue(name, (state, now) =>
        ids
          .flatMap((id) => state.jobs.get(id) ?? [])
          .filter((job) => job.state === JobState.WAITING || job.state === JobState.DELAYED)
          .map((job) => {
            detach(state, job, now);
            if (job.options.lane !== undefined) {
              joinActive(state.lanes, job.options.lane, now);
            }
            claimStored(state, job, { token, lockMs }, now);
            return toRecord(job);
          }),
      ),
  };
}
