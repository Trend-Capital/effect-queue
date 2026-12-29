import type { CopyOperations } from '../contract/copy.type.ts';
import { addJobs } from './internal.memory.ts';
import type { MemoryInternals } from './internal.memory.ts';

export function copyOperations({ withQueue }: MemoryInternals): CopyOperations {
  return {
    copyJob: (name, id, newId) =>
      withQueue(name, (state, now) => {
        const job = state.jobs.get(id);
        if (job === undefined) {
          return undefined;
        }
        const { data, indexed, metadata, options, priority } = job;
        const { '': jobName, ...fields } = indexed;
        const copy = { data, metadata, priority, index: Object.keys(fields), name: jobName, delayMs: 0 };
        return addJobs(
          state,
          [{ ...copy, id: newId, options: { ...options, schedule: undefined, startsBefore: undefined } }],
          now,
        )[0];
      }),
  };
}
