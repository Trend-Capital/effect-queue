import type { Effect } from 'effect';
import type { AddResult, QueueBackendError } from '../queue-backend.service.ts';

export type CopyOperations = {
  /**
   * Adds a job with the id `newId` that has the data, options, priority and metadata of the job `id`, whatever became of
   * that, and is found by the same searches. It is in line at once, as if it had just been dispatched: it holds no
   * deduplication key, and has no parent, children or schedule. As with `add`, an id that exists is a duplicate.
   * Undefined if there is no job to copy.
   */
  readonly copyJob: (
    queue: string,
    id: string,
    newId: string,
  ) => Effect.Effect<AddResult | undefined, QueueBackendError>;
};
