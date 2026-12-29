import type { Effect } from 'effect';
import type { QueueBackendError } from '../queue-backend.service.ts';

export type WakeOperations = {
  /**
   * Wakes a waiting worker if the queue has jobs that are ready or delayed. A store may tell only one waiter of new
   * work, or of the next due time. So a worker that was told and will not claim, because it was paused, is full or
   * stops, passes that on.
   */
  readonly wake: (queue: string) => Effect.Effect<void, QueueBackendError>;
};
