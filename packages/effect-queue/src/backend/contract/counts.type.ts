import type { Effect } from 'effect';
import type { QueueBackendError } from '../queue-backend.service.ts';

/** How many jobs ended, by the state they ended in. */
export type EndedCounts = { readonly completed: number; readonly failed: number; readonly cancelled: number };

/** What a store has of a queue's counts. */
export type StoredCounts = {
  /** The time of the store. */
  readonly now: number;
  readonly keepMs: number;
  /** When counting began. `total` has every job that ended since. */
  readonly since: number;
  readonly total: EndedCounts;
  /** From when on no minute was left out or deleted. */
  readonly completeFrom: number;
  /** The minutes in which a job ended, in any order. `minute` is the time in minutes since the epoch. */
  readonly minutes: ReadonlyArray<EndedCounts & { readonly minute: number }>;
};

export type CountOperations = {
  /**
   * Counts the jobs that end from now on, by the minute, and keeps each minute for `keepMs`. Undefined stops it and deletes
   * the counts. If the queue counts already, its counts stay, but for the minutes older than `keepMs`.
   *
   * A job counts in the transition that ends it, whoever ends it: a worker, the stalled sweep, a cancellation or a child
   * that fails it. It counts again if it is retried and ends again.
   */
  readonly keepMinuteCounts: (queue: string, keepMs: number | undefined) => Effect.Effect<void, QueueBackendError>;

  /** The counts, with the minutes of the last `lastMs`, or undefined if the queue does not count. */
  readonly getMinuteCounts: (
    queue: string,
    lastMs: number,
  ) => Effect.Effect<StoredCounts | undefined, QueueBackendError>;
};
