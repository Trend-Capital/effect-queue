import type { Effect } from 'effect';
import type { QueueBackendError } from '../queue-backend.service.ts';

/**
 * - `cancelled`: it was not running, and will not.
 * - `requested`: it is running. Its worker interrupts the handler within about a second, and however the run ends, the
 *   job ends cancelled.
 * - `finished`: it had completed, failed or been cancelled already.
 */
export type CancelResult = 'cancelled' | 'requested' | 'finished' | 'not-found';

export type CancelOptions = {
  /** Kept as the job's `failedReason`, and the detail of its `cancelled` event. */
  readonly reason?: string | undefined;
  /** Also cancels every unfinished job below this one in its flow, in the same atomic step. */
  readonly children?: boolean | undefined;
};

export type CancelOperations = {
  /**
   * Cancels a job. An active one gets a request that stays with it until its run ends: from then on every settlement of
   * it, and the stalled sweep, ends it as `CANCELLED`. The first request's reason is kept.
   *
   * A cancelled job is a finished one: its deduplication key is let go as when it fails, `removeOnCancel` says how long
   * it is kept, and its parent in a flow counts it as a child that failed.
   */
  readonly cancel: (
    queue: string,
    id: string,
    options: CancelOptions,
  ) => Effect.Effect<CancelResult, QueueBackendError>;

  /** Cancels the job that holds a deduplication key. */
  readonly cancelByDeduplication: (
    queue: string,
    deduplicationId: string,
    options: Pick<CancelOptions, 'reason'>,
  ) => Effect.Effect<CancelResult, QueueBackendError>;

  /**
   * The ids of the jobs that were asked to be cancelled while they ran, and may still run. Every busy worker asks once a
   * second, so it must cost next to nothing when there are none.
   */
  readonly getCancelRequests: (queue: string) => Effect.Effect<ReadonlyArray<string>, QueueBackendError>;
};
