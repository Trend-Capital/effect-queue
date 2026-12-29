import type { Effect } from 'effect';
import type { Limiter, QueueBackendError } from '../queue-backend.service.ts';

/** Limits that are stored with a queue and hold across every worker. What is left out is not limited. */
export type StoredLimits = {
  /** The most jobs of the queue that are ACTIVE at once. */
  readonly concurrency?: number | undefined;
  readonly rate?: Limiter | undefined;
  /** What holds for each lane that has no limits of its own. See `LaneOperations`. */
  readonly perLane?: Omit<StoredLimits, 'perLane'> | undefined;
};

export type LimitOperations = {
  /**
   * Replaces the queue's limits, and wakes the workers that the old ones held up. Jobs that are ACTIVE stay so, and count
   * for the new limits. So do the claims made in the current window of the rate. A claim that is under way as a queue gets its
   * first limits may go by there being none.
   *
   * A claim gets no more than what every limit has room for: these, a stop by `rateLimit`, and its own `limiter`.
   */
  readonly setLimits: (queue: string, limits: StoredLimits) => Effect.Effect<void, QueueBackendError>;

  readonly getLimits: (queue: string) => Effect.Effect<StoredLimits, QueueBackendError>;

  /** Stops all claims for `durationMs` from now. A stop that ends later stays as it is. */
  readonly rateLimit: (queue: string, durationMs: number) => Effect.Effect<void, QueueBackendError>;

  /**
   * How long until neither a stop nor the stored rate holds back a claim, in milliseconds: 0 if none does now. It says
   * nothing of pausing, the concurrency, or the `limiter` that a claim brings.
   */
  readonly getRateLimitDelay: (queue: string) => Effect.Effect<number, QueueBackendError>;

  /** Ends a stop, starts the window of the stored rate afresh, and wakes the workers that they held up. */
  readonly clearRateLimit: (queue: string) => Effect.Effect<void, QueueBackendError>;
};
