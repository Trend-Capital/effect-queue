import type { Effect } from 'effect';
import type { QueueBackendError } from '../queue-backend.service.ts';
import type { StoredLimits } from './limits.type.ts';

/**
 * A lane holds the waiting jobs that were dispatched with the same `StoredJobOptions.lane`. Claims serve the lanes in
 * turn:
 *
 * - A claim takes one job from the lane whose turn it is, and the lane goes behind all others. A claim of several jobs
 *   does that several times.
 * - The jobs without a lane take their turn together, as one lane more. It keeps its place while it is empty.
 * - A lane that had no job that may run goes behind all others once it has one: when its first job is due, or when a limit,
 *   a stop or a pause holds it back no longer. One that time holds back takes its place at the next claim, or when anything
 *   happens to its jobs before that. Changing a waiting job leaves the place of its lane as it is.
 * - Inside a lane, jobs go by their priority and age, like those of a queue without lanes. Between lanes neither counts.
 *
 * So once a lane has a job that may run, no other lane is served twice before it is served.
 *
 * What a lane has of its own, its limits, pause, stop and the window of its rate, holds next to what the queue has. A claim
 * must not look again at a lane that is held back before it can have room, and nothing may stay stored of a lane that has
 * no jobs, limits or pause, once its stop and window are over. So a window is never longer than by the rate it was counted for:
 * a longer one holds from the next window on, a shorter one at once.
 */
export type LaneOperations = {
  /**
   * Gives a lane limits of its own, as a whole, in place of `StoredLimits.perLane`. `{}` is no limit at all, and undefined
   * goes back to those of all lanes. Wakes the workers that the old ones held up.
   */
  readonly setLaneLimits: (
    queue: string,
    lane: string,
    limits: StoredLaneLimits | undefined,
  ) => Effect.Effect<void, QueueBackendError>;

  /** Lets no job of the lane be claimed until `resumeLane`. Dispatches and running jobs go on. */
  readonly pauseLane: (queue: string, lane: string) => Effect.Effect<void, QueueBackendError>;
  readonly resumeLane: (queue: string, lane: string) => Effect.Effect<void, QueueBackendError>;

  /** `rateLimit` for one lane. A stop that ends later stays as it is. */
  readonly rateLimitLane: (queue: string, lane: string, durationMs: number) => Effect.Effect<void, QueueBackendError>;
  /** Ends a stop of the lane, and starts the window of its rate afresh. */
  readonly clearLaneRateLimit: (queue: string, lane: string) => Effect.Effect<void, QueueBackendError>;

  /** What there is of a lane. One that was never used has no jobs, and nothing of its own. */
  readonly getLane: (queue: string, lane: string) => Effect.Effect<StoredLane, QueueBackendError>;

  /**
   * The lanes that have waiting jobs, by name in the order of its code points: up to `limit` that come after `after`. A lane
   * that has jobs from the first page to the last is on exactly one of them.
   */
  readonly listLanes: (
    queue: string,
    page: { readonly after?: string | undefined; readonly limit: number },
  ) => Effect.Effect<ReadonlyArray<StoredLane>, QueueBackendError>;
};

/** Limits that hold for one lane. */
export type StoredLaneLimits = Omit<StoredLimits, 'perLane'>;

export type StoredLane = {
  readonly lane: string;
  readonly waiting: number;
  readonly active: number;
  readonly isPaused: boolean;
  /** Its own, if it has any. */
  readonly limits: StoredLaneLimits | undefined;
  /** Milliseconds until neither a stop nor the rate that holds for the lane holds back a claim: 0 if none does now. */
  readonly rateLimitDelay: number;
};
