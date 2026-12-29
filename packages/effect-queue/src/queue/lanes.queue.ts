import { Effect } from 'effect';
import type { StoredLane } from '../backend/contract/lanes.type.ts';
import type { QueueBackend, QueueBackendError, QueueBackendShape } from '../backend/queue-backend.service.ts';
import type { QueueStore } from '../backend/queue-store.definition.ts';
import { checkLane, toLaneLimits } from './limits.queue.ts';
import type { InvalidLimitsError, LaneScope, StoredLaneLimits } from './limits.queue.ts';

/** What there is to know of a lane at a glance. */
export type LaneOverview = {
  readonly lane: string;
  readonly waiting: number;
  /** How many jobs of the lane run now. */
  readonly active: number;
  readonly isPaused: boolean;
  /** The limits that `setLimits` gave this lane. Undefined if `perLane` holds for it, or nothing does. */
  readonly limits: StoredLaneLimits | undefined;
  /** Milliseconds until `rateLimit` and the `rate` that holds for the lane let a job start: 0 if they do now. */
  readonly rateLimitDelay: number;
};

export type LanePageOptions = {
  /** Starts after this lane: the `next` of the page before. */
  readonly after?: string | undefined;
  /** Defaults to 100. */
  readonly limit?: number | undefined;
};

export type LanePage = {
  readonly lanes: ReadonlyArray<LaneOverview>;
  /** `after` of the next page, or undefined if this is the last one. */
  readonly next: string | undefined;
};

/** Pauses the queue, or one lane of it. */
export type PauseMethod<Store> = {
  (): Effect.Effect<void, QueueBackendError, Store>;
  (scope: LaneScope): Effect.Effect<void, QueueBackendError | InvalidLimitsError, Store>;
};

export type LaneMethods<Store = QueueBackend> = {
  /**
   * Lets no worker start a job of the queue until `resume`, or none of one lane: `pause({ lane })`. Jobs that run already go
   * on, and dispatches are stored. A lane stays paused also while it has no jobs.
   */
  readonly pause: PauseMethod<Store>;
  readonly resume: PauseMethod<Store>;
  /** Reads one lane. One that no job ever had is a lane without jobs. */
  readonly getLane: (lane: string) => Effect.Effect<LaneOverview, QueueBackendError, Store>;
  /** Lists the lanes that have waiting jobs, by name, a page at a time. */
  readonly listLanes: (page?: LanePageOptions) => Effect.Effect<LanePage, QueueBackendError, Store>;
};

const MAX_PAGE_SIZE = 1_000_000;

export function laneMethods<Store>({
  name: queue,
  store,
}: {
  readonly name: string;
  readonly store: QueueStore<Store>;
}): LaneMethods<Store> {
  const withBackend = <A, E>(f: (backend: QueueBackendShape) => Effect.Effect<A, E>) =>
    Effect.flatMap(Effect.service(store), f);

  function pause(): Effect.Effect<void, QueueBackendError, Store>;
  function pause(scope: LaneScope): Effect.Effect<void, QueueBackendError | InvalidLimitsError, Store>;
  function pause(scope?: LaneScope) {
    return scope === undefined
      ? withBackend((backend) => backend.pause(queue))
      : Effect.flatMap(checkLane(scope), (lane) => withBackend((backend) => backend.pauseLane(queue, lane)));
  }

  function resume(): Effect.Effect<void, QueueBackendError, Store>;
  function resume(scope: LaneScope): Effect.Effect<void, QueueBackendError | InvalidLimitsError, Store>;
  function resume(scope?: LaneScope) {
    return scope === undefined
      ? withBackend((backend) => backend.resume(queue))
      : Effect.flatMap(checkLane(scope), (lane) => withBackend((backend) => backend.resumeLane(queue, lane)));
  }

  return {
    pause,
    resume,
    getLane: (lane) =>
      Effect.map(
        withBackend((backend) => backend.getLane(queue, lane)),
        toLaneOverview,
      ),
    listLanes: ({ after, limit = 100 } = {}) => {
      const size = Math.min(MAX_PAGE_SIZE, Math.max(1, Math.floor(limit)));
      return Effect.map(
        withBackend((backend) => backend.listLanes(queue, { after, limit: size + 1 })),
        (stored) => {
          const page = stored.slice(0, size);
          return { lanes: page.map(toLaneOverview), next: stored.length > size ? page.at(-1)?.lane : undefined };
        },
      );
    },
  };
}

function toLaneOverview({ limits, ...lane }: StoredLane): LaneOverview {
  return { ...lane, limits: limits && toLaneLimits(limits) };
}
