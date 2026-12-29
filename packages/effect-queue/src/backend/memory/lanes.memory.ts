import type { LaneOperations, StoredLane } from '../contract/lanes.type.ts';
import { rateLimitDelay } from '../limits.util.ts';
import { compareCodePoints } from '../schedule.util.ts';
import { NO_RATE_STATE, stoppedFor, wake } from './internal.memory.ts';
import type { MemoryInternals, MemoryQueue } from './internal.memory.ts';
import { laneOf, limitsOf, placeLane, waitingLanes } from './lane-ring.memory.ts';
import type { MemoryLane } from './lane-ring.memory.ts';

export function laneOperations({ withQueue }: MemoryInternals): LaneOperations {
  /** Changes what a lane has of its own, and wakes a worker if that lets it go on, now or later. */
  const change = (queue: string, name: string, f: (lane: MemoryLane, now: number) => void) =>
    withQueue(queue, (state, now) => {
      const lane = laneOf(state.lanes, name, now);
      f(lane, now);
      if (placeLane(state.lanes, lane, now) || lane.heldUntil !== undefined) {
        wake(state);
      }
    });

  return {
    setLaneLimits: (queue, name, limits) =>
      change(queue, name, (lane) => {
        lane.limits = limits;
      }),
    pauseLane: (queue, name) =>
      change(queue, name, (lane) => {
        lane.isPaused = true;
      }),
    resumeLane: (queue, name) =>
      change(queue, name, (lane) => {
        lane.isPaused = false;
      }),
    rateLimitLane: (queue, name, durationMs) =>
      change(queue, name, (lane, now) => {
        lane.rate = stoppedFor(lane.rate, durationMs, now);
      }),
    clearLaneRateLimit: (queue, name) =>
      change(queue, name, (lane) => {
        lane.rate = NO_RATE_STATE;
      }),
    getLane: (queue, name) => withQueue(queue, (state, now) => describeLane(state, name, now)),
    listLanes: (queue, { after = '', limit }) =>
      withQueue(queue, (state, now) =>
        waitingLanes(state.lanes)
          .filter(({ name }) => compareCodePoints(name, after) > 0)
          .slice(0, limit)
          .map(({ name }) => describeLane(state, name, now)),
      ),
  };
}

function describeLane({ lanes }: MemoryQueue, name: string, now: number): StoredLane {
  const lane = lanes.byName.get(name);
  return {
    lane: name,
    waiting: lane?.waiting.length ?? 0,
    active: lane?.active ?? 0,
    isPaused: lane?.isPaused ?? false,
    limits: lane?.limits,
    rateLimitDelay: rateLimitDelay(limitsOf(lanes, lane), lane?.rate ?? NO_RATE_STATE, now),
  };
}
