import type { LimitOperations } from '../contract/limits.type.ts';
import { rateLimitDelay } from '../limits.util.ts';
import { isReady, nextDueOf, NO_RATE_STATE, stopClaims, wake } from './internal.memory.ts';
import type { MemoryInternals, MemoryQueue } from './internal.memory.ts';
import { placeLane, waitingLanes } from './lane-ring.memory.ts';

export function limitOperations({ withQueue }: MemoryInternals): LimitOperations {
  return {
    setLimits: (name, limits) =>
      withQueue(name, (state, now) => {
        const { perLane = {}, ...own } = limits;
        // Without any for its lanes, it reads as if they had never been set.
        state.limits = { ...own, ...((perLane.concurrency ?? perLane.rate) === undefined ? {} : { perLane }) };
        if (limits.rate === undefined) {
          state.rate = { ...state.rate, startedAt: 0, count: 0 };
        }
        state.lanes.limits = perLane;
        for (const lane of waitingLanes(state.lanes)) {
          placeLane(state.lanes, lane, now);
        }
        wakeIfAny(state);
      }),
    getLimits: (name) => withQueue(name, (state) => state.limits),
    rateLimit: (name, durationMs) => withQueue(name, (state, now) => stopClaims(state, durationMs, now)),
    getRateLimitDelay: (name) => withQueue(name, (state, now) => rateLimitDelay(state.limits, state.rate, now)),
    clearRateLimit: (name) =>
      withQueue(name, (state) => {
        state.rate = NO_RATE_STATE;
        wakeIfAny(state);
      }),
  };
}

function wakeIfAny(state: MemoryQueue): void {
  if (isReady(state) || nextDueOf(state) !== undefined) {
    wake(state);
  }
}
