import type { LimitOperations } from '../contract/limits.type.ts';
import { rateLimitDelay } from '../limits.util.ts';
import { NO_RATE_STATE, stopClaims, wake } from './internal.memory.ts';
import type { MemoryInternals, MemoryQueue } from './internal.memory.ts';

export function limitOperations({ withQueue }: MemoryInternals): LimitOperations {
  return {
    setLimits: (name, limits) =>
      withQueue(name, (state) => {
        state.limits = limits;
        if (limits.rate === undefined) {
          state.rate = { ...state.rate, startedAt: 0, count: 0 };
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
  if (state.ready.length > 0 || state.delayed.length > 0) {
    wake(state);
  }
}
