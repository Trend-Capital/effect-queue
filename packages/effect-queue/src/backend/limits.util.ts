import type { StoredLimits } from './contract/limits.type.ts';

/** What a queue remembers for its rate limits. All zero at first. */
export type RateState = {
  /** No job is claimed before then. */
  readonly stoppedUntil: number;
  /** When the current window of the stored rate began, and the claims made in it. */
  readonly startedAt: number;
  readonly count: number;
};

/** The current window of a rate if `now` is in it, or else a new one. The Redis scripts do the same. */
export function windowAt(rate: StoredLimits['rate'], state: RateState, now: number): Omit<RateState, 'stoppedUntil'> {
  const isOpen = rate !== undefined && now >= state.startedAt && now < state.startedAt + rate.durationMs;
  return isOpen ? { startedAt: state.startedAt, count: state.count } : { startedAt: now, count: 0 };
}

/** Milliseconds until the queue's rate limits let a job be claimed: 0 if they do now. */
export function rateLimitDelay({ rate }: StoredLimits, state: RateState, now: number): number {
  const stop = Math.max(0, state.stoppedUntil - now);
  const { count, startedAt } = windowAt(rate, state, now);
  return rate === undefined || count < rate.max ? stop : Math.max(stop, startedAt + rate.durationMs - now);
}

/** How many jobs a queue may claim now, with `active` of them running. Only if its rate limits do not refuse. */
export function roomFor({ concurrency = Infinity, rate }: StoredLimits, state: RateState, active: number, now: number) {
  return Math.min(concurrency - active, rate === undefined ? Infinity : rate.max - windowAt(rate, state, now).count);
}
