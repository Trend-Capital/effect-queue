import type { StoredLimits } from './contract/limits.type.ts';

/** What a queue remembers for its rate limits. All zero at first. */
export type RateState = {
  /** No job is claimed before then. */
  readonly stoppedUntil: number;
  /** When the current window of the stored rate began, and the claims made in it. */
  readonly startedAt: number;
  readonly count: number;
  /**
   * For a lane: when that window is over by the rates it was counted for. A longer rate that is set later does not make it
   * longer, because a store may have forgotten the lane by then.
   */
  readonly endsAt?: number | undefined;
};

/** The current window of a rate if `now` is in it, or else a new one. The Redis scripts do the same. */
export function windowAt(rate: StoredLimits['rate'], state: RateState, now: number): Omit<RateState, 'stoppedUntil'> {
  const isOpen = rate !== undefined && now >= state.startedAt && now < endOf(rate, state);
  return isOpen
    ? { startedAt: state.startedAt, count: state.count, endsAt: endOf(rate, state) }
    : { startedAt: now, count: 0 };
}

/** Counts a claim from a lane in the current window of its rate. */
export function countClaim(rate: NonNullable<StoredLimits['rate']>, state: RateState, now: number): RateState {
  const { count, endsAt = now + rate.durationMs, startedAt } = windowAt(rate, state, now);
  return { stoppedUntil: state.stoppedUntil, startedAt, count: count + 1, endsAt };
}

/** When nothing is left of the stop of a lane and the window of its rate. */
export function restEndsAt({ count, endsAt = 0, stoppedUntil }: RateState): number {
  return Math.max(stoppedUntil, count === 0 ? 0 : endsAt);
}

function endOf(rate: NonNullable<StoredLimits['rate']>, { endsAt = Infinity, startedAt }: RateState): number {
  return Math.min(startedAt + rate.durationMs, endsAt);
}

/** Milliseconds until the queue's rate limits let a job be claimed: 0 if they do now. */
export function rateLimitDelay({ rate }: StoredLimits, state: RateState, now: number): number {
  const stop = Math.max(0, state.stoppedUntil - now);
  const { count, endsAt = now } = windowAt(rate, state, now);
  return rate === undefined || count < rate.max ? stop : Math.max(stop, endsAt - now);
}

/** How many jobs a queue may claim now, with `active` of them running. Only if its rate limits do not refuse. */
export function roomFor({ concurrency = Infinity, rate }: StoredLimits, state: RateState, active: number, now: number) {
  return Math.min(concurrency - active, rate === undefined ? Infinity : rate.max - windowAt(rate, state, now).count);
}
