import type { Backoff } from './job.type.ts';

/**
 * Milliseconds to wait before retrying after the given attempt (1-based). `random` is in `[0, 1)`; jitter shortens
 * the delay by up to `jitter` of itself.
 */
export function backoffDelay(backoff: Backoff, attempt: number, random: number): number {
  const base = backoff.type === 'fixed' ? backoff.delay : backoff.delay * 2 ** Math.max(0, attempt - 1);
  const capped = backoff.maxDelay === undefined ? base : Math.min(base, backoff.maxDelay);
  const jitter = Math.min(Math.max(backoff.jitter ?? 0, 0), 1);
  return Math.round(capped * (1 - jitter * random));
}
