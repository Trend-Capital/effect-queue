import { Effect } from 'effect';

/** The least time between two claims while a rate limit holds the queue. */
const RECHECK_MS = 100;

/**
 * Waits until a rate limit of the queue lets jobs be claimed, or may have changed.
 *
 * A waiter returns for every job that is added, and each of those would cost a claim that is refused. So this waits a moment
 * before it listens, which is also how late it can notice a change. It stops listening a moment before the time, because a
 * store may end a wait late: Redis looks for timeouts ten times a second.
 */
export function awaitRateLimit<E>(
  listen: (timeoutMs: number) => Effect.Effect<void, E>,
  retryInMs: number,
  blockTimeoutMs: number,
): Effect.Effect<void, E> {
  return retryInMs <= 3 * RECHECK_MS
    ? Effect.sleep(retryInMs)
    : Effect.andThen(Effect.sleep(RECHECK_MS), listen(Math.min(blockTimeoutMs, retryInMs - 2 * RECHECK_MS)));
}
