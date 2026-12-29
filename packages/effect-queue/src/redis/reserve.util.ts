import { Effect } from 'effect';
import type { Redis } from 'effect/persistence';

/**
 * `Redis.reserve`, with a warning after five seconds. It waits for as long as the pool has no connection left, which is for
 * ever if workers and streams hold them all: a worker that waits here runs no job, and nothing else would say why.
 */
export function reserveConnection(redis: Redis.Redis['Service']): Redis.Redis['Service']['reserve'] {
  const warning = Effect.logWarning(
    'Waiting for a connection of its own to Redis. If Redis can be reached, `maxConnections` of the client is lower than ' +
      'the number of its workers, event streams and relays, and this one does nothing until another ends',
  );
  // oxlint-disable-next-line effecttsgo/race-first-with-sleep-to-timeout -- a timeout would give up the place in the line
  return Effect.raceFirst(redis.reserve, Effect.andThen(Effect.delay(warning, '5 seconds'), Effect.never));
}
