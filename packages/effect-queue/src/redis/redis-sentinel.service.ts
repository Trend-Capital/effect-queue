import { Effect, Layer } from 'effect';
import { Redis } from 'effect/persistence';
import { ANSWER_TIMEOUT, makeNodes, nameOf, parseAddress, redisError } from './node.redis.ts';
import type { ConnectRedis } from './node.redis.ts';
import { firstToAnswer, makeFailover } from './redis-failover.redis.ts';

/** How often a sentinel is asked for the primary. The answer comes from its memory. */
const POLL_MS = 1_000;

export type RedisSentinelOptions = {
  /** Every sentinel as `host:port`. */
  readonly sentinels: ReadonlyArray<string>;
  /** The name that the sentinels have for the primary, as in `sentinel monitor <name> ...`. */
  readonly name: string;
  /** The client for the primary, at the address that the sentinels give. */
  readonly connect: ConnectRedis;
  /** The client for a sentinel, if it has other credentials than the primary. Defaults to `connect`. */
  readonly connectSentinel?: ConnectRedis | undefined;
};

/** Effect's `Redis` service on the primary that Redis Sentinel names. It goes over to the new one after a failover. */
export function layer({
  connect,
  connectSentinel = connect,
  name,
  sentinels,
}: RedisSentinelOptions): Layer.Layer<Redis.Redis, Redis.RedisError> {
  return Layer.effect(
    Redis.Redis,
    Effect.gen(function* () {
      const nodes = makeNodes(connectSentinel, yield* Effect.scope);
      const candidates = sentinels.map((sentinel) => parseAddress(sentinel));

      const locate = firstToAnswer(
        candidates,
        (address) =>
          Effect.gen(function* () {
            const node = yield* nodes.get(address);
            const reply = yield* node.redis
              .send<readonly [host: string, port: string] | null>('SENTINEL', 'GET-MASTER-ADDR-BY-NAME', name)
              .pipe(
                // Also if it is too long without an answer, which ends this from outside: the connection may be dead.
                Effect.onError(() => nodes.drop(node)),
              );
            if (reply === null) {
              return yield* redisError(`The sentinel at ${nameOf(address)} knows no primary named "${name}"`);
            }
            return { host: reply[0], port: Number(reply[1]) };
          }),
        ANSWER_TIMEOUT,
        'No sentinel answered',
      );
      return yield* makeFailover({ connect, locate, intervalMs: POLL_MS });
    }),
  );
}
