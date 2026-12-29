import { Effect, Layer } from 'effect';
import { Redis } from 'effect/persistence';
import { makeFailover } from './redis-failover.redis.ts';

/** How often a connection is looked at, apart from when a command fails. */
const CHECK_MS = 30_000;

export type RedisEndpointOptions = {
  /** `BunRedis.layer` or `NodeRedis.layer` with the address of the primary. */
  readonly connect: Layer.Layer<Redis.Redis, unknown>;
};

/**
 * Effect's `Redis` service on an address that leads to another server after a failover, as managed services and proxies
 * offer it. An ordinary client can stay connected to the old primary, which refuses every write from then on. This one
 * connects anew when that happens, and sends what was refused again.
 */
export function layer({ connect }: RedisEndpointOptions): Layer.Layer<Redis.Redis, Redis.RedisError> {
  return Layer.effect(
    Redis.Redis,
    makeFailover({
      connect: () => connect,
      locate: Effect.succeed({ host: 'the endpoint', port: 0 }),
      intervalMs: CHECK_MS,
    }),
  );
}
