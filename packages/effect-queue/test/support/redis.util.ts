import { BunRedis } from '@effect/platform-bun';
import { NodeRedis } from '@effect/platform-node';
import { Layer } from 'effect';
import type { Redis } from 'effect/persistence';
import * as RedisBackend from '../../src/backend/redis.backend.ts';

export const REDIS_URL = process.env['REDIS_URL'] ?? 'redis://localhost:56390';

/** The same backend over each Redis client, to prove the client is swappable. */
export const REDIS_BACKENDS = {
  BunRedis: RedisBackend.layer().pipe(Layer.provide(BunRedis.layer({ url: REDIS_URL }))),
  NodeRedis: RedisBackend.layer().pipe(Layer.provide(NodeRedis.layer({ url: REDIS_URL }))),
} as const;

/** Each Redis client on its own, for tests that build a backend themselves or need `Redis.Redis` next to it. */
export const REDIS_CLIENTS: Record<string, (url?: string) => Layer.Layer<Redis.Redis, unknown>> = {
  BunRedis: (url = REDIS_URL) => BunRedis.layer({ url }),
  NodeRedis: (url = REDIS_URL) => NodeRedis.layer({ url }),
};

/**
 * A logical database nothing else uses. Tests that kill connections connect here, so `killRedisConnections` only
 * ever hits their own.
 */
export const REDIS_ISOLATED_DB = 7;
export const REDIS_ISOLATED_URL = `${REDIS_URL.replace(/\/\d*$/, '')}/${REDIS_ISOLATED_DB}`;

/** Kills every connection that has `db` selected, from a connection of its own. Returns how many it killed. */
export async function killRedisConnections(db: number = REDIS_ISOLATED_DB): Promise<number> {
  const control = new Bun.RedisClient(REDIS_URL);
  try {
    const clients = String(await control.send('CLIENT', ['LIST']));
    const ids = clients
      .split('\n')
      .filter((line) => line.includes(` db=${db} `))
      .flatMap((line) => /(?:^|\s)id=(\d+)/.exec(line)?.[1] ?? []);
    for (const id of ids) {
      await control.send('CLIENT', ['KILL', 'ID', id]);
    }
    return ids.length;
  } finally {
    control.close();
  }
}
