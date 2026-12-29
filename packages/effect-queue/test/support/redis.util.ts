import { BunRedis } from '@effect/platform-bun';
import { NodeRedis } from '@effect/platform-node';
import { Effect, Layer } from 'effect';
import { Redis } from 'effect/persistence';
import { connect, createServer } from 'node:net';
import type { AddressInfo, Socket } from 'node:net';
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

/** Counts the scripts a backend runs, and can hold one up or fail it. */
export type Probe = {
  scripts: number;
  before: Effect.Effect<void, Redis.RedisError>;
};

export function probedBackend(client: Layer.Layer<Redis.Redis, unknown>, probe: Probe) {
  const probed = Layer.effect(
    Redis.Redis,
    Effect.map(Effect.service(Redis.Redis), (redis) => ({
      ...redis,
      eval: ((script: Parameters<typeof redis.eval>[0]) => {
        const run = redis.eval(script);
        return (...args: Parameters<typeof run>) =>
          Effect.suspend(() => {
            probe.scripts++;
            return Effect.andThen(probe.before, run(...args));
          });
      }) as typeof redis.eval,
    })),
  );
  return RedisBackend.layer().pipe(Layer.provide(probed), Layer.provide(client));
}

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

/**
 * A TCP proxy to the test Redis. `silence` makes the connections open at that moment go quiet without closing them, as
 * when a host behind a load balancer disappears; later ones work.
 */
export const makeRedisProxy = Effect.acquireRelease(
  Effect.promise(async () => {
    const target = new URL(REDIS_URL);
    const open = new Map<Socket, Socket>();
    const server = createServer((client) => {
      const redis = connect(Number(target.port || 6379), target.hostname);
      open.set(client, redis);
      client.pipe(redis).pipe(client, { end: false });
      client.on('close', () => {
        open.delete(client);
        redis.destroy();
      });
      client.on('error', () => client.destroy());
      redis.on('error', () => client.destroy());
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    return {
      url: `redis://127.0.0.1:${(server.address() as AddressInfo).port}`,
      /** Silences every open connection but the first `except`. Returns how many. */
      silence: (except: number): number => {
        const silenced = [...open].slice(except);
        for (const [client, redis] of silenced) {
          client.unpipe(redis);
          client.resume();
          redis.destroy();
        }
        return silenced.length;
      },
      close: () => {
        server.close();
        for (const client of open.keys()) {
          client.destroy();
        }
      },
    };
  }),
  (proxy) => Effect.sync(proxy.close),
);
