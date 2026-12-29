import { BunRedis } from '@effect/platform-bun';
import { NodeRedis } from '@effect/platform-node';
import { Effect, Layer } from 'effect';
import { Redis } from 'effect/persistence';
import { connect, createServer } from 'node:net';
import type { AddressInfo, Socket } from 'node:net';
import * as RedisBackend from '../../src/backend/redis.backend.ts';
import type { ConnectRedis } from '../../src/redis/node.redis.ts';
import * as RedisCluster from '../../src/redis/redis-cluster.service.ts';
import * as RedisSentinel from '../../src/redis/redis-sentinel.service.ts';

export const REDIS_URL = process.env['REDIS_URL'] ?? 'redis://localhost:56390';

/** What `REDIS_URL` is one server of, when `scripts/redis-systems.ts` runs these tests on another system than plain Redis. */
export const REDIS_TOPOLOGY = process.env['REDIS_TOPOLOGY'] ?? 'single';

export const isCluster = REDIS_TOPOLOGY === 'cluster';
/** Whether a script can only use keys of one hash slot. That is so on Dragonfly too, as we advise to run it. */
export const hasSlots = isCluster || process.env['REDIS_HAS_SLOTS'] === '1';
/** Whether tests can put a proxy before the server, or use a numbered database. */
export const hasOneRedis = REDIS_TOPOLOGY === 'single';

/** The same clients for a server by its address, as `RedisCluster` and `RedisSentinel` take them. */
export const REDIS_CONNECTORS: Record<string, ConnectRedis> = {
  BunRedis: ({ host, port }) => BunRedis.layer({ url: `redis://${host}:${port}` }),
  NodeRedis: ({ host, port }) => NodeRedis.layer({ url: `redis://${host}:${port}` }),
};

/** Each Redis client on its own, for tests that build a backend themselves or need `Redis.Redis` next to it. */
export const REDIS_CLIENTS: Record<string, (url?: string) => Layer.Layer<Redis.Redis, unknown>> = {
  BunRedis: (url) => clientOf('BunRedis', url),
  NodeRedis: (url) => clientOf('NodeRedis', url),
};

/** Dies when a script declares no key: a cluster would not know which server to send it to. */
const declaring = (client: Layer.Layer<Redis.Redis, unknown>) => {
  const check = <C extends Pick<Redis.Connection, 'eval'>>(redis: C): C => ({
    ...redis,
    eval: ((script: Parameters<C['eval']>[0]) => {
      const run = redis.eval(script);
      return (...params: Parameters<typeof run>) =>
        script.numberOfKeys(...params) > 0
          ? run(...params)
          : Effect.die(new Error(`Declare the prefix as the key of this script:\n${script.lua.slice(-500)}`));
    }) as C['eval'],
  });
  return Layer.effect(
    Redis.Redis,
    Effect.map(Effect.service(Redis.Redis), (redis) => ({
      ...check(redis),
      reserve: Effect.map(redis.reserve, check),
    })),
  ).pipe(Layer.provideMerge(client));
};

function clientOf(name: 'BunRedis' | 'NodeRedis', url?: string): Layer.Layer<Redis.Redis, unknown> {
  return declaring(connectTo(name, url));
}

function connectTo(name: 'BunRedis' | 'NodeRedis', url = REDIS_URL): Layer.Layer<Redis.Redis, unknown> {
  // A test with a URL of its own is about the connection to one server.
  if (url === REDIS_URL) {
    const connect = REDIS_CONNECTORS[name]!;
    const { host } = new URL(url);
    switch (REDIS_TOPOLOGY) {
      case 'cluster':
        return RedisCluster.layer({ nodes: [host], connect });
      case 'sentinel':
        return RedisSentinel.layer({ sentinels: [host], name: 'main', connect });
      default:
    }
  }
  return name === 'BunRedis' ? BunRedis.layer({ url }) : NodeRedis.layer({ url });
}

/** Where scripts can only use one slot, the queues of a test share one, because of the flows between them. */
export const redisBackend = (options: RedisBackend.RedisBackendOptions = {}) =>
  RedisBackend.layer({ ...options, ...(hasSlots ? { hashTag: tagOf, isCluster: true } : {}) });

const backendOver = (client: Layer.Layer<Redis.Redis, unknown>) => redisBackend().pipe(Layer.provide(client));

/** What the keys of a queue begin with. */
export const keyPrefix = (queue: string, prefix = 'eq') =>
  hasSlots ? `${prefix}:{${tagOf(queue)}}{${queue}}:` : `${prefix}:{${queue}}:`;

/**
 * `uniqueQueueName` puts a UUID in the name, and queues that are named after another one have the same. The flows of some
 * specs are over queues with nothing in common, so those run with one tag for all.
 */
function tagOf(queue: string): string {
  return process.env['REDIS_HASH_TAG'] ?? /[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}/.exec(queue)?.[0] ?? 'test';
}

/** The same backend over each Redis client, to prove the client is swappable. */
export const REDIS_BACKENDS = {
  BunRedis: backendOver(clientOf('BunRedis')),
  NodeRedis: backendOver(clientOf('NodeRedis')),
} as const;

/** Counts the scripts a backend runs, and can hold one up or fail it. */
export type Probe = {
  scripts: number;
  before: Effect.Effect<void, Redis.RedisError>;
};

export function probedRedis(probe: Probe): Layer.Layer<Redis.Redis, never, Redis.Redis> {
  return Layer.effect(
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
}

export function probedBackend(client: Layer.Layer<Redis.Redis, unknown>, probe: Probe) {
  return redisBackend().pipe(Layer.provide(probedRedis(probe)), Layer.provide(client));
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
    const proxied = new URL(target);
    proxied.hostname = '127.0.0.1';
    proxied.port = String((server.address() as AddressInfo).port);
    return {
      url: proxied.href,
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
