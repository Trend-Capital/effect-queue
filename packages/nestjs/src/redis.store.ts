import { layer as clientLayer } from '@effect/platform-node/NodeRedis';
import type { QueueBackend } from '@trendcapital/effect-queue';
import { RedisBackend, RedisCluster, RedisEndpoint, RedisRelay, RedisSentinel } from '@trendcapital/effect-queue/redis';
import type { RelayStore } from '@trendcapital/effect-queue/relay';
import { Layer } from 'effect';

type ClientOptions = NonNullable<Parameters<typeof clientLayer>[0]>;

/**
 * What `createClient` of `redis` takes, such as `url`, `password` or `socket`. With `cluster` or `sentinel` it is for each server
 * but for its address. And besides:
 */
export type RedisConnectionOptions = ClientOptions & {
  /** For a Redis Cluster: some of its servers, as `host:port`. The others are found through them. */
  readonly cluster?: ReadonlyArray<string> | undefined;
  /** For Redis with sentinels: all of them, as `host:port`, and what they call the primary. */
  readonly sentinel?:
    | {
        readonly nodes: ReadonlyArray<string>;
        readonly name: string;
        /** What the sentinels themselves ask for, if they do. The other options are only for the primary. */
        readonly username?: string | undefined;
        readonly password?: string | undefined;
      }
    | undefined;
  /**
   * Whether the address leads to another server after a failover, as those of managed services do. A client that is not told so can
   * stay with the old one, which refuses every job.
   */
  readonly hasFailover?: boolean | undefined;
};

/** Those of the connection, and those of `RedisBackend`: `prefix`, prepended to every key and `eq` by default, and `hashTag`. */
export type RedisStoreOptions = RedisConnectionOptions & RedisBackend.RedisBackendOptions;

export type RedisRelayStoreOptions = RedisConnectionOptions & RedisRelay.RedisRelayOptions;

/**
 * Each worker that waits for a job holds a connection, and so does each queue with an `@OnQueueEvent`. They are opened when they
 * are needed. The default of the client is 10, and an app with more workers than that would wait for ever.
 */
const MAX_CONNECTIONS = 100;

/** Queues in Redis: `EffectQueueModule.forRoot({ backend: redis({ url: 'redis://localhost:6379' }) })`. */
export function redis({
  hashTag,
  isCluster,
  prefix,
  ...options
}: RedisStoreOptions): Layer.Layer<QueueBackend, unknown> {
  return Layer.provide(RedisBackend.layer({ hashTag, isCluster, prefix }), client(options));
}

/** A relay over Redis 7 or later: `RelayModule.forRoot({ store: redisRelay({ url: 'redis://localhost:6379' }) })`. */
export function redisRelay({ prefix, ...options }: RedisRelayStoreOptions): Layer.Layer<RelayStore, unknown> {
  return Layer.provide(RedisRelay.layer({ prefix }), client(options));
}

function client({ cluster, hasFailover = false, sentinel, ...given }: RedisConnectionOptions) {
  const options: ClientOptions = { ...given, maxConnections: given.maxConnections ?? MAX_CONNECTIONS };
  if (cluster !== undefined) {
    return RedisCluster.layer({ nodes: cluster, connect: connectWith(options) });
  }
  if (sentinel !== undefined) {
    const { name, nodes, password, username } = sentinel;
    const connectSentinel = connectWith({ ...(username && { username }), ...(password && { password }) });
    return RedisSentinel.layer({ sentinels: nodes, name, connect: connectWith(options), connectSentinel });
  }
  const connect = clientLayer(options);
  return hasFailover ? RedisEndpoint.layer({ connect }) : connect;
}

/** Makes the client of one server. */
function connectWith({ socket, ...options }: ClientOptions) {
  return ({ host, port }: { readonly host: string; readonly port: number }) =>
    clientLayer({ ...options, socket: { ...socket, host, port } as ClientOptions['socket'] & object });
}
