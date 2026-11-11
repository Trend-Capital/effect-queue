import { BunRedis } from '@effect/platform-bun';
import { NodeRedis } from '@effect/platform-node';
import { Layer } from 'effect';
import * as RedisBackend from '../../src/backend/redis.backend.ts';

export const REDIS_URL = process.env['REDIS_URL'] ?? 'redis://localhost:56390';

/** The same backend over each Redis client, to prove the client is swappable. */
export const REDIS_BACKENDS = {
  BunRedis: RedisBackend.layer().pipe(Layer.provide(BunRedis.layer({ url: REDIS_URL }))),
  NodeRedis: RedisBackend.layer().pipe(Layer.provide(NodeRedis.layer({ url: REDIS_URL }))),
} as const;
