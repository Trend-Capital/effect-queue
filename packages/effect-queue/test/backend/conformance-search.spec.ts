import { describe, expect, it } from '@effect/vitest';
import { Effect, Layer } from 'effect';
import { Redis } from 'effect/persistence';
import { SqlClient } from 'effect/sql';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import * as RedisBackend from '../../src/backend/redis.backend.ts';
import { searchConformance } from '../../src/testing/conformance/search.conformance.ts';
import { makeSuite } from '../../src/testing/conformance/suite.util.ts';
import { POSTGRES_CLIENT } from '../support/postgres.util.ts';
import { REDIS_CLIENTS } from '../support/redis.util.ts';

type Store = {
  readonly layer: Layer.Layer<QueueBackend | Redis.Redis | SqlClient.SqlClient, unknown>;
  /** How many entries the store's own index has for a queue. */
  readonly countEntries: (queue: string) => Effect.Effect<number, unknown, Redis.Redis | SqlClient.SqlClient>;
};

// Each store with its client next to it, to look at what it stored. A test only asks for the client it has.
const STORES = {
  memory: { layer: MemoryBackend.layer, countEntries: undefined },
  ...Object.fromEntries(
    Object.entries(REDIS_CLIENTS).map(([name, makeClient]) => [
      name,
      { layer: RedisBackend.layer().pipe(Layer.provideMerge(makeClient())), countEntries: countRedisEntries },
    ]),
  ),
  postgres: {
    layer: PostgresBackend.layer().pipe(Layer.provideMerge(POSTGRES_CLIENT)),
    countEntries: countPostgresEntries,
  },
} as unknown as Record<string, Omit<Store, 'countEntries'> & Partial<Pick<Store, 'countEntries'>>>;

for (const [name, { countEntries, layer }] of Object.entries(STORES)) {
  searchConformance(makeSuite(name, layer, { describe, expect, it }), countEntries);
}

function indexKeys(queue: string) {
  return Effect.flatMap(Effect.service(Redis.Redis), (redis) =>
    redis.send<ReadonlyArray<string>>('KEYS', `eq:{${queue}}:index:*`),
  );
}

function countRedisEntries(queue: string) {
  return Effect.gen(function* () {
    const redis = yield* Redis.Redis;
    const sizes = yield* Effect.forEach(yield* indexKeys(queue), (key) => redis.send<number>('ZCARD', key));
    return sizes.reduce((sum, size) => sum + size, 0);
  });
}

function countPostgresEntries(queue: string) {
  return Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const [row] = yield* sql<{ readonly count: bigint }>`SELECT count(*) AS count FROM eq_index WHERE queue = ${queue}`;
    return Number(row?.count);
  });
}
