import { PgClient } from '@effect/sql-pg';
import { Effect, Layer, Option, Redacted } from 'effect';
import type { Cause } from 'effect';
import { Redis } from 'effect/persistence';
import { SqlClient } from 'effect/sql';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import * as RedisBackend from '../../src/backend/redis.backend.ts';
import type { JobState } from '../../src/job/job.type.ts';
import { eventually } from './job-test.util.ts';
import { POSTGRES_URL } from './postgres.util.ts';
import { hasSlots, REDIS_CLIENTS } from './redis.util.ts';

export const newPrefix = () => `ln${crypto.randomUUID().slice(0, 8).replaceAll('-', '')}_`;

/** Removes what a store left behind, after everything that uses it has stopped. */
function redisAfterwards(prefix: string) {
  return Effect.gen(function* () {
    const redis = yield* Redis.Redis;
    yield* Effect.addFinalizer(() =>
      Effect.gen(function* () {
        const keys = yield* redis.send<ReadonlyArray<string>>('KEYS', `${hasSlots ? `{${prefix}}` : prefix}*`);
        for (let at = 0; at < keys.length; at += 1_000) {
          yield* redis.send('UNLINK', ...keys.slice(at, at + 1_000));
        }
      }).pipe(Effect.ignore),
    );
  });
}

export function postgresAfterwards(prefix: string) {
  return Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* Effect.addFinalizer(() =>
      Effect.gen(function* () {
        const tables = yield* sql<{ name: string }>`
          SELECT tablename AS name FROM pg_tables WHERE schemaname = 'public' AND starts_with(tablename, ${prefix})`;
        for (const { name } of tables) {
          yield* sql`DROP TABLE IF EXISTS ${sql(name)} CASCADE`.unprepared;
        }
        yield* sql`DROP SEQUENCE IF EXISTS ${sql(`${prefix}sequence`)}`.unprepared;
      }).pipe(Effect.ignore),
    );
  });
}

/** Two stores, that of the parents first. */
export const STORE_PAIRS: ReadonlyArray<readonly [StoreKind, StoreKind]> = [
  ['postgres', 'redis'],
  ['redis', 'postgres'],
  ['redis', 'redis'],
  ['postgres', 'memory'],
  ['memory', 'memory'],
];

export type StoreKind = 'postgres' | 'redis' | 'memory';

type OwnStoreOptions = {
  readonly prefix?: string | undefined;
  /** Where to reach it, in place of the address of the tests. */
  readonly url?: string | undefined;
  /** Leaves its data for whoever else has the prefix. */
  readonly isShared?: boolean | undefined;
};

/**
 * A store of its own for a test. The queues between stores are named after the stores, so tests that share one would do
 * each other's deliveries.
 */
export function ownStore(kind: StoreKind, options: OwnStoreOptions = {}): Layer.Layer<QueueBackend, unknown> {
  const { isShared = false, prefix = newPrefix(), url } = options;
  switch (kind) {
    case 'memory':
      return Layer.fresh(MemoryBackend.layer);
    case 'redis':
      // On a cluster, each store is in a slot of its own.
      return RedisBackend.layer(hasSlots ? { prefix: `{${prefix}}`, isCluster: true } : { prefix }).pipe(
        Layer.provideMerge(isShared ? Layer.empty : Layer.effectDiscard(redisAfterwards(prefix))),
        Layer.provide(REDIS_CLIENTS['BunRedis']!(url)),
        Layer.fresh,
      );
    case 'postgres':
      return PostgresBackend.layer({ prefix }).pipe(
        Layer.provideMerge(isShared ? Layer.empty : Layer.effectDiscard(postgresAfterwards(prefix))),
        Layer.provide(PgClient.layer({ url: Redacted.make(url ?? POSTGRES_URL) })),
        Layer.fresh,
      );
  }
}

/** Waits for a job to reach `state`, and for it to be there at all: in another store that takes a while. */
export function awaitJob<Job extends { readonly state: JobState }, E, R>(
  queue: { readonly getJob: (id: string) => Effect.Effect<Option.Option<Job>, E, R> },
  id: string,
  state: JobState,
): Effect.Effect<Job, E | Cause.TimeoutError, R> {
  return eventually(
    queue.getJob(id),
    Option.exists((job) => job.state === state),
    '10 seconds',
  ).pipe(Effect.map(Option.getOrThrow));
}
