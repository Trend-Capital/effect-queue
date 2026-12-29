import { PgClient } from '@effect/sql-pg';
import { Context, Effect, Layer, Redacted, Schema, Stream } from 'effect';
import type { Scope } from 'effect';
import { Redis } from 'effect/persistence';
import * as MemoryRelay from '../../src/relay/relay-store.memory.ts';
import * as PostgresRelay from '../../src/relay/relay-store.postgres.ts';
import * as RedisRelay from '../../src/relay/relay-store.redis.ts';
import type { RelayStore } from '../../src/relay/relay-store.service.ts';
import { Relay } from '../../src/relay/relay.service.ts';
import type { RelayOptions, RelayShape } from '../../src/relay/relay.service.ts';
import type { RelayEvent } from '../../src/relay/relay.type.ts';
import * as Topic from '../../src/relay/topic.definition.ts';
import { POSTGRES_CLIENT, POSTGRES_URL } from './postgres.util.ts';
import { REDIS_CLIENTS, REDIS_URL } from './redis.util.ts';

/** Every store that the relay's behaviour has to hold on. */
export const ALL_RELAY_STORES: Record<string, Layer.Layer<RelayStore, unknown>> = {
  memory: MemoryRelay.layer,
  BunRedis: RedisRelay.layer().pipe(Layer.provide(REDIS_CLIENTS['BunRedis']!())),
  NodeRedis: RedisRelay.layer().pipe(Layer.provide(REDIS_CLIENTS['NodeRedis']!())),
  postgres: PostgresRelay.layer().pipe(Layer.provide(POSTGRES_CLIENT)),
};

/** A store over a client of its own that connects to `url`, as another process would have it. */
export const REMOTE_RELAY_STORES: Record<
  string,
  (url: string, maxConnections?: number) => Layer.Layer<RelayStore, unknown>
> = {
  BunRedis: (url) => RedisRelay.layer().pipe(Layer.provide(REDIS_CLIENTS['BunRedis']!(url))),
  NodeRedis: (url) => RedisRelay.layer().pipe(Layer.provide(REDIS_CLIENTS['NodeRedis']!(url))),
  postgres: (url, maxConnections) =>
    PostgresRelay.layer().pipe(Layer.provide(PgClient.layer({ url: Redacted.make(url), maxConnections }))),
};

export const STORE_URLS: Record<string, string> = {
  BunRedis: REDIS_URL,
  NodeRedis: REDIS_URL,
  postgres: POSTGRES_URL,
};

export const Progress = Topic.make('jobs.{id}.progress', { payload: Schema.Number });
export const Status = Topic.make('workers.{id}.status', { payload: Schema.String, retain: '1 minute' });
export const Anything = Topic.make('{path+}', { payload: Schema.Unknown });

export function uniqueNamespace(): string {
  return `t${crypto.randomUUID().replaceAll('-', '').slice(0, 20)}`;
}

/** A process of the fleet: a relay of its own, on the store in context. */
export function makeRelay(options: RelayOptions): Effect.Effect<RelayShape, never, RelayStore | Scope.Scope> {
  return Effect.map(Layer.build(Relay.layer(options)), Context.get(Relay));
}

/** Runs the stream in the background. What it has given so far is in the array: payloads, and the tags of other events. */
export function collect(stream: Stream.Stream<RelayEvent<unknown, unknown>, unknown>) {
  const events: Array<unknown> = [];
  return Effect.as(
    Effect.forkScoped(
      Stream.runForEach(stream, (event) =>
        Effect.sync(() => {
          events.push(event._tag === 'Message' ? event.payload : event._tag);
        }),
      ),
    ),
    events,
  );
}

/** Deletes a namespace's leases behind the back of their holders, as a failover to a replica that is behind would. */
export function loseLeases(store: string, namespace: string) {
  return Effect.promise(async () => {
    if (store === 'postgres') {
      const sql = new Bun.SQL(POSTGRES_URL);
      await sql`DELETE FROM eq_relay_lease WHERE namespace = ${namespace}`;
      await sql.close();
      return;
    }
    await deleteKeys(`eq:relay:{${namespace}}:l:*`);
  });
}

/** What the store has of a namespace: keys on Redis, tables with rows on Postgres. */
export function stored(store: string, namespace: string) {
  return Effect.promise(async (): Promise<ReadonlyArray<string>> => {
    if (store === 'postgres') {
      const sql = new Bun.SQL(POSTGRES_URL);
      const found: Array<string> = [];
      for (const table of ['counter', 'message', 'retained', 'node', 'lease']) {
        const rows =
          (await sql`SELECT 1 FROM ${sql(`eq_relay_${table}`)} WHERE namespace = ${namespace}`) as Array<unknown>;
        if (rows.length > 0) {
          found.push(table);
        }
      }
      await sql.close();
      return found;
    }
    const prefix = `eq:relay:{${namespace}}:`;
    const keys = await onRedis((redis) => redis.send<ReadonlyArray<string>>('KEYS', `${prefix}*`));
    return keys.map((key) => key.slice(prefix.length)).toSorted();
  });
}

/** Empties what the store loses when its server crashes: all on Redis, and on Postgres the tables without a log. */
export function crash(store: string, namespace: string) {
  return Effect.promise(async () => {
    if (store === 'postgres') {
      const sql = new Bun.SQL(POSTGRES_URL);
      for (const table of ['counter', 'message', 'node']) {
        await sql`DELETE FROM ${sql(`eq_relay_${table}`)} WHERE namespace = ${namespace}`;
      }
      await sql.close();
      return;
    }
    await deleteKeys(`eq:relay:{${namespace}}:*`);
  });
}

async function onRedis<A>(use: (redis: Redis.Redis['Service']) => Effect.Effect<A, Redis.RedisError>): Promise<A> {
  return await Effect.runPromise(Effect.flatMap(Redis.Redis, use).pipe(Effect.provide(REDIS_CLIENTS['BunRedis']!())));
}

async function deleteKeys(pattern: string): Promise<void> {
  await onRedis((redis) =>
    Effect.flatMap(redis.send<ReadonlyArray<string>>('KEYS', pattern), (keys) => redis.send('DEL', ...keys)),
  );
}
