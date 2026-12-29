import { PgClient } from '@effect/sql-pg';
import { Deferred, Effect, Layer, Redacted } from 'effect';
import { SqlClient } from 'effect/sql';
import type { SqlError } from 'effect/sql';
import { readFileSync } from 'node:fs';
import Net from 'node:net';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';

export const POSTGRES_URL = process.env['POSTGRES_URL'] ?? 'postgres://postgres:postgres@localhost:56391/postgres';

/** A pooled client. It provides both `PgClient` and the generic `SqlClient`, as the same object. */
export const POSTGRES_CLIENT = PgClient.layer({ url: Redacted.make(POSTGRES_URL) });

export const POSTGRES_BACKENDS = {
  postgres: PostgresBackend.layer().pipe(Layer.provide(POSTGRES_CLIENT)),
} as const;

/**
 * A pooled client whose connections carry `applicationName`, so a test that terminates connections can pick out
 * its own in `pg_stat_activity`.
 */
export function namedPostgresClient(applicationName: string, url = POSTGRES_URL) {
  return PgClient.layer({ url: Redacted.make(url), applicationName });
}

/** A client with one connection, so that all statements are of one session. */
export const SINGLE_CONNECTION_CLIENT = PgClient.layer({ url: Redacted.make(POSTGRES_URL), maxConnections: 1 });

/** Counts the statements in which a backend settles and claims together, and can hold one up or fail it. */
export type Probe = {
  statements: number;
  before: Effect.Effect<void, SqlError.SqlError>;
  /** What the server is to say that they took, in milliseconds. */
  tookMs?: number;
};

/** A backend whose batches go through `probe`, and the client that it runs on, without the probe. */
export function probedPostgres(probe: Probe) {
  const probed = Layer.effect(
    SqlClient.SqlClient,
    Effect.map(Effect.service(SqlClient.SqlClient), (sql) => probedClient(sql, probe)),
  );
  return PostgresBackend.layer().pipe(Layer.provide(probed), Layer.provideMerge(POSTGRES_CLIENT));
}

function probedClient(client: SqlClient.SqlClient, probe: Probe): SqlClient.SqlClient {
  const unsafe = (text: string, parameters?: ReadonlyArray<unknown>) => {
    const statement = client.unsafe(text, parameters);
    // Those for jobs that somebody waits for go to the client with another statement.
    const isBatch = text.includes('WITH input') && parameters?.[6] === false;
    return isBatch
      ? Effect.suspend(() => {
          probe.statements++;
          const { tookMs } = probe;
          return Effect.andThen(
            probe.before,
            tookMs === undefined
              ? statement
              : Effect.map(statement, (rows) => rows.map((row) => ({ ...row, took: tookMs }))),
          );
        })
      : statement;
  };
  const replaced: Record<PropertyKey, unknown> = {
    unsafe,
    withoutTransforms: () => probedClient(client.withoutTransforms(), probe),
  };
  return new Proxy(client, {
    get: (target, property, receiver) => replaced[property] ?? (Reflect.get(target, property, receiver) as unknown),
  });
}

/**
 * A TCP proxy in front of the test server that stands for a host that freezes. Once a client sends `statement`, the
 * proxy passes nothing on, in either direction, until `thaw`, while the server still sees an open connection.
 */
export function freezingProxy(statement: string) {
  return Effect.gen(function* () {
    const target = new URL(POSTGRES_URL);
    const frozen = yield* Deferred.make<void>();
    const sockets = new Set<Net.Socket>();
    const held: Array<() => void> = [];
    let isArmed = true;
    let isFrozen = false;
    const pass = (from: Net.Socket, to: Net.Socket, onChunk: (chunk: Buffer | string) => void) => {
      const deliver = (action: () => void) => {
        if (isFrozen) {
          held.push(action);
        } else {
          action();
        }
      };
      sockets.add(from);
      from.on('data', (chunk) => {
        onChunk(chunk);
        deliver(() => to.write(chunk));
      });
      from.on('error', () => undefined);
      from.on('close', () => deliver(() => to.destroy()));
    };
    const server = Net.createServer((client) => {
      const upstream = Net.connect(Number(target.port), target.hostname);
      pass(client, upstream, (chunk) => {
        if (isArmed && chunk.includes(statement)) {
          isArmed = false;
          isFrozen = true;
          Deferred.doneUnsafe(frozen, Effect.void);
        }
      });
      pass(upstream, client, () => undefined);
    });
    yield* Effect.acquireRelease(
      Effect.callback<void>((resume) => {
        server.listen(0, '127.0.0.1', () => resume(Effect.void));
      }),
      () =>
        Effect.sync(() => {
          sockets.forEach((socket) => socket.destroy());
          server.close();
        }),
    );
    const { port } = server.address() as Net.AddressInfo;
    const url = new URL(POSTGRES_URL);
    url.hostname = '127.0.0.1';
    url.port = String(port);
    return {
      client: PgClient.layer({ url: Redacted.make(url.href) }),
      frozen: Deferred.await(frozen),
      thaw: Effect.sync(() => {
        isFrozen = false;
        held.splice(0).forEach((action) => action());
      }),
    };
  });
}

export function uniquePrefix(label: string): string {
  return `eq_${label}_${crypto.randomUUID().slice(0, 8)}_`;
}

/** Drops what is there under `prefix` when the test ends. */
export function dropTablesAfterwards(sql: SqlClient.SqlClient, prefix: string) {
  return Effect.addFinalizer(() =>
    Effect.gen(function* () {
      const relations = yield* sql<{ readonly name: string; readonly kind: string }>`
        SELECT relname::text AS name, relkind::text AS kind FROM pg_class
        WHERE starts_with(relname::text, ${prefix}) AND relkind IN ('r', 'S') ORDER BY relkind DESC
      `;
      for (const { kind, name } of relations) {
        yield* kind === 'r'
          ? sql`DROP TABLE IF EXISTS ${sql(name)}`.unprepared
          : sql`DROP SEQUENCE IF EXISTS ${sql(name)}`.unprepared;
      }
    }).pipe(Effect.orDie),
  );
}

/** Makes the tables of pre-1.0 with the jobs that it stored. See `upgrade.spec.ts`. */
export function restoreFirstVersion(sql: SqlClient.SqlClient, prefix: string) {
  return Effect.gen(function* () {
    yield* dropTablesAfterwards(sql, prefix);
    const file = new URL('../fixture/postgres-pre-1.0.fixture.sql', import.meta.url);
    const script = readFileSync(file, 'utf8').replaceAll('legacy_', prefix);
    for (const statement of script.split(/;\n/).filter((text) => text.trim() !== '')) {
      yield* sql.unsafe(statement);
    }
  });
}
