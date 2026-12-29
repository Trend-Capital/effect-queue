import { describe, expect, it } from '@effect/vitest';
import { Effect, Fiber, Layer, Ref } from 'effect';
import type { Scope } from 'effect';
import { SqlClient } from 'effect/sql';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';
import { QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import type { NewJob } from '../../src/backend/queue-backend.service.ts';
import * as PostgresRelay from '../../src/relay/relay-store.postgres.ts';
import { RelayError, RelayStore } from '../../src/relay/relay-store.service.ts';
import { claim, complete, newJob } from '../support/backend-test.util.ts';
import { runTest } from '../support/effect-test.util.ts';
import { eventually } from '../support/job-test.util.ts';
import {
  dropTablesAfterwards,
  namedPostgresClient,
  POSTGRES_CLIENT,
  POSTGRES_URL,
  restoreFirstVersion,
  uniquePrefix,
} from '../support/postgres.util.ts';

function backendUnder(prefix: string, migrate?: boolean) {
  return Effect.service(QueueBackend).pipe(Effect.provide(PostgresBackend.layer({ prefix, migrate })));
}

/** Runs a script as some migration tools do: statement by statement, in one transaction. */
function runScript(sql: SqlClient.SqlClient, script: string) {
  return sql.withTransaction(
    Effect.forEach(script.split('--> statement-breakpoint'), (statement) => sql.unsafe(statement).unprepared),
  );
}

/** Runs it as others do: as a whole. */
function runWhole(script: string) {
  return Effect.promise(async () => {
    const client = new Bun.SQL(POSTGRES_URL, { max: 1 });
    try {
      await client.unsafe(script).simple();
    } finally {
      await client.close();
    }
  });
}

/** Tables with their columns, indexes, constraints and settings, without the order of the columns. */
function describeSchema(sql: SqlClient.SqlClient, prefix: string) {
  return Effect.map(
    sql<{ readonly line: string }>`
      SELECT 'column ' || c.relname || '.' || a.attname || ' ' || format_type(a.atttypid, a.atttypmod) || ' '
        || a.attnotnull || ' ' || COALESCE(pg_get_expr(d.adbin, d.adrelid), '') AS line
      FROM pg_class AS c JOIN pg_attribute AS a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
      LEFT JOIN pg_attrdef AS d ON d.adrelid = c.oid AND d.adnum = a.attnum
      WHERE starts_with(c.relname::text, ${prefix}) AND c.relkind = 'r'
      UNION ALL
      SELECT 'index ' || indexdef FROM pg_indexes WHERE starts_with(tablename::text, ${prefix})
      UNION ALL
      SELECT 'relation ' || relname || ' ' || relkind::text || relpersistence::text || ' '
        || COALESCE(obj_description(oid, 'pg_class'), '')
      FROM pg_class WHERE starts_with(relname::text, ${prefix}) AND relkind <> 'S'
    `,
    (rows) => rows.map(({ line }) => line.replaceAll(prefix, '')).sort(),
  );
}

describe('postgres schema', () => {
  function test(
    title: string,
    body: (sql: SqlClient.SqlClient, prefix: string) => Effect.Effect<void, unknown, SqlClient.SqlClient | Scope.Scope>,
  ) {
    it.live(
      title,
      () =>
        runTest(
          POSTGRES_CLIENT,
          Effect.gen(function* () {
            const sql = yield* SqlClient.SqlClient;
            const prefix = uniquePrefix('schema');
            yield* dropTablesAfterwards(sql, prefix);
            yield* body(sql, prefix);
          }),
        ),
      30_000,
    );
  }

  test('fails early without its tables when it may not make them, and works once the script has', (sql, prefix) =>
    Effect.gen(function* () {
      const error = yield* Effect.flip(backendUnder(prefix, false));
      expect(error).toBeInstanceOf(QueueBackendError);
      expect(error.message).toContain(`there is no table ${prefix}queue`);
      expect(error.message).toContain('PostgresBackend.schemaSql()');
      expect(yield* describeSchema(sql, prefix)).toEqual([]);

      const script = PostgresBackend.schemaSql({ prefix });
      yield* runScript(sql, script);
      const backend = yield* backendUnder(prefix, false);
      yield* backend.add('q', [newJob('a')]);
      yield* runWhole(script);
      expect((yield* backend.getCounts('q')).waiting).toBe(1);
    }));

  test('gets to the same tables from none and from the first version, by itself and by the script', (sql, prefix) =>
    Effect.gen(function* () {
      const old = uniquePrefix('old');
      const scripted = uniquePrefix('script');
      yield* restoreFirstVersion(sql, old);
      yield* restoreFirstVersion(sql, scripted);
      yield* backendUnder(prefix);
      yield* backendUnder(old);
      yield* runScript(sql, PostgresBackend.schemaSql({ prefix: scripted }));
      const wanted = yield* describeSchema(sql, prefix);
      expect(yield* describeSchema(sql, old)).toEqual(wanted);
      expect(yield* describeSchema(sql, scripted)).toEqual(wanted);
      expect(wanted).toContain(`relation queue rp effect-queue schema ${PostgresBackend.schemaVersion}`);
      expect(wanted).toContain('relation event ru ');
      expect((yield* (yield* backendUnder(scripted, false)).getCounts('legacy')).waiting).toBeGreaterThan(0);
    }));

  test('says what an old schema lacks when it may not change it', (sql, prefix) =>
    Effect.gen(function* () {
      yield* restoreFirstVersion(sql, prefix);
      const before = yield* describeSchema(sql, prefix);
      const error = yield* Effect.flip(backendUnder(prefix, false));
      expect(error.message).toContain(`have no version and lack ${prefix}`);
      expect(error.message).toContain(`${prefix}job.cancel_reason`);
      expect(error.message).toContain(`needs version ${PostgresBackend.schemaVersion}`);
      expect(yield* describeSchema(sql, prefix)).toEqual(before);
    }));

  test('takes tables of a newer version, and refuses one that is older or lacks an index', (sql, prefix) =>
    Effect.gen(function* () {
      yield* backendUnder(prefix);
      const setVersion = (version: number) =>
        sql.unsafe(`COMMENT ON TABLE "${prefix}queue" IS 'effect-queue schema ${version}'`).unprepared;
      yield* setVersion(PostgresBackend.schemaVersion + 1);
      yield* backendUnder(prefix, false);
      yield* setVersion(0);
      expect((yield* Effect.flip(backendUnder(prefix, false))).message).toContain('have no version, and');
      yield* setVersion(PostgresBackend.schemaVersion);
      yield* sql`DROP INDEX ${sql(`${prefix}job_waiting`)}`.unprepared;
      expect((yield* Effect.flip(backendUnder(prefix, false))).message).toContain(`lack ${prefix}job_waiting`);
    }));

  test('runs the script in one transaction while jobs run, without a deadlock', (sql, prefix) =>
    Effect.gen(function* () {
      const backend = yield* backendUnder(prefix);
      const handled = yield* Ref.make(0);
      const work = (queue: string, more: (id: string) => Partial<NewJob>) =>
        Effect.gen(function* () {
          const id = crypto.randomUUID();
          yield* backend.add(queue, [newJob(id, more(id))]);
          // It may find that another one has locked the only job.
          const claimed = yield* claim(queue, 't');
          yield* Effect.forEach(claimed._tag === 'Claimed' ? claimed.jobs : [], (job) => complete(queue, job.id, 't'));
          yield* Ref.update(handled, (count) => count + 1);
        }).pipe(Effect.provideService(QueueBackend, backend), Effect.forever);
      yield* backend.setLimits('limited', { concurrency: 2, rate: { max: 1_000_000, durationMs: 1_000 } });
      const kinds: ReadonlyArray<readonly [queue: string, more: (id: string) => Partial<NewJob>]> = [
        ['plain', () => ({})],
        ['keyed', (id) => ({ deduplication: { id, mode: 'until-finished' } })],
        ['limited', () => ({})],
        ['laned', () => ({ options: { ...newJob('').options, lane: 'a' } })],
      ];
      const workers = yield* Effect.forkScoped(
        Effect.forEach([...kinds, ...kinds], ([queue, more]) => work(queue, more), { concurrency: 'unbounded' }),
      );
      for (let round = 0; round < 4; round++) {
        const before = yield* Ref.get(handled);
        yield* eventually(Ref.get(handled), (count) => count > before + 8);
        yield* sql`DROP INDEX CONCURRENTLY ${sql(`${prefix}job_waiting`)}`.unprepared;
        yield* runScript(sql, PostgresBackend.schemaSql({ prefix }));
      }
      // Any failure of theirs would have ended them.
      expect(workers.pollUnsafe()).toBeUndefined();
      yield* Fiber.interrupt(workers);
      yield* backendUnder(prefix, false);
    }));

  test('leaves the events of the first version in the log of the server if someone publishes them', (sql, prefix) =>
    Effect.gen(function* () {
      const publication = sql(`${prefix}events`);
      yield* restoreFirstVersion(sql, prefix);
      yield* Effect.acquireRelease(
        sql`CREATE PUBLICATION ${publication} FOR TABLE ${sql(`${prefix}event`)}`.unprepared,
        () => Effect.orDie(sql`DROP PUBLICATION ${publication}`.unprepared),
      );
      const backend = yield* backendUnder(prefix);
      expect(yield* describeSchema(sql, prefix)).toContain('relation event rp ');
      yield* backend.add('q', [newJob('a')]);
      expect(yield* backend.trimEvents('q', 0)).toBe(1);
    }));

  test('does the same for the relay', (sql, prefix) =>
    Effect.gen(function* () {
      const relayUnder = (migrate: boolean) =>
        Effect.service(RelayStore).pipe(Effect.provide(PostgresRelay.layer({ prefix, migrate })));
      const error = yield* Effect.flip(relayUnder(false));
      expect(error).toBeInstanceOf(RelayError);
      expect(error.message).toContain('PostgresRelay.schemaSql()');
      yield* runScript(sql, PostgresRelay.schemaSql({ prefix }));
      const scripted = yield* describeSchema(sql, prefix);
      yield* relayUnder(false);
      yield* relayUnder(true);
      expect(yield* describeSchema(sql, prefix)).toEqual(scripted);
      expect(scripted).toContain(`relation relay_counter ru effect-queue-relay schema ${PostgresRelay.schemaVersion}`);
    }));

  it.live('is refused where transactions keep the snapshot of their start', () =>
    runTest(
      POSTGRES_CLIENT,
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const role = uniquePrefix('role');
        yield* Effect.acquireRelease(sql`CREATE ROLE ${sql(role)} SUPERUSER LOGIN PASSWORD 'test'`, () =>
          Effect.orDie(sql`DROP ROLE ${sql(role)}`),
        );
        yield* sql`ALTER ROLE ${sql(role)} SET default_transaction_isolation = 'repeatable read'`;
        const url = new URL(POSTGRES_URL);
        url.username = role;
        url.password = 'test';
        const layer = PostgresBackend.layer().pipe(Layer.provide(namedPostgresClient('isolation', url.href)));
        const error = yield* Effect.flip(Effect.scoped(Layer.build(layer)));
        expect(error).toBeInstanceOf(QueueBackendError);
        expect(error.message).toContain('repeatable read by default');
      }),
    ),
  );
});
