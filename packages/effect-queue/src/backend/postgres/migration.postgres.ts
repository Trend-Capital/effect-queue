import { Effect } from 'effect';
import type { SqlClient, SqlError } from 'effect/sql';
import { limitIdle } from './internal.postgres.ts';
import type { Int } from './internal.postgres.ts';
import { quoteIdentifier, quoteText } from './sql-text.util.ts';

/** How often the script tries to lock the tables, for 200 ms each and with a break of 100 ms on average: three minutes. */
const LOCK_ATTEMPTS = 600;

/** A comment, at which Drizzle takes a script apart. So can others that send one statement at a time. */
const BREAKPOINT = '--> statement-breakpoint';

/** The tables of a part of the library, and how to get there from any earlier version of them. */
export type PostgresSchema = {
  /** Tells it from the tables of the other parts. */
  readonly kind: 'effect-queue' | 'effect-queue-relay';
  readonly prefix: string;
  readonly version: number;
  /** The table that has the version as its comment. */
  readonly versionTable: string;
  readonly tables: ReadonlyArray<string>;
  /** The indexes and sequences. */
  readonly relations: ReadonlyArray<string>;
  /** Columns that tables gained after their first version. */
  readonly columns: ReadonlyArray<{ readonly table: string; readonly column: string }>;
  /**
   * Create what is missing. Each can run again, and while the tables are in use. They are what makes a new schema, too, so
   * that there is one way to get to a version.
   */
  readonly statements: ReadonlyArray<string>;
};

type Found = { readonly missing: ReadonlyArray<string>; readonly version: number };

/**
 * Creates what is missing. It only takes locks when something is: `CREATE INDEX IF NOT EXISTS` locks its table against
 * writes even when the index exists, which would stall a running queue behind any long transaction.
 */
export function migrateSchema(
  sql: SqlClient.SqlClient,
  schema: PostgresSchema,
): Effect.Effect<void, SqlError.SqlError> {
  const isDone = Effect.map(readSchema(sql, schema), (found) => isUpToDate(schema, found));
  /**
   * A transaction for each statement, because a running queue uses several tables in one: holding the lock of one table
   * while waiting for the next would end in a deadlock with it. A start that is cut short leaves the rest to the next one.
   */
  const step = <A>(statement: Effect.Effect<A, SqlError.SqlError>) =>
    sql.withTransaction(
      Effect.gen(function* () {
        // Serialises concurrent first starts, which would otherwise race on the catalog.
        yield* sql`
          SELECT ${yield* limitIdle(sql)} AS idle_limit
          FROM (SELECT pg_advisory_xact_lock(hashtext(${schema.kind}), hashtext(${schema.prefix}))) AS lock
        `;
        return yield* statement;
      }),
    );
  return Effect.gen(function* () {
    // Again once it has its turn: another start may have done it all in the meantime.
    if ((yield* isDone) || (yield* step(isDone))) {
      return;
    }
    yield* Effect.forEach(statementsOf(schema), (statement) => step(sql.unsafe(statement).unprepared), {
      discard: true,
    });
  });
}

/** What keeps the library from using the tables, or undefined if nothing does. It changes nothing. */
export function findSchemaProblem(
  sql: SqlClient.SqlClient,
  schema: PostgresSchema,
): Effect.Effect<string | undefined, SqlError.SqlError> {
  return Effect.map(readSchema(sql, schema), (found) => {
    if (isUpToDate(schema, found)) {
      return undefined;
    }
    if (found.missing.includes(schema.versionTable)) {
      return `there is no table ${schema.versionTable}`;
    }
    const version = found.version === 0 ? 'no version' : `version ${found.version}`;
    const missing = found.missing.length === 0 ? '' : ` and lack ${found.missing.join(', ')}`;
    return `the tables with the prefix ${schema.prefix} have ${version}${missing}, and this release needs version ${schema.version}`;
  });
}

/**
 * The statements as one script. The first one takes the locks of all tables together, or none, and tries again: a tool may
 * run the script in one transaction, which would otherwise wait for a table while it keeps running jobs from another one,
 * and end in a deadlock with them.
 */
export function schemaScript(schema: PostgresSchema): string {
  const tables = schema.tables.map((name) => quoteText(quoteIdentifier(name))).join(', ');
  const lock = `DO $$ DECLARE
  tables text := (
    SELECT string_agg(to_regclass(name)::text, ', ') FROM unnest(ARRAY[${tables}]) AS name
    WHERE to_regclass(name) IS NOT NULL
  );
  patience text := current_setting('lock_timeout');
BEGIN
  PERFORM pg_advisory_xact_lock(hashtext(${quoteText(schema.kind)}), hashtext(${quoteText(schema.prefix)}));
  IF tables IS NULL THEN
    RETURN;
  END IF;
  FOR attempt IN 1..${LOCK_ATTEMPTS} LOOP
    BEGIN
      PERFORM set_config('lock_timeout', '200ms', true);
      EXECUTE 'LOCK TABLE ' || tables || ' IN ACCESS EXCLUSIVE MODE';
      EXIT;
    EXCEPTION WHEN lock_not_available OR deadlock_detected THEN
      IF attempt = ${LOCK_ATTEMPTS} THEN
        RAISE;
      END IF;
      PERFORM pg_sleep(random() / 5);
    END;
  END LOOP;
  PERFORM set_config('lock_timeout', patience, true);
END $$`;
  const title = `-- ${schema.kind}, schema version ${schema.version}. Creates what is missing, and can run again.`;
  return `${title}\n${[lock, ...statementsOf(schema)].join(`;\n${BREAKPOINT}\n`)};\n`;
}

/** The version comes last: whoever reads it finds all the rest. */
function statementsOf(schema: PostgresSchema): ReadonlyArray<string> {
  const comment = quoteText(`${versionPrefix(schema)}${schema.version}`);
  return [...schema.statements, `COMMENT ON TABLE ${quoteIdentifier(schema.versionTable)} IS ${comment}`];
}

function versionPrefix(schema: PostgresSchema): string {
  return `${schema.kind} schema `;
}

/** Looks for every table, index and column, not just for the version: a statement may have been left out of a migration. */
function readSchema(sql: SqlClient.SqlClient, schema: PostgresSchema): Effect.Effect<Found, SqlError.SqlError> {
  const relations = JSON.stringify([...schema.tables, ...schema.relations]);
  const columns = JSON.stringify(schema.columns.map(({ column, table }) => ({ tbl: table, col: column })));
  return Effect.map(
    sql<{ readonly missing: string; readonly version: Int | null }>`
      SELECT (
        SELECT COALESCE(json_agg(name), '[]')::text FROM (
          SELECT value AS name FROM json_array_elements_text(${relations}::json)
          WHERE to_regclass(quote_ident(value)) IS NULL
          UNION ALL
          SELECT i.tbl || '.' || i.col FROM json_to_recordset(${columns}::json) AS i(tbl text, col text)
          WHERE to_regclass(quote_ident(i.tbl)) IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM pg_attribute
            WHERE attrelid = to_regclass(quote_ident(i.tbl)) AND attname = i.col AND NOT attisdropped
          )
        ) AS found
      ) AS missing, substring(
        obj_description(to_regclass(quote_ident(${schema.versionTable})), 'pg_class')
        FROM ${`^${versionPrefix(schema)}([0-9]+)$`}
      )::integer AS version
    `,
    ([row]) => ({
      missing: JSON.parse(row?.missing ?? '[]') as ReadonlyArray<string>,
      version: Number(row?.version ?? 0),
    }),
  );
}

/** A newer version is fine as long as it has everything: the first of the new processes may start before the last old one. */
function isUpToDate(schema: PostgresSchema, { missing, version }: Found): boolean {
  return missing.length === 0 && version >= schema.version;
}
