import { Effect } from 'effect';
import type { SqlClient, SqlError } from 'effect/sql';
import { QueueBackendError } from '../queue-backend.service.ts';
import { limitIdle } from './internal.postgres.ts';
import type { Int, Names } from './internal.postgres.ts';
import { quoteIdentifier, quoteText } from './sql-text.util.ts';

/**
 * The version of the tables, which is stored as the comment of the queue table. Raise it with every change of
 * `schemaStatements`, so that a database that was made before gets the change.
 */
export const SCHEMA_VERSION = 1;

const VERSION_COMMENT = 'effect-queue schema ';

/**
 * The columns of the job table. Those that never change come first and those that every job changes last: an update then
 * writes only the end of the row to the log of the server, and not the payload with it. That is half of all it writes. A
 * table from before has another order, which works as well.
 */
const JOB_COLUMNS = {
  sequence: 'bigint NOT NULL',
  created_at: 'bigint NOT NULL',
  priority: 'integer NOT NULL',
  child_count: 'integer NOT NULL DEFAULT 0',
  child_position: 'integer',
  queue: 'text NOT NULL',
  id: 'text NOT NULL',
  data: 'text NOT NULL',
  options: 'text NOT NULL',
  trace_context: 'text',
  deduplication_id: 'text',
  metadata: 'text',
  terms: 'text',
  parent_queue: 'text',
  parent_id: 'text',
  release_delay: 'bigint NOT NULL DEFAULT 0',
  pending_children: 'integer NOT NULL DEFAULT 0',
  failed_children: 'integer NOT NULL DEFAULT 0',
  process_at: 'bigint',
  // Where its log is, with how many lines it has had, once it has one.
  log_id: 'bigint',
  log_count: 'bigint',
  is_awaited: 'boolean',
  // `JobRecord.waits` as JSON.
  waits: 'text',
  cancel_reason: 'text',
  progress: 'text',
  failed_reason: 'text',
  error: 'text',
  // The runs that were recorded, as `history.util.ts` describes. With the job, so that they go away with it.
  attempts: 'text[]',
  stalled_count: 'integer NOT NULL DEFAULT 0',
  attempts_made: 'integer NOT NULL DEFAULT 0',
  attempts_started: 'integer NOT NULL DEFAULT 0',
  state: 'text NOT NULL',
  processed_at: 'bigint',
  finished_at: 'bigint',
  finish_sequence: 'bigint',
  lock_expires_at: 'bigint',
  lock_token: 'text',
  result: 'text',
} as const;

/** The columns that tables gained after their first version. */
const ADDED_COLUMNS = {
  job: [
    'deduplication_id',
    'parent_queue',
    'parent_id',
    'child_position',
    'child_count',
    'pending_children',
    'failed_children',
    'release_delay',
    'cancel_reason',
    'error',
    'metadata',
    'terms',
    'attempts',
    'log_id',
    'log_count',
    'is_awaited',
    'waits',
  ],
  // A null limit is none.
  queue: {
    concurrency: 'bigint',
    rate_max: 'bigint',
    rate_duration: 'bigint',
    rate_started_at: 'bigint NOT NULL DEFAULT 0',
    rate_count: 'bigint NOT NULL DEFAULT 0',
    stopped_until: 'bigint NOT NULL DEFAULT 0',
    counts_keep_ms: 'bigint',
    counts_since: 'bigint',
    counts_complete_from: 'bigint',
    version: 'text',
  },
  // Groups written before it was added are listed last.
  state: { sequence: 'bigint NOT NULL DEFAULT 0' },
  child: { error: 'text' },
} as const;

function columnsOf(columns: Readonly<Record<string, string>>): string {
  return Object.entries(columns)
    .map(([column, type]) => `  ${column} ${type}`)
    .join(',\n');
}

function addedColumns(
  names: Names,
): ReadonlyArray<readonly [table: string, columns: Readonly<Record<string, string>>]> {
  return [
    [names.job, Object.fromEntries(ADDED_COLUMNS.job.map((column) => [column, JOB_COLUMNS[column]]))],
    [names.queue, ADDED_COLUMNS.queue],
    [names.state, ADDED_COLUMNS.state],
    [names.child, ADDED_COLUMNS.child],
  ];
}

/**
 * Makes the schema, or brings one of any earlier version up to date. Every statement can run again, and on tables in use.
 * One that needs a new table, column or index is added here, in a way that does nothing the second time.
 */
export function schemaStatements(names: Names): ReadonlyArray<string> {
  const { indexes } = names;
  const job = quoteIdentifier(names.job);
  const queue = quoteIdentifier(names.queue);
  const event = quoteIdentifier(names.event);
  const state = quoteIdentifier(names.state);
  const key = quoteIdentifier(names.key);
  const child = quoteIdentifier(names.child);
  const index = quoteIdentifier(names.index);
  const log = quoteIdentifier(names.log);
  const schedule = quoteIdentifier(names.schedule);
  const scheduleGroup = quoteIdentifier(names.scheduleGroup);
  const wait = quoteIdentifier(names.wait);
  const mailbox = quoteIdentifier(names.mailbox);
  const worker = quoteIdentifier(names.worker);
  const count = quoteIdentifier(names.count);
  const indexOn = (name: string, on: string) => `CREATE INDEX IF NOT EXISTS ${quoteIdentifier(name)} ON ${on}`;
  return [
    `CREATE SEQUENCE IF NOT EXISTS ${quoteIdentifier(names.sequence)}`,
    `CREATE TABLE IF NOT EXISTS ${queue} (
  name text PRIMARY KEY,
  is_paused boolean NOT NULL DEFAULT false,
  limiter_window_ends_at bigint NOT NULL DEFAULT 0,
  limiter_count integer NOT NULL DEFAULT 0,
  next_stalled_sweep_at bigint NOT NULL DEFAULT 0
)`,
    `CREATE TABLE IF NOT EXISTS ${job} (
${columnsOf(JOB_COLUMNS)},
  PRIMARY KEY (queue, id)
)`,
    // Without a primary key, which nothing needs: every index is written with each event. And not in the log of the server,
    // where the events of a job were as much as the job. So a crash of the server empties this table.
    `CREATE UNLOGGED TABLE IF NOT EXISTS ${event} (
  id bigserial NOT NULL,
  queue text NOT NULL,
  xid xid8 NOT NULL DEFAULT pg_current_xact_id(),
  type text NOT NULL,
  job_id text,
  detail text,
  at bigint NOT NULL
)`,
    `CREATE TABLE IF NOT EXISTS ${state} (
  queue text NOT NULL,
  grp text NOT NULL,
  key text NOT NULL,
  value text NOT NULL,
  version bigint NOT NULL,
  PRIMARY KEY (queue, grp, key)
)`,
    `CREATE TABLE IF NOT EXISTS ${child} (
  parent_queue text NOT NULL,
  parent_id text NOT NULL,
  position integer NOT NULL,
  queue text NOT NULL,
  id text NOT NULL,
  on_failure text NOT NULL,
  state text NOT NULL,
  value text,
  PRIMARY KEY (parent_queue, parent_id, position)
)`,
    `CREATE TABLE IF NOT EXISTS ${index} (
  queue text NOT NULL,
  field text NOT NULL,
  value text NOT NULL,
  created_at bigint NOT NULL,
  sequence bigint NOT NULL,
  id text NOT NULL,
  PRIMARY KEY (queue, field, value, created_at, sequence)
)`,
    `CREATE TABLE IF NOT EXISTS ${log} (
  log_id bigint NOT NULL,
  position bigint NOT NULL,
  at bigint NOT NULL,
  attempt integer NOT NULL,
  line text NOT NULL,
  PRIMARY KEY (log_id, position)
)`,
    `CREATE TABLE IF NOT EXISTS ${key} (
  queue text NOT NULL,
  id text NOT NULL,
  job_id text NOT NULL,
  mode text NOT NULL,
  expires_at bigint,
  next text,
  PRIMARY KEY (queue, id)
)`,
    // A process that waits for jobs has a mailbox, and a row per wait, which gets its answer when the job ends.
    `CREATE TABLE IF NOT EXISTS ${mailbox} (id text PRIMARY KEY, expires_at bigint NOT NULL)`,
    `CREATE TABLE IF NOT EXISTS ${wait} (
  mailbox text NOT NULL,
  nonce bigint NOT NULL,
  queue text NOT NULL,
  job_id text NOT NULL,
  state text,
  value text,
  error text,
  PRIMARY KEY (mailbox, nonce)
)`,
    // Ids are compared by code point, as on the other backends, so that pages of schedules are the same on all.
    `CREATE TABLE IF NOT EXISTS ${schedule} (
  queue text NOT NULL,
  id text COLLATE "C" NOT NULL,
  revision bigint NOT NULL,
  timing text NOT NULL,
  data text NOT NULL,
  options text NOT NULL,
  priority integer NOT NULL,
  is_lifo boolean NOT NULL,
  deduplication text,
  tags text,
  job_name text,
  grp text,
  is_paused boolean NOT NULL,
  due_at bigint,
  runs bigint NOT NULL DEFAULT 0,
  last_due_at bigint,
  created_at bigint NOT NULL,
  PRIMARY KEY (queue, id)
)`,
    `CREATE TABLE IF NOT EXISTS ${scheduleGroup} (
  queue text NOT NULL,
  name text NOT NULL,
  version bigint,
  PRIMARY KEY (queue, name)
)`,
    `CREATE TABLE IF NOT EXISTS ${worker} (
  queue text NOT NULL,
  id text NOT NULL,
  report text NOT NULL,
  started_at bigint NOT NULL,
  seen_at bigint NOT NULL,
  expires_at bigint NOT NULL,
  PRIMARY KEY (queue, id)
)`,
    // Half of each page is left free, so that adding to a count seldom writes to the indexes.
    `CREATE TABLE IF NOT EXISTS ${count} (
  id bigserial PRIMARY KEY,
  queue text NOT NULL,
  minute bigint NOT NULL,
  is_closed boolean NOT NULL DEFAULT false,
  completed bigint NOT NULL DEFAULT 0,
  failed bigint NOT NULL DEFAULT 0,
  cancelled bigint NOT NULL DEFAULT 0
) WITH (fillfactor = 50)`,
    ...addedColumns(names).flatMap(([table, columns]) =>
      Object.entries(columns).map(
        ([column, type]) => `ALTER TABLE ${quoteIdentifier(table)} ADD COLUMN IF NOT EXISTS ${column} ${type}`,
      ),
    ),
    // The first version listed the job states in a check constraint, which would refuse the ones added since.
    `DO $$ DECLARE old record; BEGIN
  FOR old IN SELECT conname FROM pg_constraint WHERE conrelid = to_regclass(${quoteText(job)}) AND contype = 'c' LOOP
    EXECUTE format('ALTER TABLE %s DROP CONSTRAINT IF EXISTS %I', to_regclass(${quoteText(job)}), old.conname);
  END LOOP;
END $$`,
    // The events had a primary key and were in the log of the server. They stay so if someone publishes the table, which
    // needs both.
    `DO $$ DECLARE old text; BEGIN
  IF (SELECT relpersistence FROM pg_class WHERE oid = to_regclass(${quoteText(event)})) = 'p'
    AND NOT EXISTS (SELECT 1 FROM pg_publication_rel WHERE prrelid = to_regclass(${quoteText(event)}))
  THEN
    SELECT conname INTO old FROM pg_constraint WHERE conrelid = to_regclass(${quoteText(event)}) AND contype = 'p';
    IF old IS NOT NULL THEN
      EXECUTE format('ALTER TABLE %s DROP CONSTRAINT %I', to_regclass(${quoteText(event)}), old);
    END IF;
    ALTER TABLE ${event} SET UNLOGGED;
  END IF;
END $$`,
    indexOn(indexes.stateList, `${state} (queue, key, sequence, grp)`),
    indexOn(indexes.keyExpiry, `${key} (queue, expires_at) WHERE expires_at IS NOT NULL`),
    indexOn(indexes.keyNext, `${key} (queue) WHERE next IS NOT NULL`),
    indexOn(indexes.waitJob, `${wait} (queue, job_id) WHERE state IS NULL`),
    indexOn(indexes.waitAnswered, `${wait} (mailbox, nonce) WHERE state IS NOT NULL`),
    indexOn(indexes.jobWaiting, `${job} (queue, priority, sequence) WHERE state = 'waiting'`),
    indexOn(indexes.jobWaitingChildren, `${job} (queue, priority, sequence) WHERE state = 'waiting-children'`),
    indexOn(indexes.jobDelayed, `${job} (queue, process_at) WHERE state = 'delayed'`),
    indexOn(indexes.jobActive, `${job} (queue, lock_expires_at) WHERE state = 'active'`),
    indexOn(indexes.jobFinished, `${job} (queue, state, finish_sequence) WHERE state IN ('completed', 'failed')`),
    // An index of its own, because the one of the other finished jobs exists in databases from before.
    indexOn(indexes.jobCancelled, `${job} (queue, finish_sequence) WHERE state = 'cancelled'`),
    indexOn(indexes.jobCancelRequested, `${job} (queue) WHERE cancel_reason IS NOT NULL`),
    indexOn(indexes.scheduleDue, `${schedule} (queue, due_at) WHERE due_at IS NOT NULL`),
    indexOn(indexes.scheduleList, `${schedule} (queue, grp, id) WHERE grp IS NOT NULL`),
    indexOn(indexes.countOpen, `${count} (queue, minute) WHERE NOT is_closed`),
    indexOn(indexes.countMinute, `${count} (queue, minute)`),
    indexOn(indexes.eventRead, `${event} (queue, xid, id)`),
    `DROP INDEX IF EXISTS ${quoteIdentifier(`${names.prefix}event_trim`)}`,
    // Last: whoever reads it finds all of the above.
    `COMMENT ON TABLE ${queue} IS ${quoteText(`${VERSION_COMMENT}${SCHEMA_VERSION}`)}`,
  ];
}

/**
 * The statements as one script. Its first statement takes the locks of all tables together, or none, and tries again: a
 * migration tool may run the script in one transaction, which would otherwise wait for the next table while it keeps
 * running jobs from the one before, and end in a deadlock with them.
 */
export function schemaScript(names: Names): string {
  const tables = tablesOf(names).map((name) => quoteText(quoteIdentifier(name)));
  const lock = `DO $$ DECLARE
  tables text := (
    SELECT string_agg(to_regclass(name)::text, ', ') FROM unnest(ARRAY[${tables.join(', ')}]) AS name
    WHERE to_regclass(name) IS NOT NULL
  );
  patience text := current_setting('lock_timeout');
BEGIN
  PERFORM pg_advisory_xact_lock(hashtext('effect-queue'), hashtext(${quoteText(names.prefix)}));
  FOR attempt IN 1..600 LOOP
    EXIT WHEN tables IS NULL;
    BEGIN
      PERFORM set_config('lock_timeout', '200ms', true);
      EXECUTE 'LOCK TABLE ' || tables || ' IN ACCESS EXCLUSIVE MODE';
      EXIT;
    EXCEPTION WHEN lock_not_available OR deadlock_detected THEN
      IF attempt = 600 THEN RAISE; END IF;
      PERFORM pg_sleep(random() / 5);
    END;
  END LOOP;
  PERFORM set_config('lock_timeout', patience, true);
END $$`;
  const title = `-- effect-queue, schema version ${SCHEMA_VERSION}. It creates what is missing and can run again.`;
  return `${title}\n\n${[lock, ...schemaStatements(names)].join(';\n\n')};\n`;
}

function tablesOf(names: Names): ReadonlyArray<string> {
  return [
    names.queue,
    names.job,
    names.event,
    names.state,
    names.key,
    names.child,
    names.index,
    names.log,
    names.schedule,
    names.scheduleGroup,
    names.wait,
    names.mailbox,
    names.worker,
    names.count,
  ];
}

/** What there is of the schema. */
type Found = { readonly missing: ReadonlyArray<string>; readonly version: number };

/** Looks for every table, index and column, not just for the version: a statement may have been left out of a migration. */
function readSchema(sql: SqlClient.SqlClient, names: Names): Effect.Effect<Found, SqlError.SqlError> {
  const relations = [names.sequence, ...tablesOf(names), ...Object.values(names.indexes)];
  const columns = addedColumns(names).flatMap(([table, added]) =>
    Object.keys(added).map((column) => ({ table: quoteIdentifier(table), column })),
  );
  return Effect.map(
    sql<{ readonly missing: string; readonly version: Int | null }>`
      SELECT (
        SELECT COALESCE(json_agg(name), '[]')::text FROM (
          SELECT value AS name FROM json_array_elements_text(${JSON.stringify(relations)}::json)
          WHERE to_regclass(quote_ident(value)) IS NULL
          UNION ALL
          SELECT i."table" || '.' || i."column" FROM json_to_recordset(${JSON.stringify(columns)}::json) AS i("table" text, "column" text)
          WHERE to_regclass(i."table") IS NOT NULL AND NOT EXISTS (
            SELECT 1 FROM pg_attribute
            WHERE attrelid = to_regclass(i."table") AND attname = i."column" AND NOT attisdropped
          )
          UNION ALL
          SELECT 'without the constraint ' || conname FROM pg_constraint
          WHERE conrelid = to_regclass(quote_ident(${names.job})) AND contype = 'c'
        ) AS found
      ) AS missing,
      substring(obj_description(to_regclass(quote_ident(${names.queue})), 'pg_class') FROM ${`^${VERSION_COMMENT}([0-9]+)$`})::integer
        AS version
    `,
    ([row]) => ({
      missing: JSON.parse(row?.missing ?? '[]') as ReadonlyArray<string>,
      version: Number(row?.version ?? 0),
    }),
  );
}

/** A newer version is fine as long as it has everything: it may have been deployed before the last of the old processes. */
function isUpToDate({ missing, version }: Found): boolean {
  return missing.length === 0 && version >= SCHEMA_VERSION;
}

/**
 * Creates what is missing. It only takes locks when something is: `CREATE INDEX IF NOT EXISTS` locks its table against
 * writes even when the index exists, which would stall a running queue behind any long transaction.
 */
export function migrateSchema(sql: SqlClient.SqlClient, names: Names): Effect.Effect<void, SqlError.SqlError> {
  const isDone = Effect.map(readSchema(sql, names), isUpToDate);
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
          FROM (SELECT pg_advisory_xact_lock(hashtext('effect-queue'), hashtext(${names.prefix}))) AS lock
        `;
        return yield* statement;
      }),
    );
  return Effect.gen(function* () {
    // Again once it has its turn: another start may have done it all in the meantime.
    if ((yield* isDone) || (yield* step(isDone))) {
      return;
    }
    yield* Effect.forEach(schemaStatements(names), (statement) => step(sql.unsafe(statement).unprepared), {
      discard: true,
    });
  });
}

/** Fails if the schema is not there or too old. It changes nothing. */
export function checkSchema(
  sql: SqlClient.SqlClient,
  names: Names,
): Effect.Effect<void, SqlError.SqlError | QueueBackendError> {
  return Effect.flatMap(readSchema(sql, names), (found) => {
    if (isUpToDate(found)) {
      return Effect.void;
    }
    const isAbsent = found.missing.includes(names.job);
    const state = isAbsent
      ? `there are no tables with the prefix ${names.prefix}`
      : `its schema has version ${found.version || 'unknown'}, and this library needs ${SCHEMA_VERSION}`;
    const missing = isAbsent || found.missing.length === 0 ? '' : ` It misses ${found.missing.join(', ')}.`;
    return Effect.fail(
      new QueueBackendError({
        message: `Postgres backend: ${state}.${missing} Run the SQL of PostgresBackend.schemaSql() as a migration, or leave out migrate: false.`,
      }),
    );
  });
}
