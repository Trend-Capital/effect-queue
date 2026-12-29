import { isActive, NOW_MS } from './internal.postgres.ts';
import type { Names } from './internal.postgres.ts';
import type { PostgresSchema } from './migration.postgres.ts';
import { quoteIdentifier, quoteText } from './sql-text.util.ts';

/**
 * The version of the tables. Raise it with every change of `schemaStatements`, so that a database that was made before gets
 * the change.
 */
export const SCHEMA_VERSION = 2;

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
  // Its lane, in the order of code points as on the other backends.
  lane: 'text COLLATE "C"',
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
    'lane',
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
    // The channel of the queue, once a job of it has had a lane: `lanes.postgres.ts` says what the rest is.
    lane_channel: 'text',
    lane_limits: 'text',
    lane_turn: 'bigint NOT NULL DEFAULT 0',
    lane_free_turn: 'bigint NOT NULL DEFAULT 0',
    lane_first_turn: 'bigint NOT NULL DEFAULT 0',
  },
  // Groups written before it was added are listed last.
  state: { sequence: 'bigint NOT NULL DEFAULT 0' },
  child: { error: 'text' },
  event: { writer: 'xid8' },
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
    [names.event, ADDED_COLUMNS.event],
  ];
}

/**
 * Makes the schema, or brings one of any earlier version up to date. Every statement can run again, and on tables in use.
 * One that needs a new table, column or index is added here, in a way that does nothing the second time.
 */
function schemaStatements(names: Names): ReadonlyArray<string> {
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
  const lane = quoteIdentifier(names.lane);
  const laneChange = quoteIdentifier(names.laneChange);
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
) WITH (fillfactor = 90)`,
    // Without a primary key, which nothing needs: every index is written with each event. And not in the log of the server,
    // where the events of a job were as much as the job. So a crash of the server empties this table.
    `CREATE UNLOGGED TABLE IF NOT EXISTS ${event} (
  id bigserial NOT NULL,
  queue text NOT NULL,
  xid xid8 NOT NULL,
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
    `CREATE TABLE IF NOT EXISTS ${lane} (
  queue text NOT NULL,
  name text COLLATE "C" NOT NULL,
  is_waiting boolean NOT NULL,
  turn bigint,
  held_until bigint,
  ends_at bigint,
  rate_started_at bigint NOT NULL,
  rate_ends_at bigint NOT NULL,
  rate_count bigint NOT NULL,
  stopped_until bigint NOT NULL,
  is_paused boolean NOT NULL,
  limits text,
  PRIMARY KEY (queue, name)
) WITH (fillfactor = 70)`,
    `CREATE TABLE IF NOT EXISTS ${laneChange} (
  queue text NOT NULL,
  id bigserial NOT NULL,
  lane text COLLATE "C" NOT NULL,
  waiting smallint NOT NULL,
  active smallint NOT NULL,
  at bigint NOT NULL,
  statement bigint NOT NULL,
  rank bigint NOT NULL,
  priority integer NOT NULL,
  place bigint NOT NULL,
  PRIMARY KEY (queue, id)
)`,
    ...addedColumns(names).flatMap(([table, columns]) =>
      Object.entries(columns).map(
        ([column, type]) => `ALTER TABLE ${quoteIdentifier(table)} ADD COLUMN IF NOT EXISTS ${column} ${type}`,
      ),
    ),
    // `xid` is what events are read by: the latest transaction to have begun as the event was written, or the event's own if
    // that is later. So an event comes after all that its transaction had seen, though that may have been written by a
    // transaction with a higher id. `writer` is its own. As defaults, they hold for the versions from before as well.
    `ALTER TABLE ${event} ALTER COLUMN writer SET DEFAULT pg_current_xact_id(), ALTER COLUMN xid SET DEFAULT
  GREATEST(pg_current_xact_id(), (pg_snapshot_xmax(pg_current_snapshot())::text::bigint - 1)::text::xid8)`,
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
    indexOn(indexes.jobLaned, `${job} (queue, lane, priority, sequence) WHERE state = 'laned'`),
    // Always true, but it keeps Postgres from looking for the jobs of one lane here.
    indexOn(indexes.jobLanedOrder, `${job} (queue, priority, sequence) WHERE state = 'laned' AND sequence <> 0`),
    // Unlike the index of all active jobs, which it would otherwise take for the smaller one.
    indexOn(indexes.jobLaneActive, `${job} (queue, lane) WHERE ${isActive('state')} AND lane IS NOT NULL`),
    indexOn(indexes.laneTurn, `${lane} (queue, turn) WHERE turn IS NOT NULL`),
    indexOn(indexes.laneHeld, `${lane} (queue, held_until, name) WHERE held_until IS NOT NULL`),
    indexOn(indexes.laneEnd, `${lane} (queue, ends_at) WHERE ends_at IS NOT NULL`),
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
    ...laneTriggers(names),
  ];
}

/**
 * Notes every change that can give a lane a job to claim, or room for one, or take that away: a job of it begins to wait,
 * ends to wait without being claimed, or is active no longer. Claims, which are what these notes are for, need none of
 * their own. The database does this itself, so that no statement can forget it. For a job without a lane it only has to
 * see that there is none.
 *
 * `statement` and those after it tell in which order the jobs that one statement changes come after each other: in that in
 * which they were dispatched, came due (then by priority and age), or ended.
 */
function laneTriggers(names: Names): ReadonlyArray<string> {
  const job = quoteIdentifier(names.job);
  const queue = quoteIdentifier(names.queue);
  const lane = quoteIdentifier(names.lane);
  const change = quoteIdentifier(names.laneChange);
  const note = quoteIdentifier(names.noteLane);
  const trigger = (kind: 'insert' | 'update' | 'delete', on: string, when: string) => {
    const name = `${names.noteLane}_${kind}`;
    return `DO $$ BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_trigger WHERE tgrelid = to_regclass(${quoteText(job)}) AND tgname = ${quoteText(name)}
  ) THEN
    CREATE TRIGGER ${quoteIdentifier(name)} AFTER ${on} ON ${job} FOR EACH ROW WHEN (${when})
      EXECUTE FUNCTION ${note}();
  END IF;
END $$`;
  };
  return [
    `CREATE OR REPLACE FUNCTION ${note}() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  noted_at bigint := ${NOW_MS};
  stamp bigint := (extract(epoch from statement_timestamp()) * 1000000)::bigint;
  position bigint := 0;
  importance integer := 0;
  place bigint;
  left_active smallint := 0;
  left_waiting smallint := 0;
BEGIN
  IF TG_OP = 'INSERT' THEN
    place := abs(NEW.sequence);
  ELSE
    position := COALESCE(CASE OLD.state
      WHEN 'delayed' THEN OLD.process_at WHEN 'active' THEN OLD.lock_expires_at ELSE OLD.finish_sequence END, 0);
    place := abs(OLD.sequence);
    IF OLD.state = 'delayed' THEN
      importance := OLD.priority;
      place := OLD.sequence;
    END IF;
    IF OLD.lane IS NOT NULL THEN
      left_active := CASE WHEN OLD.state = 'active' THEN 1 ELSE 0 END;
      left_waiting := CASE
        WHEN OLD.state = 'laned' AND (TG_OP = 'DELETE' OR NEW.state <> 'active') THEN 1 ELSE 0 END;
    END IF;
    IF left_active = 1 THEN
      -- Whatever it finds waiting, as another transaction may be adding a job that this one does not see.
      PERFORM pg_notify(q.lane_channel, '') FROM ${queue} AS q
      LEFT JOIN ${lane} AS l ON l.queue = q.name AND l.name = OLD.lane
      WHERE q.name = OLD.queue AND q.lane_channel IS NOT NULL AND NOT q.is_paused
      AND COALESCE(l.limits, q.lane_limits)::json ->> 'concurrency' IS NOT NULL;
    END IF;
    IF left_active + left_waiting > 0 AND (TG_OP = 'DELETE' OR NEW.state <> 'laned' OR NEW.lane <> OLD.lane) THEN
      INSERT INTO ${change} (queue, lane, waiting, active, at, statement, rank, priority, place)
      VALUES (OLD.queue, OLD.lane, -left_waiting, -left_active, noted_at, stamp, position, importance, place);
      left_active := 0;
    END IF;
  END IF;
  IF TG_OP <> 'DELETE' THEN
    IF NEW.state = 'laned' THEN
      INSERT INTO ${change} (queue, lane, waiting, active, at, statement, rank, priority, place)
      VALUES (NEW.queue, NEW.lane, 1, -left_active, noted_at, stamp, position, importance, place);
    END IF;
  END IF;
  RETURN NULL;
END $$`,
    trigger('insert', 'INSERT', "NEW.state = 'laned'"),
    trigger(
      'update',
      'UPDATE OF state, lane',
      `(OLD.lane IS NOT NULL OR NEW.lane IS NOT NULL) AND (OLD.state <> NEW.state OR OLD.lane IS DISTINCT FROM NEW.lane)
        AND NEW.state <> 'active'`,
    ),
    trigger('delete', 'DELETE', "OLD.lane IS NOT NULL AND OLD.state IN ('laned', 'active')"),
  ];
}

export function queueSchema(names: Names): PostgresSchema {
  return {
    kind: 'effect-queue',
    prefix: names.prefix,
    version: SCHEMA_VERSION,
    versionTable: names.queue,
    tables: tablesOf(names),
    relations: [names.sequence, ...Object.values(names.indexes)],
    columns: addedColumns(names).flatMap(([table, columns]) =>
      Object.keys(columns).map((column) => ({ table, column })),
    ),
    statements: schemaStatements(names),
  };
}

/** In the order in which `schemaScript` locks them: jobs first, because nearly every transaction begins with that table. */
function tablesOf(names: Names): ReadonlyArray<string> {
  return [
    names.job,
    names.queue,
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
    names.lane,
    names.laneChange,
  ];
}
