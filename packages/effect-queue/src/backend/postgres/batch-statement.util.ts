import { MINUTE_MS } from '../counts.util.ts';
import { BATCH, isActive, NOW_MS, TRIM_EVERY } from './internal.postgres.ts';
import type { Int, Names } from './internal.postgres.ts';
import { quoteIdentifier, quoteText } from './sql-text.util.ts';

/** The parameters of `batchStatement`, in their order. */
export type BatchParameters = readonly [
  queue: string,
  /** The jobs to complete, as JSON. */
  completions: string,
  /** How many jobs to claim at the most. */
  count: number,
  token: string,
  lockMs: number,
  channel: string,
  /** Whether to complete jobs that somebody waits for as well. The caller has to answer them in the same transaction. */
  withAwaited: boolean,
  /** Where to start to look for waiting jobs in their order, and for delayed ones. */
  fromPriority: number,
  fromSequence: string,
  fromDue: number,
];

/** A row for each job that was claimed, or one without a job. The first columns are the same in each. */
export type BatchRow = {
  /** The jobs that were completed, as `<place in the input>:<finish_sequence>`. */
  readonly settled: string | null;
  /** `transaction` if nothing was claimed and it takes a transaction to find out what can be. */
  readonly outcome: 'done' | 'paused' | 'transaction';
  readonly now: Int;
  /** Milliseconds until a delayed job is due, or less than 0 if one is. Only if nothing was claimed. */
  readonly due_in: Int | null;
  readonly schedule_in: Int | null;
  /** Whether the queue counts the jobs that end. If the statement does not fit that, it completes none. */
  readonly keeps_counts: boolean;
  /** Whether the counts have a new row, so that those of the minutes before can be put together. */
  readonly has_new_count: boolean;
  /** Whether it is time to trim the events. */
  readonly trim_events: boolean;
  /** Milliseconds of the server's time. */
  readonly took: number;
  readonly id: string | null;
  readonly data: string;
  readonly options: string;
  readonly priority: number;
  readonly sequence: Int;
  readonly attempts_made: number;
  readonly attempts_started: number;
  readonly stalled_count: number;
  readonly created_at: Int;
  readonly process_at: Int | null;
  readonly processed_at: Int;
  /** `RareColumns` as JSON, if the job has any. */
  readonly rare: string | null;
};

/** What few jobs have. In one column, because reading a row costs by the column. */
export type RareColumns = readonly [
  result: string | null,
  failedReason: string | null,
  error: string | null,
  progress: string | null,
  traceContext: string | null,
  deduplicationId: string | null,
  metadata: string | null,
  parentQueue: string | null,
  parentId: string | null,
  waits: string | null,
  isAwaited: boolean | null,
];

/** The setting that tells later statements of the same transaction which jobs were completed. */
export const SETTLED_SETTING = 'effect_queue.settled';

/**
 * Completes jobs and claims others, in one statement and so in one round trip. It waits for no lock: it leaves out a job
 * that is locked, and one that has more to it than its own row. Those are settled one by one, in transactions.
 *
 * All of it sees the database as it was at the start. So a claim does not see what the completions change, and it needs
 * to know only how many there were.
 *
 * `one = 1` and `CASE ... END = 1` are always true for the rows that matter. They tell the planner to expect few rows, so
 * that it goes to each by its place, and does not read the whole table while that is small. A plan is kept, and the table
 * grows.
 *
 * `isCounted` is for queues that count the jobs that end, and spares the others what that costs.
 */
export function batchStatement(names: Names, isCounted: boolean): string {
  const job = quoteIdentifier(names.job);
  const queueTable = quoteIdentifier(names.queue);
  const event = quoteIdentifier(names.event);
  const key = quoteIdentifier(names.key);
  const schedule = quoteIdentifier(names.schedule);
  const count = quoteIdentifier(names.count);
  // As in `makeCounting`.
  const counted = `
    ended AS MATERIALIZED (
      SELECT now / ${MINUTE_MS} AS minute, (SELECT count(*) FROM settled) AS completed FROM input
    ),
    slot AS MATERIALIZED (
      SELECT id FROM ${count} WHERE queue = $1 AND minute = (SELECT minute FROM ended) AND NOT is_closed
      AND (SELECT completed FROM ended) > 0 LIMIT 1 FOR UPDATE SKIP LOCKED
    ),
    bumped AS (
      UPDATE ${count} AS c SET completed = c.completed + ended.completed FROM ended WHERE c.id = (SELECT id FROM slot)
    ),
    opened AS (
      INSERT INTO ${count} (queue, minute, completed)
      SELECT $1, minute, completed FROM ended WHERE completed > 0 AND NOT EXISTS (SELECT 1 FROM slot)
      RETURNING id
    ),`;
  const sequence = `${quoteText(quoteIdentifier(names.sequence))}::regclass`;
  // Postgres locks the tables of a statement in the order in which it names them. As this one runs all the time, it begins with
  // the jobs, for `schemaScript` to get its locks. So this is no CTE before `locked`.
  const keepsCounts = `EXISTS (SELECT 1 FROM ${queueTable} WHERE name = $1 AND counts_keep_ms IS NOT NULL)`;
  return `
    WITH input AS MATERIALIZED (
      SELECT ${NOW_MS} AS now
    ),
    -- The jobs to complete that need nothing but their own row, and that nobody has locked.
    locked AS MATERIALIZED (
      SELECT i.ord, i.id, i.result, i.gone, found.place
      FROM input, json_to_recordset($2::json) AS i(ord integer, id text, token text, result text, gone boolean, one integer)
      CROSS JOIN LATERAL (
        SELECT j.ctid AS place FROM ${job} AS j
        WHERE j.queue = $1 AND j.id = i.id AND ${isActive('j.state')} AND j.lock_token = i.token
        AND j.lock_expires_at > (SELECT now FROM input) AND j.cancel_reason IS NULL AND j.parent_id IS NULL
        AND j.deduplication_id IS NULL AND ($7::boolean OR j.is_awaited IS NOT TRUE)
        AND (NOT i.gone OR (j.child_count = 0 AND j.terms IS NULL AND j.log_id IS NULL))
        FOR UPDATE SKIP LOCKED
      ) AS found
      WHERE i.one = 1 AND ${isCounted ? '' : 'NOT '}${keepsCounts}
    ),
    held AS MATERIALIZED (
      SELECT ordered.*, nextval(${sequence}) AS finish FROM (SELECT * FROM locked ORDER BY ord) AS ordered
    ),
    completed AS (
      UPDATE ${job} AS j SET state = 'completed', result = h.result, error = NULL, lock_token = NULL, lock_expires_at = NULL,
        attempts_made = j.attempts_made + 1, finished_at = input.now, finish_sequence = h.finish
      FROM held AS h, input WHERE j.ctid = h.place AND NOT h.gone
      RETURNING h.ord, h.id, h.finish
    ),
    removed AS (
      DELETE FROM ${job} AS j USING held AS h WHERE j.ctid = h.place AND h.gone
      RETURNING h.ord, h.id, h.finish
    ),
    settled AS MATERIALIZED (SELECT * FROM completed UNION ALL SELECT * FROM removed),${isCounted ? counted : ''}
    -- With a rate, a stop or lanes (is_counted), what a claim takes has to be counted under the lock of the queue: not here.
    q AS MATERIALIZED (
      SELECT q.is_paused, q.concurrency,
        q.rate_max IS NOT NULL OR q.stopped_until > (SELECT now FROM input) OR q.lane_channel IS NOT NULL AS is_counted,
        q.lane_channel IS NOT NULL AS has_lanes,
        CASE WHEN q.concurrency IS NOT NULL THEN (
          SELECT count(*) FROM ${job} WHERE queue = $1 AND state = 'active'
        ) END AS active
      FROM ${queueTable} AS q WHERE q.name = $1
    ),
    -- A job that ends hands its slot on, for which no other claim has to be kept away. More than that takes the lock of the queue.
    room AS MATERIALIZED (
      SELECT CASE
        WHEN q.is_paused OR q.is_counted THEN 0
        WHEN q.concurrency IS NOT NULL THEN GREATEST(0, LEAST(
          $3::integer, (SELECT count(*) FROM settled), q.concurrency - q.active + (SELECT count(*) FROM settled)
        ))
        ELSE $3::integer END AS room
      FROM (SELECT 1) AS one LEFT JOIN q ON true
    ),
    due AS MATERIALIZED (
      SELECT ctid AS place, priority, sequence, lane, true AS is_due FROM ${job}
      WHERE queue = $1 AND state = 'delayed' AND process_at >= $10::bigint AND process_at <= (SELECT now FROM input)
      AND (SELECT room FROM room) > 0
      ORDER BY process_at LIMIT ${BATCH} FOR UPDATE SKIP LOCKED
    ),
    ready AS MATERIALIZED (
      SELECT ctid AS place, priority, sequence, NULL::text AS lane, false AS is_due FROM ${job}
      WHERE queue = $1 AND state = 'waiting' AND (priority, sequence) >= ($8::integer, $9::bigint)
      ORDER BY priority, sequence LIMIT (SELECT room FROM room) FOR UPDATE SKIP LOCKED
    ),
    chosen AS MATERIALIZED (
      SELECT place, is_due, lane, row_number() OVER (ORDER BY lane IS NOT NULL, priority, sequence) AS n
      FROM (SELECT * FROM due UNION ALL SELECT * FROM ready) AS found
    ),
    taken AS (
      SELECT chosen.*, n <= room.room AND lane IS NULL AS is_taken FROM chosen, room WHERE CASE WHEN is_due OR n <= room.room THEN 1 ELSE 0 END = 1
    ),
    moved AS (
      UPDATE ${job} AS j SET
        state = CASE WHEN t.is_taken THEN 'active' WHEN t.lane IS NULL THEN 'waiting' ELSE 'laned' END,
        attempts_started = j.attempts_started + CASE WHEN t.is_taken THEN 1 ELSE 0 END,
        processed_at = CASE WHEN t.is_taken THEN input.now ELSE j.processed_at END,
        lock_token = CASE WHEN t.is_taken THEN $4::text END,
        lock_expires_at = CASE WHEN t.is_taken THEN input.now + $5::bigint END
      FROM taken AS t, input WHERE j.ctid = t.place
      RETURNING t.n, t.is_taken, j.id, j.data, j.options, j.priority, j.sequence, j.attempts_made, j.attempts_started, j.stalled_count,
        j.created_at, j.process_at, j.processed_at, j.deduplication_id,
        CASE WHEN COALESCE(j.result, j.failed_reason, j.error, j.progress, j.trace_context, j.deduplication_id, j.metadata,
          j.parent_id, j.waits, CASE WHEN j.is_awaited THEN '' END) IS NOT NULL
        THEN json_build_array(j.result, j.failed_reason, j.error, j.progress, j.trace_context, j.deduplication_id,
          j.metadata, j.parent_queue, j.parent_id, j.waits, j.is_awaited)::text END AS rare
    ),
    claimed AS MATERIALIZED (SELECT * FROM moved WHERE is_taken),
    -- In the order of lockKeys, or a dispatch with the same keys and this could wait for each other.
    freed AS (
      DELETE FROM ${key} WHERE queue = $1 AND id = ANY(ARRAY(
        SELECT k.id FROM claimed AS c JOIN ${key} AS k ON k.id = c.deduplication_id AND k.job_id = c.id
        WHERE c.deduplication_id IS NOT NULL AND k.queue = $1 AND k.mode = 'debounce'
        ORDER BY k.id FOR UPDATE OF k
      ))
    ),
    recorded AS (
      INSERT INTO ${event} (queue, type, job_id, at)
      SELECT $1, e.type, e.id, input.now
      FROM (
        SELECT 0 AS part, ord AS n, 'completed' AS type, id FROM settled
        UNION ALL SELECT 1, n, 'active', id FROM claimed
        ORDER BY 1, 2
      ) AS e, input
      RETURNING id
    ),
    -- Others may have passed over what this had locked and leaves, or have waited for a slot that it does not fill.
    woken AS MATERIALIZED (
      SELECT count(pg_notify($6::text, '')) AS woken FROM (SELECT 1) AS one
      WHERE NOT COALESCE((SELECT is_paused FROM q), false) AND (
        (SELECT count(*) FROM moved WHERE NOT is_taken) > 0
        OR (
          (SELECT concurrency FROM q) IS NOT NULL AND (SELECT count(*) FROM settled) > (SELECT count(*) FROM claimed)
          AND (
            (SELECT 1 FROM ${job} WHERE queue = $1 AND state = 'waiting' ORDER BY priority, sequence LIMIT 1) IS NOT NULL
            OR (SELECT min(process_at) FROM ${job} WHERE queue = $1 AND state = 'delayed') <= (SELECT now FROM input)
            OR (SELECT has_lanes FROM q)
          )
        )
      )
    ),
    answer AS MATERIALIZED (
      SELECT
        set_config('${SETTLED_SETTING}', COALESCE((SELECT string_agg(ord || ':' || finish, ',') FROM settled), ''), true) AS settled,
        (SELECT now FROM input) AS now,
        ${keepsCounts} AS keeps_counts,
        ${isCounted ? 'EXISTS (SELECT 1 FROM opened)' : 'false'} AS has_new_count,
        CASE
          WHEN (SELECT is_paused FROM q) THEN 'paused'
          WHEN $3::integer > 0 AND (SELECT count(*) FROM claimed) = 0 AND (
            (SELECT is_counted OR concurrency IS NOT NULL FROM q) OR (SELECT count(*) FROM taken) > 0
            -- The queue was obliterated while a job with a lane was added, and does not know that it has one.
            OR EXISTS (SELECT 1 FROM ${job} WHERE queue = $1 AND state = 'laned')
          ) THEN 'transaction'
          ELSE 'done' END AS outcome,
        CASE WHEN $3::integer > 0 AND (SELECT count(*) FROM claimed) = 0 THEN (
          SELECT min(process_at) FROM ${job} WHERE queue = $1 AND state = 'delayed'
        ) - (SELECT now FROM input) END AS due_in,
        CASE WHEN $3::integer > 0 THEN (
          SELECT due_at FROM ${schedule} WHERE queue = $1 AND due_at IS NOT NULL ORDER BY due_at LIMIT 1
        ) - (SELECT now FROM input) END AS schedule_in,
        (SELECT count(*) FROM recorded WHERE id % ${TRIM_EVERY} = 0) > 0 AS trim_events,
        (SELECT woken FROM woken) AS woken,
        (extract(epoch from clock_timestamp()) * 1000 - (SELECT now FROM input))::float8 AS took
    )
    SELECT a.settled, a.outcome, a.now, a.due_in, a.schedule_in, a.took, a.trim_events, a.keeps_counts, a.has_new_count, c.id, c.data, c.options, c.priority, c.sequence,
      c.attempts_made, c.attempts_started, c.stalled_count, c.created_at, c.process_at, c.processed_at, c.rare
    FROM answer AS a LEFT JOIN claimed AS c ON true ORDER BY c.n
  `;
}
