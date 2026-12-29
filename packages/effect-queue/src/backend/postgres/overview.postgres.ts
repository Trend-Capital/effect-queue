import { Effect } from 'effect';
import type { Statement } from 'effect/sql';
import { JobState, QueueEventType } from '../../job/job.type.ts';
import type { OverviewOperations } from '../contract/overview.type.ts';
import { countsBy } from '../overview.util.ts';
import { endedIn, SUMS } from './counts.postgres.ts';
import type { CountRow } from './counts.postgres.ts';
import { inStoredState, run, stateOf } from './internal.postgres.ts';
import type { Int, PostgresInternals } from './internal.postgres.ts';
import type { LaneQueueRow } from './lanes.postgres.ts';
import { allLimitsOf } from './limits.postgres.ts';
import type { LimitRow } from './limits.postgres.ts';
import { storable } from './sql-text.util.ts';

/** Jobs of a priority, and priorities, that are looked at for the job that has waited the longest. */
const LOOKED_AT = 1_000;
const PRIORITIES = 20;

type OverviewRow = Partial<LimitRow & LaneQueueRow> &
  CountRow & {
    readonly asked: string;
    readonly now: Int;
    readonly oldest: Int | null;
    readonly counts_keep_ms: Int | null;
    readonly counts_since: Int | null;
    readonly version: string | null;
  };

export function overviewOperations(internals: PostgresInternals): OverviewOperations {
  const { countTable, emit, eventTable, jobTable, now, queueTable, readNow, scheduleTable, sql, workerTable } =
    internals;

  /** The names in the `queue` column of a table, which has an index that begins with it. Reads one entry for each. */
  const namesIn = (table: Statement.Fragment | Statement.Identifier) => sql`
    SELECT name FROM (
      WITH RECURSIVE names AS (
        SELECT min(queue) AS name FROM ${table}
        UNION ALL
        SELECT (SELECT min(queue) FROM ${table} WHERE queue > names.name) FROM names WHERE names.name IS NOT NULL
      )
      SELECT name FROM names WHERE name IS NOT NULL
    ) AS found
  `;

  /** Ordered by all of the index, or Postgres may read and sort the whole queue while it has no statistics of the table. */
  const lowerPriority = (isStored: string, condition: Statement.Fragment) => sql`
    SELECT priority FROM ${jobTable} WHERE queue = asked.name AND ${sql.literal(isStored)} AND ${condition}
    ORDER BY priority DESC, sequence DESC LIMIT 1
  `;

  const firstOf = (isStored: string, condition: string, order: string) => sql`
    SELECT GREATEST(created_at, process_at, processed_at) AS since FROM ${jobTable}
    WHERE queue = asked.name AND ${sql.literal(isStored)} AND priority = lowest.priority AND ${sql.literal(condition)}
    ORDER BY priority ${sql.literal(order)}, sequence ${sql.literal(order)} LIMIT ${LOOKED_AT}
  `;

  /** Since when the first jobs of each priority have waited. Last-in, first-out jobs have numbers that count down. */
  const waitingSince = (isStored: string) => sql`(
    WITH RECURSIVE priorities AS (
      (${lowerPriority(isStored, sql`true`)})
      UNION ALL
      SELECT (${lowerPriority(isStored, sql`priority < priorities.priority`)}) FROM priorities
      WHERE priorities.priority IS NOT NULL
    )
    SELECT waiting.since
    FROM (SELECT priority FROM priorities WHERE priority IS NOT NULL LIMIT ${PRIORITIES}) AS lowest
    CROSS JOIN LATERAL (
      (${firstOf(isStored, 'sequence >= 0', 'ASC')}) UNION ALL (${firstOf(isStored, 'sequence < 0', 'DESC')})
    ) AS waiting
  )`;

  /** When the job began to wait that has waited the longest. */
  const oldest = sql`
    SELECT min(since) AS since FROM (
      ${sql.join(' UNION ALL ', false)(inStoredState(JobState.WAITING).map(waitingSince))}
      UNION ALL
      (
        SELECT process_at FROM ${jobTable} WHERE queue = asked.name AND state = 'delayed'
        ORDER BY process_at LIMIT 1
      )
    ) AS candidates
  `;

  return {
    getQueues: run(
      Effect.map(
        sql<{ readonly name: string }>`
            SELECT name FROM ${queueTable}
            UNION ${namesIn(eventTable)}
            UNION ${namesIn(jobTable)}
            UNION ${namesIn(scheduleTable)}
            UNION ${namesIn(workerTable)}
          `,
        // Sorted here: Postgres sorts by the collation of the database.
        (rows) => rows.map(({ name }) => name).sort(),
      ),
      'list the queues',
    ),

    getOverviews: (queues) =>
      queues.length === 0
        ? Effect.succeed([])
        : run(
            sql.withTransaction(
              Effect.gen(function* () {
                // Postgres expects thousands of rows where there are a few, and would spend a fifth of a second on compiling this.
                yield* sql`SELECT set_config('jit', 'off', true)`;
                const asked = sql`json_array_elements_text(${JSON.stringify([...new Set(queues)])}::json)`;
                const rows = yield* sql<OverviewRow>`
                SELECT q.*, asked.name AS asked, ${now} AS now, oldest.since AS oldest, total.*
                FROM ${asked} AS asked(name)
                LEFT JOIN ${queueTable} AS q ON q.name = asked.name
                CROSS JOIN LATERAL (${oldest}) AS oldest
                CROSS JOIN LATERAL (
                  SELECT ${sql.literal(SUMS)} FROM ${countTable} WHERE queue = asked.name AND NOT is_closed
                ) AS total
              `;
                const counts = yield* sql<{ readonly queue: string; readonly state: string; readonly count: Int }>`
                SELECT queue, state, count(*) AS count FROM ${jobTable}
                WHERE queue = ANY(ARRAY(SELECT * FROM ${asked}))
                GROUP BY queue, state
              `;
                const found = new Map(rows.map((row) => [row.asked, row]));
                return queues.map((queue) => {
                  const row = found.get(queue);
                  const count = (state: JobState) =>
                    counts.reduce(
                      (sum, entry) =>
                        entry.queue === queue && stateOf(entry.state) === state ? sum + Number(entry.count) : sum,
                      0,
                    );
                  return {
                    queue,
                    counts: countsBy(count),
                    isPaused: row?.is_paused === true,
                    limits: allLimitsOf(row ?? {}),
                    oldestWaitingMs: row?.oldest == null ? 0 : Math.max(0, Number(row.now) - Number(row.oldest)),
                    ended:
                      row?.counts_keep_ms == null
                        ? undefined
                        : { keepMs: Number(row.counts_keep_ms), since: Number(row.counts_since), total: endedIn(row) },
                    version: row?.version ?? undefined,
                  };
                });
              }),
            ),
            'read the queues',
          ),

    publishEvent: (queue, { detail, jobId }) =>
      run(
        Effect.flatMap(readNow, (at) =>
          emit(queue, at, [{ type: QueueEventType.CUSTOM, jobId: jobId && storable(jobId), detail: storable(detail) }]),
        ),
        'publish an event',
      ),
  };
}
