import { Effect } from 'effect';
import type { SqlClient, SqlError, Statement } from 'effect/sql';
import { whole } from '../backend.util.ts';
import type { CountOperations, EndedCounts } from '../contract/counts.type.ts';
import { firstMinute, firstToRead, isEnd, MINUTE_MS, minuteOf, NO_ENDED } from '../counts.util.ts';
import { run } from './internal.postgres.ts';
import type { Int, NewEvent, PostgresInternals } from './internal.postgres.ts';

/** Minutes folded or deleted at once. */
const TIDY_BATCH = 1_000;

export type CountRow = { readonly completed: Int; readonly failed: Int; readonly cancelled: Int };

/** A count is wanted when the queue's row has `counts_keep_ms`. What a statement reads to know: null if it has none. */
type Counting = { readonly counts_keep_ms?: Int | null };

export type CountTables = { readonly countTable: Statement.Identifier; readonly queueTable: Statement.Identifier };

/**
 * How jobs that end are counted.
 *
 * One row per queue and minute would make settlements wait for each other, so a settlement adds to any row of its minute
 * that no other has, or to a new one. It waits for nobody, so it has no place in the order in which rows are locked. Once
 * the minute is over its rows are merged into one, which is closed, and added to the row of minute 0, which so has the
 * total of every closed minute.
 */
export function makeCounting(sql: SqlClient.SqlClient, { countTable, queueTable }: CountTables) {
  const keepMs = (queue: string) => sql`(SELECT counts_keep_ms FROM ${queueTable} WHERE name = ${queue})`;

  /**
   * The parts of a WITH that add to the counts of a minute. `source` is what to add, as `FROM` a query with the columns
   * completed, failed and cancelled that has one row, or none to add nothing. `opened` has a row if there is a new row.
   */
  function counted(queue: string, minute: Statement.Fragment, source: Statement.Fragment): Statement.Fragment {
    return sql`
      slot AS MATERIALIZED (
        SELECT id FROM ${countTable}
        WHERE queue = ${queue} AND minute = ${minute} AND NOT is_closed AND EXISTS (SELECT 1 ${source})
        LIMIT 1
        FOR UPDATE SKIP LOCKED
      ),
      bumped AS (
        UPDATE ${countTable} AS c
        SET completed = c.completed + ended.completed, failed = c.failed + ended.failed,
          cancelled = c.cancelled + ended.cancelled
        FROM (SELECT completed, failed, cancelled ${source}) AS ended
        WHERE c.id = (SELECT id FROM slot)
      ),
      opened AS (
        INSERT INTO ${countTable} (queue, minute, completed, failed, cancelled)
        SELECT ${queue}, ${minute}, completed, failed, cancelled ${source}
        AND NOT EXISTS (SELECT 1 FROM slot)
        RETURNING id
      )
    `;
  }

  /** Counts the jobs that ended at `at`, for a queue that counts. */
  function countEnded(queue: string, at: number, ended: EndedCounts): Effect.Effect<void, SqlError.SqlError> {
    const { cancelled, completed, failed } = ended;
    return Effect.flatMap(
      sql`
        WITH ended AS (
          SELECT ${completed}::integer AS completed, ${failed}::integer AS failed, ${cancelled}::integer AS cancelled
        ),
        ${counted(queue, sql`${minuteOf(at)}::bigint`, sql`FROM ended WHERE true`)}
        SELECT id FROM opened
      `,
      (opened) => (opened.length > 0 ? tidy(queue, at) : Effect.void),
    );
  }

  /** Counts what a transition's events say, if `row`, which the statement that recorded them returned, asks for it. */
  function countEvents(
    queue: string,
    at: number,
    events: ReadonlyArray<NewEvent>,
    row: Counting | undefined,
  ): Effect.Effect<void, SqlError.SqlError> {
    return row?.counts_keep_ms == null
      ? Effect.void
      : countEnded(
          queue,
          at,
          events.reduce((all, { type }) => (isEnd(type) ? { ...all, [type]: all[type] + 1 } : all), NO_ENDED),
        );
  }

  /**
   * Closes the minutes that are over, and deletes those too old to keep. Rows that another transaction has are left for the
   * next time, so this waits for nobody either.
   */
  function tidy(queue: string, at: number): Effect.Effect<void, SqlError.SqlError> {
    const columns = sql.literal('completed, failed, cancelled');
    const oldest = sql`(SELECT (${at}::bigint - counts_keep_ms) / ${sql.literal(String(MINUTE_MS))}
      FROM ${queueTable} WHERE name = ${queue})`;
    const sums = sql.literal('sum(completed) AS completed, sum(failed) AS failed, sum(cancelled) AS cancelled');
    return Effect.asVoid(sql`
      WITH over AS (
        DELETE FROM ${countTable} WHERE id = ANY(ARRAY(
          SELECT id FROM ${countTable} WHERE queue = ${queue} AND NOT is_closed AND minute < ${minuteOf(at)}
          ORDER BY minute
          LIMIT ${TIDY_BATCH}
          FOR UPDATE SKIP LOCKED
        ))
        RETURNING minute, ${columns}
      ),
      merged AS (
        INSERT INTO ${countTable} (queue, minute, is_closed, ${columns})
        SELECT ${queue}, minute, true, ${sums} FROM over
        WHERE minute >= ${oldest}
        GROUP BY minute
      ),
      expired AS (
        DELETE FROM ${countTable} WHERE id = ANY(ARRAY(
          SELECT id FROM ${countTable}
          WHERE queue = ${queue} AND is_closed AND minute < ${oldest}
          ORDER BY minute
          LIMIT ${TIDY_BATCH}
          FOR UPDATE SKIP LOCKED
        ))
      )
      INSERT INTO ${countTable} (queue, minute, ${columns})
      SELECT ${queue}, 0, ${sums} FROM over HAVING count(*) > 0
    `);
  }

  return { countEnded, countEvents, counted, keepMs, tidy };
}

export function countOperations({ begin, countTable, now, queueTable, sql }: PostgresInternals): CountOperations {
  return {
    keepMinuteCounts: (queue, keepMs) =>
      run(
        sql.withTransaction(
          Effect.gen(function* () {
            yield* begin;
            // The queue's row is locked first, so that this has the counts to itself but for the settlements under way.
            yield* sql`
              INSERT INTO ${queueTable} (name) VALUES (${queue}) ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
            `;
            const [row] = yield* sql<Counting & { readonly now: Int }>`
              SELECT counts_keep_ms, ${now} AS now FROM ${queueTable} WHERE name = ${queue}
            `;
            const at = Number(row?.now);
            const old = row?.counts_keep_ms == null ? undefined : Number(row.counts_keep_ms);
            if (keepMs === undefined || old === undefined) {
              yield* sql`DELETE FROM ${countTable} WHERE queue = ${queue}`;
              const startedAt = keepMs === undefined ? null : at;
              yield* sql`
                UPDATE ${queueTable}
                SET counts_keep_ms = ${keepMs === undefined ? null : whole(keepMs)}, counts_since = ${startedAt},
                  counts_complete_from = ${startedAt}
                WHERE name = ${queue}
              `;
              return;
            }
            const kept = Math.min(old, whole(keepMs));
            yield* sql`
              DELETE FROM ${countTable} WHERE queue = ${queue} AND is_closed AND minute < ${firstMinute(at, kept)}
            `;
            yield* sql`
              UPDATE ${queueTable}
              SET counts_keep_ms = ${whole(keepMs)}, counts_complete_from = GREATEST(counts_complete_from, ${at - kept})
              WHERE name = ${queue}
            `;
          }),
        ),
        'keep the counts per minute',
      ),

    getMinuteCounts: (queue, lastMs) =>
      run(
        Effect.gen(function* () {
          const [row] = yield* sql<
            CountRow & { readonly now: Int; readonly keep_ms: Int; readonly since: Int; readonly complete_from: Int }
          >`
            SELECT ${now} AS now, q.counts_keep_ms AS keep_ms, q.counts_since AS since,
              q.counts_complete_from AS complete_from, total.*
            FROM ${queueTable} AS q CROSS JOIN LATERAL (
              SELECT ${sql.literal(SUMS)} FROM ${countTable} WHERE queue = q.name AND NOT is_closed
            ) AS total
            WHERE q.name = ${queue} AND q.counts_keep_ms IS NOT NULL
          `;
          if (row === undefined) {
            return undefined;
          }
          const at = Number(row.now);
          const keepMs = Number(row.keep_ms);
          const minutes = yield* sql<CountRow & { readonly minute: Int }>`
            SELECT minute, ${sql.literal(SUMS)} FROM ${countTable}
            WHERE queue = ${queue} AND minute BETWEEN ${firstToRead({ now: at, keepMs }, lastMs)} AND ${minuteOf(at)}
            GROUP BY minute
          `;
          return {
            now: at,
            keepMs,
            since: Number(row.since),
            completeFrom: Number(row.complete_from),
            total: endedIn(row),
            minutes: minutes.map((entry) => ({ minute: Number(entry.minute), ...endedIn(entry) })),
          };
        }),
        'read the counts per minute',
      ),
  };
}

export const SUMS = `COALESCE(sum(completed), 0) AS completed, COALESCE(sum(failed), 0) AS failed,
  COALESCE(sum(cancelled), 0) AS cancelled`;

export function endedIn({ cancelled, completed, failed }: CountRow): EndedCounts {
  return { completed: Number(completed), failed: Number(failed), cancelled: Number(cancelled) };
}
