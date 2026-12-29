import { Effect } from 'effect';
import type { HistoryOperations } from '../contract/history.type.ts';
import { parseAttempt } from '../history.util.ts';
import { LockLostError } from '../queue-backend.service.ts';
import { run } from './internal.postgres.ts';
import type { Int, PostgresInternals } from './internal.postgres.ts';
import { storable } from './sql-text.util.ts';

/** `at` is null in the only row of a page without lines. */
type LogRow = {
  readonly log_count: Int;
  readonly first: Int | null;
  readonly at: Int | null;
  readonly attempt: Int;
  readonly line: string;
};

export function historyOperations(internals: PostgresInternals): HistoryOperations {
  const { begin, held, jobTable, logTable, sequence, sql } = internals;
  return {
    getAttempts: (queue, id) =>
      run(
        // As JSON, because not every client reads an array.
        sql<{ readonly attempts: string | null }>`
          SELECT array_to_json(attempts)::text AS attempts FROM ${jobTable} WHERE queue = ${queue} AND id = ${id}
        `,
        'read the attempts of a job',
      ).pipe(Effect.map(([row]) => (JSON.parse(row?.attempts ?? '[]') as ReadonlyArray<string>).map(parseAttempt))),

    // A line's position counts every line the job has logged, so the ones to keep are the last positions.
    appendLogs: (queue, { id, keep, lines, skipped = 0, token }) =>
      run(
        sql.withTransaction(
          Effect.gen(function* () {
            const at = yield* begin;
            // A log has an id of its own: a job's id can be used again, and a version that knows no logs may have deleted
            // the job that had it before.
            const [job] = yield* sql<{ readonly log_id: Int; readonly log_count: Int; readonly attempts_started: Int }>`
              UPDATE ${jobTable} SET log_id = COALESCE(log_id, nextval(${sequence}::regclass)),
                log_count = COALESCE(log_count, 0) + ${skipped + lines.length}
              WHERE queue = ${queue} AND id = ${id} AND ${held(token, at)}
              RETURNING log_id, log_count, attempts_started
            `;
            if (job === undefined) {
              return false;
            }
            const last = Number(job.log_count);
            yield* sql`
              INSERT INTO ${logTable} (log_id, position, at, attempt, line)
              SELECT ${job.log_id}, ${last - lines.length} + ordinality, ${at}, ${Number(job.attempts_started)}, value
              FROM json_array_elements_text(${JSON.stringify(lines.map(storable))}::json) WITH ORDINALITY
            `;
            const before = Math.max(last - keep, skipped > 0 ? last - lines.length : 0);
            if (before > 0) {
              yield* sql`DELETE FROM ${logTable} WHERE log_id = ${job.log_id} AND position <= ${before}`;
            }
            return true;
          }),
        ),
        'write the log of a job',
      ).pipe(Effect.flatMap((isHeld) => (isHeld ? Effect.void : Effect.fail(new LockLostError({ jobId: id }))))),

    getLogs: (queue, id, { limit, offset }) =>
      run(
        // One statement, so that the numbers are right for the lines while the job goes on.
        sql<LogRow>`
          SELECT job.log_count, job.first, page.at, page.attempt, page.line
          FROM (
            SELECT log_id, log_count, (SELECT min(position) FROM ${logTable} WHERE log_id = j.log_id) AS first
            FROM ${jobTable} AS j WHERE queue = ${queue} AND id = ${id} AND log_id IS NOT NULL
          ) AS job
          LEFT JOIN LATERAL (
            SELECT position, at, attempt, line FROM ${logTable} AS l
            WHERE l.log_id = job.log_id AND l.position >= job.first + ${offset}
            ORDER BY position LIMIT ${limit}
          ) AS page ON true
          ORDER BY page.position
        `,
        'read the log of a job',
      ).pipe(
        Effect.map((rows) => {
          const [job] = rows;
          const count = Number(job?.log_count ?? 0);
          const dropped = job?.first == null ? count : Number(job.first) - 1;
          return {
            lines: rows.flatMap(({ at, attempt, line }) =>
              at === null ? [] : [{ text: line, at: Number(at), attempt: Number(attempt) }],
            ),
            total: count - dropped,
            dropped,
          };
        }),
      ),

    clearLogs: (queue, id) =>
      run(
        sql.withTransaction(
          Effect.gen(function* () {
            yield* begin;
            const [job] = yield* sql<{ readonly log_id: Int }>`
              SELECT log_id FROM ${jobTable} WHERE queue = ${queue} AND id = ${id} AND log_id IS NOT NULL FOR UPDATE
            `;
            if (job !== undefined) {
              yield* sql`UPDATE ${jobTable} SET log_id = NULL, log_count = NULL WHERE queue = ${queue} AND id = ${id}`;
              yield* sql`DELETE FROM ${logTable} WHERE log_id = ${job.log_id}`;
            }
          }),
        ),
        'clear the log of a job',
      ),
  };
}
