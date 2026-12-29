import { Effect } from 'effect';
import { whole } from '../backend.util.ts';
import type { WorkerOperations } from '../contract/workers.type.ts';
import { packReport, toLiveWorker } from '../workers.util.ts';
import { run } from './internal.postgres.ts';
import type { Int, PostgresInternals } from './internal.postgres.ts';

/** Dead workers deleted at once. */
const DEAD_BATCH = 100;

type WorkerRow = {
  readonly queue: string;
  readonly id: string;
  readonly report: string;
  readonly started_at: Int;
  readonly seen_at: Int;
};

export function workerOperations({ now, queueTable, sql, workerTable }: PostgresInternals): WorkerOperations {
  return {
    reportWorker: (queue, report, ttlMs) =>
      run(
        Effect.gen(function* () {
          const packed = packReport(report);
          const seen = yield* sql`
            WITH clock AS (SELECT ${now} AS now),
            dead AS (
              DELETE FROM ${workerTable} WHERE ctid = ANY(ARRAY(
                SELECT ctid FROM ${workerTable}
                WHERE queue = ${queue} AND id <> ${report.id} AND expires_at <= (SELECT now FROM clock)
                LIMIT ${DEAD_BATCH}
                FOR UPDATE SKIP LOCKED
              ))
            )
            UPDATE ${workerTable}
            SET report = ${packed}, seen_at = clock.now, expires_at = clock.now + ${whole(ttlMs)}
            FROM clock WHERE queue = ${queue} AND id = ${report.id} AND expires_at > clock.now
            RETURNING id
          `;
          if (seen.length > 0) {
            return;
          }
          // Its first report, or it was taken for dead. So now and then this clears up after queues without any worker, too.
          yield* sql`
            DELETE FROM ${workerTable} WHERE ctid = ANY(ARRAY(
              SELECT ctid FROM ${workerTable} WHERE expires_at <= ${now} LIMIT ${DEAD_BATCH} FOR UPDATE SKIP LOCKED
            ))
          `;
          yield* sql`
            INSERT INTO ${workerTable} (queue, id, report, started_at, seen_at, expires_at)
            SELECT ${queue}, ${report.id}, ${packed}, now, now, now + ${whole(ttlMs)}
            FROM (SELECT ${now} AS now) AS clock
            ON CONFLICT (queue, id) DO UPDATE SET report = EXCLUDED.report, started_at = EXCLUDED.started_at,
              seen_at = EXCLUDED.seen_at, expires_at = EXCLUDED.expires_at
          `;
          yield* sql`
            INSERT INTO ${queueTable} AS q (name, version) VALUES (${queue}, ${report.version})
            ON CONFLICT (name) DO UPDATE SET version = EXCLUDED.version WHERE q.version IS DISTINCT FROM EXCLUDED.version
          `;
        }),
        'report a worker',
      ),

    forgetWorker: (queue, id) =>
      run(Effect.asVoid(sql`DELETE FROM ${workerTable} WHERE queue = ${queue} AND id = ${id}`), 'forget a worker'),

    getWorkers: (queues) =>
      run(
        Effect.map(
          sql<WorkerRow>`
            SELECT worker.queue, worker.id, worker.report, worker.started_at, worker.seen_at
            FROM json_array_elements_text(${JSON.stringify(queues)}::json) WITH ORDINALITY AS asked(name, position)
            JOIN ${workerTable} AS worker ON worker.queue = asked.name
            WHERE worker.expires_at > ${now}
            ORDER BY asked.position, worker.started_at, worker.id
          `,
          (rows) =>
            rows.map((row) => toLiveWorker(row.queue, row.id, row.report, Number(row.started_at), Number(row.seen_at))),
        ),
        'list the workers',
      ),
  };
}
