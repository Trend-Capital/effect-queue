import { Effect } from 'effect';
import { QueueEventType } from '../../job/job.type.ts';
import type { LinkOperations } from '../contract/link.type.ts';
import { run, toRecord, whole } from './internal.postgres.ts';
import type { JobRow, PostgresInternals } from './internal.postgres.ts';

export function linkOperations(internals: PostgresInternals): LinkOperations {
  const { begin, columns, emit, inIds, jobTable, sql } = internals;
  return {
    claimJobs: (queue, ids, { lockMs, token }) =>
      ids.length === 0
        ? Effect.succeed([])
        : run(
            sql.withTransaction(
              Effect.gen(function* () {
                const at = yield* begin;
                const rows = yield* sql<JobRow>`
                  WITH found AS (
                    SELECT id FROM ${jobTable}
                    WHERE queue = ${queue} AND ${inIds(ids)} AND state IN ('waiting', 'laned', 'delayed')
                    ORDER BY abs(sequence) DESC
                    FOR UPDATE
                  )
                  UPDATE ${jobTable} AS j
                  SET state = 'active', attempts_started = j.attempts_started + 1, processed_at = ${at},
                    lock_token = ${token}, lock_expires_at = ${at + Math.max(1, whole(lockMs))}
                  WHERE j.queue = ${queue} AND j.id = ANY(ARRAY(SELECT id FROM found))
                  RETURNING ${columns('j')}
                `;
                yield* emit(
                  queue,
                  at,
                  rows.map((row) => ({ type: QueueEventType.ACTIVE, jobId: row.id })),
                );
                return rows.map(toRecord);
              }),
            ),
            'claim jobs by their ids',
          ),
  };
}
