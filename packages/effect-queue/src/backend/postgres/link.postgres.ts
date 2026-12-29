import { Effect } from 'effect';
import type { SqlError } from 'effect/sql';
import type { JobRecord } from '../../job/job.type.ts';
import type { LinkOperations } from '../contract/link.type.ts';
import { run } from './internal.postgres.ts';
import type { PostgresInternals } from './internal.postgres.ts';

/** Makes jobs active that are locked, as a claim does, and returns them in the same order. */
type Start = (
  queue: string,
  jobs: ReadonlyArray<{ readonly id: string; readonly row: string }>,
  options: { readonly token: string; readonly lockMs: number; readonly at: number },
) => Effect.Effect<ReadonlyArray<JobRecord>, SqlError.SqlError>;

export function linkOperations({ begin, inIds, jobTable, sql }: PostgresInternals, start: Start): LinkOperations {
  return {
    claimJobs: (queue, ids, { lockMs, token }) =>
      ids.length === 0
        ? Effect.succeed([])
        : run(
            sql.withTransaction(
              Effect.gen(function* () {
                const at = yield* begin;
                const found = yield* sql<{ readonly id: string; readonly row: string }>`
                  SELECT id, ctid::text AS row FROM ${jobTable}
                  WHERE queue = ${queue} AND ${inIds(ids)} AND state IN ('waiting', 'laned', 'delayed')
                  ORDER BY abs(sequence) DESC
                  FOR UPDATE
                `;
                return yield* start(queue, found, { token, lockMs, at });
              }),
            ),
            'claim jobs by their ids',
          ),
  };
}
