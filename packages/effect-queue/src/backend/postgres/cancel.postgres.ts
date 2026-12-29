import { Effect, Option } from 'effect';
import type { SqlError } from 'effect/sql';
import { JobState } from '../../job/job.type.ts';
import type { CancelOperations, CancelResult } from '../contract/cancel.type.ts';
import { run, storable } from './internal.postgres.ts';
import type { PostgresInternals } from './internal.postgres.ts';

export function cancelOperations(internals: PostgresInternals): CancelOperations {
  const { begin, cancelIfAsked, jobTable, keyTable, lockJob, sql, treeOf } = internals;

  /** Cancels jobs that are given from the top of their flow, in one transaction. Returns what came of the first. */
  function cancelAll(
    jobs: ReadonlyArray<Parameters<typeof lockJob>[0]>,
    reason: string,
    at: number,
  ): Effect.Effect<CancelResult, SqlError.SqlError> {
    return Effect.gen(function* () {
      const locked = yield* Effect.forEach(jobs.toReversed(), lockJob);
      // From the top, so that a parent is not failed by the children that are cancelled with it.
      const results = yield* Effect.forEach(
        locked.toReversed(),
        (job): Effect.Effect<CancelResult, SqlError.SqlError> => {
          if (job === undefined) {
            return Effect.succeed('not-found');
          }
          if (job.finished_at !== null) {
            return Effect.succeed('finished');
          }
          const request = sql`
          UPDATE ${jobTable} SET cancel_reason = COALESCE(cancel_reason, ${reason})
          WHERE queue = ${job.queue} AND id = ${job.id}
        `;
          return job.state === JobState.ACTIVE
            ? Effect.as(request, 'requested')
            : request.pipe(
                Effect.andThen(cancelIfAsked(job.queue, job.id, sql`state <> 'active'`, at)),
                Effect.as('cancelled'),
              );
        },
      );
      return results[0] ?? 'not-found';
    });
  }

  function holderOf(queue: string, key: string, at: number) {
    return Effect.map(
      sql<{ readonly id: string }>`
        SELECT j.id FROM ${keyTable} AS k
        -- A throttle key outlives its job, whose id may belong to another job by now.
        JOIN ${jobTable} AS j ON j.queue = k.queue AND j.id = k.job_id AND j.deduplication_id = k.id
        WHERE k.queue = ${queue} AND k.id = ${key} AND (k.expires_at IS NULL OR k.expires_at > ${at})
      `,
      ([row]) => row?.id,
    );
  }

  return {
    cancel: (queue, id, { children = false, reason = '' }) =>
      run(
        sql.withTransaction(
          Effect.gen(function* () {
            const at = yield* begin;
            const jobs = children ? yield* treeOf(queue, id) : [{ queue, id }];
            return yield* cancelAll(jobs, storable(reason), at);
          }),
        ),
        'cancel a job',
      ),

    cancelByDeduplication: (queue, key, { reason = '' }) =>
      run(
        sql
          .withTransaction(
            Effect.gen(function* () {
              const at = yield* begin;
              const id = yield* holderOf(queue, key, at);
              if (id === undefined) {
                return Option.some<CancelResult>('not-found');
              }
              const result = yield* cancelAll([{ queue, id }], storable(reason), at);
              if (result === 'cancelled' || result === 'requested') {
                return Option.some(result);
              }
              // Jobs are locked before keys, so the key may have been let go before this one was locked.
              const holder = yield* holderOf(queue, key, at);
              if (holder === undefined) {
                return Option.some<CancelResult>('not-found');
              }
              return holder === id ? Option.some(result) : Option.none();
            }),
          )
          .pipe(Effect.repeat({ until: Option.isSome })),
        'cancel a job',
      ).pipe(Effect.map((result): CancelResult => Option.getOrElse(result, () => 'not-found'))),

    getCancelRequests: (queue) =>
      run(
        sql<{ readonly id: string }>`
          SELECT id FROM ${jobTable} WHERE queue = ${queue} AND state = 'active' AND cancel_reason IS NOT NULL
        `,
        'read the cancel requests',
      ).pipe(Effect.map((rows) => rows.map((row) => row.id))),
  };
}
