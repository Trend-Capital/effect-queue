import { Effect, Option } from 'effect';
import type { SqlError } from 'effect/sql';
import { JobState } from '../../job/job.type.ts';
import type { CancelOperations, CancelResult } from '../contract/cancel.type.ts';
import { run, storable } from './internal.postgres.ts';
import type { JobRow, PostgresInternals } from './internal.postgres.ts';

/** `sequence` tells it from another job with its id. */
type LockTarget = Pick<TreeJob, 'queue' | 'id'> & { readonly sequence?: TreeJob['sequence'] };

type TreeJob = { readonly queue: string; readonly id: string; readonly sequence: string | number };

type LockedJob = {
  readonly queue: string;
  readonly id: string;
  readonly state: JobRow['state'];
  readonly isFinished: boolean;
};

export function cancelOperations(internals: PostgresInternals): CancelOperations {
  const { begin, cancelIfAsked, childTable, jobTable, keyTable, sql } = internals;

  /**
   * A job and the ones below it in its flow, from the top. Nothing is locked yet. The subqueries keep Postgres from
   * reading the whole table for a few jobs, which it does for a join when it has no statistics of a new queue.
   */
  function treeOf(queue: string, id: string): Effect.Effect<ReadonlyArray<TreeJob>, SqlError.SqlError> {
    return sql<TreeJob>`
      WITH RECURSIVE tree AS (
        SELECT queue, id, sequence FROM ${jobTable} WHERE queue = ${queue} AND id = ${id}
        UNION ALL
        SELECT child.* FROM tree
        CROSS JOIN LATERAL (
          SELECT queue, id FROM ${childTable} WHERE parent_queue = tree.queue AND parent_id = tree.id OFFSET 0
        ) AS record
        CROSS JOIN LATERAL (
          SELECT queue, id, sequence FROM ${jobTable}
          WHERE queue = record.queue AND id = record.id
          -- The child may be gone, and its id in use again.
          AND parent_queue = tree.queue AND parent_id = tree.id OFFSET 0
        ) AS child
      )
      SELECT queue, id, sequence FROM tree ORDER BY sequence
    `;
  }

  /** Locks a job. Undefined if it is gone, or its id now belongs to another job than the one with `sequence`. */
  function lock({ id, queue, sequence }: LockTarget): Effect.Effect<LockedJob | undefined, SqlError.SqlError> {
    return Effect.map(
      sql<Pick<JobRow, 'state' | 'finished_at'>>`
        SELECT state, finished_at FROM ${jobTable}
        WHERE queue = ${queue} AND id = ${id}
        ${sequence === undefined ? sql`` : sql`AND sequence = ${sequence}`}
        FOR UPDATE
      `,
      ([row]) =>
        row === undefined ? undefined : { queue, id, state: row.state, isFinished: row.finished_at !== null },
    );
  }

  /** Cancels jobs that are given from the top of their flow, in one transaction. Returns what came of the first. */
  function cancelAll(
    jobs: ReadonlyArray<LockTarget>,
    reason: string,
    at: number,
  ): Effect.Effect<CancelResult, SqlError.SqlError> {
    return Effect.gen(function* () {
      const locked = yield* Effect.forEach(jobs.toReversed(), lock);
      // From the top, so that a parent is not failed by the children that are cancelled with it.
      const results = yield* Effect.forEach(
        locked.toReversed(),
        (job): Effect.Effect<CancelResult, SqlError.SqlError> => {
          if (job === undefined) {
            return Effect.succeed('not-found');
          }
          if (job.isFinished) {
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
