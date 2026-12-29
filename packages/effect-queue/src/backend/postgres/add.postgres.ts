import { Effect, Option } from 'effect';
import type { SqlError } from 'effect/sql';
import type { AddResult } from '../queue-backend.service.ts';
import { makeGather } from './gather.util.ts';
import type { NewRow, PostgresInternals } from './internal.postgres.ts';
import { isRefused } from './refusal.util.ts';
import type { AddJobs } from './results.postgres.ts';

/**
 * `addJobs` that stores jobs which are dispatched one by one at about the same time in one statement. Left to `addJobs`
 * are those of a caller's transaction, and those that may have to wait for another one: with a deduplication key, or
 * with an id that another job can have.
 */
export function gatherAdds({ insertJobs, sql }: PostgresInternals, addJobs: AddJobs): AddJobs {
  const makeOne = () =>
    makeGather<NewRow, AddResult, SqlError.SqlError>({
      send: insertJobs,
      isRefused,
      sizeOf: (job) => job.data.length,
    });
  const gather = makeOne();
  // The first of a queue wait for the row of the queue, which a claim may have.
  const gatherLaned = makeOne();
  return (queue, jobs) => {
    const [job] = jobs;
    if (job === undefined || jobs.length > 1 || job.hasOwnId !== true || job.deduplication !== undefined) {
      return addJobs(queue, jobs);
    }
    const add = job.options.lane === undefined ? gather : gatherLaned;
    return Effect.flatMap(Effect.serviceOption(sql.transactionService), (transaction) =>
      Option.isSome(transaction) ? addJobs(queue, jobs) : Effect.map(add(queue, job), (result) => [result]),
    );
  };
}
