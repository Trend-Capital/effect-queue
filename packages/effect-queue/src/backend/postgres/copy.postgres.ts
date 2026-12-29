import { Effect } from 'effect';
import type { JobMetadata, StoredJobOptions } from '../../job/job.type.ts';
import type { CopyOperations } from '../contract/copy.type.ts';
import { run } from './internal.postgres.ts';
import type { Int, PostgresInternals } from './internal.postgres.ts';
import type { AddJobs } from './results.postgres.ts';

type SourceRow = {
  readonly data: string;
  readonly options: string;
  readonly priority: Int;
  readonly metadata: string | null;
  readonly terms: string | null;
};

export function copyOperations({ jobTable, sql }: PostgresInternals, addJobs: AddJobs): CopyOperations {
  return {
    // Not one transaction: the copy is of a job as it was a moment ago, which is all that anybody can know of it.
    copyJob: (queue, id, newId) =>
      run(
        Effect.gen(function* () {
          const [job] = yield* sql<SourceRow>`
            SELECT data, options, priority, metadata, terms FROM ${jobTable} WHERE queue = ${queue} AND id = ${id}
          `;
          if (job === undefined) {
            return undefined;
          }
          const {
            schedule: _schedule,
            startsBefore: _startsBefore,
            ...options
          } = JSON.parse(job.options) as StoredJobOptions;
          const { '': name, ...fields } = JSON.parse(job.terms ?? '{}') as JobMetadata;
          const metadata = job.metadata === null ? undefined : (JSON.parse(job.metadata) as JobMetadata);
          const { data, priority } = job;
          const copy = { data, options, metadata, name, index: Object.keys(fields), priority: Number(priority) };
          return (yield* addJobs(queue, [{ ...copy, id: newId, delayMs: 0 }]))[0];
        }),
        'copy a job',
      ),
  };
}
