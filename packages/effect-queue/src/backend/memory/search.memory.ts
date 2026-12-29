import { Effect } from 'effect';
import { searchedValues } from '../../job/job-metadata.util.ts';
import { JobState } from '../../job/job.type.ts';
import type { SearchOperations } from '../contract/search.type.ts';
import { decodeCursor, defaultOrder, encodeCursor, orderOf } from '../search.util.ts';
import type { SearchOrder } from '../search.util.ts';
import { jobsIn, toRecord } from './internal.memory.ts';
import type { MemoryInternals, StoredJob } from './internal.memory.ts';

export function searchOperations({ withQueue }: MemoryInternals): SearchOperations {
  return {
    // It keeps no index: reading through every job of a process is fast enough.
    search: (name, options) =>
      Effect.gen(function* () {
        const by = yield* orderOf(options);
        const cursor = (yield* decodeCursor(options.cursor, by, 2))?.map(Number);
        return yield* withQueue(name, (state) => {
          const { createdAfter = -Infinity, createdBefore = Infinity, limit, order } = options;
          const values = Object.entries(searchedValues(options));
          const byPlace = (a: StoredJob, b: StoredJob) => comparePlaces(placeOf(a, by), placeOf(b, by));
          const all = by === 'created' ? [...state.jobs.values()].toSorted(byPlace) : jobsIn(state, by);
          const sign = order === 'asc' ? 1 : -1;
          const jobs = (by === 'created' || defaultOrder(by) === 'asc') === (order === 'asc') ? all : all.toReversed();
          const found = jobs.filter(
            (job) =>
              (options.state === undefined || job.state === options.state) &&
              job.createdAt >= createdAfter &&
              job.createdAt < createdBefore &&
              values.every(([field, value]) => job.indexed[field] === value) &&
              (cursor === undefined || sign * comparePlaces(placeOf(job, by), cursor) > 0),
          );
          const page = found.slice(0, limit);
          const last = page.at(-1);
          return {
            jobs: page.map(toRecord),
            next: last === undefined || page.length === found.length ? undefined : encodeCursor(by, placeOf(last, by)),
          };
        });
      }),

    getCountsByPriority: (name) =>
      withQueue(name, (state) => {
        const counts = new Map<number, number>();
        for (const { priority } of jobsIn(state, JobState.WAITING)) {
          counts.set(priority, (counts.get(priority) ?? 0) + 1);
        }
        return Array.from(counts, ([priority, count]) => ({ priority, count })).sort((a, b) => a.priority - b.priority);
      }),
  };
}

/** Two numbers that order the jobs of a search. */
function placeOf(job: StoredJob, by: SearchOrder): readonly [number, number] {
  switch (by) {
    case 'created':
      return [job.createdAt, job.sequence];
    case JobState.WAITING:
    case JobState.WAITING_CHILDREN:
      return [job.score, 0];
    case JobState.DELAYED:
      return [job.processAt ?? 0, job.score];
    case JobState.ACTIVE:
      return [job.processedAt ?? 0, job.score];
    default:
      return [job.finishSequence, 0];
  }
}

function comparePlaces([a, b]: readonly [number, number], [c = 0, d = 0]: ReadonlyArray<number>): number {
  return a - c || b - d;
}
