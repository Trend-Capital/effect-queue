import type { Effect } from 'effect';
import type { JobMetadata, JobOrder, JobRecord, JobState } from '../../job/job.type.ts';
import type { QueueBackendError } from '../queue-backend.service.ts';
import type { InvalidSearchError } from '../search.util.ts';

/** What to find. Everything that is set has to hold. */
export type RecordSearch = {
  readonly state?: JobState | undefined;
  /** The name that the job is indexed by. */
  readonly name?: string | undefined;
  /** Values of fields that the job is indexed by. A job that has the metadata but not the index is not found. */
  readonly metadata?: JobMetadata | undefined;
  /** Epoch milliseconds: jobs created then or later. */
  readonly createdAfter?: number | undefined;
  /** Epoch milliseconds: jobs created earlier than that. */
  readonly createdBefore?: number | undefined;
  readonly order: JobOrder;
  readonly limit: number;
  readonly cursor?: string | undefined;
};

export type RecordSearchPage = {
  readonly jobs: ReadonlyArray<JobRecord>;
  /** Where the next page starts, or undefined once there is nothing left to look at. */
  readonly next: string | undefined;
};

export type PriorityCount = { readonly priority: number; readonly count: number };

export type SearchOperations = {
  /**
   * A page of the jobs that match. With a `name` or `metadata` they are in the order they were created in; with only a
   * `state`, in the order of `getJobs` for it, but jobs due, or claimed, in the same millisecond are in an order of the
   * store's own, and so are a LIFO job and another one that were created in the same millisecond. A search with none of the three is refused with `InvalidSearchError`.
   *
   * A cursor is a place in that order, not a number of jobs. So whatever comes and goes between two pages, a job that
   * matches all along, and keeps its place, is on exactly one of them. Creation order never changes. One that is not
   * from a search with the same order is refused with `InvalidSearchError`.
   *
   * A store looks at a bounded number of jobs in one call. So a page can hold fewer than `limit` jobs, or none, and
   * still have a `next`.
   */
  readonly search: (
    queue: string,
    options: RecordSearch,
  ) => Effect.Effect<RecordSearchPage, QueueBackendError | InvalidSearchError>;

  /** How many jobs wait with each priority that any has, by priority. */
  readonly getCountsByPriority: (queue: string) => Effect.Effect<ReadonlyArray<PriorityCount>, QueueBackendError>;
};
