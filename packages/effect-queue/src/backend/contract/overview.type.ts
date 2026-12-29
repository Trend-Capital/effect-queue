import type { Effect } from 'effect';
import type { JobCounts } from '../../job/job.type.ts';
import type { QueueBackendError } from '../queue-backend.service.ts';
import type { EndedCounts } from './counts.type.ts';
import type { StoredLimits } from './limits.type.ts';

/** What a store says of a queue. All times are the store's. */
export type StoredOverview = {
  readonly queue: string;
  readonly counts: JobCounts;
  readonly isPaused: boolean;
  readonly limits: StoredLimits;
  /**
   * For how long the job has waited that has done so the longest: 0 if none waits. A job waits from when it is due, was put
   * back, or last started. Delayed jobs that are overdue count as well: they stay delayed until a worker looks.
   *
   * A store looks at the first jobs of each priority, not at all: Redis at about 1,000 of a queue, Postgres at 1,000 of each of
   * the 20 lowest priorities. So it can be too low if more than that were delayed or retried, and the one behind them has
   * waited for longer.
   */
  readonly oldestWaitingMs: number;
  /** The jobs that ended since the queue counts them, or undefined if it does not. */
  readonly ended: { readonly since: number; readonly keepMs: number; readonly total: EndedCounts } | undefined;
  /** The version of effect-queue of the worker that started last. Undefined if none of a version that says so has. */
  readonly version: string | undefined;
};

export type OverviewOperations = {
  /**
   * The names of the queues in the store, sorted. A queue is in it once it has had a job, a worker, a schedule or a setting,
   * and until `obliterate`.
   */
  readonly getQueues: Effect.Effect<ReadonlyArray<string>, QueueBackendError>;

  /** Reads each of the queues, in the order given. One that does not exist is empty. */
  readonly getOverviews: (
    queues: ReadonlyArray<string>,
  ) => Effect.Effect<ReadonlyArray<StoredOverview>, QueueBackendError>;

  /** Records an event of the application's own for everyone who reads the queue's `events`. */
  readonly publishEvent: (
    queue: string,
    event: { readonly detail: string; readonly jobId?: string | undefined },
  ) => Effect.Effect<void, QueueBackendError>;
};
