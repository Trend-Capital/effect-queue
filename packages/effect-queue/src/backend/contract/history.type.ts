import type { Effect } from 'effect';
import type { JobAttempt, JobError, JobLogPage } from '../../job/job-history.type.ts';
import type { Lock, LockLostError, QueueBackendError } from '../queue-backend.service.ts';

/** What a worker knows of a run that ends, and the store does not. */
export type AttemptNote = {
  readonly worker?: string | undefined;
  readonly error?: JobError | undefined;
};

/** A page of a job's log to read. */
export type LogPageOptions = { readonly offset: number; readonly limit: number };

export type HistoryOperations = {
  /**
   * The runs of a job that were recorded, oldest first. Empty if there are none, or no such job.
   *
   * A run is recorded in the step that ends it: a settlement, or the stalled sweep. The job's `recordAttempts` says which
   * ones are, and the last `MAX_ATTEMPTS_KEPT` stay. Runs that end as `released` one after another are one entry, so that
   * a job that waits for a rate limit keeps the failures from before. A job that is cancelled, fails or is removed while it
   * does not run has no run to record.
   */
  readonly getAttempts: (queue: string, id: string) => Effect.Effect<ReadonlyArray<JobAttempt>, QueueBackendError>;

  /** Adds lines to the log of a job that is held, and leaves the last `keep` of them. */
  readonly appendLogs: (
    queue: string,
    options: Lock & {
      readonly lines: ReadonlyArray<string>;
      /** At least 1. */
      readonly keep: number;
      /**
       * Lines from before these that were left out, since `keep` others follow. They count as `dropped`, and so do the
       * lines that the log has, which go at once: a log never has a gap in it.
       */
      readonly skipped?: number | undefined;
    },
  ) => Effect.Effect<void, QueueBackendError | LockLostError>;

  /** Lines of a job's log, oldest first, with how many there are. Empty if it has none, or there is no such job. */
  readonly getLogs: (queue: string, id: string, page: LogPageOptions) => Effect.Effect<JobLogPage, QueueBackendError>;

  /** Deletes the log of a job, in any state. A job that runs goes on with a new one. */
  readonly clearLogs: (queue: string, id: string) => Effect.Effect<void, QueueBackendError>;
};
