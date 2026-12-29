import { Effect } from 'effect';
import { QueueBackend } from '../backend/queue-backend.service.ts';
import type { QueueBackendError } from '../backend/queue-backend.service.ts';
import type { JobAttempt, JobLogPage } from '../job/job-history.type.ts';

export type HistoryMethods = {
  /**
   * What went wrong on each run of a job, oldest first: when, on which worker, how it ended and the error with its stack.
   * Lists the last 20 runs that did not complete. The option `recordAttempts` adds the ones that did, or turns it off.
   */
  readonly getAttempts: (id: string) => Effect.Effect<ReadonlyArray<JobAttempt>, QueueBackendError, QueueBackend>;
  /** Reads what a job's handlers logged with `job.log`, oldest first: up to `limit` lines (100 by default). */
  readonly getLogs: (
    id: string,
    page?: { readonly offset?: number | undefined; readonly limit?: number | undefined },
  ) => Effect.Effect<JobLogPage, QueueBackendError, QueueBackend>;
  /** Deletes a job's log. The job itself, and what it logs from then on, stay. */
  readonly clearLogs: (id: string) => Effect.Effect<void, QueueBackendError, QueueBackend>;
};

export function historyMethods(queue: string): HistoryMethods {
  return {
    getAttempts: (id) => Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.getAttempts(queue, id)),
    getLogs: (id, { limit = 100, offset = 0 } = {}) =>
      Effect.flatMap(Effect.service(QueueBackend), (backend) =>
        backend.getLogs(queue, id, { offset: wholeNumber(offset), limit: wholeNumber(limit) }),
      ),
    clearLogs: (id) => Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.clearLogs(queue, id)),
  };
}

/** The stores take a whole number only, so `limit: Infinity`, for every line, becomes the largest one. */
function wholeNumber(value: number): number {
  return Math.min(Number.MAX_SAFE_INTEGER, Math.max(0, Math.floor(value)));
}
