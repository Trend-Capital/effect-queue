import { Effect } from 'effect';
import type { QueueBackend, QueueBackendError } from '../backend/queue-backend.service.ts';
import type { QueueStore } from '../backend/queue-store.definition.ts';
import type { JobAttempt, JobLogPage } from '../job/job-history.type.ts';

export type HistoryMethods<Store = QueueBackend> = {
  /**
   * What went wrong on each run of a job, oldest first: when, on which worker, how it ended and the error with its stack.
   * Lists the last 20 runs that did not complete. The option `recordAttempts` adds the ones that did, or turns it off.
   */
  readonly getAttempts: (id: string) => Effect.Effect<ReadonlyArray<JobAttempt>, QueueBackendError, Store>;
  /** Reads what a job's handlers logged with `job.log`, oldest first: up to `limit` lines (100 by default). */
  readonly getLogs: (
    id: string,
    page?: { readonly offset?: number | undefined; readonly limit?: number | undefined },
  ) => Effect.Effect<JobLogPage, QueueBackendError, Store>;
  /** Deletes a job's log. The job itself, and what it logs from then on, stay. */
  readonly clearLogs: (id: string) => Effect.Effect<void, QueueBackendError, Store>;
};

export function historyMethods<Store>({
  name: queue,
  store,
}: {
  readonly name: string;
  readonly store: QueueStore<Store>;
}): HistoryMethods<Store> {
  return {
    getAttempts: (id) => Effect.flatMap(Effect.service(store), (backend) => backend.getAttempts(queue, id)),
    getLogs: (id, { limit = 100, offset = 0 } = {}) =>
      Effect.flatMap(Effect.service(store), (backend) =>
        backend.getLogs(queue, id, { offset: wholeNumber(offset), limit: wholeNumber(limit) }),
      ),
    clearLogs: (id) => Effect.flatMap(Effect.service(store), (backend) => backend.clearLogs(queue, id)),
  };
}

/** The stores take a whole number only, so `limit: Infinity`, for every line, becomes the largest one. */
function wholeNumber(value: number): number {
  return Math.min(Number.MAX_SAFE_INTEGER, Math.max(0, Math.floor(value)));
}
