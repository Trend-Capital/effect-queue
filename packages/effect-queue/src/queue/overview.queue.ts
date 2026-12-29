import { Effect } from 'effect';
import type { EndedCounts } from '../backend/contract/counts.type.ts';
import type { StoredOverview } from '../backend/contract/overview.type.ts';
import type { LiveWorker } from '../backend/contract/workers.type.ts';
import type { QueueBackend, QueueBackendError, QueueBackendShape } from '../backend/queue-backend.service.ts';
import type { QueueStore } from '../backend/queue-store.definition.ts';
import type { JobCounts } from '../job/job.type.ts';
import { toQueueLimits } from './limits.queue.ts';
import type { StoredQueueLimits } from './limits.queue.ts';

/** What there is to know of a queue at a glance, read in one step. */
export type QueueOverview = {
  readonly queue: string;
  /** How many jobs are stored in each state. */
  readonly counts: JobCounts;
  readonly isPaused: boolean;
  /** As `setLimits` stored them. */
  readonly limits: StoredQueueLimits;
  /**
   * For how long the job has waited that has done so the longest, in milliseconds: 0 if none waits. A job waits from when it
   * is due, or was put back. It can be too low if more than 1,000 jobs that were delayed or retried come before that job.
   */
  readonly oldestWaitingMs: number;
  /** How many jobs ended since the queue counts them, or undefined if it does not (`keepMinuteCounts`). */
  readonly ended: { readonly since: number; readonly keepFor: number; readonly total: EndedCounts } | undefined;
  /** The version of effect-queue of the worker that started last. Undefined if none has that is listed as alive. */
  readonly version: string | undefined;
};

export type OverviewMethods<Store = QueueBackend> = {
  /** Reads the queue's counts, settings and how long its jobs wait. `QueueMonitor` does so for many queues at once. */
  readonly getOverview: () => Effect.Effect<QueueOverview, QueueBackendError, Store>;
  /**
   * The workers of the queue that are alive, in every process, in the order in which they started. What each says of itself
   * is up to a `heartbeatInterval` old (10 seconds by default), and one that died is listed for up to three of them.
   */
  readonly getWorkers: () => Effect.Effect<ReadonlyArray<LiveWorker>, QueueBackendError, Store>;
  /**
   * Sends an event of your own, of the type `custom`, to everyone who reads the queue's `events`. `detail` is any text, such
   * as JSON. With `jobId` it is about a job, which need not exist.
   */
  readonly publishEvent: (
    detail: string,
    options?: { readonly jobId?: string | undefined },
  ) => Effect.Effect<void, QueueBackendError, Store>;
};

export function overviewMethods<Store>({
  name: queue,
  store,
}: {
  readonly name: string;
  readonly store: QueueStore<Store>;
}): OverviewMethods<Store> {
  const withBackend = <A, E>(f: (backend: QueueBackendShape) => Effect.Effect<A, E>) =>
    Effect.flatMap(Effect.service(store), f);
  return {
    getOverview: () =>
      Effect.flatMap(
        withBackend((backend) => backend.getOverviews([queue])),
        ([overview]) =>
          overview === undefined
            ? Effect.die(new Error(`The backend has no overview of ${queue}`))
            : Effect.succeed(toQueueOverview(overview)),
      ),
    getWorkers: () => withBackend((backend) => backend.getWorkers([queue])),
    publishEvent: (detail, { jobId } = {}) => withBackend((backend) => backend.publishEvent(queue, { detail, jobId })),
  };
}

export function toQueueOverview({ ended, limits, ...overview }: StoredOverview): QueueOverview {
  return {
    ...overview,
    limits: toQueueLimits(limits),
    ended: ended && { since: ended.since, keepFor: ended.keepMs, total: ended.total },
  };
}
