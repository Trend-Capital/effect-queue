import type { Effect } from 'effect';
import type { QueueBackendError } from '../queue-backend.service.ts';

/** What a worker says of itself. */
export type WorkerReport = {
  /** Unique to the worker, as in its log lines. */
  readonly id: string;
  /** The worker's `name` option. */
  readonly name: string | undefined;
  /** The name of the machine, container or pod. Undefined where the runtime does not tell. */
  readonly host: string | undefined;
  /** The id of its process on that host. */
  readonly processId: number | undefined;
  /** The version of effect-queue that it runs. */
  readonly version: string;
  /** `stopping`: it takes no more jobs, and ends the ones it has. */
  readonly status: 'running' | 'paused' | 'stopping';
  /** How many jobs it runs at once, and how many it runs now. */
  readonly concurrency: number;
  readonly active: number;
};

/** A worker that is alive. Both times are the store's, in epoch milliseconds. */
export type LiveWorker = WorkerReport & {
  readonly queue: string;
  readonly startedAt: number;
  /** When it last said so. What the report says is from then. */
  readonly lastSeenAt: number;
};

export type WorkerOperations = {
  /**
   * Notes that a worker of the queue is alive, for `ttlMs` by the store's clock. After that it is not listed, and what is
   * stored of it goes with the next report on the queue, or by itself.
   */
  readonly reportWorker: (queue: string, report: WorkerReport, ttlMs: number) => Effect.Effect<void, QueueBackendError>;

  /** Notes that a worker is gone. */
  readonly forgetWorker: (queue: string, id: string) => Effect.Effect<void, QueueBackendError>;

  /** The workers of these queues that are alive: queue by queue as given, and in the order in which they started. */
  readonly getWorkers: (queues: ReadonlyArray<string>) => Effect.Effect<ReadonlyArray<LiveWorker>, QueueBackendError>;
};
