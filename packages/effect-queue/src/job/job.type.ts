import type { Duration } from 'effect';

export enum JobState {
  WAITING = 'waiting',
  DELAYED = 'delayed',
  ACTIVE = 'active',
  COMPLETED = 'completed',
  FAILED = 'failed',
}

/** How long to wait before a failed attempt is retried. `delay` and `maxDelay` are milliseconds. */
export type Backoff = {
  readonly type: 'fixed' | 'exponential';
  readonly delay: number;
  readonly maxDelay?: number | undefined;
  /** Fraction of the delay, in `[0, 1]`, to randomise by. */
  readonly jitter?: number | undefined;
};

/**
 * What to keep once a job finishes: `true` removes it at once, `false` keeps it forever, `count` keeps the newest
 * `count` jobs, `age` (milliseconds) keeps jobs younger than that.
 */
export type Retention = boolean | { readonly count?: number | undefined; readonly age?: number | undefined };

/** Options stored with a job. Every field is resolved, so the worker never needs the queue's defaults. */
export type StoredJobOptions = {
  readonly attempts: number;
  readonly backoff: Backoff;
  readonly removeOnComplete: Retention;
  readonly removeOnFail: Retention;
};

export const DEFAULT_JOB_OPTIONS: StoredJobOptions = {
  attempts: 3,
  backoff: { type: 'exponential', delay: 1_000, maxDelay: 5 * 60_000, jitter: 0.25 },
  removeOnComplete: { count: 1_000 },
  removeOnFail: { count: 5_000 },
};

export type JobDefaults = Partial<StoredJobOptions>;

export type DispatchOptions = { readonly [K in keyof StoredJobOptions]?: StoredJobOptions[K] | undefined } & {
  /** Custom id. Dispatching an id that already exists is a no-op that returns the existing job's id. */
  readonly jobId?: string | undefined;
  readonly delay?: Duration.Input | undefined;
  /** Integer in `[0, 2^21 - 1]`. Lower runs first. Defaults to `0`. */
  readonly priority?: number | undefined;
};

/** A job as the backend stores it. `data`, `result` and `progress` are JSON strings. */
export type JobRecord = {
  readonly id: string;
  readonly data: string;
  readonly state: JobState;
  readonly priority: number;
  readonly options: StoredJobOptions;
  readonly attemptsMade: number;
  readonly attemptsStarted: number;
  readonly stalledCount: number;
  readonly createdAt: number;
  readonly processAt: number | undefined;
  readonly processedAt: number | undefined;
  readonly finishedAt: number | undefined;
  readonly result: string | undefined;
  /** The reason of the latest failed or released attempt. It stays on a job that completes on a later attempt. */
  readonly failedReason: string | undefined;
  readonly progress: string | undefined;
  /** W3C `traceparent` of the span that dispatched the job, if it was dispatched inside one. */
  readonly traceContext: string | undefined;
};

/** A job as application code sees it: payload and result decoded. */
export type Job<Payload, Result> = Omit<JobRecord, 'data' | 'result' | 'progress'> & {
  readonly payload: Payload;
  readonly result: Result | undefined;
  readonly progress: unknown;
};

export type JobCounts = Readonly<Record<JobState, number>>;

export enum QueueEventType {
  ADDED = 'added',
  DELAYED = 'delayed',
  ACTIVE = 'active',
  PROGRESS = 'progress',
  COMPLETED = 'completed',
  RETRYING = 'retrying',
  FAILED = 'failed',
  STALLED = 'stalled',
  REMOVED = 'removed',
  PAUSED = 'paused',
  RESUMED = 'resumed',
}

export type QueueEvent = {
  /** Backend-assigned, increasing. Pass it back as `after` to resume a stream. */
  readonly id: string;
  readonly type: QueueEventType;
  readonly jobId: string | undefined;
  /** Event-specific detail: the failure reason, the progress JSON, the retry delay. */
  readonly detail: string | undefined;
  readonly timestamp: number;
};
