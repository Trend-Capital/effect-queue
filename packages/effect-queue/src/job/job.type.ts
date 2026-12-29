import type { DateTime, Duration, Schema } from 'effect';
import type { AttemptRecording } from './job-history.type.ts';

export enum JobState {
  WAITING = 'waiting',
  DELAYED = 'delayed',
  ACTIVE = 'active',
  COMPLETED = 'completed',
  FAILED = 'failed',
  /** The parent job of a flow, until its children have finished. */
  WAITING_CHILDREN = 'waiting-children',
  /** Ended by `cancel`, before or while it ran. */
  CANCELLED = 'cancelled',
}

/**
 * How long to wait before a failed attempt is retried: `delay` each time, or `delay` doubled with every attempt, up to
 * `maxDelay`. A number is milliseconds.
 */
export type BackoffOptions = {
  readonly type: 'fixed' | 'exponential';
  readonly delay: Duration.Input;
  readonly maxDelay?: Duration.Input | undefined;
  /** Fraction of the delay, in `[0, 1]`, to randomise by. */
  readonly jitter?: number | undefined;
};

/**
 * What to keep once a job finishes: `true` removes it at once, `false` keeps it forever, `count` keeps the newest
 * `count` jobs, `age` keeps jobs younger than that: a number is milliseconds.
 */
export type RetentionOptions =
  | boolean
  | { readonly count?: number | undefined; readonly age?: Duration.Input | undefined };

/** `BackoffOptions` as they are stored: in milliseconds. */
export type Backoff = {
  readonly type: 'fixed' | 'exponential';
  readonly delay: number;
  readonly maxDelay?: number | undefined;
  /** Fraction of the delay, in `[0, 1]`, to randomise by. */
  readonly jitter?: number | undefined;
};

/** `RetentionOptions` as they are stored: `age` in milliseconds. */
export type Retention = boolean | { readonly count?: number | undefined; readonly age?: number | undefined };

/**
 * Options stored with a job. Every field is resolved, so the worker never needs the queue's defaults. An optional field
 * takes no room on the jobs that do not set it; `job-options-codec.util.ts` says how one is stored.
 */
export type StoredJobOptions = {
  readonly attempts: number;
  readonly backoff: Backoff;
  readonly removeOnComplete: Retention;
  readonly removeOnFail: Retention;
  /** `removeOnFail` applies to cancelled jobs as well when this is not set. */
  readonly removeOnCancel?: Retention | undefined;
  /** Longest a single attempt may run. The worker's own `timeout` applies as well: the shorter one wins. */
  readonly timeoutMs?: number | undefined;
  /**
   * Which runs of the job `getAttempts` lists: those that did not complete (`failed`, the default), `all` of them, or
   * `none`. It keeps the last 20.
   */
  readonly recordAttempts?: AttemptRecording | undefined;
  /** How many lines of the job's log are kept: the last ones. Defaults to 1,000. With 0 it has no log. */
  readonly keepLogs?: number | undefined;
  /** On the job of a stored schedule: which one, and when this run was due. Set by the store, not by a dispatch. */
  readonly schedule?: JobScheduleReference | undefined;
  /** The lane that the job waits in. See `DispatchOptions.lane`. */
  readonly lane?: string | undefined;
  /**
   * On a job that `retryJob` has put back: how often it was started before that, apart from its waits for children, for
   * `maxAttemptsStarted` to leave out. Set by the store, not by a dispatch.
   */
  readonly startsBefore?: number | undefined;
};

export type JobScheduleReference = {
  readonly id: string;
  /** Epoch milliseconds of the store's clock. For a run that was triggered, when that was. */
  readonly dueAt: number;
};

export const DEFAULT_JOB_OPTIONS: StoredJobOptions = {
  attempts: 3,
  backoff: { type: 'exponential', delay: 1_000, maxDelay: 5 * 60_000, jitter: 0.25 },
  removeOnComplete: { count: 1_000 },
  removeOnFail: { count: 5_000 },
};

/** Small strings kept with a job: what a dashboard shows of it and, for the fields that its queue indexes, finds it by. */
export type JobMetadata = Readonly<Record<string, string>>;

export type JobDefaults = {
  readonly [K in 'attempts' | 'recordAttempts' | 'keepLogs']?: StoredJobOptions[K] | undefined;
} & {
  readonly backoff?: BackoffOptions | undefined;
  readonly removeOnComplete?: RetentionOptions | undefined;
  readonly removeOnFail?: RetentionOptions | undefined;
  /** `removeOnFail` applies to cancelled jobs as well when this is not set. */
  readonly removeOnCancel?: RetentionOptions | undefined;
  /**
   * Longest a single attempt may run. One that overruns is interrupted and fails with `JobTimeoutError`, which is retried
   * like any other failure. If the worker has a `timeout` too, the shorter one applies.
   */
  readonly timeout?: Duration.Input | undefined;
};

/**
 * Keeps jobs that share a key from piling up. While a job holds `id`, dispatching another with it adds nothing. The
 * modes differ in how long the key is held, and in what becomes of the payload of the later dispatch:
 *
 * - `until-finished` (the default): held until the job completes or fails for good. Later payloads are dropped.
 * - `throttle`: held for `ttl` from the dispatch that took it, even if the job finishes before; with `extend`, every later
 *   dispatch starts the `ttl` again. Later payloads are dropped.
 * - `debounce`: held until the job starts. Until then a later dispatch replaces its payload and options and starts its
 *   `delay` again, so a burst becomes one job with the last payload. With `payload: 'first'` it only moves the due time,
 *   and the job keeps the payload and options of the first.
 * - `keep-last`: `debounce` until the job starts. While it runs, and between its attempts, the latest dispatch is kept
 *   aside and added when the job finishes. So one job per key runs at a time, and the last payload always gets its run.
 *
 * The dispatch that takes the key decides how long it is held, unless `keep-last` dispatches follow while its job runs:
 * then the key is held until that job finishes. Keys belong to one queue, across its job types.
 */
export type Deduplication =
  | { readonly id: string; readonly mode?: 'until-finished' | 'keep-last' | undefined }
  | { readonly id: string; readonly mode: 'debounce'; readonly payload?: 'first' | 'last' | undefined }
  | {
      readonly id: string;
      readonly mode: 'throttle';
      readonly ttl: Duration.Input;
      readonly extend?: boolean | undefined;
    };

export type DeduplicationMode = NonNullable<Deduplication['mode']>;

export type DispatchOptions = JobDefaults & {
  /**
   * Custom id. Dispatching an id that already exists is a no-op that returns the existing job's id. It takes the place of
   * the definition's `idempotencyKey`.
   */
  readonly jobId?: string | undefined;
  readonly delay?: Duration.Input | undefined;
  /** When the job is due, by the store's clock, in place of `delay`. A time that has passed is no delay. */
  readonly at?: Date | DateTime.DateTime | undefined;
  /** Integer in `[0, 2^21 - 1]`. Lower runs first. Defaults to `0`. */
  readonly priority?: number | undefined;
  /**
   * Where the job goes among the waiting ones of its priority: behind them (`fifo`, the default), or in front of them
   * (`lifo`). So the `lifo` job dispatched last runs first, also of those dispatched in one call.
   */
  readonly order?: 'fifo' | 'lifo' | undefined;
  readonly deduplication?: Deduplication | undefined;
  /**
   * Puts the job in a lane, named after whatever the jobs of a queue should share its workers between: a tenant, an
   * account, a host. The lanes are served in turn, so that a lane with 100,000 jobs does not hold up another with one, and
   * each can have limits of its own (`setLimits`). `priority` and `order` place the job among those of its lane. The jobs
   * without one take their turn together. Any name of 1 to 512 characters will do, and none has to be declared.
   *
   * It takes the place of what the definition's `lane` gives.
   */
  readonly lane?: string | undefined;
  /**
   * Adds to the metadata that the definition gives the job, or replaces fields of it. Up to 32 fields, named with letters,
   * digits, underscores, dots and dashes, with values of up to 512 characters. A field that is undefined is left out.
   */
  readonly metadata?: Readonly<Record<string, string | undefined>> | undefined;
};

/**
 * What the failure of a child job means for its parent:
 *
 * - `fail` (the default) fails the parent at once, without running it. If the parent runs just then, it fails when it
 *   next waits for its children.
 * - `ignore` lets the parent run once every child has finished, and find the failure among its children.
 * - `continue` lets the parent run at once, while its other children go on.
 * - `remove` makes the parent forget the child: it runs once the others have finished, and does not find this one.
 */
export type ChildFailurePolicy = 'fail' | 'ignore' | 'continue' | 'remove';

/** One time that a handler added children to its job and waited for them. */
export type ChildWait = {
  /** The name the handler gave it, unique among those of the job. */
  readonly key: string;
  /** The position of its first child among all the children of the job. */
  readonly from: number;
  readonly count: number;
};

export type JobReference = { readonly queue: string; readonly id: string };

/** A job as the backend stores it. `data`, `result`, `error` and `progress` are JSON strings. */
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
  /** When the job became or becomes due, unless that is `createdAt`: after a delay, or once its children finished. */
  readonly processAt: number | undefined;
  readonly processedAt: number | undefined;
  readonly finishedAt: number | undefined;
  readonly result: string | undefined;
  /**
   * The reason of the latest failed or released attempt. It stays on a job that completes on a later attempt. On a
   * cancelled job it is the reason given to `cancel`, if any.
   */
  readonly failedReason: string | undefined;
  /** What a failed job's handler failed with, if the queue has an `error` schema and it fits. */
  readonly error: string | undefined;
  readonly progress: string | undefined;
  /** W3C `traceparent` of the span that dispatched the job, if it was dispatched inside one. */
  readonly traceContext: string | undefined;
  /** The deduplication key the job was dispatched with. The job may no longer hold it. */
  readonly deduplicationId: string | undefined;
  readonly metadata: JobMetadata | undefined;
  /** The job that waits for this one, if it was dispatched as a child in a flow. The parent may be gone. */
  readonly parent: JobReference | undefined;
  /** The times its handler has waited for children that it added, in order. Undefined if it never did. */
  readonly waits?: ReadonlyArray<ChildWait> | undefined;
};

/** A job as application code sees it: payload, result and error decoded. */
export type Job<Payload, Result, E = never> = Omit<JobRecord, 'data' | 'result' | 'error' | 'progress'> & {
  readonly payload: Payload;
  readonly result: Result | undefined;
  /** What the handler of a failed job failed with. Undefined if the `error` schema does not fit it: see `failedReason`. */
  readonly error: E | undefined;
  readonly progress: unknown;
};

/** A stored job that the queue's schemas cannot decode, such as one from before a change of the payload schema. */
export type UnreadableJob = {
  /** The job as stored. `data` and `result` are the encoded payload and result. */
  readonly record: JobRecord;
  readonly error: Schema.SchemaError;
};

/** A page of jobs. Both lists are in the page's order, and together they hold every job of the page. */
export type JobPage<ReadableJob> = {
  readonly jobs: ReadonlyArray<ReadableJob>;
  readonly unreadable: ReadonlyArray<UnreadableJob>;
};

/** `asc` starts with the first in time, or in line, and `desc` with the last. */
export type JobOrder = 'asc' | 'desc';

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
  /** A dispatch was absorbed by the job in `jobId`. `detail` is the deduplication key. */
  DEDUPLICATED = 'deduplicated',
  /** A job waits for its children: it was dispatched in a flow, or a child that had failed is retried. */
  WAITING_CHILDREN = 'waiting-children',
  CANCELLED = 'cancelled',
  /** One of the application's own, from `publishEvent`. `detail` is what it was published with. */
  CUSTOM = 'custom',
}

export type QueueEvent = {
  /** Backend-assigned, increasing. Pass it back as `after` to resume a stream. */
  readonly id: string;
  readonly type: QueueEventType;
  readonly jobId: string | undefined;
  /**
   * The reason for `failed`, `retrying` and `cancelled`, the JSON of `progress`, the milliseconds of a `delayed` job's
   * delay, the key for `deduplicated`, or what a `custom` event was published with.
   */
  readonly detail: string | undefined;
  readonly timestamp: number;
};
