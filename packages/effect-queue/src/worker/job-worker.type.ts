import type { Cause, Duration, Effect, Stream } from 'effect';
import type { CancelOptions, CancelResult } from '../backend/contract/cancel.type.ts';
import type { LockLostError, QueueBackend, QueueBackendError } from '../backend/queue-backend.service.ts';
import type { QueueStore } from '../backend/queue-store.definition.ts';
import type { Any as AnyJobType } from '../job/job-type.definition.ts';
import type { JobRecord, JobScheduleReference, JobState, RetentionOptions } from '../job/job.type.ts';
import type { SlotPool } from './slot.worker.ts';

/** What a handler sees for the job it is processing. `Store` is where its queue is kept, see `QueueStore`. */
export type JobContext<Payload, Store = QueueBackend> = {
  readonly id: string;
  /** The name of its queue. */
  readonly queue: string;
  /** Where the job is stored: that of its queue. Undefined means the default. */
  readonly store?: QueueStore<Store> | undefined;
  readonly payload: Payload;
  /**
   * 1 on the first attempt. Releases (`RetryLaterError`, `RateLimitedError`, shutdown) and waits for children
   * (`JobFlow.runChildren`) do not count.
   */
  readonly attempt: number;
  readonly maxAttempts: number;
  readonly record: JobRecord;
  /** For the job of a stored schedule: which one, and when this run was due, which may be a while ago. */
  readonly schedule: JobScheduleReference | undefined;
  /** Stores progress (any JSON value) on the job and emits a progress event. */
  readonly updateProgress: (progress: unknown) => Effect.Effect<void, QueueBackendError | LockLostError>;
  /**
   * Adds a line to the job's log, which `getLogs` reads. It does not wait for the store: lines are sent in the background,
   * as many together as there are, and the job is settled once the last of them is stored. A line of more than 4,000 bytes
   * is cut. What a fiber logs that the handler leaves behind when it returns may not be stored.
   */
  readonly log: (line: string) => Effect.Effect<void>;
};

/** What is known of a job when it is settled, where its store does not matter. */
export type SettledJobContext<Payload> = Omit<JobContext<Payload>, 'store'>;

export type JobHandler<Payload, Result, E, R, Store = QueueBackend> = (
  job: JobContext<Payload, Store>,
) => Effect.Effect<Result, E, R>;

export type JobWorkerOptions<Payload = unknown> = {
  /** What to call this worker, in its logs. Need not be unique. */
  readonly name?: string | undefined;
  /** Jobs processed at once by this worker, or what it shares with other workers. Defaults to 1. */
  readonly concurrency?: number | SharedConcurrency | undefined;
  /** Claim nothing until `resume`. */
  readonly startPaused?: boolean | undefined;
  /** How long a claim holds its lock without renewal. Defaults to 30 seconds. */
  readonly lockDuration?: Duration.Input | undefined;
  /** How often held locks are renewed. Defaults to a third of `lockDuration`. */
  readonly lockRenewInterval?: Duration.Input | undefined;
  /** How often the stalled-job sweep runs, across all workers of the queue. Defaults to 30 seconds. */
  readonly stalledInterval?: Duration.Input | undefined;
  /** Stalls a job survives before it is failed. Defaults to 1. */
  readonly maxStalledCount?: number | undefined;
  /**
   * Times a job may be started before it is failed without running its handler. Unlike the job's `attempts`, this
   * counts every start: also those that ended in a release (`RetryLaterError`, `RateLimitedError`, shutdown) or a
   * stall, and those before a `retryJob`. Starts that ended in a wait for children (`JobFlow.runChildren`) do not
   * count. No limit by default.
   */
  readonly maxAttemptsStarted?: number | undefined;
  /**
   * Claims allowed per window, across every worker on the queue. `queue.setLimits` stores such a limit with the queue,
   * where it can be changed. Both hold.
   */
  readonly limiter?: { readonly max: number; readonly duration: Duration.Input } | undefined;
  /**
   * How often the worker tells the store that it is alive, for `getWorkers`. If it dies, it is listed for up to three times
   * as long. Defaults to 10 seconds. `false` keeps it off the list.
   */
  readonly heartbeatInterval?: Duration.Input | false | undefined;
  /** Longest idle wait before polling again. Defaults to 5 seconds. */
  readonly blockTimeout?: Duration.Input | undefined;
  /** How long shutdown waits for in-flight jobs before interrupting them. Defaults to 30 seconds. */
  readonly shutdownTimeout?: Duration.Input | undefined;
  /**
   * Longest a single attempt may run. A handler that overruns is interrupted and the attempt fails with
   * `JobTimeoutError`, which is retried like any other failure. No limit by default. A job can have a `timeout` of its
   * own: the shorter one applies.
   */
  readonly timeout?: Duration.Input | undefined;
  /**
   * What to keep of the jobs this worker completes, for those that neither the dispatch nor the queue definition gave a
   * `removeOnComplete`. One that asks for exactly the library's default counts as not asking.
   */
  readonly removeOnComplete?: RetentionOptions | undefined;
  /** The same for `removeOnFail`. The stalled sweep goes by the job's own. */
  readonly removeOnFail?: RetentionOptions | undefined;
  /**
   * How long to wait before retrying a failed attempt, for delays the job's own `backoff` cannot express. `job.attempt`
   * is the attempt that failed, and `error` its failure or defect. Return undefined to use the job's `backoff`; that
   * also happens, with an error logged, if this throws or returns an invalid delay. It is not called when there is no
   * attempt left, or for `UnrecoverableError`, `RetryLaterError`, `RateLimitedError` and `WaitForChildrenError`.
   */
  readonly backoff?: ((job: SettledJobContext<Payload>, error: unknown) => Duration.Input | undefined) | undefined;
  /**
   * Called after each run of the handler, once the store has its outcome. `state` is the one that it left the job in, so
   * `waiting` or `delayed` for a job that is tried again, and `cause` is what the handler failed with, if it did. It is for logs
   * and alerts: nothing waits for it, and what it throws is logged. It is not called for a run whose lock was lost, nor for a
   * job that ends without a run: cancelled while it waits, stalled too often, or with a payload that does not decode.
   */
  readonly onSettled?:
    | ((job: SettledJobContext<Payload>, state: JobState, cause: Cause.Cause<unknown> | undefined) => void)
    | undefined;
  /**
   * How each attempt's span relates to the span that dispatched the job. `'link'` (the
   * default) starts a new trace with a link back to the dispatcher, as OpenTelemetry recommends for messaging: a
   * delayed or retried job may run long after the request that dispatched it. `'parent'` continues the
   * dispatcher's trace instead.
   */
  readonly trace?: 'link' | 'parent' | undefined;
  /**
   * Also writes what the handler logs with `Effect.log` and the like to the job's log, as `job.log` does: the level, the
   * message, the annotations and spans, and the cause. The level is limited as for the other loggers. Off by default.
   */
  readonly captureLogs?: boolean | undefined;
};

/** Made by `JobWorker.sharedConcurrency`. */
export type SharedConcurrency = { readonly slots: SlotPool };

export enum JobWorkerStatus {
  RUNNING = 'running',
  /** By `pause` on the worker. A worker of a queue that is paused is still `RUNNING`. */
  PAUSED = 'paused',
  /** Its scope closes: it claims no more, and waits for its jobs. */
  STOPPING = 'stopping',
  STOPPED = 'stopped',
}

export type JobWorkerState = {
  readonly status: JobWorkerStatus;
  /** For a shared concurrency, that of all the workers together. */
  readonly concurrency: number;
  /** How many of its jobs take up a slot. More than `concurrency` for a while after that was lowered. */
  readonly active: number;
};

/** A job that takes up a slot of the worker. */
export type ActiveJob = {
  readonly id: string;
  /** The job type's name. Undefined for a queue that is not a group. */
  readonly name: string | undefined;
  /** 1 on the first attempt. */
  readonly attempt: number;
  /** When it was claimed, by the store's clock. */
  readonly startedAt: number;
};

/** A running worker, made by `JobWorker.make`. It stops, gracefully, when the scope it was made in closes. */
export type JobWorker = {
  /** Unique to this worker. */
  readonly id: string;
  readonly name: string | undefined;
  readonly queue: string;
  /**
   * Stops claiming, on this worker only: `queue.pause()` stops all of them. Its jobs go on. Once this returns no further
   * job starts: it waits for a claim that is under way, whose jobs still run. The worker still fires the queue's
   * schedules, whose jobs are for the others.
   */
  readonly pause: Effect.Effect<void>;
  /** Claims again. Does nothing if the worker is not paused. */
  readonly resume: Effect.Effect<void>;
  /**
   * Changes how many jobs run at once, for every worker that shares the concurrency. Jobs over a lower one run to their
   * end. Throws a RangeError if it is not an integer of at least 1.
   */
  readonly setConcurrency: (concurrency: number) => Effect.Effect<void>;
  readonly activeJobs: Effect.Effect<ReadonlyArray<ActiveJob>>;
  /** `cancel` of the queue, but a job that this worker runs is interrupted at once. */
  readonly cancel: (id: string, options?: CancelOptions) => Effect.Effect<CancelResult, QueueBackendError>;
  /**
   * Waits until this worker has nothing to do: it runs no job, and a claim sent after this was called found none that is
   * ready. So whatever was ready has run. A paused worker only has to be done with its jobs. Never returns to a handler
   * of this worker, nor under a load that never lets up.
   */
  readonly awaitIdle: Effect.Effect<void>;
  readonly state: Effect.Effect<JobWorkerState>;
  /** The state now and after each change, ending after `STOPPED`. A slow reader gets the latest and skips the rest. */
  readonly changes: Stream.Stream<JobWorkerState>;
};

/** What a group's handler sees: the job, with its type's name. `record.data` is the group's stored form. */
export type GroupJobContext<T extends AnyJobType, Store = QueueBackend> = JobContext<T['payload']['Type'], Store> & {
  readonly name: T['name'];
};

/** `JobWorkerOptions` for a group. Each of its handlers has a `backoff` of its own. */
export type JobGroupWorkerOptions<T extends AnyJobType> = Omit<JobWorkerOptions, 'backoff' | 'onSettled'> & {
  /** `JobWorkerOptions.onSettled`, for the jobs of every type. */
  readonly onSettled?:
    | ((
        job: T extends AnyJobType ? Omit<GroupJobContext<T>, 'store'> : never,
        state: JobState,
        cause: Cause.Cause<unknown> | undefined,
      ) => void)
    | undefined;
};

export type GroupHandler<T extends AnyJobType, E, R, Store = QueueBackend> = {
  readonly handler: (job: GroupJobContext<T, Store>) => Effect.Effect<T['result']['Type'], E, R>;
  /** `JobWorkerOptions.backoff`, for this job type. */
  readonly backoff?:
    | ((job: Omit<GroupJobContext<T>, 'store'>, error: unknown) => Duration.Input | undefined)
    | undefined;
};

/** A handler for every job type of a group, by name. */
export type GroupHandlers<T extends AnyJobType, Store = QueueBackend> = {
  readonly [Name in T['name']]: GroupHandler<Extract<T, { readonly name: Name }>, unknown, unknown, Store>;
};

/** Makes a handler for a name that is not in the group a type error, which reads as the text here. */
export type NoOtherHandlers<T extends AnyJobType, Handlers> = {
  readonly [Name in Exclude<keyof Handlers, T['name']>]: 'The group has no job type of this name';
};

export type HandlerServices<Handlers> = {
  readonly [Name in keyof Handlers]: Handlers[Name] extends {
    readonly handler: (job: never) => Effect.Effect<unknown, unknown, infer R>;
  }
    ? R
    : never;
}[keyof Handlers];

/** What a group adds to processing its queue. */
export type JobNaming<Payload> = {
  /** The job type's name, for metrics, logs and spans. */
  readonly nameOf: (payload: Payload) => string;
  /** The name of the job type in `data`, for a payload that does not decode. */
  readonly storedNameOf: (data: string) => string | undefined;
  /** Whether this worker has a handler for the job type. */
  readonly isKnown: (name: string) => boolean;
  /** A handler's failure as the group's `error` schema takes it. */
  readonly toError: (name: string, error: unknown) => unknown;
};
