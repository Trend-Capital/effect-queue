import type { Duration, Effect } from 'effect';
import type { LockLostError, QueueBackendError } from '../backend/queue-backend.service.ts';
import type { Any as AnyJobType } from '../job/job-type.definition.ts';
import type { JobRecord } from '../job/job.type.ts';

/** What a handler sees for the job it is processing. */
export type JobContext<Payload> = {
  readonly id: string;
  readonly payload: Payload;
  /** 1 on the first attempt. Releases (`RetryLaterError`, shutdown) do not count. */
  readonly attempt: number;
  readonly maxAttempts: number;
  readonly record: JobRecord;
  /** Stores progress (any JSON value) on the job and emits a progress event. */
  readonly updateProgress: (progress: unknown) => Effect.Effect<void, QueueBackendError | LockLostError>;
};

export type JobHandler<Payload, Result, E, R> = (job: JobContext<Payload>) => Effect.Effect<Result, E, R>;

export type JobWorkerOptions<Payload = unknown> = {
  /** Jobs processed at once by this worker. Defaults to 1. */
  readonly concurrency?: number | undefined;
  /** How long a claim holds its lock without renewal. Defaults to 30 seconds. */
  readonly lockDuration?: Duration.Input | undefined;
  /** How often held locks are renewed. Defaults to a third of `lockDuration`. */
  readonly lockRenewInterval?: Duration.Input | undefined;
  /** How often the stalled-job sweep runs, across all workers of the queue. Defaults to 30 seconds. */
  readonly stalledInterval?: Duration.Input | undefined;
  /** Stalls a job survives before it is failed. Defaults to 1. */
  readonly maxStalledCount?: number | undefined;
  /** Claims allowed per window, across every worker on the queue. */
  readonly limiter?: { readonly max: number; readonly duration: Duration.Input } | undefined;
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
   * How long to wait before retrying a failed attempt, for delays the job's own `backoff` cannot express. `job.attempt`
   * is the attempt that failed, and `error` its failure or defect. Return undefined to use the job's `backoff`; that
   * also happens, with an error logged, if this throws or returns an invalid delay. It is not called when there is no
   * attempt left, or for `UnrecoverableError` and `RetryLaterError`.
   */
  readonly backoff?: ((job: JobContext<Payload>, error: unknown) => Duration.Input | undefined) | undefined;
  /**
   * How each attempt's `effect-queue.process` span relates to the span that dispatched the job. `'link'` (the
   * default) starts a new trace with a link back to the dispatcher, as OpenTelemetry recommends for messaging: a
   * delayed or retried job may run long after the request that dispatched it. `'parent'` continues the
   * dispatcher's trace instead.
   */
  readonly trace?: 'link' | 'parent' | undefined;
};

/** What a group's handler sees: the job, with its type's name. `record.data` is the group's stored form. */
export type GroupJobContext<T extends AnyJobType> = JobContext<T['payload']['Type']> & { readonly name: T['name'] };

export type GroupHandler<T extends AnyJobType, E, R> = {
  readonly handler: (job: GroupJobContext<T>) => Effect.Effect<T['result']['Type'], E, R>;
  /** `JobWorkerOptions.backoff`, for this job type. */
  readonly backoff?: ((job: GroupJobContext<T>, error: unknown) => Duration.Input | undefined) | undefined;
};

/** A handler for every job type of a group, by name. */
export type GroupHandlers<T extends AnyJobType> = {
  readonly [Name in T['name']]: GroupHandler<Extract<T, { readonly name: Name }>, unknown, unknown>;
};

/** Makes a handler for a name that is not in the group a type error. */
export type NoOtherHandlers<T extends AnyJobType, Handlers> = {
  readonly [Name in Exclude<keyof Handlers, T['name']>]: never;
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
