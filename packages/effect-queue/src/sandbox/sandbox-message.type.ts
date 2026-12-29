import type { JobError } from '../job/job-history.type.ts';
import type { RateLimitedError, WaitForChildrenError } from '../job/job.error.ts';
import type { JobRecord } from '../job/job.type.ts';

/** A job for a thread, with what an inline handler would find around it. */
export type SandboxJob = {
  /** The name of its queue, which the definition in the thread may have another one for. */
  readonly queue: string;
  readonly record: JobRecord;
  /** The `traceparent` of the span that the worker runs the job in, where there is a tracer. */
  readonly trace?: string | undefined;
  /** Those of the worker, for what is logged in the thread. */
  readonly annotations: Readonly<Record<string, string | number | boolean>>;
  /** Whether what the handler logs with Effect goes to the job's log. */
  readonly isCapturing?: true | undefined;
  /** Whether to say how much memory the thread uses once it is done. */
  readonly isMeasuring?: true | undefined;
};

/** How a handler failed. Data only: classes do not survive the way to another thread. */
export type SandboxFailure = {
  readonly kind: 'retryable' | 'unrecoverable' | 'retryLater' | 'rateLimited' | 'waitForChildren' | 'interrupted';
  readonly message: string;
  /** The failure, or the cause of an `UnrecoverableError`, as JSON, if the queue's `error` schema fits it. */
  readonly error?: string | undefined;
  readonly delayMs?: number | undefined;
  /** The reason of a `RetryLaterError` or `RateLimitedError`, if it has one. */
  readonly reason?: string | undefined;
  /** That of a `RateLimitedError`, if it has one. */
  readonly scope?: RateLimitedError['scope'];
  /** The children of a `WaitForChildrenError`. */
  readonly wait?: Pick<WaitForChildrenError, 'key' | 'children'> | undefined;
  /** What the handler failed with, for `getAttempts`. */
  readonly description?: JobError | undefined;
};

/** Why progress could not be stored. */
export type ProgressFailure = { readonly isLockLost: boolean; readonly message: string };

/**
 * What a worker tells a thread. A thread has one job at a time and messages stay in order, so none has to say which job
 * it is about: the next `run` is only sent once the thread has answered the last with `done` or `failed`.
 */
export type ToThread =
  /** As JSON for a thread, for which that is cheaper than a copy of the object. A process gets everything as JSON. */
  | readonly [type: 'run', job: string | SandboxJob]
  | readonly [type: 'interrupt']
  /** The answer to `progress` number `call`. */
  | readonly [type: 'stored', call: number, failure?: ProgressFailure]
  /** The last `logs` are dealt with, so there may be more. */
  | readonly [type: 'more'];

/** What a thread tells the worker. `memory` is in bytes. */
export type FromThread =
  | readonly [type: 'done', result: string, memory?: number]
  | readonly [type: 'failed', failure: SandboxFailure, memory?: number]
  | readonly [type: 'progress', call: number, value: string]
  | readonly [type: 'logs', lines: ReadonlyArray<string>, skipped: number]
  /** The thread is about to end, because of this. */
  | readonly [type: 'crashed', error: JobError | undefined];
