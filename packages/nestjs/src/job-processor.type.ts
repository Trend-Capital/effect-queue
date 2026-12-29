import type { GroupJobContext, JobType, JobWorkerOptions, QueueStore } from '@trendcapital/effect-queue';
import type { Duration, Schema } from 'effect';

/** A schema that needs no Effect services to encode or decode: Nest code has nowhere to provide them. */
type SelfContained = Schema.Constraint & { readonly DecodingServices: never; readonly EncodingServices: never };

/** A job type this adapter can run: any whose schemas need no Effect services. */
export type AnyJobType = JobType.Any & {
  readonly payload: SelfContained;
  readonly result: SelfContained;
  readonly error: SelfContained;
};

/** What a processor sees: the job of type `T`, with promises where the library has Effects. */
export type ProcessorJob<T extends AnyJobType> = Omit<GroupJobContext<T>, 'updateProgress' | 'log' | 'store'> & {
  /** The store of its queue. Undefined means the default one. */
  readonly store?: QueueStore.QueueStore<unknown> | undefined;
  /**
   * Aborted when the job is taken away from this run: the worker's `shutdownTimeout` or `timeout` ran out, its lock was
   * lost, or it was cancelled. Unless it was cancelled, the job is retried elsewhere, whether or not the promise ever
   * settles. So stop work and pass the signal on to `fetch` and the like.
   */
  readonly signal: AbortSignal;
  /** Stores progress (any JSON value) on the job and emits a progress event. */
  readonly updateProgress: (progress: unknown) => Promise<void>;
  /**
   * Adds a line to the job's log, which `queue.getLogs` reads. It returns at once: lines are stored in the background, and
   * the job is settled once the last of them is.
   */
  readonly log: (line: string) => void;
};

/**
 * A class that processes one job type, marked with `@Processor(type)`. Resolving completes the job; rejecting retries
 * it with backoff. Throw `UnrecoverableError` to fail it at once, `RetryLaterError` to put it back without counting the
 * attempt, or `RateLimitedError` to do that and let no worker start a job of the queue for a while, or
 * with `scope: 'lane'` of the job's lane.
 */
export type JobProcessor<T extends AnyJobType> = {
  readonly process: (job: ProcessorJob<T>) => Promise<T['result']['Type']>;
  /** How long to wait before a retry, for delays the job's `backoff` cannot express. Undefined uses the job's. */
  readonly backoff?: (job: ProcessorJob<T>, error: unknown) => Duration.Input | undefined;
};

/** A processor of some job type: which one is only known from its `@Processor` decorator. */
export type AnyProcessor = {
  readonly process: (job: never) => Promise<unknown>;
  readonly backoff?: (job: never, error: unknown) => Duration.Input | undefined;
};

/** An injectable class whose `around` runs in place of every attempt of a worker's jobs: shared logging, say. */
export type JobWrapper = {
  /** Call `next` to process the job, and return what it resolves to. What this rejects with is the job's error. */
  readonly around: <Result>(job: ProcessorJob<AnyJobType>, next: () => Promise<Result>) => Promise<Result>;
};

/** The options of `JobWorker`. A processor has a `backoff` of its own, and `@OnWorkerEvent` is for what `onSettled` tells. */
export type WorkerOptions = Omit<JobWorkerOptions, 'backoff' | 'onSettled'>;
