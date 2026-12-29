import { Inject } from '@nestjs/common';
import type { ActiveJob, CancelOptions, CancelResult, JobWorker, JobWorkerState } from 'effect-queue';
import type { QueueRuntime } from './queue-runtime.service.ts';

/**
 * A worker of this app, to look at it and control it while it runs. It starts once the app has: calls before that are
 * rejected, so use the worker's `startPaused` for one that is to wait.
 */
export type PromiseWorker = {
  /** The queue it works on. */
  readonly queue: string;
  readonly name: string | undefined;
  /**
   * Stops claiming, on this worker only: `PromiseQueue.pause` stops all of them. Its jobs go on. Once this resolves no
   * further job starts.
   */
  readonly pause: () => Promise<void>;
  readonly resume: () => Promise<void>;
  /** Changes how many jobs run at once. Jobs over a lower number run to their end. */
  readonly setConcurrency: (concurrency: number) => Promise<void>;
  readonly activeJobs: () => Promise<ReadonlyArray<ActiveJob>>;
  /** `cancel` of the queue, but the `signal` of a job that this worker runs is aborted at once. */
  readonly cancel: (id: string, options?: CancelOptions) => Promise<CancelResult>;
  /** Resolves once this worker runs nothing and has found nothing ready. A paused one only has to be done with its jobs. */
  readonly awaitIdle: () => Promise<void>;
  readonly state: () => Promise<JobWorkerState>;
  /** The state now and after each change, until the worker has stopped. */
  readonly changes: () => AsyncIterable<JobWorkerState>;
};

/** `started` gives the running worker, and throws if it does not run yet. */
export function makePromiseWorker(
  { name, queue }: Pick<PromiseWorker, 'name' | 'queue'>,
  started: () => JobWorker.JobWorker,
  runtime: QueueRuntime,
): PromiseWorker {
  return {
    queue,
    name,
    pause: async () => await runtime.run(started().pause),
    resume: async () => await runtime.run(started().resume),
    setConcurrency: async (concurrency) => await runtime.run(started().setConcurrency(concurrency)),
    activeJobs: async () => await runtime.run(started().activeJobs),
    cancel: async (id, options) => await runtime.run(started().cancel(id, options)),
    awaitIdle: async () => await runtime.run(started().awaitIdle),
    state: async () => await runtime.run(started().state),
    changes: () => runtime.iterate(started().changes),
  };
}

/** The injection token of a worker's `PromiseWorker`. `name` is that of its options. */
export function getWorkerToken(group: { readonly name: string }, name?: string): string {
  return name === undefined ? `EffectQueueWorker:${group.name}` : `EffectQueueWorker:${group.name}:${name}`;
}

/** Injects the `PromiseWorker` of a worker that the module imports, or one of its imports exports. */
export function InjectWorker(group: { readonly name: string }, name?: string): ParameterDecorator & PropertyDecorator {
  return Inject(getWorkerToken(group, name));
}
