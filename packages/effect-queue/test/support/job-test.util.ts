import { Effect, Option, Schedule } from 'effect';
import type { Duration, Layer, Schema } from 'effect';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { JobCounts, JobState } from '../../src/job/job.type.ts';
import type { JobQueue } from '../../src/queue/job-queue.definition.ts';
import type { JobWorkerOptions } from '../../src/worker/job.worker.ts';
import { MEMORY_BACKENDS } from './memory.util.ts';
import { POSTGRES_BACKENDS } from './postgres.util.ts';
import { REDIS_BACKENDS } from './redis.util.ts';

/** Every backend a worker-level behaviour has to hold on. */
export const ALL_BACKENDS: Record<string, Layer.Layer<QueueBackend, unknown>> = {
  ...MEMORY_BACKENDS,
  ...REDIS_BACKENDS,
  ...POSTGRES_BACKENDS,
};

/** The counts of an empty queue, to spread under the ones a test expects. */
export const NO_JOBS: JobCounts = {
  waiting: 0,
  delayed: 0,
  active: 0,
  completed: 0,
  failed: 0,
  'waiting-children': 0,
  cancelled: 0,
};

/** Worker options that keep idle waits and the stalled sweep short, so tests settle quickly. */
export const FAST: JobWorkerOptions = { blockTimeout: '200 millis', stalledInterval: '100 millis' };

/** Polls `effect` every 20 ms until `until` holds, failing after `timeout`. */
export function eventually<A, E, R>(
  effect: Effect.Effect<A, E, R>,
  until: (value: A) => boolean,
  timeout: Duration.Input = '5 seconds',
) {
  return effect.pipe(Effect.repeat({ schedule: Schedule.spaced('20 millis'), until }), Effect.timeout(timeout));
}

/** Waits for a job to reach `state` and returns it, decoded. Fails after `timeout`, or if the job is gone. */
export function awaitState<P extends Schema.Constraint, R extends Schema.Constraint, E extends Schema.Constraint>(
  queue: JobQueue<P, R, E>,
  id: string,
  state: JobState,
  timeout: Duration.Input = '5 seconds',
) {
  return eventually(
    Effect.map(queue.getJob(id), Option.getOrUndefined),
    (job) => job === undefined || job.state === state,
    timeout,
  ).pipe(
    Effect.map((job) => {
      if (job === undefined) {
        throw new Error(`job ${id} does not exist`);
      }
      return job;
    }),
  );
}
