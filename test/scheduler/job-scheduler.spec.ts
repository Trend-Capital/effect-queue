import { describe, expect, it } from 'bun:test';
import { Effect, Schema } from 'effect';
import type { Layer, Scope } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobScheduler from '../../src/scheduler/job.scheduler.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { REDIS_BACKENDS } from '../support/redis.util.ts';

const BACKENDS: Record<string, Layer.Layer<QueueBackend, unknown>> = {
  memory: MemoryBackend.layer,
  ...REDIS_BACKENDS,
};

const INTERVAL_MS = 200;

function makeQueue() {
  return JobQueue.define({
    name: uniqueQueueName('report-build'),
    payload: Schema.Struct({ scheduledFor: Schema.String }),
  });
}

for (const [backendName, backendLayer] of Object.entries(BACKENDS)) {
  describe(`JobScheduler on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>, timeout = 15_000) {
      it(title, async () => await runTest(backendLayer, body), timeout);
    }

    test(
      'runs each fire time once, however many processes run the scheduler',
      Effect.gen(function* () {
        const queue = makeQueue();
        const runs: Array<{ readonly id: string; readonly scheduledFor: string }> = [];
        yield* JobWorker.run(
          queue,
          ({ id, payload }) => Effect.sync(() => runs.push({ id, scheduledFor: payload.scheduledFor })),
          { blockTimeout: '50 millis', concurrency: 4 },
        ).pipe(Effect.forkScoped);
        const options: JobScheduler.JobSchedulerOptions<{ readonly scheduledFor: string }> = {
          id: 'report',
          every: `${INTERVAL_MS} millis`,
          payload: (firesAt) => ({ scheduledFor: firesAt.toISOString() }),
        };
        // Three "processes" running the same scheduler.
        for (let i = 0; i < 3; i++) {
          yield* JobScheduler.run(queue, options).pipe(Effect.forkScoped);
        }
        yield* Effect.sleep(`${INTERVAL_MS * 5 + 100} millis`);

        const ids = runs.map((run) => run.id);
        expect(new Set(ids).size).toBe(ids.length);
        expect(ids.length).toBeGreaterThanOrEqual(4);
        expect(ids.length).toBeLessThanOrEqual(6);
        for (const run of runs) {
          const firesAt = Number(run.id.slice('report:'.length));
          expect(run.id.startsWith('report:')).toBe(true);
          expect(firesAt % INTERVAL_MS).toBe(0);
          expect(run.scheduledFor).toBe(new Date(firesAt).toISOString());
        }
      }),
    );

    test(
      'dispatches the next run as a delayed job that waits for its fire time',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* JobScheduler.run(queue, { id: 'nightly', cron: '0 3 * * *', payload: { scheduledFor: 'tonight' } }).pipe(
          Effect.forkScoped,
        );
        yield* Effect.sleep('200 millis');
        const [job, ...rest] = yield* queue.getJobs(JobState.DELAYED);
        expect(rest).toHaveLength(0);
        const firesAt = new Date(Number(job?.id.slice('nightly:'.length)));
        expect(firesAt.getUTCHours()).toBe(3);
        expect(firesAt.getUTCMinutes()).toBe(0);
        expect(firesAt.getTime()).toBeGreaterThan(Date.now());
        // Due at the fire time, give or take the round trip between reading the store clock and dispatching.
        expect(job?.processAt).toBeGreaterThanOrEqual(firesAt.getTime());
        expect(job?.processAt).toBeLessThan(firesAt.getTime() + 1_000);
      }),
    );
  });
}

describe('JobScheduler', () => {
  it('rejects an invalid schedule or id before it starts', () => {
    const queue = makeQueue();
    const payload = { scheduledFor: 'x' };
    expect(() => JobScheduler.run(queue, { id: 'x', cron: '61 * * * *', payload })).toThrow(RangeError);
    expect(() => JobScheduler.run(queue, { id: '', every: '1 second', payload })).toThrow(RangeError);
  });
});
