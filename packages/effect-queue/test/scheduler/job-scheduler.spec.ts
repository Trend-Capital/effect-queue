import { describe, expect, it } from '@effect/vitest';
import { Cron, Effect, Exit, Option, Schema, Scope } from 'effect';
import type { Layer } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobScheduler from '../../src/scheduler/job.scheduler.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually, NO_JOBS } from '../support/job-test.util.ts';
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
      it.live(title, () => runTest(backendLayer, body), timeout);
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
        const [job, ...rest] = (yield* queue.getJobs(JobState.DELAYED)).jobs;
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

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`JobScheduler runs on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>, timeout = 15_000) {
      it.live(title, () => runTest(backendLayer, body), timeout);
    }

    test(
      'fires schedulers with different ids on one queue, each with its own options',
      Effect.gen(function* () {
        const queue = makeQueue();
        const runs: Array<string> = [];
        yield* JobWorker.run(queue, ({ id }) => Effect.sync(() => runs.push(id)), {
          blockTimeout: '50 millis',
          concurrency: 4,
        }).pipe(Effect.forkScoped);
        const payload = (firesAt: Date) => ({ scheduledFor: firesAt.toISOString() });
        yield* JobScheduler.run(queue, {
          id: 'invoice',
          every: `${INTERVAL_MS} millis`,
          payload,
          options: { attempts: 5, priority: 2, removeOnComplete: false },
        }).pipe(Effect.forkScoped);
        yield* JobScheduler.run(queue, { id: 'digest', every: `${INTERVAL_MS} millis`, payload }).pipe(
          Effect.forkScoped,
        );
        const ranTwice = (id: string) => runs.filter((run) => run.startsWith(`${id}:`)).length >= 2;
        yield* eventually(
          Effect.sync(() => ranTwice('invoice') && ranTwice('digest')),
          (isDone) => isDone,
        );

        expect(new Set(runs).size).toBe(runs.length);
        const invoice = Option.getOrThrow(yield* queue.getJob(runs.find((id) => id.startsWith('invoice:')) ?? ''));
        expect(invoice.priority).toBe(2);
        expect(invoice.options.attempts).toBe(5);
        expect(invoice.options.removeOnComplete).toBe(false);
        const digest = Option.getOrThrow(yield* queue.getJob(runs.find((id) => id.startsWith('digest:')) ?? ''));
        expect(digest.priority).toBe(0);
        expect(digest.options).toEqual(queue.defaults);
        // Both schedulers fire on the same epoch-aligned boundaries.
        const fireTime = (prefix: string) => (id: string) => Number(id.slice(prefix.length));
        for (const firesAt of runs.map((id) => fireTime(id.startsWith('invoice:') ? 'invoice:' : 'digest:')(id))) {
          expect(firesAt % INTERVAL_MS).toBe(0);
        }
      }),
    );

    test(
      'retries a failing run while the schedule keeps firing, removing finished runs without repeating one',
      Effect.gen(function* () {
        const queue = makeQueue();
        const attempts: Array<string> = [];
        const finished: Array<string> = [];
        yield* JobWorker.run(
          queue,
          ({ attempt, id }) => {
            attempts.push(`${id}#${attempt}`);
            if (attempt === 1) {
              return Effect.fail(new Error('report failed'));
            }
            return Effect.sync(() => finished.push(id));
          },
          { blockTimeout: '50 millis', concurrency: 4 },
        ).pipe(Effect.forkScoped);
        yield* JobScheduler.run(queue, {
          id: 'report',
          every: `${INTERVAL_MS} millis`,
          payload: (firesAt) => ({ scheduledFor: firesAt.toISOString() }),
          options: { attempts: 2, backoff: { type: 'fixed', delay: 10 }, removeOnComplete: true },
        }).pipe(Effect.forkScoped);
        yield* eventually(
          Effect.sync(() => finished.length),
          (count) => count >= 3,
        );

        expect(new Set(finished).size).toBe(finished.length);
        for (const id of finished) {
          expect(attempts.filter((attempt) => attempt.startsWith(`${id}#`))).toEqual([`${id}#1`, `${id}#2`]);
        }
        expect((yield* queue.getCounts()).completed).toBe(0);
        expect((yield* queue.getCounts()).failed).toBe(0);
      }),
    );

    test(
      'leaves the dispatched run in place when it stops, and does not dispatch it again when it restarts',
      Effect.gen(function* () {
        const queue = makeQueue();
        const options = { id: 'nightly', cron: '0 3 * * *', payload: { scheduledFor: 'tonight' } } as const;
        const delayedIds = Effect.map(queue.getJobs(JobState.DELAYED), ({ jobs }) => jobs.map((job) => job.id));

        const scope = yield* Scope.make();
        yield* JobScheduler.run(queue, options).pipe(Effect.forkIn(scope));
        const [first, ...rest] = yield* eventually(delayedIds, (ids) => ids.length > 0);
        expect(rest).toEqual([]);
        yield* Scope.close(scope, Exit.void);
        expect(yield* delayedIds).toEqual([first ?? '']);

        yield* JobScheduler.run(queue, options).pipe(Effect.forkScoped);
        yield* JobScheduler.run(queue, options).pipe(Effect.forkScoped);
        yield* Effect.sleep('300 millis');
        expect(yield* delayedIds).toEqual([first ?? '']);
        expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, delayed: 1 });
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

  // Regression: such an id used to start a scheduler whose every dispatch then failed.
  it.each([
    ['a lone surrogate', 'a\ud800'],
    ['a NUL character', 'nightly\u0000report'],
    ['no room left for the fire time', 's'.repeat(500)],
  ])('rejects an id with %s before it starts, as a run and as a layer', (_, id) => {
    const queue = makeQueue();
    const options = { id, every: '1 second', payload: { scheduledFor: 'x' } } as const;
    expect(() => JobScheduler.run(queue, options)).toThrow(RangeError);
    expect(() => JobScheduler.layer(queue, options)).toThrow(/JobScheduler: the id cannot make a job id/);
  });

  it('accepts the longest id that leaves room for the fire time', () => {
    const queue = makeQueue();
    const id = 's'.repeat(512 - ':8640000000000000'.length);
    expect(() => JobScheduler.run(queue, { id, every: '1 second', payload: { scheduledFor: 'x' } })).not.toThrow();
  });

  it.each([
    ['a cron expression with too few fields', { cron: '* * *' }],
    ['a cron expression that never fires', { cron: '0 0 30 2 *' }],
    ['a Cron value that never fires', { cron: Cron.parseUnsafe('0 0 30 2 *') }],
    ['an unknown time zone', { cron: '0 3 * * *', timeZone: 'Mars/Olympus' }],
    ['a zero interval', { every: 0 }],
    ['a negative interval', { every: -1_000 }],
    ['an unparseable interval', { every: 'now and then' as never }],
  ])('rejects %s before it starts, as a run and as a layer', (_, schedule) => {
    const queue = makeQueue();
    const options = { id: 'x', payload: { scheduledFor: 'x' }, ...schedule };
    expect(() => JobScheduler.run(queue, options)).toThrow(RangeError);
    expect(() => JobScheduler.layer(queue, options)).toThrow(RangeError);
  });

  it('rejects an id with a lone surrogate before it starts', () => {
    const queue = makeQueue();
    expect(() =>
      JobScheduler.run(queue, { id: 'report\ud800', every: '1 second', payload: { scheduledFor: 'x' } }),
    ).toThrow(RangeError);
  });

  // Regression: a schedule with neither used to be read as a Cron value and only failed once the scheduler ran.
  it('rejects a schedule with neither a cron expression nor an interval before it starts', () => {
    const queue = makeQueue();
    expect(() => JobScheduler.run(queue, { id: 'x', payload: { scheduledFor: 'x' } } as never)).toThrow(RangeError);
  });
});
