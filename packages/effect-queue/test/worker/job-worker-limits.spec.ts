import { describe, expect, it } from '@effect/vitest';
import { Effect, Fiber, Schema } from 'effect';
import type { Layer, Scope } from 'effect';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { RateLimitedError } from '../../src/job/job.error.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, awaitState, eventually, NO_JOBS } from '../support/job-test.util.ts';
import { wrapBackend } from '../support/worker-test.util.ts';

const makeQueue = () => JobQueue.define({ name: uniqueQueueName('limited-run'), payload: Schema.Number });

type NumberQueue = ReturnType<typeof makeQueue>;

/** Idle waits are long, so a worker that nobody wakes fails its test. */
const SLOW: JobWorker.JobWorkerOptions = { blockTimeout: '30 seconds', stalledInterval: '100 millis' };

/** Starts workers that each have a store connection of their own, as separate processes do. */
function startWorkers(
  layer: Layer.Layer<QueueBackend, unknown>,
  isShared: boolean,
  queue: NumberQueue,
  count: number,
  handler: JobWorker.JobHandler<number, void, unknown, never>,
  options: JobWorker.JobWorkerOptions = {},
) {
  return Effect.forEach(
    Array.from({ length: count }, (_, i) => i),
    () => {
      const worker = JobWorker.run(queue, handler, { ...SLOW, ...options });
      return Effect.forkScoped(isShared ? worker : Effect.provide(worker, layer));
    },
    { discard: true },
  );
}

function dispatch(queue: NumberQueue, count: number) {
  return queue.dispatchMany(Array.from({ length: count }, (_, payload) => ({ payload })));
}

const awaitCompleted = (queue: NumberQueue, count: number) =>
  eventually(queue.getCounts(), ({ completed }) => completed === count, '15 seconds');

for (const [name, layer] of Object.entries(ALL_BACKENDS)) {
  const isShared = name === 'memory';

  describe(`JobWorker under limits of the queue on ${name}`, () => {
    function test(
      title: string,
      body: (queue: NumberQueue) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
    ) {
      it.live(
        title,
        () =>
          runTest(
            layer,
            Effect.suspend(() => body(makeQueue())),
          ),
        30_000,
      );
    }

    test('runs as many jobs at once as the queue allows, no more and few less, on many workers', (queue) =>
      Effect.gen(function* () {
        const concurrency = 6;
        const jobMs = 40;
        const total = 180;
        yield* queue.setLimits({ concurrency });
        let running = 0;
        let peak = 0;
        let startedAt = 0;
        yield* dispatch(queue, total);
        yield* startWorkers(
          layer,
          isShared,
          queue,
          5,
          () =>
            Effect.gen(function* () {
              startedAt ||= Date.now();
              peak = Math.max(peak, ++running);
              yield* Effect.sleep(jobMs);
              running--;
            }),
          { concurrency: 4 },
        );
        let sampled = 0;
        yield* eventually(
          Effect.tap(queue.getCounts(), ({ active }) =>
            Effect.sync(() => {
              sampled = Math.max(sampled, active);
            }),
          ),
          ({ completed }) => completed === total,
          '25 seconds',
        );
        expect(peak).toBe(concurrency);
        expect(sampled).toBeLessThanOrEqual(concurrency);
        // Slots that stood empty until some idle wait ended would make it take many times as long. A busy machine takes some.
        expect(Date.now() - startedAt).toBeLessThan(((total / concurrency) * jobMs + 100) * 5);
      }));

    test('wakes idle workers when the concurrency is raised', (queue) =>
      Effect.gen(function* () {
        yield* queue.setLimits({ concurrency: 1 });
        let running = 0;
        yield* dispatch(queue, 8);
        yield* startWorkers(
          layer,
          isShared,
          queue,
          4,
          () =>
            Effect.andThen(
              Effect.sync(() => running++),
              Effect.never,
            ),
          { shutdownTimeout: 0 },
        );
        const isRunning = (count: number) =>
          eventually(
            Effect.sync(() => running),
            (now) => now === count,
          );
        yield* isRunning(1);
        yield* Effect.sleep('200 millis');
        expect(running).toBe(1);
        yield* queue.setLimits({ concurrency: 3 });
        yield* isRunning(3);
        yield* queue.setLimits({});
        yield* isRunning(4);
      }));

    test('starts as many jobs in each window as the rate allows', (queue) =>
      Effect.gen(function* () {
        const max = 10;
        const duration = 500;
        yield* queue.setLimits({ rate: { max, duration } });
        yield* dispatch(queue, 35);
        yield* startWorkers(layer, isShared, queue, 3, () => Effect.void, { concurrency: 3 });
        yield* awaitCompleted(queue, 35);
        const { jobs } = yield* queue.getJobs(JobState.COMPLETED);
        const claims = jobs.map((job) => job.processedAt ?? 0).sort((a, b) => a - b);
        const windows = [0, 10, 20, 30].map((i) => (claims[i] ?? 0) - (claims[0] ?? 0));
        for (const [i, startsAt] of windows.entries()) {
          expect(startsAt).toBeGreaterThanOrEqual(i * duration);
          expect(startsAt).toBeLessThan(i * duration + 300);
        }
      }));

    test('starts again at once when a rate that holds it up is raised, lifted or cleared', (queue) =>
      Effect.gen(function* () {
        const hour = { max: 1, duration: '1 hour' } as const;
        yield* queue.setLimits({ rate: hour });
        yield* dispatch(queue, 6);
        yield* startWorkers(layer, isShared, queue, 2, () => Effect.void);
        yield* awaitCompleted(queue, 1);
        yield* Effect.sleep('300 millis');
        expect((yield* queue.getCounts()).completed).toBe(1);
        expect(yield* queue.getRateLimitDelay()).toBeGreaterThan(3_500_000);
        yield* queue.setLimits({ rate: { ...hour, max: 2 } });
        yield* awaitCompleted(queue, 2);
        yield* queue.clearRateLimit();
        yield* awaitCompleted(queue, 4);
        yield* queue.setLimits({});
        yield* awaitCompleted(queue, 6);
      }));

    test('stops every worker for the delay of a RateLimitedError, which counts no attempt', (queue) =>
      Effect.gen(function* () {
        const starts: Array<{ readonly payload: number; readonly at: number }> = [];
        let refusedAt = 0;
        yield* dispatch(queue, 10);
        yield* startWorkers(layer, isShared, queue, 3, ({ payload }) =>
          Effect.suspend(() => {
            starts.push({ payload, at: Date.now() });
            if (payload === 0 && refusedAt === 0) {
              refusedAt = Date.now();
              return Effect.fail(new RateLimitedError({ delay: '700 millis', reason: 'slow down' }));
            }
            return Effect.sleep('30 millis');
          }),
        );
        yield* eventually(queue.getRateLimitDelay(), (delay) => delay > 0);
        yield* awaitCompleted(queue, 10);
        // Those that were running when the first was refused, and what their workers claimed before the store knew.
        const late = starts.filter(({ at }) => at > refusedAt + 300);
        expect(late.length).toBeGreaterThanOrEqual(5);
        for (const { at } of late) {
          expect(at).toBeGreaterThanOrEqual(refusedAt + 690);
        }
        // It kept its place in line.
        expect(late.slice(0, 3).map(({ payload }) => payload)).toContain(0);
        const { jobs } = yield* queue.getJobs(JobState.COMPLETED);
        const refused = jobs.find((job) => job.payload === 0);
        expect(refused).toMatchObject({ attemptsMade: 1, attemptsStarted: 2, failedReason: 'slow down' });
      }));

    test('puts the job back at once when a RateLimitedError carries an invalid delay', (queue) =>
      Effect.gen(function* () {
        let runs = 0;
        yield* startWorkers(layer, isShared, queue, 1, () =>
          Effect.suspend(() => (runs++ === 0 ? Effect.fail(new RateLimitedError({ delay: Number.NaN })) : Effect.void)),
        );
        const { id } = yield* queue.dispatch(1);
        expect(yield* awaitState(queue, id, JobState.COMPLETED)).toMatchObject({ attemptsMade: 1, attemptsStarted: 2 });
        expect(yield* queue.getRateLimitDelay()).toBe(0);
      }));

    test('recovers the slots of workers that are gone', (queue) =>
      Effect.gen(function* () {
        yield* queue.setLimits({ concurrency: 2 });
        yield* dispatch(queue, 4);
        // What a process leaves behind that is gone: claimed jobs whose locks nobody renews.
        const backend = yield* QueueBackend;
        const crashed = yield* backend.claim(queue.name, { token: 'gone', lockMs: 300, count: 2 });
        expect(crashed._tag).toBe('Claimed');
        yield* startWorkers(layer, isShared, queue, 2, () => Effect.void);
        yield* awaitCompleted(queue, 4);
        expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, completed: 4 });
      }));

    test('is not idle while the queue is full, and does not ask again and again', (queue) =>
      Effect.gen(function* () {
        let claims = 0;
        const counting = yield* wrapBackend((backend) => ({
          claim: (...args) => {
            claims++;
            return backend.claim(...args);
          },
        }));
        const backend = yield* QueueBackend;
        yield* queue.setLimits({ concurrency: 1 });
        const { id } = yield* queue.dispatch(1);
        yield* backend.claim(queue.name, { token: 'other', lockMs: 30_000 });
        yield* queue.dispatch(2);
        const worker = yield* JobWorker.make(queue, () => Effect.void, SLOW).pipe(
          Effect.provideService(QueueBackend, counting),
        );
        const idle = yield* Effect.forkScoped(worker.awaitIdle);
        yield* Effect.sleep('500 millis');
        expect(idle.pollUnsafe()).toBeUndefined();
        expect(claims).toBeLessThan(5);
        yield* backend.complete(queue.name, { id, token: 'other', result: 'null', retention: false });
        yield* Fiber.join(idle);
        expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, completed: 2 });
      }));

    test('asks the store now and then while a rate limit holds it, however many jobs are added', (queue) =>
      Effect.gen(function* () {
        let claims = 0;
        const counting = yield* wrapBackend((backend) => ({
          claim: (...args) => {
            claims++;
            return backend.claim(...args);
          },
        }));
        yield* queue.rateLimit('1 minute');
        yield* JobWorker.run(queue, () => Effect.void, SLOW).pipe(
          Effect.provideService(QueueBackend, counting),
          Effect.forkScoped,
        );
        const until = Date.now() + 1_000;
        while (Date.now() < until) {
          yield* queue.dispatch(1);
        }
        expect(claims).toBeLessThan(15);
      }));
  });
}
