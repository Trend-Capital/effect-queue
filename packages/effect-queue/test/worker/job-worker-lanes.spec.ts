import { describe, expect, it } from '@effect/vitest';
import { Effect, Fiber, Schema } from 'effect';
import type { Layer, Scope } from 'effect';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { RateLimitedError } from '../../src/job/job.error.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { startProcess } from '../support/child-process.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, awaitState, eventually, NO_JOBS } from '../support/job-test.util.ts';

const makeQueue = () =>
  JobQueue.define({
    name: uniqueQueueName('lane-run'),
    payload: Schema.Finite,
    defaults: { attempts: 1_000, backoff: { type: 'fixed', delay: 5 } },
  });

type NumberQueue = ReturnType<typeof makeQueue>;

/** Idle waits are long, so a worker that nobody wakes fails its test. */
const SLOW: JobWorker.JobWorkerOptions = { blockTimeout: '30 seconds', stalledInterval: '100 millis' };

function dispatchTo(queue: NumberQueue, lane: string | undefined, count: number) {
  return queue.dispatchMany(Array.from({ length: count }, (_, payload) => ({ payload, options: { lane } })));
}

const awaitCompleted = (queue: NumberQueue, count: number) =>
  eventually(queue.getCounts(), ({ completed }) => completed === count, '15 seconds');

/** How many jobs of each lane are active, by the jobs themselves. */
const activeByLane = (queue: NumberQueue) =>
  Effect.map(
    Effect.flatMap(QueueBackend, (backend) => backend.getJobs(queue.name, JobState.ACTIVE, PAGE)),
    (jobs) => {
      const counts: Record<string, number> = {};
      for (const { options } of jobs) {
        counts[options.lane ?? ''] = (counts[options.lane ?? ''] ?? 0) + 1;
      }
      return counts;
    },
  );
const PAGE = { offset: 0, limit: 1_000 };

for (const [name, layer] of Object.entries(ALL_BACKENDS)) {
  const isShared = name === 'memory';

  /** Starts workers that each have a store connection of their own, as separate processes do. */
  function startWorkers(
    queue: NumberQueue,
    count: number,
    handler: JobWorker.JobHandler<number, void, unknown, never>,
    options: JobWorker.JobWorkerOptions = {},
  ) {
    const worker: Effect.Effect<void, unknown, QueueBackend> = JobWorker.run(queue, handler, { ...SLOW, ...options });
    return Effect.forEach(
      Array.from({ length: count }),
      () =>
        Effect.forkScoped(
          isShared ? worker : Effect.provide(worker, layer as Layer.Layer<QueueBackend, unknown>, { local: true }),
        ),
      { discard: true },
    );
  }

  describe(`JobWorker with lanes on ${name}`, () => {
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
        40_000,
      );
    }

    test('runs a job of a small lane next, whatever a big one has waiting', (queue) =>
      Effect.gen(function* () {
        const order: Array<string | undefined> = [];
        yield* dispatchTo(queue, 'big', 300);
        yield* startWorkers(queue, 1, ({ record }) =>
          Effect.andThen(
            Effect.sync(() => order.push(record.options.lane)),
            Effect.sleep(5),
          ),
        );
        yield* eventually(
          Effect.sync(() => order.length),
          (length) => length > 10,
        );
        const before = order.length;
        const [small] = yield* dispatchTo(queue, 'small', 1);
        yield* awaitState(queue, small?.id ?? '', JobState.COMPLETED);
        // One may have been claimed, and another have started, before it was stored.
        expect(order.indexOf('small') - before).toBeLessThanOrEqual(5);
        expect((yield* queue.getCounts()).waiting).toBeGreaterThan(200);
      }));

    test('keeps every lane at its concurrency, no more and few less, on many workers', (queue) =>
      Effect.gen(function* () {
        // Long enough that a store with a slow disk, where each of the claims waits for the last, adds little to it.
        const jobMs = 100;
        const lanes = ['a', 'b', 'c', 'd'];
        yield* queue.setLimits({ perLane: { concurrency: 2 } });
        const running: Record<string, number> = {};
        let peak = 0;
        let startedAt = 0;
        yield* Effect.forEach(lanes, (lane) => dispatchTo(queue, lane, 40));
        yield* startWorkers(
          queue,
          4,
          ({ record }) =>
            Effect.gen(function* () {
              startedAt ||= Date.now();
              const lane = record.options.lane ?? '';
              running[lane] = (running[lane] ?? 0) + 1;
              peak = Math.max(peak, running[lane]);
              yield* Effect.sleep(jobMs);
              running[lane] -= 1;
            }),
          { concurrency: 5 },
        );
        yield* eventually(
          Effect.tap(activeByLane(queue), (active) =>
            Effect.sync(() => {
              expect(Math.max(0, ...Object.values(active))).toBeLessThanOrEqual(2);
            }),
          ),
          () => peak === 2,
        );
        yield* awaitCompleted(queue, 160);
        expect(peak).toBe(2);
        // Slots that stood empty until some idle wait ended would make it take many times as long.
        expect(Date.now() - startedAt).toBeLessThan((20 * jobMs + 100) * 3);
      }));

    test('wakes an idle worker for the slot that a lane gets back, and for one that is let go on', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* queue.setLimits({ concurrency: 1 }, { lane: 'a' });
        const [first] = yield* dispatchTo(queue, 'a', 2);
        yield* backend.claim(queue.name, { token: 'other', lockMs: 30_000 });
        yield* startWorkers(queue, 2, () => Effect.void);
        yield* Effect.sleep('300 millis');
        expect(yield* queue.getCounts()).toMatchObject({ active: 1, completed: 0 });
        yield* backend.complete(queue.name, {
          id: first?.id ?? '',
          token: 'other',
          result: 'null',
          retention: false,
        });
        yield* awaitCompleted(queue, 2);

        yield* queue.pause({ lane: 'b' });
        yield* dispatchTo(queue, 'b', 1);
        yield* queue.rateLimit('500 millis', { lane: 'c' });
        yield* dispatchTo(queue, 'c', 1);
        yield* Effect.sleep('200 millis');
        expect((yield* queue.getCounts()).completed).toBe(2);
        yield* awaitCompleted(queue, 3);
        yield* queue.resume({ lane: 'b' });
        yield* awaitCompleted(queue, 4);
      }));

    test('stops only the lane of a job that fails with a RateLimitedError for it', (queue) =>
      Effect.gen(function* () {
        const starts: Array<{ readonly lane: string | undefined; readonly at: number }> = [];
        let refusedAt = 0;
        yield* Effect.forEach(['a', 'b', undefined], (lane) => dispatchTo(queue, lane, 15));
        yield* startWorkers(queue, 2, ({ record }) =>
          Effect.suspend(() => {
            const { lane } = record.options;
            starts.push({ lane, at: Date.now() });
            if (lane === 'a' && refusedAt === 0) {
              refusedAt = Date.now();
              return Effect.fail(new RateLimitedError({ delay: '900 millis', scope: 'lane', reason: 'slow down' }));
            }
            return Effect.sleep('10 millis');
          }),
        );
        yield* eventually(queue.getLane('a'), ({ rateLimitDelay }) => rateLimitDelay > 0);
        expect(yield* queue.getRateLimitDelay()).toBe(0);
        yield* awaitCompleted(queue, 45);
        // Not one that another worker had claimed before the store knew.
        const late = starts.filter(({ at, lane }) => lane === 'a' && at > refusedAt + 250);
        expect(late.length).toBeGreaterThanOrEqual(12);
        for (const { at } of late) {
          expect(at).toBeGreaterThanOrEqual(refusedAt + 890);
        }
        expect(starts.filter(({ at, lane }) => lane !== 'a' && at < refusedAt + 880).length).toBeGreaterThan(20);
        const { jobs } = yield* queue.getJobs(JobState.COMPLETED);
        expect(jobs.find((job) => job.failedReason === 'slow down')).toMatchObject({
          attemptsMade: 1,
          attemptsStarted: 2,
        });
      }));

    test('puts off only the job of a RateLimitedError for a lane that it does not have', (queue) =>
      Effect.gen(function* () {
        let refused = 0;
        yield* startWorkers(queue, 1, ({ payload }) =>
          Effect.suspend(() =>
            payload === 0 && refused++ === 0
              ? Effect.fail(new RateLimitedError({ delay: '500 millis', scope: 'lane' }))
              : Effect.void,
          ),
        );
        yield* dispatchTo(queue, undefined, 5);
        yield* awaitCompleted(queue, 4);
        expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, completed: 4, delayed: 1 });
        yield* awaitCompleted(queue, 5);
      }));

    if (!isShared) {
      test('never exceeds the concurrency of a lane while processes are killed, and loses no slot', (queue) =>
        Effect.gen(function* () {
          const lanes = ['a', 'b', 'c', 'd', 'e'];
          const total = 4 * 200 + 50;
          yield* queue.setLimits({ perLane: { concurrency: 3 } });
          yield* queue.setLimits({ concurrency: 1 }, { lane: 'e' });
          yield* Effect.forEach(lanes, (lane) => dispatchTo(queue, lane, lane === 'e' ? 50 : 200));
          const start = () => startProcess('lane-worker.entry.ts', [name, queue.name]);
          yield* Effect.replicateEffect(start(), 2);
          const killing = yield* Effect.forkScoped(
            Effect.forEach(
              [0, 1, 2, 3],
              () =>
                Effect.scoped(
                  Effect.gen(function* () {
                    const doomed = yield* start();
                    yield* Effect.sleep(700 + Math.random() * 300);
                    yield* doomed.signal('SIGKILL');
                  }),
                ),
              { discard: true },
            ),
          );
          let samples = 0;
          const peaks: Record<string, number> = {};
          yield* eventually(
            Effect.gen(function* () {
              for (const [lane, count] of Object.entries(yield* activeByLane(queue))) {
                peaks[lane] = Math.max(peaks[lane] ?? 0, count);
              }
              samples++;
              return yield* queue.getCounts();
            }),
            ({ completed }) => completed === total,
            '30 seconds',
          );
          yield* Fiber.interrupt(killing);
          expect(samples).toBeGreaterThan(20);
          for (const [lane, peak] of Object.entries(peaks)) {
            expect(peak).toBeLessThanOrEqual(lane === 'e' ? 1 : 3);
          }
          expect(Math.max(...Object.values(peaks))).toBe(3);
          expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, completed: total });
          for (const lane of lanes) {
            expect(yield* queue.getLane(lane)).toMatchObject({ waiting: 0, active: 0 });
          }
        }));
    }
  });
}
