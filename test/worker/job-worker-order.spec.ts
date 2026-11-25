import { describe, expect, it } from 'bun:test';
import { Effect, Exit, Option, Schema, Scope } from 'effect';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import { MAX_PRIORITY } from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, awaitState, eventually, FAST } from '../support/job-test.util.ts';
import { timed } from '../support/worker-test.util.ts';

const Task = Schema.Struct({ label: Schema.String });

function makeQueue() {
  return JobQueue.define({
    name: uniqueQueueName('task-run'),
    payload: Task,
    result: Schema.String,
    defaults: { backoff: { type: 'fixed', delay: 20 } },
  });
}

type TaskQueue = ReturnType<typeof makeQueue>;

/** A worker that records the order its jobs start in, and how often each runs. */
function startRecordingWorker(queue: TaskQueue, options: JobWorker.JobWorkerOptions = {}, work = Effect.void) {
  const order: Array<string> = [];
  return JobWorker.run(
    queue,
    ({ payload }) => Effect.sync(() => order.push(payload.label)).pipe(Effect.andThen(work), Effect.as(payload.label)),
    { ...FAST, ...options },
  ).pipe(Effect.forkScoped, Effect.as(order));
}

function awaitOrder(order: ReadonlyArray<string>, count: number) {
  return eventually(
    Effect.sync(() => order.length),
    (length) => length >= count,
  );
}

/** Store-clock claim times of the given jobs, oldest first. */
function claimTimes(queue: TaskQueue, ids: ReadonlyArray<string>) {
  return Effect.forEach(ids, (id) => awaitState(queue, id, JobState.COMPLETED)).pipe(
    Effect.map((jobs) => jobs.map((job) => job.processedAt ?? 0).sort((a, b) => a - b)),
  );
}

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`JobWorker ordering on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>, timeout = 15_000) {
      it(title, async () => await runTest(backendLayer, body), timeout);
    }

    describe('delays', () => {
      test(
        'runs delayed jobs in due order, whatever order they were dispatched in, and none early',
        Effect.gen(function* () {
          const queue = makeQueue();
          const order = yield* startRecordingWorker(queue);
          const delays = { late: 360, early: 120, middle: 240 };
          const added = yield* queue.dispatchMany(
            Object.entries(delays).map(([label, delay]) => ({ payload: { label }, options: { delay } })),
          );
          yield* awaitOrder(order, 3);
          expect(order).toEqual(['early', 'middle', 'late']);
          for (const { id } of added) {
            const job = yield* awaitState(queue, id, JobState.COMPLETED);
            const delay = delays[job.payload.label as keyof typeof delays];
            expect(job.processAt).toBe(job.createdAt + delay);
            expect(job.processedAt).toBeGreaterThanOrEqual(job.createdAt + delay);
            expect(job.processedAt).toBeLessThan(job.createdAt + delay + 1_000);
          }
        }),
      );

      test(
        'is not held up by a long-delayed job: later standard and short-delayed jobs run on time',
        Effect.gen(function* () {
          const queue = makeQueue();
          yield* startRecordingWorker(queue, { blockTimeout: '10 seconds' });
          const { id: long } = yield* queue.dispatch({ label: 'long' }, { delay: '1 minute' });
          // The worker is now idle, waiting on the long delay.
          yield* Effect.sleep('150 millis');

          const [standardElapsed] = yield* timed(
            Effect.flatMap(queue.dispatch({ label: 'standard' }), ({ id }) =>
              awaitState(queue, id, JobState.COMPLETED),
            ),
          );
          expect(standardElapsed).toBeLessThan(1_000);

          const [shortElapsed, short] = yield* timed(
            Effect.flatMap(queue.dispatch({ label: 'short' }, { delay: '200 millis' }), ({ id }) =>
              awaitState(queue, id, JobState.COMPLETED),
            ),
          );
          expect(shortElapsed).toBeGreaterThanOrEqual(195);
          expect(shortElapsed).toBeLessThan(1_500);
          expect(short.processedAt).toBeGreaterThanOrEqual(short.createdAt + 200);
          expect(Option.getOrThrow(yield* queue.getJob(long)).state).toBe(JobState.DELAYED);
        }),
      );

      test(
        'runs each delayed job once and none early, across two workers with concurrency',
        Effect.gen(function* () {
          const queue = makeQueue();
          const runs = new Map<string, number>();
          for (let i = 0; i < 2; i++) {
            yield* JobWorker.run(
              queue,
              ({ payload }) =>
                Effect.sync(() => runs.set(payload.label, (runs.get(payload.label) ?? 0) + 1)).pipe(
                  Effect.andThen(Effect.sleep('20 millis')),
                  Effect.as(payload.label),
                ),
              { ...FAST, concurrency: 2 },
            ).pipe(Effect.forkScoped);
          }
          const added = yield* queue.dispatchMany(
            Array.from({ length: 12 }, (_, i) => ({
              payload: { label: `job-${i}` },
              options: { delay: (i % 4) * 90 },
            })),
          );
          for (const [i, { id }] of added.entries()) {
            const job = yield* awaitState(queue, id, JobState.COMPLETED);
            expect(job.processedAt).toBeGreaterThanOrEqual(job.createdAt + (i % 4) * 90);
            expect(job.attemptsStarted).toBe(1);
          }
          expect([...runs.values()]).toEqual(Array.from({ length: 12 }, () => 1));
        }),
      );

      test(
        'treats a zero delay as no delay',
        Effect.gen(function* () {
          const queue = makeQueue();
          const { id: plain } = yield* queue.dispatch({ label: 'plain' }, { delay: 0 });
          const { id: prioritized } = yield* queue.dispatch(
            { label: 'prioritized' },
            { delay: '0 millis', priority: 3 },
          );
          for (const id of [plain, prioritized]) {
            const job = Option.getOrThrow(yield* queue.getJob(id));
            expect(job.state).toBe(JobState.WAITING);
            expect(job.processAt).toBeUndefined();
          }
          expect(yield* queue.getCounts()).toEqual({ waiting: 2, delayed: 0, active: 0, completed: 0, failed: 0 });
          const order = yield* startRecordingWorker(queue);
          yield* awaitOrder(order, 2);
          expect(order).toEqual(['plain', 'prioritized']);
        }),
      );
    });

    describe('priorities', () => {
      test(
        'runs a more urgent job next when it arrives while the worker is busy',
        Effect.gen(function* () {
          const queue = makeQueue();
          const order = yield* startRecordingWorker(queue, {}, Effect.sleep('80 millis'));
          const { id: blocker } = yield* queue.dispatch({ label: 'blocker' }, { priority: 5 });
          yield* awaitState(queue, blocker, JobState.ACTIVE);
          yield* queue.dispatchMany([
            { payload: { label: 'normal-1' }, options: { priority: 5 } },
            { payload: { label: 'normal-2' }, options: { priority: 5 } },
          ]);
          yield* queue.dispatch({ label: 'urgent' }, { priority: 1 });
          yield* awaitOrder(order, 4);
          expect(order).toEqual(['blocker', 'urgent', 'normal-1', 'normal-2']);
        }),
      );

      test(
        'starts a job that arrives while the last one is active as soon as that one ends',
        Effect.gen(function* () {
          const queue = makeQueue();
          yield* startRecordingWorker(queue, { blockTimeout: '10 seconds' }, Effect.sleep('200 millis'));
          const { id: first } = yield* queue.dispatch({ label: 'first' });
          yield* awaitState(queue, first, JobState.ACTIVE);
          const { id: second } = yield* queue.dispatch({ label: 'second' }, { priority: 2 });
          const done = yield* awaitState(queue, first, JobState.COMPLETED);
          const next = yield* awaitState(queue, second, JobState.COMPLETED);
          // Claimed right after the first finished, not after the 10 second block timeout.
          expect((next.processedAt ?? 0) - (done.finishedAt ?? 0)).toBeLessThan(1_000);
        }),
      );

      test(
        'keeps dispatch order among jobs at the highest priority value',
        Effect.gen(function* () {
          const queue = makeQueue();
          yield* queue.dispatchMany([
            ...Array.from({ length: 5 }, (_, i) => ({
              payload: { label: `last-${i}` },
              options: { priority: MAX_PRIORITY },
            })),
            { payload: { label: 'before-last' }, options: { priority: MAX_PRIORITY - 1 } },
            { payload: { label: 'first' } },
          ]);
          const order = yield* startRecordingWorker(queue);
          yield* awaitOrder(order, 7);
          expect(order).toEqual(['first', 'before-last', 'last-0', 'last-1', 'last-2', 'last-3', 'last-4']);
        }),
      );
    });

    describe('pause', () => {
      test(
        'holds a delayed job that comes due while the queue is paused, until it resumes',
        Effect.gen(function* () {
          const queue = makeQueue();
          const order = yield* startRecordingWorker(queue);
          yield* queue.pause();
          const { id } = yield* queue.dispatch({ label: 'delayed' }, { delay: '100 millis' });
          yield* Effect.sleep('300 millis');
          expect(order).toEqual([]);
          const held = Option.getOrThrow(yield* queue.getJob(id));
          expect([JobState.DELAYED, JobState.WAITING]).toContain(held.state);
          expect(held.attemptsStarted).toBe(0);

          yield* queue.resume();
          const [elapsed] = yield* timed(awaitState(queue, id, JobState.COMPLETED));
          expect(elapsed).toBeLessThan(1_000);
          expect(order).toEqual(['delayed']);
        }),
      );

      test(
        'lets active jobs finish and settle while paused, and starts nothing new',
        Effect.gen(function* () {
          const queue = makeQueue();
          const order = yield* startRecordingWorker(queue, { concurrency: 2 }, Effect.sleep('150 millis'));
          const [first, second] = yield* queue.dispatchMany([{ payload: { label: 'a' } }, { payload: { label: 'b' } }]);
          yield* awaitState(queue, second?.id ?? '', JobState.ACTIVE);
          yield* queue.pause();
          const { id: later } = yield* queue.dispatch({ label: 'later' });

          expect((yield* awaitState(queue, first?.id ?? '', JobState.COMPLETED)).result).toBe('a');
          expect((yield* awaitState(queue, second?.id ?? '', JobState.COMPLETED)).result).toBe('b');
          expect(yield* queue.isPaused()).toBe(true);
          yield* Effect.sleep('150 millis');
          expect(yield* queue.getCounts()).toEqual({ waiting: 1, delayed: 0, active: 0, completed: 2, failed: 0 });
          expect(order).toHaveLength(2);

          yield* queue.resume();
          yield* awaitState(queue, later, JobState.COMPLETED);
        }),
      );

      test(
        'wakes an idle worker promptly on resume',
        Effect.gen(function* () {
          const queue = makeQueue();
          yield* queue.pause();
          yield* startRecordingWorker(queue, { blockTimeout: '10 seconds' });
          const { id } = yield* queue.dispatch({ label: 'a' });
          // Long enough for the worker to see the pause and block on its wait.
          yield* Effect.sleep('300 millis');
          expect(Option.getOrThrow(yield* queue.getJob(id)).state).toBe(JobState.WAITING);
          yield* queue.resume();
          const [elapsed] = yield* timed(awaitState(queue, id, JobState.COMPLETED));
          expect(elapsed).toBeLessThan(1_000);
        }),
      );
    });

    describe('rate limiter', () => {
      test(
        'never claims more than max jobs in a window, and does not hold back the first max',
        Effect.gen(function* () {
          const queue = makeQueue();
          const max = 3;
          const duration = 250;
          yield* startRecordingWorker(queue, { concurrency: 5, limiter: { max, duration } });
          yield* Effect.sleep('100 millis');
          const added = yield* queue.dispatchMany(
            Array.from({ length: 9 }, (_, i) => ({ payload: { label: `job-${i}` } })),
          );
          const [first] = added;
          const createdAt = Option.getOrThrow(yield* queue.getJob(first?.id ?? '')).createdAt;
          const claimedAt = yield* claimTimes(
            queue,
            added.map(({ id }) => id),
          );
          // The store stamps each claim, so any max + 1 consecutive claims must span a whole window.
          for (let i = 0; i + max < claimedAt.length; i++) {
            expect((claimedAt[i + max] ?? 0) - (claimedAt[i] ?? 0)).toBeGreaterThanOrEqual(duration - 5);
          }
          // Nine jobs at three per window need three windows.
          expect((claimedAt.at(-1) ?? 0) - (claimedAt[0] ?? 0)).toBeGreaterThanOrEqual(2 * duration - 5);
          expect((claimedAt.at(-1) ?? 0) - (claimedAt[0] ?? 0)).toBeLessThan(2 * duration + 1_500);
          expect((claimedAt[max - 1] ?? 0) - createdAt).toBeLessThan(300);
        }),
      );

      test(
        'shares one limit between two workers on the queue',
        Effect.gen(function* () {
          const queue = makeQueue();
          const max = 2;
          const duration = 250;
          for (let i = 0; i < 2; i++) {
            yield* startRecordingWorker(queue, { concurrency: 3, limiter: { max, duration } });
          }
          yield* Effect.sleep('100 millis');
          const added = yield* queue.dispatchMany(
            Array.from({ length: 6 }, (_, i) => ({ payload: { label: `job-${i}` } })),
          );
          const claimedAt = yield* claimTimes(
            queue,
            added.map(({ id }) => id),
          );
          for (let i = 0; i + max < claimedAt.length; i++) {
            expect((claimedAt[i + max] ?? 0) - (claimedAt[i] ?? 0)).toBeGreaterThanOrEqual(duration - 5);
          }
        }),
      );

      test(
        'claims by priority, then in dispatch order, under a limit',
        Effect.gen(function* () {
          const queue = makeQueue();
          yield* queue.dispatchMany([
            { payload: { label: 'low' }, options: { priority: 9 } },
            { payload: { label: 'normal-1' }, options: { priority: 4 } },
            { payload: { label: 'normal-2' }, options: { priority: 4 } },
            { payload: { label: 'high' } },
            { payload: { label: 'normal-3' }, options: { priority: 4 } },
          ]);
          const order = yield* startRecordingWorker(queue, { concurrency: 3, limiter: { max: 1, duration: 120 } });
          yield* awaitOrder(order, 5);
          expect(order).toEqual(['high', 'normal-1', 'normal-2', 'normal-3', 'low']);
        }),
      );

      test(
        'shuts down promptly while waiting out a long rate-limit window',
        Effect.gen(function* () {
          const queue = makeQueue();
          const scope = yield* Scope.make();
          yield* JobWorker.run(queue, () => Effect.succeed('done'), {
            ...FAST,
            limiter: { max: 1, duration: '1 minute' },
          }).pipe(Effect.forkIn(scope));
          const [first, second] = yield* queue.dispatchMany([{ payload: { label: 'a' } }, { payload: { label: 'b' } }]);
          yield* awaitState(queue, first?.id ?? '', JobState.COMPLETED);
          // The worker has now been told to wait out the rest of the minute.
          yield* Effect.sleep('200 millis');
          const [elapsed] = yield* timed(Scope.close(scope, Exit.void));
          expect(elapsed).toBeLessThan(1_000);
          const waiting = Option.getOrThrow(yield* queue.getJob(second?.id ?? ''));
          expect(waiting.state).toBe(JobState.WAITING);
          expect(waiting.attemptsStarted).toBe(0);
        }),
      );
    });
  });
}
