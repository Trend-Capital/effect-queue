import { describe, expect, it } from '@effect/vitest';
import { Effect, Fiber, Option, Stream } from 'effect';
import type { Scope } from 'effect';
import { TestClock } from 'effect/testing';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { NewJob } from '../../src/backend/queue-backend.service.ts';
import { JobState, QueueEventType } from '../../src/job/job.type.ts';
import type { StoredJobOptions } from '../../src/job/job.type.ts';
import { testQueueBackend } from '../../src/testing/conformance.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { NO_JOBS } from '../support/job-test.util.ts';

testQueueBackend({ name: 'memory', layer: MemoryBackend.layer, runner: { describe, expect, it }, parts: ['core'] });

const OPTIONS: StoredJobOptions = {
  attempts: 3,
  backoff: { type: 'fixed', delay: 10 },
  removeOnComplete: false,
  removeOnFail: false,
};

function newJob(id: string, overrides: Partial<NewJob> = {}): NewJob {
  return { id, data: JSON.stringify({ id }), options: OPTIONS, priority: 0, delayMs: 0, ...overrides };
}

describe('memory backend on TestClock', () => {
  // The test clock starts at 0 and only moves when a test adjusts it: nothing here sleeps for real.
  const layer = MemoryBackend.layer;

  function test(title: string, body: (queue: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
    it.effect(title, () => runTest(layer, body(uniqueQueueName('memory-clock'))), 5_000);
  }

  test('reads the test clock as the store clock', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      expect(yield* backend.time(queue)).toBe(0);
      yield* TestClock.adjust('90 minutes');
      expect(yield* backend.time(queue)).toBe(90 * 60_000);
      yield* backend.add(queue, [newJob('a')]);
      expect(Option.getOrThrow(yield* backend.getJob(queue, 'a')).createdAt).toBe(90 * 60_000);
    }));

  test('promotes a delayed job the moment the clock reaches its due time', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const claim = backend.claim(queue, { token: 't1', lockMs: 30_000 });
      yield* backend.add(queue, [newJob('a', { delayMs: 60 * 60_000 })]);
      expect(yield* claim).toEqual({ _tag: 'Empty', nextDelayedInMs: 60 * 60_000 });
      yield* TestClock.adjust(60 * 60_000 - 1);
      expect(yield* claim).toEqual({ _tag: 'Empty', nextDelayedInMs: 1 });
      yield* TestClock.adjust(1);
      const result = yield* claim;
      expect(result._tag).toBe('Claimed');
      const job = Option.getOrThrow(yield* backend.getJob(queue, 'a'));
      expect(job.state).toBe(JobState.ACTIVE);
      expect(job.createdAt).toBe(0);
      expect(job.processAt).toBe(60 * 60_000);
      expect(job.processedAt).toBe(60 * 60_000);
    }));

  test('expires a lock and requeues the job when the clock passes the lock duration', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const sweep = backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 1 });
      yield* backend.add(queue, [newJob('a')]);
      yield* backend.claim(queue, { token: 't1', lockMs: 30_000 });
      yield* TestClock.adjust(29_999);
      expect(yield* sweep).toEqual({ requeued: [], failed: [], cancelled: [] });
      yield* backend.updateProgress(queue, { id: 'a', token: 't1', progress: '1' });
      yield* TestClock.adjust(1);
      expect(yield* Effect.flip(backend.updateProgress(queue, { id: 'a', token: 't1', progress: '2' }))).toMatchObject({
        _tag: 'LockLostError',
      });
      expect(yield* sweep).toEqual({ requeued: ['a'], failed: [], cancelled: [] });
      expect(Option.getOrThrow(yield* backend.getJob(queue, 'a')).stalledCount).toBe(1);
    }));

  test('keeps a lock alive for as long as it is extended', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* backend.add(queue, [newJob('a')]);
      yield* backend.claim(queue, { token: 't1', lockMs: 30_000 });
      for (let renewal = 0; renewal < 10; renewal++) {
        yield* TestClock.adjust(20_000);
        expect(yield* backend.extendLocks(queue, [{ id: 'a', token: 't1' }], 30_000)).toEqual([]);
        expect(yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 1 })).toEqual({
          requeued: [],
          failed: [],
          cancelled: [],
        });
      }
      yield* backend.complete(queue, { id: 'a', token: 't1', result: 'null', retention: false });
      expect(Option.getOrThrow(yield* backend.getJob(queue, 'a')).finishedAt).toBe(200_000);
    }));

  test('throttles the stalled sweep by the clock', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const sweep = backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 30_000 });
      yield* backend.add(queue, [newJob('a')]);
      yield* sweep;
      yield* backend.claim(queue, { token: 't1', lockMs: 1_000 });
      yield* TestClock.adjust(29_999);
      expect(yield* sweep).toEqual({ requeued: [], failed: [], cancelled: [] });
      yield* TestClock.adjust(1);
      expect(yield* sweep).toEqual({ requeued: ['a'], failed: [], cancelled: [] });
    }));

  test('opens a new limiter window when the clock passes the duration', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const limiter = { max: 2, durationMs: 60_000 };
      const claim = (token: string) => backend.claim(queue, { token, lockMs: 30_000, limiter });
      yield* backend.add(
        queue,
        ['a', 'b', 'c', 'd'].map((id) => newJob(id)),
      );
      expect((yield* claim('t1'))._tag).toBe('Claimed');
      yield* TestClock.adjust(10_000);
      expect((yield* claim('t2'))._tag).toBe('Claimed');
      // The window runs from its first claim, not from the latest.
      expect(yield* claim('t3')).toEqual({ _tag: 'RateLimited', retryInMs: 50_000 });
      yield* TestClock.adjust(49_999);
      expect(yield* claim('t3')).toEqual({ _tag: 'RateLimited', retryInMs: 1 });
      yield* TestClock.adjust(1);
      expect((yield* claim('t3'))._tag).toBe('Claimed');
      expect((yield* claim('t4'))._tag).toBe('Claimed');
      expect(yield* claim('t5')).toEqual({ _tag: 'Empty', nextDelayedInMs: undefined });
    }));

  test('removes finished jobs once the clock passes their retention age', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const retention = { age: 24 * 3_600_000 };
      const finish = (id: string) =>
        Effect.gen(function* () {
          yield* backend.claim(queue, { token: id, lockMs: 30_000 });
          yield* backend.complete(queue, { id, token: id, result: 'null', retention });
        });
      const completedIds = Effect.map(backend.getJobs(queue, JobState.COMPLETED, { offset: 0, limit: 10 }), (jobs) =>
        jobs.map((job) => job.id),
      );
      yield* backend.add(
        queue,
        ['a', 'b', 'c'].map((id) => newJob(id)),
      );
      yield* finish('a');
      yield* TestClock.adjust('24 hours');
      yield* finish('b');
      // Exactly as old as the age is still kept.
      expect(yield* completedIds).toEqual(['b', 'a']);
      yield* TestClock.adjust(1);
      yield* finish('c');
      expect(yield* completedIds).toEqual(['c', 'b']);
    }));

  test('times out a waiter by the clock, and wakes it at once for a job', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const waiter = yield* backend.waiter(queue);
      const idle = yield* Effect.forkChild(waiter.await(5_000));
      yield* TestClock.adjust(4_999);
      expect(idle.pollUnsafe()).toBeUndefined();
      yield* TestClock.adjust(1);
      yield* Fiber.join(idle);

      const woken = yield* Effect.forkChild(waiter.await(5_000));
      yield* backend.add(queue, [newJob('a')]);
      // No clock adjustment: the add alone ends the wait.
      yield* Fiber.join(woken);
    }).pipe(Effect.scoped));

  test('stamps events with the clock', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const fiber = yield* Stream.unwrap(backend.subscribe(queue)).pipe(
        Stream.take(3),
        Stream.runCollect,
        Effect.forkChild,
      );
      yield* Effect.yieldNow;
      yield* TestClock.adjust(1_000);
      yield* backend.add(queue, [newJob('a'), newJob('later', { delayMs: 500 })]);
      yield* TestClock.adjust(500);
      yield* backend.claim(queue, { token: 't1', lockMs: 30_000 });
      const events = yield* Fiber.join(fiber);
      expect(events.map((event) => [event.type, event.jobId, event.timestamp])).toEqual([
        [QueueEventType.ADDED, 'a', 1_000],
        [QueueEventType.DELAYED, 'later', 1_000],
        [QueueEventType.ACTIVE, 'a', 1_500],
      ]);
    }));
});

describe('memory backend state', () => {
  it.live('lives in the layer, so two layers share nothing', () =>
    Effect.gen(function* () {
      const queue = uniqueQueueName('memory-state');
      const addOne = Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const [result] = yield* backend.add(queue, [newJob('a')]);
        yield* backend.pause(queue);
        return { isDuplicate: result?.isDuplicate, counts: yield* backend.getCounts(queue) };
      });
      const first = yield* addOne.pipe(Effect.provide(MemoryBackend.layer));
      const second = yield* addOne.pipe(Effect.provide(MemoryBackend.layer));
      expect(first).toEqual({
        isDuplicate: false,
        counts: { ...NO_JOBS, waiting: 1 },
      });
      expect(second).toEqual(first);
    }),
  );

  it.live('is shared by everything built on one layer', () => {
    const queue = uniqueQueueName('memory-state');
    return runTest(
      MemoryBackend.layer,
      Effect.gen(function* () {
        const producer = yield* QueueBackend;
        const consumer = yield* Effect.service(QueueBackend).pipe(Effect.forkChild, Effect.flatMap(Fiber.join));
        yield* producer.add(queue, [newJob('a')]);
        expect((yield* consumer.claim(queue, { token: 't1', lockMs: 1_000 }))._tag).toBe('Claimed');
        expect((yield* producer.getCounts(queue)).active).toBe(1);
      }),
    );
  });
});
