import { describe, expect, it } from '@effect/vitest';
import { Effect, Fiber, Option, Schema, Stream } from 'effect';
import type { Scope } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import * as JobFlow from '../../src/flow/job-flow.definition.ts';
import { JobState, QueueEventType } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, NO_JOBS } from '../support/job-test.util.ts';

const Payload = Schema.Struct({ n: Schema.Number });
const GENERATED_ID = /^[0-9A-Za-z]{22}$/;

function makeQueue(name = uniqueQueueName('number-double')) {
  return JobQueue.define({
    name,
    payload: Payload,
    result: Schema.Number,
    defaults: { removeOnComplete: false, removeOnFail: false },
  });
}

type NumberQueue = ReturnType<typeof makeQueue>;

function onMemory(body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
  return () => runTest(MemoryBackend.layer, body);
}

/** Claims the next job straight from the backend, as a worker would, and returns its id. */
function claimNext(queue: NumberQueue, token: string) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    const result = yield* backend.claim(queue.name, { token, lockMs: 30_000 });
    if (result._tag !== 'Claimed') {
      throw new Error(`Expected a claimed job, got ${result._tag}`);
    }
    return result.jobs[0].id;
  });
}

function completeNext(queue: NumberQueue, result: number, retention: boolean = false) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    const id = yield* claimNext(queue, 'manual');
    yield* backend.complete(queue.name, { id, token: 'manual', result: JSON.stringify(result), retention });
    return id;
  });
}

function failNext(queue: NumberQueue, reason: string) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    const id = yield* claimNext(queue, 'manual');
    yield* backend.fail(queue.name, { id, token: 'manual', reason, retention: false });
    return id;
  });
}

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`JobQueue on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>, timeout = 15_000) {
      it.live(title, () => runTest(backendLayer, body), timeout);
    }

    test(
      'returns a custom id as given and reports a second dispatch of it as a duplicate',
      Effect.gen(function* () {
        const queue = makeQueue();
        const jobId = 'invoice:2026/11 für Zoë 😀';
        expect(yield* queue.dispatch({ n: 1 }, { jobId })).toEqual({ id: jobId, isDuplicate: false });
        expect(yield* queue.dispatch({ n: 2 }, { jobId, priority: 5, delay: '1 minute' })).toEqual({
          id: jobId,
          isDuplicate: true,
        });
        const job = Option.getOrThrow(yield* queue.getJob(jobId));
        expect(job.id).toBe(jobId);
        expect(job.payload).toEqual({ n: 1 });
        expect(job.priority).toBe(0);
        expect(job.state).toBe(JobState.WAITING);
        expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, waiting: 1 });
      }),
    );

    test(
      'keeps the first of two jobs with one id in a single dispatchMany',
      Effect.gen(function* () {
        const queue = makeQueue();
        const results = yield* queue.dispatchMany([
          { payload: { n: 1 }, options: { jobId: 'same' } },
          { payload: { n: 2 }, options: { jobId: 'same' } },
          { payload: { n: 3 }, options: { jobId: 'other' } },
        ]);
        expect(results).toEqual([
          { id: 'same', isDuplicate: false },
          { id: 'same', isDuplicate: true },
          { id: 'other', isDuplicate: false },
        ]);
        expect(Option.getOrThrow(yield* queue.getJob('same')).payload).toEqual({ n: 1 });
        expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, waiting: 2 });
      }),
    );

    test(
      'treats an id as taken while its job is delayed, active, completed or failed',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* queue.dispatchMany([
          { payload: { n: 1 }, options: { jobId: 'completed' } },
          { payload: { n: 2 }, options: { jobId: 'failed' } },
          { payload: { n: 3 }, options: { jobId: 'active' } },
          { payload: { n: 4 }, options: { jobId: 'delayed', delay: '1 minute' } },
        ]);
        expect(yield* completeNext(queue, 2)).toBe('completed');
        expect(yield* failNext(queue, 'boom')).toBe('failed');
        expect(yield* claimNext(queue, 'held')).toBe('active');

        const again = yield* queue.dispatchMany(
          ['completed', 'failed', 'active', 'delayed'].map((jobId) => ({ payload: { n: 99 }, options: { jobId } })),
        );
        expect(again.map((result) => result.isDuplicate)).toEqual([true, true, true, true]);
        expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, delayed: 1, active: 1, completed: 1, failed: 1 });
        expect(Option.getOrThrow(yield* queue.getJob('completed')).payload).toEqual({ n: 1 });
        expect(Option.getOrThrow(yield* queue.getJob('completed')).state).toBe(JobState.COMPLETED);
      }),
    );

    test(
      'frees an id once its job is removed, by hand or by retention',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* queue.dispatch({ n: 1 }, { jobId: 'by-hand' });
        expect(yield* queue.remove('by-hand')).toBe('removed');
        expect(yield* queue.dispatch({ n: 2 }, { jobId: 'by-hand' })).toEqual({ id: 'by-hand', isDuplicate: false });
        expect(Option.getOrThrow(yield* queue.getJob('by-hand')).payload).toEqual({ n: 2 });
        yield* queue.remove('by-hand');

        yield* queue.dispatch({ n: 3 }, { jobId: 'by-retention' });
        yield* completeNext(queue, 6, true);
        expect(yield* queue.getJob('by-retention')).toEqual(Option.none());
        expect((yield* queue.dispatch({ n: 4 }, { jobId: 'by-retention' })).isDuplicate).toBe(false);
        expect(Option.getOrThrow(yield* queue.getJob('by-retention')).payload).toEqual({ n: 4 });
      }),
    );

    test(
      'gives every job of a large dispatchMany its own id and keeps their order',
      Effect.gen(function* () {
        const queue = makeQueue();
        const results = yield* queue.dispatchMany(Array.from({ length: 300 }, (_, n) => ({ payload: { n } })));
        expect(results).toHaveLength(300);
        expect(results.every((result) => GENERATED_ID.test(result.id) && !result.isDuplicate)).toBe(true);
        expect(new Set(results.map((result) => result.id)).size).toBe(300);
        expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, waiting: 300 });

        const { jobs: waiting } = yield* queue.getJobs(JobState.WAITING, { limit: 300 });
        expect(waiting.map((job) => job.payload.n)).toEqual(Array.from({ length: 300 }, (_, n) => n));
        expect(waiting.map((job) => job.id)).toEqual(results.map((result) => result.id));
      }),
    );

    test(
      'stores nothing for an empty dispatchMany',
      Effect.gen(function* () {
        const queue = makeQueue();
        expect(yield* queue.dispatchMany([])).toEqual([]);
        expect(yield* queue.getCounts()).toEqual(NO_JOBS);
      }),
    );

    test(
      'streams events as they happen and replays them after a given event',
      Effect.gen(function* () {
        const queue = makeQueue();
        const startedAt = Date.now();
        const live = yield* queue.events().pipe(Stream.take(5), Stream.runCollect, Effect.forkChild);
        yield* Effect.sleep('150 millis');
        yield* queue.dispatch({ n: 1 }, { jobId: 'now' });
        yield* queue.dispatch({ n: 2 }, { jobId: 'later', delay: '1 minute' });
        yield* queue.pause();
        yield* queue.resume();
        yield* queue.remove('now');

        const events = yield* Fiber.join(live).pipe(Effect.timeout('10 seconds'));
        expect(events.map((event) => [event.type, event.jobId])).toEqual([
          [QueueEventType.ADDED, 'now'],
          [QueueEventType.DELAYED, 'later'],
          [QueueEventType.PAUSED, undefined],
          [QueueEventType.RESUMED, undefined],
          [QueueEventType.REMOVED, 'now'],
        ]);
        expect(new Set(events.map((event) => event.id)).size).toBe(5);
        for (const event of events) {
          expect(event.timestamp).toBeGreaterThan(startedAt - 60_000);
          expect(event.timestamp).toBeLessThan(Date.now() + 60_000);
        }

        const replayed = yield* queue
          .events({ after: events[1]?.id })
          .pipe(Stream.take(3), Stream.runCollect, Effect.timeout('10 seconds'));
        expect(replayed.map((event) => event.type)).toEqual([
          QueueEventType.PAUSED,
          QueueEventType.RESUMED,
          QueueEventType.REMOVED,
        ]);
        expect(replayed.map((event) => event.id)).toEqual(events.slice(2).map((event) => event.id));
      }),
    );
  });
}

describe('JobQueue controls', () => {
  it.live(
    'returns none for a job that does not exist',
    onMemory(
      Effect.gen(function* () {
        const queue = makeQueue();
        expect(yield* queue.getJob('missing')).toEqual(Option.none());
        expect((yield* queue.getJobs(JobState.WAITING)).jobs).toEqual([]);
        expect(yield* queue.getCounts()).toEqual(NO_JOBS);
      }),
    ),
  );

  it.live(
    'counts and lists decoded jobs in every state',
    onMemory(
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* queue.dispatchMany([
          { payload: { n: 1 }, options: { jobId: 'completed' } },
          { payload: { n: 2 }, options: { jobId: 'failed' } },
          { payload: { n: 3 }, options: { jobId: 'active' } },
          { payload: { n: 4 }, options: { jobId: 'waiting' } },
          { payload: { n: 5 }, options: { jobId: 'delayed', delay: '1 minute' } },
          { payload: { n: 8 }, options: { jobId: 'cancelled' } },
        ]);
        expect(yield* queue.cancel('cancelled')).toBe('cancelled');
        yield* completeNext(queue, 2);
        yield* failNext(queue, 'boom');
        yield* claimNext(queue, 'held');
        yield* JobFlow.dispatch(
          JobFlow.job(
            queue,
            { n: 6 },
            {
              options: { jobId: 'waiting-children' },
              children: [JobFlow.job(makeQueue(), { n: 7 })],
            },
          ),
        );

        expect(yield* queue.getCounts()).toEqual({
          'waiting-children': 1,
          waiting: 1,
          delayed: 1,
          active: 1,
          completed: 1,
          failed: 1,
          cancelled: 1,
        });
        for (const state of Object.values(JobState)) {
          const [job, ...rest] = (yield* queue.getJobs(state)).jobs;
          expect(rest).toEqual([]);
          expect(job?.id).toBe(state);
          expect(job?.state).toBe(state);
          expect(typeof job?.payload.n).toBe('number');
          expect(job !== undefined && 'data' in job).toBe(false);
        }
        const [completed] = (yield* queue.getJobs(JobState.COMPLETED)).jobs;
        expect(completed?.result).toBe(2);
        expect(completed?.attemptsMade).toBe(1);
        expect(completed?.finishedAt).toBeGreaterThan(0);
        const [failed] = (yield* queue.getJobs(JobState.FAILED)).jobs;
        expect(failed?.failedReason).toBe('boom');
        expect(failed?.result).toBeUndefined();
      }),
    ),
  );

  it.live(
    'lists at most 100 jobs unless a limit is given',
    onMemory(
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* queue.dispatchMany(Array.from({ length: 105 }, (_, n) => ({ payload: { n } })));
        expect((yield* queue.getJobs(JobState.WAITING)).jobs).toHaveLength(100);
        expect((yield* queue.getJobs(JobState.WAITING, {})).jobs).toHaveLength(100);
        expect((yield* queue.getJobs(JobState.WAITING, { offset: 100 })).jobs).toHaveLength(5);
        expect((yield* queue.getJobs(JobState.WAITING, { limit: 500 })).jobs).toHaveLength(105);
        expect((yield* queue.getJobs(JobState.WAITING, { offset: 105 })).jobs).toEqual([]);
        expect((yield* queue.getJobs(JobState.WAITING, { offset: 5_000, limit: 10 })).jobs).toEqual([]);
      }),
    ),
  );

  it.live(
    'clamps a negative or fractional page instead of failing',
    onMemory(
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* queue.dispatchMany(Array.from({ length: 5 }, (_, n) => ({ payload: { n } })));
        const page = (offset: number, limit: number) =>
          Effect.map(queue.getJobs(JobState.WAITING, { offset, limit }), ({ jobs }) =>
            jobs.map((job) => job.payload.n),
          );
        expect(yield* page(0, 2)).toEqual([0, 1]);
        expect(yield* page(3, 10)).toEqual([3, 4]);
        expect(yield* page(-3, 2)).toEqual([0, 1]);
        expect(yield* page(1.7, 2.9)).toEqual([1, 2]);
        expect(yield* page(0, 0)).toEqual([]);
        expect(yield* page(0, -1)).toEqual([]);
      }),
    ),
  );

  it.live(
    'pauses and resumes, and neither is an error when repeated',
    onMemory(
      Effect.gen(function* () {
        const queue = makeQueue();
        expect(yield* queue.isPaused()).toBe(false);
        yield* queue.resume();
        expect(yield* queue.isPaused()).toBe(false);
        yield* queue.pause();
        yield* queue.pause();
        expect(yield* queue.isPaused()).toBe(true);

        // A paused queue still accepts jobs; they wait.
        const { id } = yield* queue.dispatch({ n: 1 });
        expect(Option.getOrThrow(yield* queue.getJob(id)).state).toBe(JobState.WAITING);
        const backend = yield* QueueBackend;
        expect(yield* backend.claim(queue.name, { token: 't', lockMs: 1_000 })).toEqual({ _tag: 'Paused' });

        yield* queue.resume();
        yield* queue.resume();
        expect(yield* queue.isPaused()).toBe(false);
        expect(yield* claimNext(queue, 't')).toBe(id);
      }),
    ),
  );

  it.live(
    'removes a job in any state but active',
    onMemory(
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* queue.dispatchMany([
          { payload: { n: 1 }, options: { jobId: 'completed' } },
          { payload: { n: 2 }, options: { jobId: 'failed' } },
          { payload: { n: 3 }, options: { jobId: 'active' } },
          { payload: { n: 4 }, options: { jobId: 'waiting' } },
          { payload: { n: 5 }, options: { jobId: 'delayed', delay: '1 minute' } },
          { payload: { n: 8 }, options: { jobId: 'cancelled' } },
        ]);
        expect(yield* queue.cancel('cancelled')).toBe('cancelled');
        yield* completeNext(queue, 2);
        yield* failNext(queue, 'boom');
        yield* claimNext(queue, 'held');

        expect(yield* queue.remove('missing')).toBe('not-found');
        expect(yield* queue.remove('active')).toBe('active');
        for (const id of ['completed', 'failed', 'cancelled', 'waiting', 'delayed']) {
          expect(yield* queue.remove(id)).toBe('removed');
          expect(yield* queue.getJob(id)).toEqual(Option.none());
          expect(yield* queue.remove(id)).toBe('not-found');
        }
        expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, active: 1 });
        expect(Option.getOrThrow(yield* queue.getJob('active')).state).toBe(JobState.ACTIVE);
      }),
    ),
  );

  it.live(
    'retries a finished job, back to waiting with its attempts reset, and no other',
    onMemory(
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* queue.dispatchMany([
          { payload: { n: 1 }, options: { jobId: 'completed' } },
          { payload: { n: 2 }, options: { jobId: 'failed' } },
          { payload: { n: 3 }, options: { jobId: 'active' } },
          { payload: { n: 4 }, options: { jobId: 'waiting' } },
          { payload: { n: 5 }, options: { jobId: 'delayed', delay: '1 minute' } },
          { payload: { n: 8 }, options: { jobId: 'cancelled' } },
        ]);
        expect(yield* queue.cancel('cancelled')).toBe('cancelled');
        yield* completeNext(queue, 2);
        yield* failNext(queue, 'boom');
        yield* claimNext(queue, 'held');

        expect(yield* queue.retryJob('missing')).toBe('not-found');
        for (const id of ['active', 'waiting', 'delayed']) {
          expect(yield* queue.retryJob(id)).toBe('unfinished');
        }
        expect(yield* queue.getCounts()).toEqual({
          ...NO_JOBS,
          waiting: 1,
          delayed: 1,
          active: 1,
          completed: 1,
          failed: 1,
          cancelled: 1,
        });

        expect(yield* queue.retryJob('failed')).toBe('retried');
        const retried = Option.getOrThrow(yield* queue.getJob('failed'));
        expect(retried.state).toBe(JobState.WAITING);
        expect(retried.attemptsMade).toBe(0);
        expect(retried.payload).toEqual({ n: 2 });
        expect(yield* queue.retryJob('failed')).toBe('unfinished');
        expect(yield* queue.getCounts()).toEqual({
          ...NO_JOBS,
          cancelled: 1,
          waiting: 2,
          delayed: 1,
          active: 1,
          completed: 1,
        });
        // It kept its place: dispatched before `waiting`, so it is claimed first.
        expect(yield* claimNext(queue, 'again')).toBe('failed');
      }),
    ),
  );

  it.live(
    'obliterates every job and setting, and the queue works again afterwards',
    onMemory(
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* queue.dispatchMany([
          { payload: { n: 1 }, options: { jobId: 'a' } },
          { payload: { n: 2 }, options: { jobId: 'b', delay: '1 minute' } },
          { payload: { n: 3 }, options: { jobId: 'c' } },
        ]);
        yield* completeNext(queue, 2);
        yield* queue.pause();
        yield* queue.obliterate();

        expect(yield* queue.getCounts()).toEqual(NO_JOBS);
        expect(yield* queue.isPaused()).toBe(false);
        for (const id of ['a', 'b', 'c']) {
          expect(yield* queue.getJob(id)).toEqual(Option.none());
        }
        expect(yield* queue.dispatch({ n: 4 }, { jobId: 'a' })).toEqual({ id: 'a', isDuplicate: false });
        expect(yield* claimNext(queue, 't')).toBe('a');
        yield* queue.obliterate();
        yield* queue.obliterate();
        expect(yield* queue.getCounts()).toEqual(NO_JOBS);
      }),
    ),
  );

  it.live(
    'shares one queue between two definitions with the same name',
    onMemory(
      Effect.gen(function* () {
        const name = uniqueQueueName('number-double');
        const producer = makeQueue(name);
        const dashboard = makeQueue(name);
        const { id } = yield* producer.dispatch({ n: 21 }, { jobId: 'shared' });
        expect(Option.getOrThrow(yield* dashboard.getJob(id)).payload).toEqual({ n: 21 });
        expect((yield* dashboard.dispatch({ n: 0 }, { jobId: 'shared' })).isDuplicate).toBe(true);
        yield* dashboard.pause();
        expect(yield* producer.isPaused()).toBe(true);
        expect(yield* dashboard.remove(id)).toBe('removed');
        expect(yield* producer.getCounts()).toEqual(NO_JOBS);
      }),
    ),
  );

  it.live(
    'keeps queues with different names apart',
    onMemory(
      Effect.gen(function* () {
        const first = makeQueue();
        const second = makeQueue();
        yield* first.dispatch({ n: 1 }, { jobId: 'same-id' });
        yield* first.pause();

        expect(yield* second.getJob('same-id')).toEqual(Option.none());
        expect(yield* second.getCounts()).toEqual(NO_JOBS);
        expect(yield* second.isPaused()).toBe(false);
        expect(yield* second.dispatch({ n: 2 }, { jobId: 'same-id' })).toEqual({ id: 'same-id', isDuplicate: false });
        expect(yield* second.remove('same-id')).toBe('removed');
        yield* second.obliterate();

        expect(Option.getOrThrow(yield* first.getJob('same-id')).payload).toEqual({ n: 1 });
        expect(yield* first.isPaused()).toBe(true);
      }),
    ),
  );

  it.live('keeps no state of its own between backends', () =>
    Effect.gen(function* () {
      const queue = makeQueue();
      const dispatchOnFreshBackend = Effect.gen(function* () {
        const result = yield* queue.dispatch({ n: 1 }, { jobId: 'only-once' });
        return { result, counts: yield* queue.getCounts() };
      }).pipe(Effect.provide(MemoryBackend.layer));
      const [first, second] = yield* Effect.all([dispatchOnFreshBackend, dispatchOnFreshBackend]);
      expect(first.result).toEqual({ id: 'only-once', isDuplicate: false });
      expect(second.result).toEqual({ id: 'only-once', isDuplicate: false });
      expect(first.counts).toEqual({ ...NO_JOBS, waiting: 1 });
      expect(second.counts).toEqual({ ...NO_JOBS, waiting: 1 });
    }),
  );
});
