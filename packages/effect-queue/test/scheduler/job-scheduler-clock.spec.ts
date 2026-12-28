import { describe, expect, it } from '@effect/vitest';
import { Effect, Exit, Fiber, Layer, Option, Schema, SchemaGetter, Scope, Stream } from 'effect';
import { TestClock } from 'effect/testing';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import { JobState, QueueEventType } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobScheduler from '../../src/scheduler/job.scheduler.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import type { JobWorkerOptions } from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { eventually, NO_JOBS } from '../support/job-test.util.ts';

/**
 * The scheduler on the memory backend under `TestClock`: the store clock, the scheduler's sleeps and the worker's
 * waits all follow the test clock, so hours of schedule run in milliseconds and every fire time is exact.
 */
const CLOCKED = MemoryBackend.layer;

const MINUTE = 60_000;

const Run = Schema.Struct({ scheduledFor: Schema.String });

function makeQueue() {
  return JobQueue.define({
    name: uniqueQueueName('report-build'),
    payload: Run,
    defaults: { removeOnComplete: false, removeOnFail: false, backoff: { type: 'fixed', delay: 1_000 } },
  });
}

type ReportQueue = ReturnType<typeof makeQueue>;

function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
  it.effect(title, () => runTest(CLOCKED, body), 10_000);
}

function scheduledFor(firesAt: Date) {
  return { scheduledFor: firesAt.toISOString() };
}

/** Starts a worker that records the id of every run it processes. */
function startRecordingWorker(queue: ReportQueue, options: JobWorkerOptions = {}) {
  return Effect.gen(function* () {
    const runs: Array<string> = [];
    yield* JobWorker.run(queue, ({ id }) => Effect.sync(() => runs.push(id)), options).pipe(Effect.forkScoped);
    return runs;
  });
}

/** Lets fibers that are runnable without the clock moving run, by waiting on the live clock. */
function awaitRuns(runs: ReadonlyArray<string>, count: number) {
  return TestClock.withLive(
    eventually(
      Effect.sync(() => runs.length),
      (length) => length >= count,
    ),
  );
}

function pendingRunIds(queue: ReportQueue) {
  return Effect.gen(function* () {
    const { jobs: delayed } = yield* queue.getJobs(JobState.DELAYED);
    const { jobs: waiting } = yield* queue.getJobs(JobState.WAITING);
    return [...waiting, ...delayed].map((job) => job.id);
  });
}

describe('JobScheduler on memory with TestClock', () => {
  test(
    'fires every interval for hours of test time, each fire time exactly once',
    Effect.gen(function* () {
      const queue = makeQueue();
      const runs = yield* startRecordingWorker(queue);
      yield* JobScheduler.run(queue, { id: 'tick', every: '1 minute', payload: scheduledFor }).pipe(Effect.forkScoped);
      yield* TestClock.adjust('3 hours');

      expect(runs).toEqual(Array.from({ length: 180 }, (_, i) => `tick:${(i + 1) * MINUTE}`));
      // The run after the last one is already waiting for its fire time.
      expect(yield* pendingRunIds(queue)).toEqual([`tick:${181 * MINUTE}`]);
      expect((yield* queue.getCounts()).completed).toBe(180);
    }),
  );

  test(
    'keeps exactly one run dispatched ahead',
    Effect.gen(function* () {
      const queue = makeQueue();
      yield* startRecordingWorker(queue);
      yield* JobScheduler.run(queue, { id: 'tick', every: '1 minute', payload: scheduledFor }).pipe(Effect.forkScoped);
      yield* Effect.yieldNow;
      for (let minute = 0; minute < 10; minute++) {
        const [next, ...rest] = (yield* queue.getJobs(JobState.DELAYED)).jobs;
        expect(rest).toEqual([]);
        expect(next?.id).toBe(`tick:${(minute + 1) * MINUTE}`);
        expect(next?.processAt).toBe((minute + 1) * MINUTE);
        expect(next?.payload.scheduledFor).toBe(new Date((minute + 1) * MINUTE).toISOString());
        yield* TestClock.adjust('1 minute');
      }
    }),
  );

  test(
    'starts on the next boundary whether it starts on, just before or just after one',
    Effect.gen(function* () {
      for (const [startAt, firstRun] of [
        [10 * MINUTE, 11 * MINUTE],
        [20 * MINUTE - 1, 20 * MINUTE],
        [30 * MINUTE + 1, 31 * MINUTE],
      ] as const) {
        const queue = makeQueue();
        yield* TestClock.setTime(startAt);
        const scope = yield* Scope.make();
        yield* JobScheduler.run(queue, { id: 'tick', every: '1 minute', payload: scheduledFor }).pipe(
          Effect.forkIn(scope),
        );
        yield* Effect.yieldNow;
        expect(yield* pendingRunIds(queue)).toEqual([`tick:${firstRun}`]);
        yield* Scope.close(scope, Exit.void);
      }
    }),
  );

  test(
    'fires a cron expression with a seconds field on time',
    Effect.gen(function* () {
      const queue = makeQueue();
      const runs = yield* startRecordingWorker(queue);
      yield* JobScheduler.run(queue, { id: 'poll', cron: '*/10 * * * * *', payload: scheduledFor }).pipe(
        Effect.forkScoped,
      );
      yield* TestClock.adjust('45 seconds');
      expect(runs).toEqual(['poll:10000', 'poll:20000', 'poll:30000', 'poll:40000']);
    }),
  );

  test(
    'fires a daily cron expression in its time zone',
    Effect.gen(function* () {
      const queue = makeQueue();
      // Set before anything sleeps: the clock steps through every sleeper's wake-up on its way to a new time.
      yield* TestClock.setTime(new Date('2026-03-27T12:00:00Z').getTime());
      const runs = yield* startRecordingWorker(queue, { blockTimeout: '1 hour', stalledInterval: '1 hour' });
      yield* JobScheduler.run(queue, {
        id: 'nightly',
        cron: '0 3 * * *',
        timeZone: 'Europe/Berlin',
        payload: scheduledFor,
      }).pipe(Effect.forkScoped);
      yield* TestClock.adjust('3 days');
      // Berlin switches to summer time on 2026-03-29, so 03:00 local moves from 02:00 to 01:00 UTC.
      expect(runs.map((id) => new Date(Number(id.slice('nightly:'.length))).toISOString())).toEqual([
        '2026-03-28T02:00:00.000Z',
        '2026-03-29T01:00:00.000Z',
        '2026-03-30T01:00:00.000Z',
      ]);
    }),
  );

  test(
    'fires schedulers with different ids on one queue independently',
    Effect.gen(function* () {
      const queue = makeQueue();
      const runs = yield* startRecordingWorker(queue);
      yield* JobScheduler.run(queue, { id: 'fast', every: '1 minute', payload: scheduledFor }).pipe(Effect.forkScoped);
      yield* JobScheduler.run(queue, { id: 'slow', every: '5 minutes', payload: scheduledFor }).pipe(Effect.forkScoped);
      yield* TestClock.adjust('10 minutes');
      expect(runs.filter((id) => id.startsWith('fast:'))).toHaveLength(10);
      expect(runs.filter((id) => id.startsWith('slow:'))).toEqual([`slow:${5 * MINUTE}`, `slow:${10 * MINUTE}`]);
      expect(new Set(runs).size).toBe(12);
    }),
  );

  test(
    'runs each fire time once for a scheduler id that contains colons',
    Effect.gen(function* () {
      const queue = makeQueue();
      const runs = yield* startRecordingWorker(queue);
      const options = { id: 'tenant:42:report:daily:v2', every: '1 minute', payload: scheduledFor } as const;
      yield* JobScheduler.run(queue, options).pipe(Effect.forkScoped);
      yield* JobScheduler.run(queue, options).pipe(Effect.forkScoped);
      yield* TestClock.adjust('5 minutes');
      expect(runs).toEqual(Array.from({ length: 5 }, (_, i) => `tenant:42:report:daily:v2:${(i + 1) * MINUTE}`));
    }),
  );

  test(
    'emits the events of an ordinary delayed job for each run',
    Effect.gen(function* () {
      const queue = makeQueue();
      const events = yield* queue.events().pipe(Stream.take(4), Stream.runCollect, Effect.forkChild);
      yield* Effect.yieldNow;
      yield* startRecordingWorker(queue);
      yield* JobScheduler.run(queue, { id: 'tick', every: '1 minute', payload: scheduledFor }).pipe(Effect.forkScoped);
      yield* TestClock.adjust('1 minute');
      const seen = yield* TestClock.withLive(Fiber.join(events).pipe(Effect.timeout('5 seconds')));
      expect(seen.map((event) => [event.type, event.jobId, event.timestamp])).toEqual([
        [QueueEventType.DELAYED, `tick:${MINUTE}`, 0],
        [QueueEventType.DELAYED, `tick:${2 * MINUTE}`, MINUTE],
        [QueueEventType.ACTIVE, `tick:${MINUTE}`, MINUTE],
        [QueueEventType.COMPLETED, `tick:${MINUTE}`, MINUTE],
      ]);
      expect(seen[0]?.detail).toBe(String(MINUTE));
    }),
  );

  test(
    'uses a fixed payload for every run',
    Effect.gen(function* () {
      const queue = makeQueue();
      yield* startRecordingWorker(queue);
      yield* JobScheduler.run(queue, { id: 'tick', every: '1 minute', payload: { scheduledFor: 'always' } }).pipe(
        Effect.forkScoped,
      );
      yield* TestClock.adjust('3 minutes');
      const { jobs: completed } = yield* queue.getJobs(JobState.COMPLETED);
      expect(completed.map((job) => job.payload.scheduledFor)).toEqual(['always', 'always', 'always']);
    }),
  );

  test(
    'passes its options to every run',
    Effect.gen(function* () {
      const queue = makeQueue();
      yield* JobScheduler.run(queue, {
        id: 'tick',
        every: '1 minute',
        payload: scheduledFor,
        options: { attempts: 7, priority: 3, backoff: { type: 'fixed', delay: 5 }, removeOnFail: { count: 2 } },
      }).pipe(Effect.forkScoped);
      yield* Effect.yieldNow;
      const [job] = (yield* queue.getJobs(JobState.DELAYED)).jobs;
      expect(job?.priority).toBe(3);
      expect(job?.options).toEqual({
        attempts: 7,
        backoff: { type: 'fixed', delay: 5 },
        removeOnComplete: false,
        removeOnFail: { count: 2 },
      });
    }),
  );

  test(
    'retries a failing run like any job while the schedule keeps firing',
    Effect.gen(function* () {
      const queue = makeQueue();
      const attempts: Array<string> = [];
      yield* JobWorker.run(queue, ({ attempt, id }) => {
        attempts.push(`${id}#${attempt}`);
        // The first run never succeeds; every later run fails once, then succeeds.
        return id === `tick:${MINUTE}` || attempt === 1 ? Effect.fail(new Error('report failed')) : Effect.void;
      }).pipe(Effect.forkScoped);
      yield* JobScheduler.run(queue, {
        id: 'tick',
        every: '1 minute',
        payload: scheduledFor,
        options: { attempts: 2 },
      }).pipe(Effect.forkScoped);
      yield* TestClock.adjust('3 minutes');
      yield* TestClock.adjust('30 seconds');

      expect(attempts).toEqual([
        `tick:${MINUTE}#1`,
        `tick:${MINUTE}#2`,
        `tick:${2 * MINUTE}#1`,
        `tick:${2 * MINUTE}#2`,
        `tick:${3 * MINUTE}#1`,
        `tick:${3 * MINUTE}#2`,
      ]);
      const failed = Option.getOrThrow(yield* queue.getJob(`tick:${MINUTE}`));
      expect(failed.state).toBe(JobState.FAILED);
      expect(failed.failedReason).toContain('report failed');
      expect(Option.getOrThrow(yield* queue.getJob(`tick:${2 * MINUTE}`)).state).toBe(JobState.COMPLETED);
      expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, delayed: 1, completed: 2, failed: 1 });
    }),
  );

  test(
    'keeps firing, each fire time once, when finished runs are removed at once',
    Effect.gen(function* () {
      const queue = makeQueue();
      const runs = yield* startRecordingWorker(queue);
      yield* JobScheduler.run(queue, {
        id: 'tick',
        every: '1 minute',
        payload: scheduledFor,
        options: { removeOnComplete: true },
      }).pipe(Effect.forkScoped);
      yield* TestClock.adjust('30 minutes');
      expect(runs).toEqual(Array.from({ length: 30 }, (_, i) => `tick:${(i + 1) * MINUTE}`));
      expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, delayed: 1 });
    }),
  );

  test(
    'stops with its scope, leaving the dispatched run in place and dispatching nothing further',
    Effect.gen(function* () {
      const queue = makeQueue();
      const scope = yield* Scope.make();
      yield* JobScheduler.run(queue, { id: 'tick', every: '1 minute', payload: scheduledFor }).pipe(
        Effect.forkIn(scope),
      );
      yield* TestClock.adjust('90 seconds');
      expect(yield* pendingRunIds(queue)).toEqual([`tick:${MINUTE}`, `tick:${2 * MINUTE}`]);

      yield* Scope.close(scope, Exit.void);
      yield* TestClock.adjust('1 hour');
      expect(yield* pendingRunIds(queue)).toEqual([`tick:${MINUTE}`, `tick:${2 * MINUTE}`]);

      // A worker that starts later still runs what was dispatched.
      const runs = yield* startRecordingWorker(queue);
      yield* awaitRuns(runs, 2);
      expect(runs).toEqual([`tick:${MINUTE}`, `tick:${2 * MINUTE}`]);
    }),
  );

  test(
    'skips the fire times that pass while no scheduler runs',
    Effect.gen(function* () {
      const queue = makeQueue();
      const runs = yield* startRecordingWorker(queue);
      const options = { id: 'tick', every: '1 minute', payload: scheduledFor } as const;
      const scope = yield* Scope.make();
      yield* JobScheduler.run(queue, options).pipe(Effect.forkIn(scope));
      yield* TestClock.adjust('30 seconds');
      yield* Scope.close(scope, Exit.void);

      // Down for ten minutes: only the run dispatched before the outage fires.
      yield* TestClock.adjust('10 minutes');
      expect(runs).toEqual([`tick:${MINUTE}`]);

      yield* JobScheduler.run(queue, options).pipe(Effect.forkScoped);
      yield* TestClock.adjust('2 minutes');
      expect(runs).toEqual([`tick:${MINUTE}`, `tick:${11 * MINUTE}`, `tick:${12 * MINUTE}`]);
    }),
  );

  test(
    'does not dispatch a run again when it restarts before the run fires',
    Effect.gen(function* () {
      const queue = makeQueue();
      const options = { id: 'tick', every: '1 minute', payload: scheduledFor } as const;
      for (let restart = 0; restart < 3; restart++) {
        const scope = yield* Scope.make();
        yield* JobScheduler.run(queue, options).pipe(Effect.forkIn(scope));
        yield* TestClock.adjust('10 seconds');
        yield* Scope.close(scope, Exit.void);
      }
      expect(yield* pendingRunIds(queue)).toEqual([`tick:${MINUTE}`]);
      expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, delayed: 1 });
    }),
  );

  test(
    'starts when its layer is built and stops when the layer is released',
    Effect.gen(function* () {
      const queue = makeQueue();
      const runs = yield* startRecordingWorker(queue);
      const scope = yield* Scope.make();
      yield* Layer.buildWithScope(
        JobScheduler.layer(queue, { id: 'tick', every: '1 minute', payload: scheduledFor }),
        scope,
      );
      yield* TestClock.adjust('2 minutes');
      expect(runs).toEqual([`tick:${MINUTE}`, `tick:${2 * MINUTE}`]);

      yield* Scope.close(scope, Exit.void);
      yield* TestClock.adjust('10 minutes');
      // The run dispatched before the release still fires; nothing after it is scheduled.
      expect(runs).toEqual([`tick:${MINUTE}`, `tick:${2 * MINUTE}`, `tick:${3 * MINUTE}`]);
      expect(yield* pendingRunIds(queue)).toEqual([]);
    }),
  );

  test(
    'keeps scheduling after the store rejects a dispatch',
    Effect.gen(function* () {
      const queue = makeQueue();
      const runs = yield* startRecordingWorker(queue);
      const backend = yield* QueueBackend;
      let failuresLeft = 3;
      const flaky: QueueBackend['Service'] = {
        ...backend,
        add: (name, jobs) =>
          failuresLeft-- > 0
            ? Effect.fail(new QueueBackendError({ message: 'connection reset' }))
            : backend.add(name, jobs),
      };
      yield* JobScheduler.run(queue, { id: 'tick', every: '1 minute', payload: scheduledFor }).pipe(
        Effect.provideService(QueueBackend, flaky),
        Effect.forkScoped,
      );
      yield* Effect.yieldNow;
      expect(yield* pendingRunIds(queue)).toEqual([]);

      // It retries a second apart, so the first run is still dispatched well before its fire time.
      yield* TestClock.adjust('5 seconds');
      expect(failuresLeft).toBeLessThan(0);
      expect(yield* pendingRunIds(queue)).toEqual([`tick:${MINUTE}`]);
      yield* TestClock.adjust('3 minutes');
      expect(runs).toEqual([`tick:${MINUTE}`, `tick:${2 * MINUTE}`, `tick:${3 * MINUTE}`]);
    }),
  );

  test(
    'keeps scheduling after a store outage that outlasts a fire time',
    Effect.gen(function* () {
      const queue = makeQueue();
      const runs = yield* startRecordingWorker(queue);
      const backend = yield* QueueBackend;
      let isDown = false;
      const down = <A>(effect: Effect.Effect<A, QueueBackendError>) =>
        Effect.suspend(() => (isDown ? Effect.fail(new QueueBackendError({ message: 'store is down' })) : effect));
      const flaky: QueueBackend['Service'] = {
        ...backend,
        time: (name) => down(backend.time(name)),
        add: (name, jobs) => down(backend.add(name, jobs)),
      };
      yield* JobScheduler.run(queue, { id: 'tick', every: '1 minute', payload: scheduledFor }).pipe(
        Effect.provideService(QueueBackend, flaky),
        Effect.forkScoped,
      );
      yield* TestClock.adjust('30 seconds');
      isDown = true;
      yield* TestClock.adjust('5 minutes');
      expect(runs).toEqual([`tick:${MINUTE}`]);

      isDown = false;
      yield* TestClock.adjust('2 minutes');
      // The fire times missed during the outage are skipped; scheduling resumes with the next one.
      expect(runs).toEqual([`tick:${MINUTE}`, `tick:${6 * MINUTE}`, `tick:${7 * MINUTE}`]);
    }),
  );

  test(
    'keeps scheduling after a payload that does not match the schema',
    Effect.gen(function* () {
      const queue = makeQueue();
      const runs = yield* startRecordingWorker(queue);
      let calls = 0;
      yield* JobScheduler.run(queue, {
        id: 'tick',
        every: '1 minute',
        payload: (firesAt) => (calls++ < 2 ? ({ scheduledFor: 42 } as never) : scheduledFor(firesAt)),
      }).pipe(Effect.forkScoped);
      yield* TestClock.adjust('3 minutes');
      expect(calls).toBeGreaterThan(2);
      expect(runs).toEqual([`tick:${MINUTE}`, `tick:${2 * MINUTE}`, `tick:${3 * MINUTE}`]);
    }),
  );

  // Regression: a throwing payload function used to be a defect that killed the scheduler's fiber for good.
  test(
    'keeps scheduling after its payload function throws',
    Effect.gen(function* () {
      const queue = makeQueue();
      const runs = yield* startRecordingWorker(queue);
      let calls = 0;
      yield* JobScheduler.run(queue, {
        id: 'tick',
        every: '1 minute',
        payload: (firesAt) => {
          if (calls++ < 2) {
            throw new Error('cannot build the payload');
          }
          return scheduledFor(firesAt);
        },
      }).pipe(Effect.forkScoped);
      yield* TestClock.adjust('3 minutes');
      expect(runs).toEqual([`tick:${MINUTE}`, `tick:${2 * MINUTE}`, `tick:${3 * MINUTE}`]);
    }),
  );

  test(
    'keeps scheduling after its payload schema throws',
    Effect.gen(function* () {
      let encodings = 0;
      const Month = Schema.String.pipe(
        Schema.decodeTo(Schema.String, {
          decode: SchemaGetter.passthrough(),
          encode: SchemaGetter.transform((month) => {
            if (encodings++ < 2) {
              throw new Error('cannot encode the month');
            }
            return month;
          }),
        }),
      );
      const queue = JobQueue.define({ name: uniqueQueueName('report-build'), payload: Month });
      const runs: Array<string> = [];
      yield* JobWorker.run(queue, ({ id }) => Effect.sync(() => runs.push(id))).pipe(Effect.forkScoped);
      yield* JobScheduler.run(queue, { id: 'tick', every: '1 minute', payload: '2026-12' }).pipe(Effect.forkScoped);
      yield* TestClock.adjust('3 minutes');
      expect(runs).toEqual([`tick:${MINUTE}`, `tick:${2 * MINUTE}`, `tick:${3 * MINUTE}`]);
    }),
  );

  test(
    'keeps dispatching while the queue is paused, and the worker runs every held run on resume',
    Effect.gen(function* () {
      const queue = makeQueue();
      const runs = yield* startRecordingWorker(queue);
      yield* JobScheduler.run(queue, { id: 'tick', every: '1 minute', payload: scheduledFor }).pipe(Effect.forkScoped);
      yield* TestClock.adjust('90 seconds');
      yield* queue.pause();
      yield* TestClock.adjust('3 minutes');
      // A paused queue still takes the scheduler's dispatches; they wait for the resume.
      expect(runs).toEqual([`tick:${MINUTE}`]);
      yield* queue.resume();
      yield* awaitRuns(runs, 4);
      expect(runs).toEqual([`tick:${MINUTE}`, `tick:${2 * MINUTE}`, `tick:${3 * MINUTE}`, `tick:${4 * MINUTE}`]);
    }),
  );
});
