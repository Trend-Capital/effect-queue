import { describe, expect, it } from '@effect/vitest';
import { Clock, Effect, Exit, Option, Schema, Scope } from 'effect';
import { TestClock } from 'effect/testing';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobScheduler from '../../src/scheduler/job.scheduler.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import type { JobWorkerOptions } from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { wrapBackend } from '../support/worker-test.util.ts';

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;

const at = (iso: string) => new Date(iso).getTime();

function makeQueue() {
  return JobQueue.define({
    name: uniqueQueueName('clock'),
    payload: Schema.String,
    defaults: { removeOnComplete: true },
  });
}

type TextQueue = ReturnType<typeof makeQueue>;

function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
  it.effect(title, () => runTest(MemoryBackend.layer, body), 20_000);
}

/** Idle workers that rarely wake, so that days of test time pass quickly. */
const RARELY: JobWorkerOptions = { blockTimeout: '1 hour', stalledInterval: '1 hour', lockDuration: '3 hours' };

/** Starts a worker that notes when each run was due, and when it ran. */
function startWorker(queue: TextQueue, options: JobWorkerOptions = RARELY) {
  return Effect.gen(function* () {
    const runs: Array<readonly [dueAt: number, ranAt: number]> = [];
    yield* JobWorker.run(
      queue,
      ({ schedule }) => Effect.map(Clock.currentTimeMillis, (now) => runs.push([schedule?.dueAt ?? -1, now])),
      options,
    ).pipe(Effect.forkScoped);
    yield* Effect.yieldNow;
    return runs;
  });
}

describe('stored schedules on memory with TestClock', () => {
  test(
    'run at every due time for hours, on time',
    Effect.gen(function* () {
      const queue = makeQueue();
      const runs = yield* startWorker(queue);
      yield* JobScheduler.upsert(queue, { id: 'tick', every: '1 minute', payload: '' });
      yield* TestClock.adjust('5 hours');
      expect(runs).toEqual(Array.from({ length: 300 }, (_, i) => [(i + 1) * MINUTE, (i + 1) * MINUTE]));
    }),
  );

  test(
    'ask the store twice per run and not in between',
    Effect.gen(function* () {
      const queue = makeQueue();
      let calls = 0;
      const backend = yield* wrapBackend((real) => ({
        getDueSchedules: (...args) =>
          Effect.andThen(
            Effect.sync(() => calls++),
            real.getDueSchedules(...args),
          ),
        fireSchedules: (...args) =>
          Effect.andThen(
            Effect.sync(() => calls++),
            real.fireSchedules(...args),
          ),
      }));
      const runs = yield* startWorker(queue).pipe(Effect.provideService(QueueBackend, backend));
      yield* JobScheduler.upsert(queue, { id: 'daily', cron: '0 0 * * *', payload: '' });
      yield* TestClock.adjust('10 days');
      expect(runs).toHaveLength(10);
      expect(calls).toBe(20);
    }),
  );

  test(
    'keep to the local time over both changes of the clocks',
    Effect.gen(function* () {
      const queue = makeQueue();
      yield* TestClock.setTime(at('2026-03-28T00:00:00Z'));
      const runs = yield* startWorker(queue);
      const daily = { id: 'daily', cron: '30 2 * * *', timeZone: 'Europe/Berlin', payload: '' };
      yield* JobScheduler.upsert(queue, daily);
      yield* TestClock.adjust('3 days');
      expect(runs.map(([dueAt]) => new Date(dueAt).toISOString())).toEqual([
        '2026-03-28T01:30:00.000Z',
        // 02:30 does not exist: an hour after 01:30 it is 03:30.
        '2026-03-29T01:30:00.000Z',
        '2026-03-30T00:30:00.000Z',
      ]);
    }),
  );

  test(
    'make up for all the runs that were missed with one, unless it would be too late',
    Effect.gen(function* () {
      const queue = makeQueue();
      yield* JobScheduler.upsert(queue, { id: 'kept', every: '1 hour', payload: '' });
      yield* JobScheduler.upsert(queue, {
        id: 'left-out',
        every: '1 hour',
        startAt: 1,
        maxLateness: '10 minutes',
        payload: '',
      });
      yield* TestClock.adjust(5.5 * HOUR);
      const runs = yield* startWorker(queue);
      yield* TestClock.adjust(HOUR);
      expect(runs).toEqual([
        [HOUR, 5.5 * HOUR],
        [6 * HOUR, 6 * HOUR],
        [6 * HOUR + 1, 6 * HOUR + 1],
      ]);
      const leftOut = Option.getOrThrow(yield* JobScheduler.get(queue, 'left-out'));
      expect(leftOut.runs).toBe(1);
    }),
  );

  test(
    'start at startAt, end at endAt and after limit runs, and stay ended when declared again',
    Effect.gen(function* () {
      const queue = makeQueue();
      const runs = yield* startWorker(queue);
      const between = {
        id: 'between',
        every: '1 hour',
        startAt: 90 * MINUTE,
        endAt: 210 * MINUTE,
        payload: '',
      } as const;
      const twice = { id: 'twice', every: '1 day', immediately: true, limit: 2, payload: '' } as const;
      yield* JobScheduler.upsert(queue, between);
      yield* JobScheduler.upsert(queue, twice);
      yield* TestClock.adjust('5 days');
      const expected = [0, 90 * MINUTE, 150 * MINUTE, 210 * MINUTE, 24 * HOUR];
      expect(runs.map(([dueAt]) => dueAt)).toEqual(expected);

      expect(yield* JobScheduler.upsert(queue, between)).toBe('unchanged');
      expect(yield* JobScheduler.upsert(queue, { ...twice, payload: 'new' })).toBe('updated');
      yield* TestClock.adjust('5 days');
      expect(runs).toHaveLength(expected.length);
      const ended = Option.getOrThrow(yield* JobScheduler.get(queue, 'twice'));
      expect(ended).toMatchObject({ runs: 2, lastDueAt: 24 * HOUR });
      expect(ended.dueAt).toBeUndefined();

      yield* JobScheduler.upsert(queue, { ...twice, limit: 3 });
      yield* TestClock.adjust('5 days');
      expect(runs.at(-1)).toEqual([11 * 24 * HOUR, 11 * 24 * HOUR]);
      expect(runs).toHaveLength(expected.length + 1);
    }),
  );

  test(
    'keep their phase through an upsert that changes nothing about the times',
    Effect.gen(function* () {
      const queue = makeQueue();
      const runs = yield* startWorker(queue);
      const schedule = { id: 'tick', every: '1 hour', startAt: 7 * MINUTE } as const;
      for (let i = 0; i < 12; i++) {
        yield* JobScheduler.upsert(queue, { ...schedule, payload: String(i) });
        yield* TestClock.adjust('20 minutes');
      }
      expect(runs.map(([dueAt]) => dueAt)).toEqual([0, 1, 2, 3].map((i) => i * HOUR + 7 * MINUTE));
    }),
  );

  test(
    'leave out what was due while they were paused',
    Effect.gen(function* () {
      const queue = makeQueue();
      const runs = yield* startWorker(queue);
      yield* JobScheduler.upsert(queue, { id: 'tick', every: '1 hour', payload: '' });
      yield* TestClock.adjust(1.5 * HOUR);
      yield* JobScheduler.pause(queue, 'tick');
      yield* TestClock.adjust('5 hours');
      yield* JobScheduler.resume(queue, 'tick');
      yield* TestClock.adjust('1 hour');
      expect(runs.map(([dueAt]) => dueAt)).toEqual([HOUR, 7 * HOUR]);
    }),
  );

  test(
    'run while no app but a worker lives, and go on after all workers were gone',
    Effect.gen(function* () {
      const queue = makeQueue();
      const runWorker = (duration: number) =>
        Effect.gen(function* () {
          const scope = yield* Scope.make();
          const runs = yield* startWorker(queue).pipe(Scope.provide(scope));
          yield* TestClock.adjust(duration);
          yield* Scope.close(scope, Exit.void);
          return runs;
        });
      yield* JobScheduler.upsert(queue, { id: 'tick', every: '1 hour', payload: '' });
      expect(yield* runWorker(2 * HOUR)).toHaveLength(2);
      yield* TestClock.adjust('1 minute');
      expect(yield* runWorker(2 * HOUR)).toEqual([
        [3 * HOUR, 3 * HOUR],
        [4 * HOUR, 4 * HOUR],
      ]);
    }),
  );

  test(
    'can be due centuries from now',
    Effect.gen(function* () {
      const queue = makeQueue();
      const runs = yield* startWorker(queue);
      yield* JobScheduler.upsert(queue, { id: 'far', every: '1 day', startAt: '2500-01-01T00:00:00Z', payload: '' });
      yield* TestClock.adjust('30 days');
      expect(runs).toEqual([]);
      expect(Option.getOrThrow(yield* JobScheduler.get(queue, 'far')).dueAt).toBe(at('2500-01-01T00:00:00Z'));
    }),
  );
});
