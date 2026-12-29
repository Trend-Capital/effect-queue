import { describe, expect, it } from '@effect/vitest';
import { Effect, Option, Schema } from 'effect';
import type { Scope } from 'effect';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { DispatchOptions, JobDefaults, Retention } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually, FAST, NO_JOBS } from '../support/job-test.util.ts';

const Task = Schema.Struct({ outcome: Schema.Literals(['complete', 'fail']) });
type Outcome = (typeof Task.Type)['outcome'];

function makeQueue(defaults: JobDefaults = {}) {
  return JobQueue.define({ name: uniqueQueueName('task-run'), payload: Task, defaults: { attempts: 1, ...defaults } });
}

type TaskQueue = ReturnType<typeof makeQueue>;

/** Each outcome with the state its jobs end in, the option that governs them, and the other outcome. */
const OUTCOMES = [
  { outcome: 'complete', state: JobState.COMPLETED, option: 'removeOnComplete', other: 'fail' },
  { outcome: 'fail', state: JobState.FAILED, option: 'removeOnFail', other: 'complete' },
] as const;

function startWorker(queue: TaskQueue) {
  const runs: Array<string> = [];
  return JobWorker.run(
    queue,
    ({ id, payload }) =>
      Effect.sync(() => runs.push(id)).pipe(
        Effect.andThen(payload.outcome === 'fail' ? Effect.fail(new Error('meant to fail')) : Effect.void),
      ),
    FAST,
  ).pipe(Effect.forkScoped, Effect.as(runs));
}

/** Dispatches one job and waits until it has finished, whether or not it was kept. Returns its id. */
function finishOne(queue: TaskQueue, outcome: Outcome, options?: DispatchOptions) {
  return Effect.gen(function* () {
    const { id } = yield* queue.dispatch({ outcome }, options);
    yield* eventually(queue.getJob(id), (job) => Option.isNone(job) || job.value.finishedAt !== undefined);
    return id;
  });
}

function finishMany(queue: TaskQueue, outcome: Outcome, count: number) {
  return Effect.forEach(
    Array.from({ length: count }, () => outcome),
    (each) => finishOne(queue, each),
  );
}

function idsIn(queue: TaskQueue, state: JobState) {
  return Effect.map(queue.getJobs(state), ({ jobs }) => jobs.map((job) => job.id));
}

/** Postgres trims right after the job that is the reason for it has ended, and not in the same step. */
function expectLeft(queue: TaskQueue, state: JobState, ids: ReadonlyArray<string>) {
  return eventually(idsIn(queue, state), ({ length }) => length <= ids.length).pipe(
    Effect.catchTag('TimeoutError', () => idsIn(queue, state)),
    Effect.map((left) => {
      expect(left).toEqual(ids);
    }),
  );
}

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  // At once, as some wait for jobs to get old, and those have to be younger than that for as long as a busy machine takes.
  describe.concurrent(`JobWorker retention on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>, timeout = 15_000) {
      it.live(title, () => runTest(backendLayer, body), timeout);
    }

    for (const { option, other, outcome, state } of OUTCOMES) {
      const withRetention = (retention: Retention): JobDefaults => ({ [option]: retention });

      describe(option, () => {
        test(
          `removes a job at once when the queue default is true, leaving the other outcome's jobs`,
          Effect.gen(function* () {
            const queue = makeQueue({ removeOnComplete: false, removeOnFail: false, ...withRetention(true) });
            const runs = yield* startWorker(queue);
            const kept = yield* finishOne(queue, other);
            const removed = yield* finishOne(queue, outcome);
            expect(yield* queue.getJob(removed)).toEqual(Option.none());
            expect(Option.isSome(yield* queue.getJob(kept))).toBe(true);
            expect(runs).toEqual([kept, removed]);
            const counts = yield* queue.getCounts();
            expect(counts[state]).toBe(0);
            expect(counts.completed + counts.failed).toBe(1);
          }),
        );

        test(
          'keeps only the newest jobs when the queue default has a count',
          Effect.gen(function* () {
            const queue = makeQueue(withRetention({ count: 2 }));
            yield* startWorker(queue);
            const ids = yield* finishMany(queue, outcome, 5);
            yield* expectLeft(queue, state, [ids[4] ?? '', ids[3] ?? '']);
            for (const id of ids.slice(0, 3)) {
              expect(yield* queue.getJob(id)).toEqual(Option.none());
            }
            expect((yield* queue.getCounts())[state]).toBe(2);
          }),
        );

        test(
          'removes jobs older than the age when the next one finishes',
          Effect.gen(function* () {
            const queue = makeQueue(withRetention({ age: 1_500 }));
            yield* startWorker(queue);
            const old = yield* finishMany(queue, outcome, 2);
            // Jobs are only removed when another one finishes, so both are still there.
            yield* Effect.sleep('1600 millis');
            expect((yield* queue.getCounts())[state]).toBe(2);
            const fresh = yield* finishOne(queue, outcome);
            yield* expectLeft(queue, state, [fresh]);
            for (const id of old) {
              expect(yield* queue.getJob(id)).toEqual(Option.none());
            }
          }),
        );

        test(
          'applies an age and a count together',
          Effect.gen(function* () {
            const queue = makeQueue(withRetention({ age: 1_500, count: 2 }));
            yield* startWorker(queue);
            const ids = yield* finishMany(queue, outcome, 4);
            // All four are young enough, so only the count applies.
            yield* expectLeft(queue, state, [ids[3] ?? '', ids[2] ?? '']);
            yield* Effect.sleep('1600 millis');
            const fresh = yield* finishOne(queue, outcome);
            // Now the two kept ones are too old, though the count would allow one of them.
            yield* expectLeft(queue, state, [fresh]);
          }),
        );

        test(
          'keeps nothing when the count is zero',
          Effect.gen(function* () {
            const queue = makeQueue(withRetention({ count: 0 }));
            const runs = yield* startWorker(queue);
            const ids = yield* finishMany(queue, outcome, 3);
            expect(runs).toEqual(ids);
            yield* expectLeft(queue, state, []);
            expect(yield* queue.getCounts()).toEqual(NO_JOBS);
          }),
        );

        test(
          'keeps every job when the queue default is false',
          Effect.gen(function* () {
            const queue = makeQueue(withRetention(false));
            yield* startWorker(queue);
            const ids = yield* finishMany(queue, outcome, 4);
            yield* expectLeft(queue, state, ids.toReversed());
          }),
        );

        test(
          "lets a dispatch override the queue's default, in both directions",
          Effect.gen(function* () {
            const removing = makeQueue(withRetention(true));
            yield* startWorker(removing);
            const keptForever = yield* finishOne(removing, outcome, withRetention(false));
            const keptByCount = yield* finishOne(removing, outcome, withRetention({ count: 5 }));
            const removedByDefault = yield* finishOne(removing, outcome);
            expect(yield* removing.getJob(removedByDefault)).toEqual(Option.none());
            expect(yield* idsIn(removing, state)).toEqual([keptByCount, keptForever]);

            const keeping = makeQueue();
            yield* startWorker(keeping);
            const keptByDefault = yield* finishOne(keeping, outcome);
            const removedByOption = yield* finishOne(keeping, outcome, withRetention(true));
            expect(yield* keeping.getJob(removedByOption)).toEqual(Option.none());
            expect(yield* idsIn(keeping, state)).toEqual([keptByDefault]);
          }),
        );
      });
    }
  });
}
