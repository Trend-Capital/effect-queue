import { describe, expect, it } from '@effect/vitest';
import { Cause, Clock, Deferred, Duration, Effect, Exit, Layer, Option, Schedule, Schema } from 'effect';
import type { Scope } from 'effect';
import { TestClock } from 'effect/testing';
import { Activity, DurableClock, DurableDeferred, Workflow, WorkflowEngine } from 'effect/workflow';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { JobCounts, JobRecord } from '../../src/job/job.type.ts';
import { activityKey, deferredKey } from '../../src/workflow/workflow-state.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually, NO_JOBS } from '../support/job-test.util.ts';
import { timed } from '../support/worker-test.util.ts';
import {
  awaitResult,
  clockJobIdOf,
  countsOf,
  engineLayer,
  hookedBackend,
  isSuspendedCommit,
  jobIdsOf,
  startProcess,
  storedExecution,
  storedValue,
  withBackend,
} from './workflow-test.util.ts';

const DAY = 24 * 60 * 60_000;

const Order = Workflow.make('Order', {
  payload: { id: Schema.String },
  success: Schema.String,
  idempotencyKey: ({ id }) => id,
});

const Shipment = Workflow.make('Shipment', {
  payload: { id: Schema.String },
  success: Schema.String,
  idempotencyKey: ({ id }) => id,
});

const Approved = DurableDeferred.make('approved', { success: Schema.String });

function approve(executionId: string, by: string) {
  return DurableDeferred.succeed(Approved, {
    token: DurableDeferred.tokenFromExecutionId(Approved, { workflow: Order, executionId }),
    value: by,
  });
}

/** An activity that records each time it really runs. */
function step(log: Array<string>, name: string) {
  return Activity.make({
    name,
    success: Schema.String,
    execute: Effect.sync(() => {
      log.push(name);
      return name;
    }),
  });
}

/** A sleep that always goes through the engine, however short. */
function durableSleep(name: string, duration: Duration.Input) {
  return DurableClock.sleep({ name, duration, inMemoryThreshold: Duration.zero });
}

/** Where the engine notes that a sleep's timer has fired. */
function firedKey(sleepName: string): string {
  return deferredKey(`DurableClock/${sleepName}`);
}

/** The id of the job of an execution's sleep. It ends in the id of the execution's record: read it while it exists. */
function timerId(engine: string, workflow: Workflow.Any, executionId: string, sleepName: string) {
  return clockJobIdOf(engine, workflow, executionId, sleepName);
}

/** The job of an execution's sleep, once it is registered. */
function timerOf(engine: string, workflow: Workflow.Any, executionId: string, sleepName: string) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    const job = yield* eventually(
      Effect.flatMap(timerId(engine, workflow, executionId, sleepName), (id) => backend.getJob(engine, id)),
      Option.isSome,
    );
    return Option.getOrThrow(job);
  });
}

/**
 * Whether nothing runs or is about to. A run that reads that a sleep has not ended, just before its timer fires, adds the
 * timer once more. That one finds nobody waiting, so it may still be there when the execution has ended.
 */
function isDrained({ active, delayed }: JobCounts): boolean {
  return active === 0 && delayed === 0;
}

/** How long after it was registered a timer is due, by the store's clock. */
function delayOf(timer: JobRecord): number {
  return (timer.processAt ?? Number.NaN) - timer.createdAt;
}

function isInterrupted(result: Workflow.Result<unknown, unknown>): boolean {
  return result._tag === 'Complete' && Exit.isFailure(result.exit) && Cause.hasInterruptsOnly(result.exit.cause);
}

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`durable sleeps on ${backendName}`, () => {
    function test(
      title: string,
      body: (engine: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
      timeout = 20_000,
    ) {
      it.live(title, () => runTest(backendLayer, body(uniqueQueueName('workflow'))), timeout);
    }

    describe('registering a timer', () => {
      test('registers one job, named after the sleep and its execution, and never wakes before it is due', (engine) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const log: Array<string> = [];
          let runs = 0;
          let wokeAt = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  runs++;
                  yield* step(log, 'before');
                  yield* durableSleep('pause', '600 millis');
                  wokeAt = yield* Activity.make({
                    name: 'read the store clock',
                    success: Schema.Number,
                    execute: Effect.orDie(backend.time(engine)),
                  });
                  return 'done';
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          const timer = yield* timerOf(engine, Order, executionId, 'pause');
          // The id ends in the id of the execution's record: a later execution of the payload gets timers of its own.
          const record = yield* storedExecution(engine, Order, executionId);
          expect(record?.id).toEqual(expect.any(String));
          expect(timer.id).toBe(`clock/Order/${executionId}/pause/${record?.id ?? ''}`);
          expect(timer.state).toBe(JobState.DELAYED);
          expect(delayOf(timer)).toBe(600);
          expect(yield* jobIdsOf(engine, JobState.DELAYED)).toEqual([timer.id]);
          expect(yield* storedValue(engine, Order, executionId, firedKey('pause'))).toBeUndefined();

          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('done');
          expect(wokeAt).toBeGreaterThanOrEqual(timer.processAt ?? Number.NaN);
          expect(runs).toBe(2);
          expect(log).toEqual(['before']);
          expect(yield* storedValue(engine, Order, executionId, firedKey('pause'))).toBeDefined();
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('accepts the duration as a number of milliseconds, a string or a Duration', (engine) =>
        Effect.gen(function* () {
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* durableSleep('number', 400);
                  yield* durableSleep('string', '400 millis');
                  yield* durableSleep('duration', Duration.millis(400));
                  return 'done';
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          for (const name of ['number', 'string', 'duration']) {
            expect(delayOf(yield* timerOf(engine, Order, executionId, name))).toBe(400);
          }
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('done');
        }));

      test('rounds a fractional duration up to the next millisecond, so the timer is never early', (engine) =>
        Effect.gen(function* () {
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => Effect.as(durableSleep('pause', 400.5), 'done')),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          expect(delayOf(yield* timerOf(engine, Order, executionId, 'pause'))).toBe(401);
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('done');
        }));

      test('counts a sleep from the moment it is reached, not from the start of the run', (engine) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* Activity.make({ name: 'work', execute: Effect.sleep('400 millis') });
                  yield* durableSleep('nap', '500 millis');
                  return 'done';
                }),
              ),
            ),
          );
          const startedAt = yield* backend.time(engine);
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          const timer = yield* timerOf(engine, Order, executionId, 'nap');
          expect(delayOf(timer)).toBe(500);
          // A deadline counted from the start of the run would be 500 ms after it, not 900.
          expect((timer.processAt ?? Number.NaN) - startedAt).toBeGreaterThanOrEqual(850);
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('done');
        }));

      test('registers a sleep that is reached after work the engine does not see', (engine) =>
        Effect.gen(function* () {
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* Effect.promise(async () => await Promise.resolve());
                  yield* Effect.yieldNow;
                  yield* Effect.sleep('30 millis');
                  yield* durableSleep('pause', '500 millis');
                  return 'done';
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          expect(delayOf(yield* timerOf(engine, Order, executionId, 'pause'))).toBe(500);
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('done');
        }));
    });

    describe('zero, tiny and endless durations', () => {
      test('returns at once from a zero or negative sleep, with no timer and no replay', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  runs++;
                  yield* durableSleep('zero', 0);
                  yield* durableSleep('zero string', '0 millis');
                  yield* durableSleep('zero duration', Duration.zero);
                  yield* durableSleep('not a number', Number.NaN);
                  yield* durableSleep('negative', -50);
                  return 'done';
                }),
              ),
            ),
          );
          const [waited, result] = yield* timed(app.run(Order.execute({ id: 'a' })));
          expect(result).toBe('done');
          expect(runs).toBe(1);
          expect(waited).toBeLessThan(2_000);
          const executionId = yield* app.run(Order.executionId({ id: 'a' }));
          for (const name of ['zero', 'zero string', 'zero duration', 'not a number', 'negative']) {
            expect(yield* storedValue(engine, Order, executionId, firedKey(name))).toBeUndefined();
          }
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('suspends for a sleep shorter than a millisecond, and wakes', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  runs++;
                  yield* durableSleep('fraction', 0.2);
                  yield* durableSleep('nanosecond', Duration.nanos(1n));
                  return 'done';
                }),
              ),
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('done');
          // One run per sleep and one to finish. A timer this short can fire while the run that set it is still
          // ending, which may cost one more replay.
          expect(runs).toBeGreaterThanOrEqual(3);
          expect(runs).toBeLessThanOrEqual(5);
          const executionId = yield* app.run(Order.executionId({ id: 'a' }));
          expect(yield* storedValue(engine, Order, executionId, firedKey('fraction'))).toBeDefined();
          expect(yield* storedValue(engine, Order, executionId, firedKey('nanosecond'))).toBeDefined();
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('registers no timer for an endless sleep, which only an interrupt ends', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.suspend(() => {
                  runs++;
                  return Effect.as(durableSleep('forever', Duration.infinity), 'done');
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);

          // A replay asks for the sleep again, and still registers nothing.
          yield* app.run(Order.resume(executionId));
          yield* eventually(
            Effect.sync(() => runs),
            (count) => count === 2,
          );
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);

          yield* app.run(Order.interrupt(executionId));
          expect(isInterrupted(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete'))).toBe(true);
        }));
    });

    describe('the in-memory threshold', () => {
      test('runs a sleep up to the threshold as an activity, and a longer one as a timer', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  runs++;
                  yield* DurableClock.sleep({ name: 'at', duration: 400, inMemoryThreshold: '400 millis' });
                  yield* DurableClock.sleep({ name: 'over', duration: 401, inMemoryThreshold: '400 millis' });
                  return 'done';
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          expect(delayOf(yield* timerOf(engine, Order, executionId, 'over'))).toBe(401);
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('done');
          // Only the timer suspended the run.
          expect(runs).toBe(2);
          expect(yield* storedValue(engine, Order, executionId, activityKey('DurableClock/at', 1))).toBeDefined();
          expect(yield* storedValue(engine, Order, executionId, firedKey('at'))).toBeUndefined();
          expect(yield* storedValue(engine, Order, executionId, activityKey('DurableClock/over', 1))).toBeUndefined();
          expect(yield* storedValue(engine, Order, executionId, firedKey('over'))).toBeDefined();
        }));

      test('keeps a short sleep in memory by default: no timer, no replay', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  runs++;
                  yield* DurableClock.sleep({ name: 'nap', duration: '300 millis' });
                  return 'done';
                }),
              ),
            ),
          );
          const [waited, result] = yield* timed(app.run(Order.execute({ id: 'a' })));
          expect(result).toBe('done');
          expect(waited).toBeGreaterThan(200);
          expect(runs).toBe(1);
          const executionId = yield* app.run(Order.executionId({ id: 'a' }));
          expect(yield* storedValue(engine, Order, executionId, activityKey('DurableClock/nap', 1))).toBeDefined();
          expect(yield* storedValue(engine, Order, executionId, firedKey('nap'))).toBeUndefined();
        }));

      test('reads the threshold from DurableClock.InMemoryThreshold, and lets the option override it', (engine) =>
        Effect.gen(function* () {
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* DurableClock.sleep({ name: 'by reference', duration: '100 millis' });
                  yield* DurableClock.sleep({
                    name: 'by option',
                    duration: '100 millis',
                    inMemoryThreshold: '1 second',
                  });
                  return 'done';
                }).pipe(Effect.provideService(DurableClock.InMemoryThreshold, Duration.zero)),
              ),
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('done');
          const executionId = yield* app.run(Order.executionId({ id: 'a' }));
          expect(yield* storedValue(engine, Order, executionId, firedKey('by reference'))).toBeDefined();
          expect(yield* storedValue(engine, Order, executionId, firedKey('by option'))).toBeUndefined();
          expect(
            yield* storedValue(engine, Order, executionId, activityKey('DurableClock/by option', 1)),
          ).toBeDefined();
        }));

      test('does not repeat a finished in-memory sleep when a later timer replays the run', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  runs++;
                  yield* DurableClock.sleep({ name: 'in memory', duration: '700 millis' });
                  yield* durableSleep('timer', '100 millis');
                  return 'done';
                }),
              ),
            ),
          );
          const [waited, result] = yield* timed(app.run(Order.execute({ id: 'a' })));
          expect(result).toBe('done');
          expect(runs).toBe(2);
          // Sleeping the 700 ms again in the replay would take 1500 ms.
          expect(waited).toBeLessThan(1_300);
        }));
    });

    describe('several sleeps', () => {
      test('runs sleeps in sequence with one timer at a time, and leaves none behind', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let runs = 0;
          let mostTimers = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  runs++;
                  for (let i = 0; i < 5; i++) {
                    yield* durableSleep(`pause-${i}`, '100 millis');
                    yield* step(log, `after-${i}`);
                  }
                  return 'done';
                }),
              ),
            ),
          );
          yield* countsOf(engine).pipe(
            Effect.tap((counts) =>
              Effect.sync(() => {
                mostTimers = Math.max(mostTimers, counts.delayed);
              }),
            ),
            Effect.repeat(Schedule.spaced('10 millis')),
            Effect.forkScoped,
          );
          const [waited, result] = yield* timed(app.run(Order.execute({ id: 'a' })));
          expect(result).toBe('done');
          expect(waited).toBeGreaterThan(400);
          // One run to reach the first sleep, and one per timer: a replay asks for no fired sleep again.
          expect(runs).toBe(6);
          expect(mostTimers).toBe(1);
          expect(log).toEqual(['after-0', 'after-1', 'after-2', 'after-3', 'after-4']);
          expect(yield* eventually(countsOf(engine), isDrained)).toEqual(NO_JOBS);
        }));

      test('runs sleeps in parallel: each wakes the execution when its own timer fires', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  runs++;
                  yield* Effect.all(
                    [
                      durableSleep('long', '4 seconds').pipe(Effect.andThen(step(log, 'after long'))),
                      durableSleep('short', '2 seconds').pipe(Effect.andThen(step(log, 'after short'))),
                    ],
                    { concurrency: 'unbounded' },
                  );
                  return 'done';
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          // Both timers are registered by the first run, so both count from the start.
          const long = yield* timerOf(engine, Order, executionId, 'long');
          const short = yield* timerOf(engine, Order, executionId, 'short');
          expect(long.state).toBe(JobState.DELAYED);
          expect(short.state).toBe(JobState.DELAYED);
          // Registered while the other was still to fire: one after the other, the second would only come after it.
          expect(short.createdAt).toBeLessThan(long.processAt ?? Number.NaN);
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('done');
          expect(log).toEqual(['after short', 'after long']);
          expect(runs).toBe(3);
          expect(yield* eventually(countsOf(engine), isDrained)).toEqual(NO_JOBS);
        }));

      test('registers the timer of a sleep beside an await of a deferred, which suspends the run first', (engine) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.all([DurableDeferred.await(Approved), Effect.as(durableSleep('pause', '5 seconds'), 'slept')], {
                  concurrency: 'unbounded',
                }).pipe(Effect.map((parts) => parts.join('/'))),
              ),
            ),
          );
          const registered: Array<boolean> = [];
          for (const id of ['a', 'b', 'c', 'd', 'e']) {
            const executionId = yield* app.run(Order.execute({ id }, { discard: true }));
            yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
            registered.push(
              Option.isSome(yield* backend.getJob(engine, yield* timerId(engine, Order, executionId, 'pause'))),
            );
          }
          expect(registered).toEqual([true, true, true, true, true]);
        }));

      test('lets twenty timers of one execution fire together, with one run at a time', (engine) =>
        Effect.gen(function* () {
          let running = 0;
          let mostRunning = 0;
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              running++;
              mostRunning = Math.max(mostRunning, running);
              yield* Effect.addFinalizer(() => Effect.sync(() => running--));
              yield* Effect.all(
                Array.from({ length: 20 }, (_, i) => durableSleep(`pause-${i}`, '300 millis')),
                { concurrency: 'unbounded' },
              );
              return 'done';
            }).pipe(Effect.scoped),
          );
          // Two processes compete for every timer and every run.
          const first = yield* startProcess(engineLayer(engine, workflows));
          yield* startProcess(engineLayer(engine, workflows));
          const [waited, result] = yield* timed(first.run(Order.execute({ id: 'a' })));
          expect(result).toBe('done');
          expect(waited).toBeGreaterThan(200);
          // One after the other they would take six seconds.
          expect(waited).toBeLessThan(3_000);
          expect(mostRunning).toBe(1);
          const executionId = yield* first.run(Order.executionId({ id: 'a' }));
          for (let i = 0; i < 20; i++) {
            expect(yield* storedValue(engine, Order, executionId, firedKey(`pause-${i}`))).toBeDefined();
          }
          expect(yield* eventually(countsOf(engine), isDrained)).toEqual(NO_JOBS);
        }));

      test('holds no worker slot while asleep: five executions sleep at once on a worker of one', (engine) =>
        Effect.gen(function* () {
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(({ id }) => Effect.as(durableSleep('pause', '1500 millis'), `done ${id}`)),
              { concurrency: 1 },
            ),
          );
          const ids = ['a', 'b', 'c', 'd', 'e'];
          yield* Effect.forEach(ids, (id) => app.run(Order.execute({ id }, { discard: true })), { discard: true });
          expect(yield* eventually(countsOf(engine), (counts) => counts.delayed === 5 && counts.active === 0)).toEqual({
            ...NO_JOBS,
            delayed: 5,
          });
          const results = yield* Effect.forEach(ids, (id) => app.run(Order.execute({ id })), { concurrency: 5 });
          expect(results).toEqual(ids.map((id) => `done ${id}`));
        }));

      test('treats a second sleep of the same name as already slept', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  runs++;
                  yield* durableSleep('pause', '300 millis');
                  // The name is the sleep's identity, so this one has fired already.
                  yield* durableSleep('pause', '5 seconds');
                  return 'done';
                }),
              ),
            ),
          );
          const [waited, result] = yield* timed(app.run(Order.execute({ id: 'a' })));
          expect(result).toBe('done');
          expect(runs).toBe(2);
          expect(waited).toBeLessThan(3_000);
          expect(yield* eventually(countsOf(engine), isDrained)).toEqual(NO_JOBS);
        }));

      test('registers timers under sleep names with unusual characters', (engine) =>
        Effect.gen(function* () {
          const names = [
            'two words',
            'a/b/c',
            'colon:name',
            '{curly}',
            'ünï-çødé',
            '💥',
            'line\nbreak',
            'x'.repeat(200),
          ];
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  runs++;
                  yield* Effect.all(
                    names.map((name) => durableSleep(name, '300 millis')),
                    { concurrency: 'unbounded' },
                  );
                  return 'done';
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          for (const name of names) {
            expect(delayOf(yield* timerOf(engine, Order, executionId, name))).toBe(300);
          }
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('done');
          for (const name of names) {
            expect(yield* storedValue(engine, Order, executionId, firedKey(name))).toBeDefined();
          }
          expect(runs).toBeGreaterThan(1);
          expect(yield* eventually(countsOf(engine), isDrained)).toEqual(NO_JOBS);
        }));

      test('takes the longest sleep name on the longest execution id, and rejects a longer one as a defect', (engine) =>
        Effect.gen(function* () {
          // 300 characters with the `DurableClock/` that Effect puts in front, and a state group of 200.
          const longest = 'n'.repeat(287);
          const executionId = 'x'.repeat(200 - 'Order/'.length);
          const workflows = Layer.mergeAll(
            Order.toLayer(() => Effect.as(durableSleep(longest, '300 millis'), 'done')),
            Shipment.toLayer(() => Effect.as(durableSleep(`${longest}n`, '300 millis'), 'done')),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          yield* app.run(
            Effect.flatMap(Effect.service(WorkflowEngine.WorkflowEngine), (service) =>
              service.execute(Order, { executionId, payload: { id: 'a' }, discard: true }),
            ),
          );
          const timer = yield* timerOf(engine, Order, executionId, longest);
          expect(timer.id.length).toBeLessThanOrEqual(512);
          const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
          expect(result).toEqual(new Workflow.Complete({ exit: Exit.succeed('done') }));

          const rejected = yield* Effect.exit(app.run(Shipment.execute({ id: 'a' })));
          expect(Exit.isFailure(rejected) && Cause.hasDies(rejected.cause)).toBe(true);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('keeps the timers of two executions apart', (engine) =>
        Effect.gen(function* () {
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(({ id }) =>
                Effect.as(durableSleep('pause', id === 'slow' ? '1500 millis' : '500 millis'), `done ${id}`),
              ),
            ),
          );
          const slowId = yield* app.run(Order.execute({ id: 'slow' }, { discard: true }));
          const quickId = yield* app.run(Order.execute({ id: 'quick' }, { discard: true }));
          const slow = yield* timerOf(engine, Order, slowId, 'pause');
          const quick = yield* timerOf(engine, Order, quickId, 'pause');
          expect(slow.id).not.toBe(quick.id);
          expect(delayOf(slow)).toBe(1_500);
          expect(delayOf(quick)).toBe(500);

          expect(yield* app.run(Order.execute({ id: 'quick' }))).toBe('done quick');
          // The other execution is still asleep on its own timer.
          expect(yield* jobIdsOf(engine, JobState.DELAYED)).toEqual([slow.id]);
          expect(yield* storedValue(engine, Order, slowId, firedKey('pause'))).toBeUndefined();
          expect(yield* app.run(Order.execute({ id: 'slow' }))).toBe('done slow');
        }));

      test('keeps the timers of two workflows apart when execution id and sleep name are the same', (engine) =>
        Effect.gen(function* () {
          const workflows = Layer.mergeAll(
            Order.toLayer(() => Effect.as(durableSleep('pause', '500 millis'), 'order done')),
            Shipment.toLayer(() => Effect.as(durableSleep('pause', '1500 millis'), 'shipment done')),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          yield* app.run(
            Effect.gen(function* () {
              const service = yield* WorkflowEngine.WorkflowEngine;
              yield* service.execute(Order, { executionId: 'shared', payload: { id: 'a' }, discard: true });
              yield* service.execute(Shipment, { executionId: 'shared', payload: { id: 'a' }, discard: true });
            }),
          );
          expect(delayOf(yield* timerOf(engine, Order, 'shared', 'pause'))).toBe(500);
          expect(delayOf(yield* timerOf(engine, Shipment, 'shared', 'pause'))).toBe(1_500);

          const order = yield* awaitResult(app.run(Order.poll('shared')), 'Complete');
          expect(order).toEqual(new Workflow.Complete({ exit: Exit.succeed('order done') }));
          expect(yield* jobIdsOf(engine, JobState.DELAYED)).toEqual([
            yield* timerId(engine, Shipment, 'shared', 'pause'),
          ]);
          const shipment = yield* awaitResult(app.run(Shipment.poll('shared')), 'Complete');
          expect(shipment).toEqual(new Workflow.Complete({ exit: Exit.succeed('shipment done') }));
        }));
    });

    describe('a timer and the runs around it', () => {
      test('keeps the first deadline when a replay asks for the same sleep again', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.suspend(() => {
                  runs++;
                  return Effect.as(durableSleep('pause', '1500 millis'), 'done');
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          const first = yield* timerOf(engine, Order, executionId, 'pause');

          yield* app.run(Order.resume(executionId));
          yield* eventually(
            Effect.sync(() => runs),
            (count) => count === 2,
          );
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          const second = yield* timerOf(engine, Order, executionId, 'pause');
          expect(second.processAt).toBe(first.processAt);
          expect(second.createdAt).toBe(first.createdAt);
          expect(yield* jobIdsOf(engine, JobState.DELAYED)).toEqual([first.id]);

          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('done');
          expect(runs).toBe(3);
        }));

      test('cuts short an activity in flight when a sibling sleep fires in its process, and runs it again', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.all(
                  [
                    Activity.make({
                      name: 'slow',
                      success: Schema.String,
                      execute: Effect.gen(function* () {
                        log.push('slow started');
                        yield* Effect.sleep('700 millis');
                        log.push('slow finished');
                        return 'slow';
                      }),
                    }),
                    Effect.as(durableSleep('short', '150 millis'), 'slept'),
                  ],
                  { concurrency: 'unbounded' },
                ).pipe(Effect.map((parts) => parts.join('/'))),
              ),
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('slow/slept');
          // The timer's wake replays the run at once; only a finished activity is remembered.
          expect(log).toEqual(['slow started', 'slow started', 'slow finished']);
          expect(yield* eventually(countsOf(engine), isDrained)).toEqual(NO_JOBS);
        }));

      test('cuts short an activity in flight when another process ends its sibling sleep, and reruns it', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const worker = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.suspend(() => {
                  return Effect.all(
                    [
                      Activity.make({
                        name: 'slow',
                        success: Schema.String,
                        execute: Effect.gen(function* () {
                          log.push('slow started');
                          yield* Effect.sleep('1500 millis');
                          log.push('slow finished');
                          return 'slow';
                        }),
                      }),
                      Effect.as(durableSleep('long', '1 hour'), 'woken'),
                    ],
                    { concurrency: 'unbounded' },
                  ).pipe(Effect.map((parts) => parts.join('/')));
                }),
              ),
            ),
          );
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* timerOf(engine, Order, executionId, 'long');
          // What a timer does when it fires, done from a process that does not hold the run.
          const clock = DurableClock.make({ name: 'long', duration: '1 hour' });
          yield* client.run(
            DurableDeferred.done(clock.deferred, {
              token: DurableDeferred.tokenFromExecutionId(clock.deferred, { workflow: Order, executionId }),
              exit: Exit.void,
            }),
          );
          const result = yield* awaitResult(worker.run(Order.poll(executionId)), 'Complete');
          expect(result).toEqual(new Workflow.Complete({ exit: Exit.succeed('slow/woken') }));
          // The busy run looks in the store for what it waits on, and finds the sleep over well before the activity is.
          expect(log).toEqual(['slow started', 'slow started', 'slow finished']);
        }));

      test('fires a timer in a process that lacks the workflow, and keeps the wake for one that has it', (engine) =>
        Effect.gen(function* () {
          const sleeper = engineLayer(
            engine,
            Order.toLayer(() => Effect.as(durableSleep('pause', '600 millis'), 'done')),
          );
          const one = yield* startProcess(sleeper);
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(one.run(Order.poll(executionId)), 'Suspended');
          yield* one.stop;

          // Runs a worker, but knows nothing of orders.
          const other = yield* startProcess(
            engineLayer(
              engine,
              Shipment.toLayer(() => Effect.succeed('shipped')),
            ),
          );
          yield* eventually(storedValue(engine, Order, executionId, firedKey('pause')), (fired) => fired !== undefined);
          // The run it cannot perform is owed, not lost, and does not hold its worker up.
          yield* eventually(other.run(Order.poll(executionId)), Option.isNone);
          expect(yield* other.run(Shipment.execute({ id: 's' }))).toBe('shipped');
          expect(Option.isNone(yield* other.run(Order.poll(executionId)))).toBe(true);

          yield* other.stop;
          const two = yield* startProcess(sleeper);
          expect(yield* two.run(Order.execute({ id: 'a' }))).toBe('done');
        }));

      test('keeps a timer and its deadline when the process restarts before it is due', (engine) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          let wokeAt = 0;
          const sleeper = engineLayer(
            engine,
            Order.toLayer(() =>
              Effect.gen(function* () {
                yield* durableSleep('pause', '1 second');
                wokeAt = yield* Activity.make({
                  name: 'read the store clock',
                  success: Schema.Number,
                  execute: Effect.orDie(backend.time(engine)),
                });
                return 'done';
              }),
            ),
          );
          const one = yield* startProcess(sleeper);
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(one.run(Order.poll(executionId)), 'Suspended');
          const before = yield* timerOf(engine, Order, executionId, 'pause');
          yield* one.stop;

          const two = yield* startProcess(sleeper);
          const after = yield* timerOf(engine, Order, executionId, 'pause');
          expect(after.processAt).toBe(before.processAt);
          expect(yield* two.run(Order.execute({ id: 'a' }))).toBe('done');
          expect(wokeAt).toBeGreaterThanOrEqual(before.processAt ?? Number.NaN);
        }));
    });

    describe('races between sleeps', () => {
      test('lets the shorter of two sleeps win a race, whichever is listed first', (engine) =>
        Effect.gen(function* () {
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                DurableDeferred.raceAll({
                  name: 'nap',
                  success: Schema.String,
                  error: Schema.Never,
                  effects: [
                    Effect.as(durableSleep('long', '900 millis'), 'long'),
                    Effect.as(durableSleep('short', '200 millis'), 'short'),
                  ],
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
          expect(result).toEqual(new Workflow.Complete({ exit: Exit.succeed('short') }));
          // It did not wait for the long one, whose timer is still to come.
          expect(yield* jobIdsOf(engine, JobState.DELAYED)).toEqual([
            yield* timerId(engine, Order, executionId, 'long'),
          ]);
        }));

      test('records one winner when both sleeps of a race are overdue at the same wake-up', (engine) =>
        Effect.gen(function* () {
          const racer = engineLayer(
            engine,
            Order.toLayer(() =>
              DurableDeferred.raceAll({
                name: 'nap',
                success: Schema.String,
                error: Schema.Never,
                effects: [
                  Effect.as(durableSleep('long', '300 millis'), 'long'),
                  Effect.as(durableSleep('short', '200 millis'), 'short'),
                ],
              }),
            ),
          );
          const one = yield* startProcess(racer);
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(one.run(Order.poll(executionId)), 'Suspended');
          yield* one.stop;
          // Nothing runs the timers while no process is up.
          yield* Effect.sleep('500 millis');

          // The two timers are separate jobs with no order between them: either may be seen first.
          const two = yield* startProcess(racer);
          const winner = yield* two.run(Order.execute({ id: 'a' }));
          expect(['long', 'short']).toContain(winner);
          expect(yield* two.run(Order.execute({ id: 'a' }))).toBe(winner);
          expect(yield* storedValue(engine, Order, executionId, deferredKey('raceAll/nap'))).toContain(winner);
          expect(yield* eventually(countsOf(engine), isDrained)).toEqual(NO_JOBS);
        }));

      test('reports a timeout at once from a wait with a zero timeout', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.suspend(() => {
                  runs++;
                  return DurableDeferred.raceAll({
                    name: 'wait',
                    success: Schema.String,
                    error: Schema.Never,
                    effects: [DurableDeferred.await(Approved), Effect.as(durableSleep('timeout', 0), 'timed out')],
                  });
                }),
              ),
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('timed out');
          expect(runs).toBe(1);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));
    });

    describe('timers nobody waits for any more', () => {
      // The engine contract has no way to cancel a timer, so one that lost its purpose stays until it is due.
      test('leaves the timer of a sleep that lost a race until it is due, then drops it without a run', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.suspend(() => {
                  runs++;
                  return DurableDeferred.raceAll({
                    name: 'wait',
                    success: Schema.String,
                    error: Schema.Never,
                    effects: [
                      DurableDeferred.await(Approved),
                      Effect.as(durableSleep('timeout', '1 second'), 'timed out'),
                    ],
                  });
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          const timer = yield* timerOf(engine, Order, executionId, 'timeout');
          yield* app.run(approve(executionId, 'grace'));
          const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
          expect(result).toEqual(new Workflow.Complete({ exit: Exit.succeed('grace') }));
          expect(yield* jobIdsOf(engine, JobState.DELAYED)).toEqual([timer.id]);
          const runsToComplete = runs;

          const counts = yield* eventually(countsOf(engine), (now) => now.delayed === 0 && now.active === 0);
          expect(counts).toEqual(NO_JOBS);
          expect(runs).toBe(runsToComplete);
          expect(yield* storedValue(engine, Order, executionId, firedKey('timeout'))).toBeUndefined();
          expect(yield* app.run(Order.poll(executionId))).toEqual(Option.some(result));
        }));

      test('leaves the timer of an interrupted sleep until it is due, then drops it without a run', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.suspend(() => {
                  runs++;
                  return Effect.as(durableSleep('pause', '1 second'), 'done');
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          const timer = yield* timerOf(engine, Order, executionId, 'pause');
          yield* app.run(Order.interrupt(executionId));
          const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
          expect(isInterrupted(result)).toBe(true);
          expect(yield* jobIdsOf(engine, JobState.DELAYED)).toEqual([timer.id]);
          const runsToComplete = runs;

          const counts = yield* eventually(countsOf(engine), (now) => now.delayed === 0 && now.active === 0);
          expect(counts).toEqual(NO_JOBS);
          expect(runs).toBe(runsToComplete);
          expect(yield* storedValue(engine, Order, executionId, firedKey('pause'))).toBeUndefined();
          expect(isInterrupted(Option.getOrThrow(yield* app.run(Order.poll(executionId))))).toBe(true);
        }));

      test('sleeps in full again when the payload runs again after its retention and its timer', (engine) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => Effect.as(durableSleep('pause', '300 millis'), 'done')),
              { retention: '100 millis' },
            ),
          );
          const executionId = yield* app.run(Order.executionId({ id: 'a' }));
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('done');
          yield* eventually(app.run(Order.poll(executionId)), Option.isNone);
          expect(yield* storedValue(engine, Order, executionId, firedKey('pause'))).toBeUndefined();

          const startedAt = yield* backend.time(engine);
          yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          const timer = yield* timerOf(engine, Order, executionId, 'pause');
          expect(timer.processAt).toBeGreaterThanOrEqual(startedAt + 300);
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('done');
        }));

      test("gives a sleep its own timer when the payload runs again before the first execution's fires", (engine) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          let wokeAt = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* durableSleep('pause', '1500 millis');
                  wokeAt = yield* Activity.make({
                    name: 'read the store clock',
                    success: Schema.Number,
                    execute: Effect.orDie(backend.time(engine)),
                  });
                  return 'done';
                }),
              ),
              { retention: '100 millis' },
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          const old = yield* timerOf(engine, Order, executionId, 'pause');
          yield* app.run(Order.interrupt(executionId));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
          yield* eventually(app.run(Order.poll(executionId)), Option.isNone);

          const startedAt = yield* backend.time(engine);
          yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          const timer = yield* timerOf(engine, Order, executionId, 'pause');
          expect(timer.id).not.toBe(old.id);
          expect(timer.processAt).toBeGreaterThanOrEqual(startedAt + 1_500);
          expect([...(yield* jobIdsOf(engine, JobState.DELAYED))].sort()).toEqual([old.id, timer.id].sort());

          // The old timer fires first, and is nothing to the new execution.
          yield* eventually(jobIdsOf(engine, JobState.DELAYED), (ids) => !ids.includes(old.id));
          expect(yield* storedValue(engine, Order, executionId, firedKey('pause'))).toBeUndefined();
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('done');
          expect(wokeAt).toBeGreaterThanOrEqual(timer.processAt ?? Number.NaN);
        }));

      /** An execution that finished before its timeout and was forgotten, whose timer has fired since. */
      function forgottenWithTimer(engine: string) {
        return Effect.gen(function* () {
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                DurableDeferred.raceAll({
                  name: 'wait',
                  success: Schema.String,
                  error: Schema.Never,
                  effects: [
                    DurableDeferred.await(Approved),
                    Effect.as(durableSleep('timeout', '600 millis'), 'timed out'),
                  ],
                }),
              ),
              { retention: '100 millis' },
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          yield* app.run(approve(executionId, 'grace'));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
          yield* eventually(app.run(Order.poll(executionId)), Option.isNone);
          yield* eventually(countsOf(engine), (counts) => counts.delayed === 0 && counts.active === 0);
          return { app, executionId };
        });
      }

      test('stores nothing when a timer fires after its execution was forgotten', (engine) =>
        Effect.gen(function* () {
          const { executionId } = yield* forgottenWithTimer(engine);
          expect(yield* storedValue(engine, Order, executionId, firedKey('timeout'))).toBeUndefined();
          expect(yield* storedExecution(engine, Order, executionId)).toBeUndefined();
        }));

      test('does not let a timer that outlived a forgotten execution end the sleep of the next one', (engine) =>
        Effect.gen(function* () {
          const { app } = yield* forgottenWithTimer(engine);
          const [waited, result] = yield* timed(app.run(Order.execute({ id: 'a' })));
          expect(result).toBe('timed out');
          expect(waited).toBeGreaterThan(400);
        }));
    });
  });
}

describe('durable sleeps on memory, watching what the engine writes', () => {
  it.live(
    'adds one timer job per sleep: replaying past fired sleeps adds none',
    () => {
      const added: Array<string> = [];
      const program = Effect.gen(function* () {
        const engine = uniqueQueueName('workflow');
        const backend = yield* hookedBackend({
          beforeAdd: (_queue, jobs) => Effect.sync(() => void added.push(...jobs.map((job) => job.id))),
        });
        const app = yield* startProcess(
          withBackend(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  for (let i = 0; i < 4; i++) {
                    yield* durableSleep(`pause-${i}`, '100 millis');
                  }
                  return 'done';
                }),
              ),
            ),
            backend,
          ),
        );
        expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('done');
        const executionId = yield* app.run(Order.executionId({ id: 'a' }));
        expect(added).toEqual(
          yield* Effect.forEach([0, 1, 2, 3], (i) => timerId(engine, Order, executionId, `pause-${i}`)),
        );
      });
      return runTest(MemoryBackend.layer, program);
    },
    20_000,
  );

  it.live(
    "wakes for a timer that fires while the run's Suspended is being stored",
    () => {
      const program = Effect.gen(function* () {
        const engine = uniqueQueueName('workflow');
        const held = yield* Deferred.make<void>();
        const release = yield* Deferred.make<void>();
        let runs = 0;
        const backend = yield* hookedBackend({
          beforePutState: (call) =>
            isSuspendedCommit(call) && runs === 1
              ? Deferred.succeed(held, undefined).pipe(Effect.andThen(Deferred.await(release)))
              : Effect.void,
        });
        const app = yield* startProcess(
          withBackend(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.suspend(() => {
                  runs++;
                  return Effect.as(durableSleep('pause', '100 millis'), 'done');
                }),
              ),
            ),
            backend,
          ),
        );
        const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
        yield* Deferred.await(held);
        // The timer fires and notes it, while the run that asked for it has not finished suspending.
        yield* eventually(storedValue(engine, Order, executionId, firedKey('pause')), (fired) => fired !== undefined);
        expect(Option.isNone(yield* app.run(Order.poll(executionId)))).toBe(true);
        expect(runs).toBe(1);

        yield* Deferred.succeed(release, undefined);
        const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
        expect(result).toEqual(new Workflow.Complete({ exit: Exit.succeed('done') }));
        expect(runs).toBe(2);
        expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
      });
      return runTest(MemoryBackend.layer, program);
    },
    20_000,
  );
});

describe('durable sleeps on memory with TestClock', () => {
  /** An idle worker that only wakes for a due timer, and does its housekeeping seldom: so days of test time cost few steps. */
  const IDLE = {
    worker: {
      blockTimeout: '1 hour',
      stalledInterval: '1 hour',
      heartbeatInterval: '1 hour',
      lockDuration: '3 hours',
      lockRenewInterval: '1 hour',
    },
  } as const;
  /** Lets what does not wait on the test clock (hashing an execution id uses real promises) come to rest. */
  const settle = TestClock.withLive(Effect.sleep('10 millis'));

  function test(title: string, body: (engine: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
    it.effect(title, () => runTest(MemoryBackend.layer, body(uniqueQueueName('workflow'))), 20_000);
  }

  function advance(duration: Duration.Input) {
    return settle.pipe(Effect.andThen(TestClock.adjust(duration)), Effect.andThen(settle));
  }

  test('wakes each sleep of a sequence at the millisecond it is due', (engine) =>
    Effect.gen(function* () {
      const wokeAt: Array<number> = [];
      const app = yield* startProcess(
        engineLayer(
          engine,
          Order.toLayer(() =>
            Effect.gen(function* () {
              yield* durableSleep('a day', '1 day');
              wokeAt[0] ??= yield* Clock.currentTimeMillis;
              yield* durableSleep('ninety minutes', '90 minutes');
              wokeAt[1] ??= yield* Clock.currentTimeMillis;
              yield* durableSleep('a millisecond and a half', 1.5);
              wokeAt[2] ??= yield* Clock.currentTimeMillis;
              return 'done';
            }),
          ),
          IDLE,
        ),
      );
      const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
      yield* advance('2 days');
      expect(yield* app.run(Order.poll(executionId))).toEqual(
        Option.some(new Workflow.Complete({ exit: Exit.succeed('done') })),
      );
      expect(wokeAt).toEqual([DAY, DAY + 90 * 60_000, DAY + 90 * 60_000 + 2]);
    }));

  test('sleeps thirty days without real time passing, and not a millisecond less', (engine) =>
    Effect.gen(function* () {
      let wokeAt = 0;
      const app = yield* startProcess(
        engineLayer(
          engine,
          Order.toLayer(() =>
            Effect.gen(function* () {
              yield* durableSleep('trial', '30 days');
              wokeAt = yield* Clock.currentTimeMillis;
              return 'done';
            }),
          ),
          IDLE,
        ),
      );
      const startedAt = Date.now();
      const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
      yield* advance(30 * DAY - 1);
      expect((yield* app.run(Order.poll(executionId))).pipe(Option.map((result) => result._tag))).toEqual(
        Option.some('Suspended'),
      );
      expect(yield* countsOf(engine)).toEqual({ ...NO_JOBS, delayed: 1 });

      yield* advance(1);
      expect(yield* app.run(Order.poll(executionId))).toEqual(
        Option.some(new Workflow.Complete({ exit: Exit.succeed('done') })),
      );
      expect(wokeAt).toBe(30 * DAY);
      expect(Date.now() - startedAt).toBeLessThan(DAY);
    }));

  test('wakes two executions at their own times', (engine) =>
    Effect.gen(function* () {
      const wokeAt: Record<string, number> = {};
      const app = yield* startProcess(
        engineLayer(
          engine,
          Order.toLayer(({ id }) =>
            Effect.gen(function* () {
              yield* durableSleep('pause', id === 'early' ? '1 hour' : '2 hours');
              wokeAt[id] = yield* Clock.currentTimeMillis;
              return `done ${id}`;
            }),
          ),
          IDLE,
        ),
      );
      const earlyId = yield* app.run(Order.execute({ id: 'early' }, { discard: true }));
      const lateId = yield* app.run(Order.execute({ id: 'late' }, { discard: true }));
      yield* advance('90 minutes');
      expect(wokeAt).toEqual({ early: 60 * 60_000 });
      expect((yield* app.run(Order.poll(lateId))).pipe(Option.map((result) => result._tag))).toEqual(
        Option.some('Suspended'),
      );
      yield* advance('90 minutes');
      expect(wokeAt).toEqual({ early: 60 * 60_000, late: 2 * 60 * 60_000 });
      expect(yield* app.run(Order.poll(earlyId))).toEqual(
        Option.some(new Workflow.Complete({ exit: Exit.succeed('done early') })),
      );
      expect(yield* app.run(Order.poll(lateId))).toEqual(
        Option.some(new Workflow.Complete({ exit: Exit.succeed('done late') })),
      );
    }));

  test('wakes parallel sleeps of one execution each at its own time', (engine) =>
    Effect.gen(function* () {
      const wokeAt: Record<string, number> = {};
      const nap = (name: string, duration: Duration.Input) =>
        durableSleep(name, duration).pipe(
          Effect.andThen(Clock.currentTimeMillis),
          Effect.map((now) => {
            wokeAt[name] ??= now;
          }),
        );
      const app = yield* startProcess(
        engineLayer(
          engine,
          Order.toLayer(() =>
            Effect.all([nap('long', '25 minutes'), nap('short', '10 minutes'), nap('middle', 10 * 60_000 + 1)], {
              concurrency: 'unbounded',
            }).pipe(Effect.as('done')),
          ),
          IDLE,
        ),
      );
      const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
      yield* advance('1 hour');
      expect(yield* app.run(Order.poll(executionId))).toEqual(
        Option.some(new Workflow.Complete({ exit: Exit.succeed('done') })),
      );
      expect(wokeAt).toEqual({ short: 10 * 60_000, middle: 10 * 60_000 + 1, long: 25 * 60_000 });
    }));

  test('keeps the first deadline, to the millisecond, when the execution is resumed in its sleep', (engine) =>
    Effect.gen(function* () {
      let runs = 0;
      let wokeAt = 0;
      const app = yield* startProcess(
        engineLayer(
          engine,
          Order.toLayer(() =>
            Effect.gen(function* () {
              runs++;
              yield* durableSleep('pause', '1 hour');
              wokeAt = yield* Clock.currentTimeMillis;
              return 'done';
            }),
          ),
          IDLE,
        ),
      );
      const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
      yield* advance('10 minutes');
      yield* app.run(Order.resume(executionId));
      yield* settle;
      expect(runs).toBe(2);

      yield* advance(50 * 60_000 - 1);
      expect(runs).toBe(2);
      yield* advance(1);
      expect(yield* app.run(Order.poll(executionId))).toEqual(
        Option.some(new Workflow.Complete({ exit: Exit.succeed('done') })),
      );
      expect(wokeAt).toBe(60 * 60_000);
    }));

  test('counts a deadline from when the sleep is reached, after an activity that took two seconds', (engine) =>
    Effect.gen(function* () {
      let wokeAt = 0;
      const app = yield* startProcess(
        engineLayer(
          engine,
          Order.toLayer(() =>
            Effect.gen(function* () {
              yield* Activity.make({ name: 'work', execute: Effect.sleep('2 seconds') });
              yield* durableSleep('nap', '60 seconds');
              wokeAt = yield* Clock.currentTimeMillis;
              return 'done';
            }),
          ),
          IDLE,
        ),
      );
      const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
      yield* advance('2 seconds');
      expect((yield* timerOf(engine, Order, executionId, 'nap').pipe(TestClock.withLive)).processAt).toBe(62_000);
      yield* advance('60 seconds');
      expect(wokeAt).toBe(62_000);
    }));
});
