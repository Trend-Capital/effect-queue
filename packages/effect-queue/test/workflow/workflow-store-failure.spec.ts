import { describe, expect, it } from '@effect/vitest';
import { Cause, Effect, Exit, Fiber, Layer, Option, Schedule, Schema, Stream } from 'effect';
import type { Duration, Scope } from 'effect';
import { Activity, DurableClock, DurableDeferred, Workflow, WorkflowEngine } from 'effect/workflow';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import type { NewJob, QueueBackendShape } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { JobCounts } from '../../src/job/job.type.ts';
import type { QueueWorkflowEngineOptions } from '../../src/workflow/queue-workflow.engine.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually, NO_JOBS } from '../support/job-test.util.ts';
import { timed, wrapBackend } from '../support/worker-test.util.ts';
import {
  awaitResult,
  countsOf,
  engineLayer,
  executionWritten,
  hookedBackend,
  isCompleteCommit,
  isSuspendedCommit,
  jobIdsOf,
  startProcess,
  storeDown,
  storedValue,
  withBackend,
} from './workflow-test.util.ts';
import type { StateReadCall, StateWriteCall } from './workflow-test.util.ts';

const QUICK: QueueWorkflowEngineOptions = {
  worker: { blockTimeout: '100 millis', stalledInterval: '100 millis', shutdownTimeout: '200 millis' },
};

const Order = Workflow.make('Order', {
  payload: { id: Schema.String },
  success: Schema.String,
  error: Schema.String,
  idempotencyKey: ({ id }) => id,
});

const Shipment = Workflow.make('Shipment', {
  payload: { id: Schema.String },
  success: Schema.String,
  idempotencyKey: ({ id }) => id,
});

const Approved = DurableDeferred.make('approved', { success: Schema.String });

function approve(workflow: Workflow.Any, executionId: string, by: string) {
  return DurableDeferred.succeed(Approved, {
    token: DurableDeferred.tokenFromExecutionId(Approved, { workflow, executionId }),
    value: by,
  });
}

/** An activity that records each time it really runs. */
function step(log: Array<string>, name: string, result = name) {
  return Activity.make({
    name,
    success: Schema.String,
    execute: Effect.sync(() => {
      log.push(name);
      return result;
    }),
  });
}

/** A sleep that always goes through the engine, however short. */
function durableSleep(name: string, duration: Duration.Input) {
  return DurableClock.sleep({ name, duration, inMemoryThreshold: 0 });
}

function until(isTrue: () => boolean, timeout: Duration.Input = '10 seconds') {
  return eventually(Effect.sync(isTrue), (value) => value, timeout);
}

/** The engine's job counts once nothing is left, or what is still there after a few seconds. */
function leftover(engine: string): Effect.Effect<JobCounts, unknown, QueueBackend> {
  return eventually(
    countsOf(engine),
    (counts) => counts.waiting + counts.delayed + counts.active === 0,
    '5 seconds',
  ).pipe(Effect.catch(() => countsOf(engine)));
}

function isInterrupted(result: Workflow.Result<unknown, unknown>): boolean {
  return result._tag === 'Complete' && Exit.isFailure(result.exit) && Cause.hasInterruptsOnly(result.exit.cause);
}

function isDefect(exit: Exit.Exit<unknown, unknown>): boolean {
  return Exit.isFailure(exit) && Cause.hasDies(exit.cause) && Cause.squash(exit.cause) instanceof QueueBackendError;
}

/** What a fault did: how many calls it matched, and how many of those it failed. */
type Fault = { calls: number; failures: number };

type Moment = 'before' | 'after';

const MOMENTS: ReadonlyArray<readonly [Moment, string]> = [
  ['before', 'fails before it happens'],
  ['after', 'happens and its answer is lost'],
];

/** One call the engine makes to the store: a state write, or jobs added outside one (a timer). */
type Target =
  | { readonly call: 'write'; readonly matches: (call: StateWriteCall) => boolean }
  | { readonly call: 'add'; readonly matches: (jobs: ReadonlyArray<NewJob>) => boolean };

function write(matches: (call: StateWriteCall) => boolean): Target {
  return { call: 'write', matches };
}

function writesKey(isKey: (key: string) => boolean, group = ''): Target {
  return write((call) => call.group.startsWith(group) && call.writes.some((entry) => isKey(entry.key)));
}

/**
 * The backend in context, failing the first call that matches `target`: `before` it reaches the store, so it never
 * happened, or `after` the store applied it, so only its answer is lost.
 */
function failingOnce(moment: Moment, target: Target) {
  return Effect.gen(function* () {
    const fault: Fault = { calls: 0, failures: 0 };
    const trip = (isMatch: boolean): Effect.Effect<void, QueueBackendError> =>
      Effect.suspend(() => {
        if (!isMatch || fault.calls++ > 0) {
          return Effect.void;
        }
        fault.failures++;
        return Effect.fail(storeDown(moment === 'before' ? 'the write was refused' : 'the answer was lost'));
      });
    const hooked = yield* hookedBackend({
      beforePutState: (call) => trip(moment === 'before' && target.call === 'write' && target.matches(call)),
      afterPutState: (call) => trip(moment === 'after' && target.call === 'write' && target.matches(call)),
      beforeAdd: (_queue, jobs) => trip(moment === 'before' && target.call === 'add' && target.matches(jobs)),
    });
    const backend: QueueBackendShape = {
      ...hooked,
      add: (queue, jobs) =>
        Effect.tap(hooked.add(queue, jobs), () =>
          trip(moment === 'after' && target.call === 'add' && target.matches(jobs)),
        ),
    };
    return { backend, fault };
  });
}

/** The backend in context with the first `times` state reads that match failing. */
function readOutage(times: number, matches: (call: StateReadCall) => boolean) {
  return Effect.gen(function* () {
    const fault: Fault = { calls: 0, failures: 0 };
    const backend = yield* hookedBackend({
      beforeGetState: (call) =>
        Effect.suspend(() => {
          if (!matches(call) || fault.calls++ >= times) {
            return Effect.void;
          }
          fault.failures++;
          return Effect.fail(storeDown('the read failed'));
        }),
    });
    return { backend, fault };
  });
}

/**
 * An order that goes through every kind of step: an activity, a timer, a deferred, a child workflow with an activity
 * of its own, and a last activity.
 */
function orderWorkflows(log: Array<string>) {
  return Layer.mergeAll(
    Order.toLayer(({ id }) =>
      Effect.gen(function* () {
        yield* step(log, 'reserve');
        yield* durableSleep('cool off', '100 millis');
        const by = yield* DurableDeferred.await(Approved);
        const tracking = yield* Shipment.execute({ id });
        yield* step(log, 'ship');
        return `${by}: ${tracking}`;
      }),
    ),
    Shipment.toLayer(({ id }) =>
      Effect.gen(function* () {
        yield* step(log, 'label');
        return `track-${id}`;
      }),
    ),
  );
}

/** Each write the engine makes while an order runs, by what it is for. */
const ORDER_WRITES: ReadonlyArray<readonly [string, Target]> = [
  ['starts the execution', writesKey((key) => key === 'payload', 'Order/')],
  [
    'begins a run',
    write((call) => {
      const record = executionWritten(call);
      return call.group.startsWith('Order/') && record?.run !== undefined && record.result === undefined;
    }),
  ],
  ['stores an activity result', writesKey((key) => key === 'activity/reserve/1')],
  ['schedules a timer', { call: 'add', matches: (jobs) => jobs.some((job) => job.id.startsWith('clock/')) }],
  ['stores that a run suspended', write((call) => call.group.startsWith('Order/') && isSuspendedCommit(call))],
  ['fires a timer', writesKey((key) => key === 'deferred/DurableClock/cool off')],
  ['completes a deferred', writesKey((key) => key === 'deferred/approved')],
  ['starts a child', writesKey((key) => key === 'payload', 'Shipment/')],
  ['notes a child on its parent', writesKey((key) => key.startsWith('child/'))],
  [
    'wakes a parent',
    write(
      (call) =>
        call.group.startsWith('Order/') &&
        call.writes.some(({ key }) => key.startsWith('child/')) &&
        executionWritten(call)?.wake === 'automatic',
    ),
  ],
  ["stores a child's result", write((call) => call.group.startsWith('Shipment/') && isCompleteCommit(call))],
  ['stores the result of the execution', write((call) => call.group.startsWith('Order/') && isCompleteCommit(call))],
];

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`QueueWorkflowEngine when a store call fails once on ${backendName}`, () => {
    function test(
      title: string,
      body: (engine: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
      timeout = 20_000,
    ) {
      it.live(title, () => runTest(backendLayer, body(uniqueQueueName('workflow'))), timeout);
    }

    /** Runs an order to its end in a process whose store fails once at `target`. */
    function runOrder(engine: string, moment: Moment, target: Target, timeout: Duration.Input = '10 seconds') {
      return Effect.gen(function* () {
        const log: Array<string> = [];
        const { backend, fault } = yield* failingOnce(moment, target);
        const app = yield* startProcess(withBackend(engineLayer(engine, orderWorkflows(log), QUICK), backend));
        const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
        yield* eventually(
          storedValue(engine, Order, executionId, 'deferred/DurableClock/cool off'),
          (fired) => fired !== undefined,
          timeout,
        );
        yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended', timeout);
        yield* app.run(approve(Order, executionId, 'grace'));
        const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete', timeout);
        return { result, log, fault };
      });
    }

    describe('while an order runs', () => {
      for (const [purpose, target] of ORDER_WRITES) {
        for (const [moment, outcome] of MOMENTS) {
          test(`completes, running every activity once, when the call that ${purpose} ${outcome}`, (engine) =>
            Effect.gen(function* () {
              const { fault, log, result } = yield* runOrder(engine, moment, target);
              expect(result).toEqual(new Workflow.Complete({ exit: Exit.succeed('grace: track-a') }));
              expect(log).toEqual(['reserve', 'label', 'ship']);
              expect(fault.failures).toBe(1);
              expect(yield* leftover(engine)).toEqual(NO_JOBS);
            }));
        }
      }
    });

    describe('in other steps', () => {
      for (const [moment, outcome] of MOMENTS) {
        test(`adds one timer, asked for the same way each time, when the call that schedules it ${outcome}`, (engine) =>
          Effect.gen(function* () {
            const asked: Array<NewJob> = [];
            const added: Array<boolean> = [];
            const isTimer = (jobs: ReadonlyArray<NewJob>) => jobs.some((job) => job.id.startsWith('clock/'));
            // Under the fault: what reaches the store, and whether the store took it for a new job.
            const store = yield* wrapBackend((real) => ({
              add: (queue, jobs) =>
                Effect.tap(real.add(queue, jobs), (results) =>
                  Effect.sync(() => {
                    if (isTimer(jobs)) {
                      added.push(...results.map((result) => !result.isDuplicate));
                    }
                  }),
                ),
            }));
            const { backend, fault } = yield* failingOnce(moment, { call: 'add', matches: isTimer }).pipe(
              Effect.provideService(QueueBackend, store),
            );
            // Over the fault: what the engine asks for on each try.
            const observed: QueueBackendShape = {
              ...backend,
              add: (queue, jobs) =>
                Effect.suspend(() => {
                  asked.push(...jobs.filter((job) => job.id.startsWith('clock/')));
                  return backend.add(queue, jobs);
                }),
            };
            const app = yield* startProcess(
              withBackend(
                engineLayer(
                  engine,
                  Order.toLayer(() => Effect.as(durableSleep('wait', '300 millis'), 'woke')),
                  QUICK,
                ),
                observed,
              ),
            );
            const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
            expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(
              new Workflow.Complete({ exit: Exit.succeed('woke') }),
            );
            expect(fault.failures).toBe(1);
            expect(asked).toHaveLength(2);
            expect(asked[1]).toEqual(asked[0]);
            expect(added.filter((isNew) => isNew)).toHaveLength(1);
            expect(yield* leftover(engine)).toEqual(NO_JOBS);
          }));

        test(`completes a durable race with its winner when the call that stores the winner ${outcome}`, (engine) =>
          Effect.gen(function* () {
            const log: Array<string> = [];
            const { backend, fault } = yield* failingOnce(
              moment,
              writesKey((key) => key === 'deferred/raceAll/pick'),
            );
            const app = yield* startProcess(
              withBackend(
                engineLayer(
                  engine,
                  Order.toLayer(() =>
                    DurableDeferred.raceAll({
                      name: 'pick',
                      success: Schema.String,
                      error: Schema.Never,
                      effects: [step(log, 'fast'), Effect.never],
                    }),
                  ),
                  QUICK,
                ),
                backend,
              ),
            );
            const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
            expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(
              new Workflow.Complete({ exit: Exit.succeed('fast') }),
            );
            expect(log).toEqual(['fast']);
            expect(fault.failures).toBe(1);
            expect(yield* storedValue(engine, Order, executionId, 'deferred/raceAll/pick')).toBeDefined();
          }));

        test(`keeps a deferred completed before its execution exists, by a process without the workflow, when that call ${outcome}`, (engine) =>
          Effect.gen(function* () {
            const { backend, fault } = yield* failingOnce(
              moment,
              writesKey((key) => key === 'deferred/approved'),
            );
            const client = yield* startProcess(withBackend(engineLayer(engine), backend));
            const executionId = yield* client.run(Order.executionId({ id: 'a' }));
            yield* client.run(approve(Order, executionId, 'early'));
            expect(fault.failures).toBe(1);

            const app = yield* startProcess(
              engineLayer(
                engine,
                Order.toLayer(() => DurableDeferred.await(Approved)),
              ),
            );
            expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('early');
          }));

        test(`starts a discarded child once when the call that starts it ${outcome}`, (engine) =>
          Effect.gen(function* () {
            const log: Array<string> = [];
            const { backend, fault } = yield* failingOnce(
              moment,
              writesKey((key) => key === 'payload', 'Shipment/'),
            );
            const workflows = Layer.mergeAll(
              Order.toLayer(({ id }) =>
                Effect.gen(function* () {
                  yield* Shipment.execute({ id }, { discard: true });
                  return yield* step(log, 'send');
                }),
              ),
              Shipment.toLayer(({ id }) => step(log, 'label', `track-${id}`)),
            );
            const app = yield* startProcess(withBackend(engineLayer(engine, workflows, QUICK), backend));
            const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
            const childId = yield* app.run(Shipment.executionId({ id: 'a' }));
            expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(
              new Workflow.Complete({ exit: Exit.succeed('send') }),
            );
            expect(yield* awaitResult(app.run(Shipment.poll(childId)), 'Complete')).toEqual(
              new Workflow.Complete({ exit: Exit.succeed('track-a') }),
            );
            expect([...log].sort()).toEqual(['label', 'send']);
            expect(fault.failures).toBe(1);
            expect(yield* leftover(engine)).toEqual(NO_JOBS);
          }));

        test(`interrupts an execution, compensating once, when the call that requests the interrupt ${outcome}`, (engine) =>
          Effect.gen(function* () {
            const log: Array<string> = [];
            const { backend, fault } = yield* failingOnce(
              moment,
              write((call) => executionWritten(call)?.interrupt !== undefined),
            );
            const app = yield* startProcess(
              withBackend(
                engineLayer(
                  engine,
                  Order.toLayer(() =>
                    Effect.gen(function* () {
                      yield* step(log, 'charge').pipe(
                        Order.withCompensation(() => Effect.sync(() => log.push('refund'))),
                      );
                      return yield* DurableDeferred.await(Approved);
                    }),
                  ),
                  QUICK,
                ),
                backend,
              ),
            );
            const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
            yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
            yield* app.run(Order.interrupt(executionId));
            expect(isInterrupted(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete'))).toBe(true);
            expect(log).toEqual(['charge', 'refund']);
            expect(fault.failures).toBe(1);
            expect(yield* leftover(engine)).toEqual(NO_JOBS);
          }));

        test(`runs a failure-suspended execution again, once, when the call that resumes it ${outcome}`, (engine) =>
          Effect.gen(function* () {
            const Flaky = Order.annotate(Workflow.SuspendOnFailure, true);
            let attempts = 0;
            const { backend, fault } = yield* failingOnce(
              moment,
              write((call) => {
                const record = executionWritten(call);
                return record?.wake === 'explicit' && record.result !== undefined && record.interrupt === undefined;
              }),
            );
            const app = yield* startProcess(
              withBackend(
                engineLayer(
                  engine,
                  Flaky.toLayer(() =>
                    Activity.make({
                      name: 'call',
                      success: Schema.String,
                      error: Schema.String,
                      execute: Effect.suspend(() =>
                        ++attempts === 1 ? Effect.fail('broken') : Effect.succeed(`fixed on attempt ${attempts}`),
                      ),
                    }),
                  ),
                  QUICK,
                ),
                backend,
              ),
            );
            const executionId = yield* app.run(Flaky.execute({ id: 'a' }, { discard: true }));
            yield* awaitResult(app.run(Flaky.poll(executionId)), 'Suspended');
            yield* app.run(Flaky.resume(executionId));
            expect(yield* awaitResult(app.run(Flaky.poll(executionId)), 'Complete')).toEqual(
              new Workflow.Complete({ exit: Exit.succeed('fixed on attempt 2') }),
            );
            expect(fault.failures).toBe(1);
            yield* Effect.sleep('300 millis');
            expect(attempts).toBe(2);
            expect(yield* leftover(engine)).toEqual(NO_JOBS);
          }));
      }

      /**
       * A run that waits for a deferred beside a slow activity. The deferred is completed from another process while
       * the activity runs, so the run ends as suspended with a wake already asked for, and its job must run it again.
       */
      function completedWhileRunning(engine: string, moment: Moment) {
        return Effect.gen(function* () {
          const log: Array<string> = [];
          let isSlowRunning = false;
          const { backend, fault } = yield* failingOnce(
            moment,
            write((call) => {
              const record = executionWritten(call);
              return (
                record?.run !== undefined &&
                record.wake === undefined &&
                Reflect.get(Object(record.result), '_tag') === 'Suspended'
              );
            }),
          );
          yield* startProcess(
            withBackend(
              engineLayer(
                engine,
                Order.toLayer(() =>
                  Effect.all(
                    [
                      DurableDeferred.await(Approved),
                      Activity.make({
                        name: 'slow',
                        success: Schema.String,
                        execute: Effect.gen(function* () {
                          log.push('slow');
                          isSlowRunning = true;
                          yield* Effect.sleep('400 millis');
                          return 'packed';
                        }),
                      }),
                    ],
                    { concurrency: 'unbounded' },
                  ).pipe(Effect.map(([by, packed]) => `${by}, ${packed}`)),
                ),
                QUICK,
              ),
              backend,
            ),
          );
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => isSlowRunning);
          yield* client.run(approve(Order, executionId, 'grace'));
          const result = yield* awaitResult(client.run(Order.poll(executionId)), 'Complete');
          return { result, log, fault };
        });
      }

      for (const [moment, outcome] of MOMENTS) {
        test(`runs again a run that suspended with a wake pending, when the call that stores its suspension ${outcome}`, (engine) =>
          Effect.gen(function* () {
            const { fault, log, result } = yield* completedWhileRunning(engine, moment);
            expect(result).toEqual(new Workflow.Complete({ exit: Exit.succeed('grace, packed') }));
            // Cut short by the deferred's completion, the activity runs again with the run, and no third time.
            expect(log.length).toBeLessThanOrEqual(2);
            expect(fault.failures).toBe(1);
            expect(yield* leftover(engine)).toEqual(NO_JOBS);
          }));
      }

      test('uses the result of an activity that ran once when a lock renewal fails right after it', (engine) =>
        Effect.gen(function* () {
          let calls = 0;
          let renewalFailures = 0;
          let hasRun = false;
          const backend = yield* hookedBackend({
            beforeExtendLocks: () =>
              Effect.suspend(() =>
                hasRun && renewalFailures++ === 0 ? Effect.fail(storeDown('cannot renew')) : Effect.void,
              ),
          });
          const app = yield* startProcess(
            withBackend(
              engineLayer(
                engine,
                Order.toLayer(() =>
                  Effect.gen(function* () {
                    const count = yield* Activity.make({
                      name: 'count',
                      success: Schema.String,
                      execute: Effect.sync(() => {
                        hasRun = true;
                        return `counted ${++calls}`;
                      }),
                    });
                    // Long enough for a renewal to come round and fail before the run ends.
                    yield* Activity.make({ name: 'linger', execute: Effect.sleep('400 millis') });
                    return count;
                  }),
                ),
                {
                  worker: {
                    blockTimeout: '100 millis',
                    stalledInterval: '100 millis',
                    lockDuration: '2 seconds',
                    lockRenewInterval: '100 millis',
                  },
                },
              ),
              backend,
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('counted 1');
          expect(renewalFailures).toBeGreaterThanOrEqual(1);
          expect(calls).toBe(1);
        }));
    });
  });
}

describe('QueueWorkflowEngine when the store is slow', () => {
  // The branch that waits for the deferred suspends the run while the other is still adding the timer's job.
  it.live(
    'arms a timer that runs beside a deferred wait, when adding its job takes a while',
    () => {
      const engine = uniqueQueueName('workflow');
      const program = Effect.gen(function* () {
        const slow = yield* hookedBackend({ beforeAdd: () => Effect.sleep('100 millis') });
        const app = yield* startProcess(
          withBackend(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.all([durableSleep('timer', '200 millis'), DurableDeferred.await(Approved)], {
                  concurrency: 'unbounded',
                }).pipe(Effect.map(([, by]) => by)),
              ),
              QUICK,
            ),
            slow,
          ),
        );
        const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
        yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
        const timers = yield* jobIdsOf(engine, JobState.DELAYED);
        expect(timers.map((id) => id.startsWith(`clock/Order/${executionId}/timer/`))).toEqual([true]);
      });
      return runTest(MemoryBackend.layer, program);
    },
    10_000,
  );
});

describe('QueueWorkflowEngine during a read outage', () => {
  function test(
    title: string,
    body: (engine: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
    timeout = 20_000,
  ) {
    it.live(title, () => runTest(MemoryBackend.layer, body(uniqueQueueName('workflow'))), timeout);
  }

  /** More failed reads in a row than a caller outside a workflow sits through. */
  const OUTAGE = 4;

  describe('inside a run', () => {
    for (const [purpose, isRead] of [
      ['begins a run', (call: StateReadCall) => call.keys.join() === 'execution,payload'],
      // The one after the child: a first activity follows the write that began the run, and is not looked up.
      ['looks an activity up', (call: StateReadCall) => call.keys.includes('activity/ship/1')],
      ['checks whether a timer fired', (call: StateReadCall) => call.keys.includes('deferred/DurableClock/cool off')],
      ['looks for a child it started', (call: StateReadCall) => call.keys.some((key) => key.startsWith('child/'))],
    ] as const) {
      test(`keeps trying the read that ${purpose} and completes, running every activity once`, (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const { backend, fault } = yield* readOutage(OUTAGE, isRead);
          const app = yield* startProcess(withBackend(engineLayer(engine, orderWorkflows(log), QUICK), backend));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* app.run(approve(Order, executionId, 'grace'));
          expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete', '15 seconds')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('grace: track-a') }),
          );
          expect(log).toEqual(['reserve', 'label', 'ship']);
          expect(fault.failures).toBe(OUTAGE);
          expect(yield* leftover(engine)).toEqual(NO_JOBS);
        }));
    }

    test('keeps trying the read of an awaited deferred, suspends, and completes once the deferred does', (engine) =>
      Effect.gen(function* () {
        const { backend, fault } = yield* readOutage(5, (call) => call.keys.includes('deferred/approved'));
        const app = yield* startProcess(
          withBackend(
            engineLayer(
              engine,
              Order.toLayer(() => DurableDeferred.await(Approved)),
              QUICK,
            ),
            backend,
          ),
        );
        const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
        yield* until(() => fault.failures >= 1);
        // Not a completed execution with the outage as its failure.
        expect((yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended', '15 seconds'))._tag).toBe(
          'Suspended',
        );
        expect(fault.failures).toBe(5);

        yield* app.run(approve(Order, executionId, 'opened'));
        expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(
          new Workflow.Complete({ exit: Exit.succeed('opened') }),
        );
      }));

    test('keeps trying the read that looks for an interrupt as the body ends, and completes', (engine) =>
      Effect.gen(function* () {
        const log: Array<string> = [];
        let hasWorked = false;
        const { backend, fault } = yield* readOutage(OUTAGE, (call) => hasWorked && call.keys.join() === 'execution');
        yield* startProcess(
          withBackend(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  const worked = yield* step(log, 'work');
                  hasWorked = true;
                  return worked;
                }),
              ),
              QUICK,
            ),
            backend,
          ),
        );
        // The reads of a process of its own, so that only the run meets the outage.
        const client = yield* startProcess(engineLayer(engine));
        const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
        expect(yield* awaitResult(client.run(Order.poll(executionId)), 'Complete')).toEqual(
          new Workflow.Complete({ exit: Exit.succeed('work') }),
        );
        expect(fault.failures).toBe(OUTAGE);
      }));

    test('stops within its shutdown timeout while a read keeps failing, and another process takes the run', (engine) =>
      Effect.gen(function* () {
        const log: Array<string> = [];
        const workflows = Order.toLayer(() =>
          Effect.gen(function* () {
            yield* step(log, 'before');
            return yield* DurableDeferred.await(Approved);
          }),
        );
        const { backend, fault } = yield* readOutage(Number.POSITIVE_INFINITY, (call) =>
          call.keys.includes('deferred/approved'),
        );
        const one = yield* startProcess(withBackend(engineLayer(engine, workflows, QUICK), backend));
        const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
        yield* until(() => fault.failures >= 1);
        const [waited] = yield* timed(one.stop);
        expect(waited).toBeLessThan(5_000);
        expect(yield* countsOf(engine)).toEqual({ ...NO_JOBS, waiting: 1 });

        const two = yield* startProcess(engineLayer(engine, workflows, QUICK));
        yield* awaitResult(two.run(Order.poll(executionId)), 'Suspended');
        yield* two.run(approve(Order, executionId, 'grace'));
        expect(yield* awaitResult(two.run(Order.poll(executionId)), 'Complete')).toEqual(
          new Workflow.Complete({ exit: Exit.succeed('grace') }),
        );
        expect(log).toEqual(['before']);
      }));

    for (const [where, outage] of [
      ['never answers the read a run makes as it ends', 'silent'],
      ['never answers while a timer is set', 'silent'],
      ['keeps failing while a timer is set', 'failing'],
    ] as const) {
      test(`stops within its shutdown timeout when the store ${where}, and another process takes the run`, (engine) =>
        Effect.gen(function* () {
          const isTimer = where.endsWith('timer is set');
          let isDown = false;
          let isWaiting = false;
          const meetOutage = Effect.suspend(() => {
            isWaiting = isDown;
            return !isDown ? Effect.void : outage === 'silent' ? Effect.never : Effect.fail(storeDown());
          });
          const cutOff = yield* hookedBackend({ beforeGetState: () => meetOutage, beforeAdd: () => meetOutage });
          const workflows = (label: string) =>
            Order.toLayer(() =>
              Effect.gen(function* () {
                isDown = label === 'one';
                if (isTimer) {
                  yield* durableSleep('nap', '10 millis');
                }
                return `finished by ${label}`;
              }),
            );
          const one = yield* startProcess(withBackend(engineLayer(engine, workflows('one'), QUICK), cutOff));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => isWaiting);
          const [waited] = yield* timed(one.stop);
          expect(waited).toBeLessThan(4_000);

          const two = yield* startProcess(engineLayer(engine, workflows('two'), QUICK));
          expect(yield* awaitResult(two.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('finished by two') }),
          );
        }));
    }
  });

  describe('for a caller outside any workflow', () => {
    test('sits through two failed reads and answers', (engine) =>
      Effect.gen(function* () {
        const { backend, fault } = yield* readOutage(2, () => true);
        const client = yield* startProcess(withBackend(engineLayer(engine), backend));
        expect(Option.isNone(yield* client.run(Order.poll('never-started')))).toBe(true);
        expect(fault.failures).toBe(2);
      }));

    test('dies with the store error within a second or so, whatever it asked for', (engine) =>
      Effect.gen(function* () {
        const down = yield* hookedBackend({
          beforeGetState: () => Effect.fail(storeDown()),
          beforePutState: () => Effect.fail(storeDown()),
        });
        const client = yield* startProcess(withBackend(engineLayer(engine), down));
        const interruptUnsafe = Effect.flatMap(Effect.service(WorkflowEngine.WorkflowEngine), (service) =>
          service.interruptUnsafe(Order, 'some-id'),
        );
        const calls: ReadonlyArray<readonly [string, Effect.Effect<unknown, unknown, WorkflowEngine.WorkflowEngine>]> =
          [
            ['execute', Order.execute({ id: 'a' })],
            ['execute with discard', Order.execute({ id: 'a' }, { discard: true })],
            ['poll', Order.poll('some-id')],
            ['resume', Order.resume('some-id')],
            ['interrupt', Order.interrupt('some-id')],
            ['interruptUnsafe', interruptUnsafe],
            ['completing a deferred', approve(Order, 'some-id', 'grace')],
          ];
        for (const [name, call] of calls) {
          const [waited, exit] = yield* timed(Effect.exit(client.run(call)));
          expect([name, isDefect(exit)]).toEqual([name, true]);
          expect(waited).toBeLessThan(3_000);
        }
        expect(yield* countsOf(engine)).toEqual(NO_JOBS);
      }));

    test('dies at its next look when the store goes down while it waits in execute', (engine) =>
      Effect.gen(function* () {
        let isDown = false;
        let isStuck = false;
        const flaky = yield* hookedBackend({
          // Decided when the read runs: the engine builds this read once and runs it at every look.
          beforeGetState: () => Effect.suspend(() => (isDown ? Effect.fail(storeDown()) : Effect.void)),
        });
        yield* startProcess(
          engineLayer(
            engine,
            Order.toLayer(() =>
              Activity.make({
                name: 'stuck',
                success: Schema.String,
                execute: Effect.suspend(() => {
                  isStuck = true;
                  return Effect.never;
                }),
              }),
            ),
            QUICK,
          ),
        );
        const client = yield* startProcess(withBackend(engineLayer(engine), flaky));
        const caller = yield* client.run(Order.execute({ id: 'a' })).pipe(Effect.forkScoped);
        yield* until(() => isStuck);
        yield* Effect.sleep('300 millis');
        isDown = true;
        // It looks at the store again every five seconds while the run it waits for goes on.
        const exit = yield* Fiber.await(caller).pipe(Effect.timeout('12 seconds'));
        expect(isDefect(exit)).toBe(true);
      }));
  });

  describe('a completion nobody is told about', () => {
    test('still reaches a caller waiting in execute, which looks at the store again by itself', (engine) =>
      Effect.gen(function* () {
        const Patient = Workflow.make('Patient', {
          payload: { id: Schema.String },
          success: Schema.String,
          idempotencyKey: ({ id }) => id,
          suspendedRetrySchedule: Schedule.spaced('1 hour'),
        });
        yield* startProcess(
          engineLayer(
            engine,
            Patient.toLayer(({ id }) =>
              Activity.make({
                name: 'work',
                success: Schema.String,
                execute: Effect.as(Effect.sleep('500 millis'), `done ${id}`),
              }),
            ),
            QUICK,
          ),
        );
        // A client that never hears of a finished run: its event stream stays silent.
        const deaf = yield* wrapBackend(() => ({ subscribe: () => Effect.succeed(Stream.never) }));
        const client = yield* startProcess(withBackend(engineLayer(engine), deaf));
        const [waited, result] = yield* timed(client.run(Patient.execute({ id: 'a' })));
        expect(result).toBe('done a');
        // It looks again after half as long as it has waited, so soon after the 500 ms the run takes.
        expect(waited).toBeGreaterThanOrEqual(500);
        expect(waited).toBeLessThan(2_000);
      }));
  });
});
