import { describe, expect, it } from '@effect/vitest';
import { Cause, Deferred, Duration, Effect, Exit, Fiber, Layer, Option, Schema } from 'effect';
import type { Scope } from 'effect';
import { Activity, DurableClock, DurableDeferred, Workflow, WorkflowEngine } from 'effect/workflow';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { QueueWorkflowEngineOptions } from '../../src/workflow/queue-workflow.engine.ts';
import { WakeMode } from '../../src/workflow/workflow.type.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually, NO_JOBS } from '../support/job-test.util.ts';
import { awaitResult, countsOf, engineLayer, startProcess, storedExecution } from './workflow-test.util.ts';

/** Long enough for something that should not happen to have happened. */
const QUIET = '300 millis';
const QUICK_SHUTDOWN: QueueWorkflowEngineOptions['worker'] = {
  blockTimeout: '100 millis',
  stalledInterval: '100 millis',
  shutdownTimeout: '50 millis',
};

class Declined extends Schema.TaggedError<Declined>()('Declined', { reason: Schema.String }) {}

const Order = Workflow.make('Order', {
  payload: { id: Schema.String },
  success: Schema.String,
  error: Declined,
  idempotencyKey: ({ id }) => id,
});

/** An order that a failure parks, for someone to resume, instead of failing. */
const FlakyOrder = Order.annotate(Workflow.SuspendOnFailure, true);

/** An order whose defects are not its result: a run that dies is tried again, then recorded. */
const FragileOrder = Order.annotate(Workflow.CaptureDefects, false);

const Invoice = Workflow.make('Invoice', {
  payload: { id: Schema.String },
  success: Schema.String,
  error: Declined,
  idempotencyKey: ({ id }) => id,
});

const Shipment = Workflow.make('Shipment', {
  payload: { id: Schema.String },
  success: Schema.String,
  idempotencyKey: ({ id }) => id,
});

const Approved = DurableDeferred.make('approved', { success: Schema.String });
const Packed = DurableDeferred.make('packed', { success: Schema.String });

function complete(
  deferred: typeof Approved,
  workflow: Workflow.Any,
  executionId: string,
  value = 'yes',
): Effect.Effect<void, never, WorkflowEngine.WorkflowEngine> {
  return DurableDeferred.succeed(deferred, {
    token: DurableDeferred.tokenFromExecutionId(deferred, { workflow, executionId }),
    value,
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

/** A step whose compensation records `undo <the step's result>`. */
function compensated(log: Array<string>, name: string) {
  return step(log, name).pipe(Order.withCompensation((value) => Effect.sync(() => log.push(`undo ${value}`))));
}

/** A sleep that always goes through the engine, however short. */
function durableSleep(name: string, duration: Duration.Input) {
  return DurableClock.sleep({ name, duration, inMemoryThreshold: Duration.zero });
}

function succeeded(value: string) {
  return new Workflow.Complete({ exit: Exit.succeed(value) });
}

function causeOf(result: Workflow.Result<unknown, unknown>): Cause.Cause<unknown> {
  return result._tag === 'Complete' && Exit.isFailure(result.exit) ? result.exit.cause : Cause.empty;
}

type Outcome = 'success' | 'typed failure' | 'defect' | 'interrupt' | 'mixed';

/** Which of the four ways an execution can end an exit shows. */
function outcomeOf(exit: Exit.Exit<unknown, unknown>): Outcome {
  if (Exit.isSuccess(exit)) {
    return 'success';
  }
  const kinds = [Cause.hasFails(exit.cause), Cause.hasDies(exit.cause), Cause.hasInterrupts(exit.cause)];
  if (kinds.filter(isTrue).length !== 1) {
    return 'mixed';
  }
  return kinds[0] === true ? 'typed failure' : kinds[1] === true ? 'defect' : 'interrupt';
}

function outcomeOfResult(result: Workflow.Result<unknown, unknown>): Outcome | 'suspended' {
  return result._tag === 'Complete' ? outcomeOf(result.exit) : 'suspended';
}

function isTrue(value: boolean): boolean {
  return value;
}

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`workflow failures on ${backendName}`, () => {
    function test(
      title: string,
      body: (engine: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
      timeout = 20_000,
    ) {
      it.live(title, () => runTest(backendLayer, body(uniqueQueueName('workflow'))), timeout);
    }

    describe('a workflow that fails', () => {
      test('stores the typed error its body fails with, and does not run again when executed again', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let runs = 0;
          const workflows = Order.toLayer(({ id }) =>
            Effect.gen(function* () {
              runs++;
              yield* step(log, 'reserve');
              return yield* new Declined({ reason: `no funds for ${id}` });
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const error = yield* Effect.flip(app.run(Order.execute({ id: 'a' })));
          expect(error).toBeInstanceOf(Declined);
          expect(error.reason).toBe('no funds for a');
          const executionId = yield* app.run(Order.executionId({ id: 'a' }));
          expect(yield* app.run(Order.poll(executionId))).toEqual(
            Option.some(new Workflow.Complete({ exit: Exit.fail(new Declined({ reason: 'no funds for a' })) })),
          );
          expect(yield* Effect.flip(app.run(Order.execute({ id: 'a' })))).toEqual(error);
          expect(runs).toBe(1);
          expect(log).toEqual(['reserve']);
        }));

      test('lets a client tell success, a typed failure, a defect and an interrupt apart', (engine) =>
        Effect.gen(function* () {
          const workflows = Order.toLayer(({ id }) => {
            switch (id) {
              case 'declined':
                return Effect.fail(new Declined({ reason: 'no funds' }));
              case 'bug':
                return Effect.die(new Error('a bug'));
              case 'cancelled':
                return DurableDeferred.await(Approved);
              default:
                return Effect.succeed('shipped');
            }
          });
          const app = yield* startProcess(engineLayer(engine, workflows));
          const client = yield* startProcess(engineLayer(engine));
          const cancelledId = yield* client.run(Order.execute({ id: 'cancelled' }, { discard: true }));
          yield* awaitResult(client.run(Order.poll(cancelledId)), 'Suspended');
          yield* client.run(Order.interrupt(cancelledId));

          const seen: Record<string, { readonly caller: Outcome; readonly polled: string }> = {};
          for (const id of ['ok', 'declined', 'bug', 'cancelled']) {
            const executionId = yield* client.run(Order.executionId({ id }));
            const caller = yield* Effect.exit(client.run(Order.execute({ id })));
            const polled = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
            seen[id] = { caller: outcomeOf(caller), polled: outcomeOfResult(polled) };
          }
          expect(seen).toEqual({
            ok: { caller: 'success', polled: 'success' },
            declined: { caller: 'typed failure', polled: 'typed failure' },
            bug: { caller: 'defect', polled: 'defect' },
            cancelled: { caller: 'interrupt', polled: 'interrupt' },
          });
        }));

      test('surfaces the failure of a forked activity when it is joined after a replay, without running it again', (engine) =>
        Effect.gen(function* () {
          let attempts = 0;
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              const charging = yield* Activity.make({
                name: 'charge',
                success: Schema.String,
                error: Declined,
                execute: Effect.suspend(() => {
                  attempts++;
                  return Effect.fail(new Declined({ reason: 'no funds' }));
                }),
              }).pipe(Effect.forkChild({ startImmediately: true }));
              yield* DurableDeferred.await(Approved);
              return yield* Fiber.join(charging);
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          // The branch has failed, and nobody has asked for its result yet: the workflow only waits.
          const waiting = yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          expect(waiting._tag === 'Suspended' && waiting.failed).not.toBe(true);
          expect(attempts).toBe(1);

          yield* app.run(complete(Approved, Order, executionId));
          expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.fail(new Declined({ reason: 'no funds' })) }),
          );
          expect(attempts).toBe(1);
        }));

      test('records what the body throws as a defect, with its message, after one run', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const workflows = Order.toLayer(() =>
            // oxlint-disable-next-line require-yield
            Effect.gen(function* () {
              runs++;
              throw new Error('expected 6 to be 7');
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const exit = yield* Effect.exit(app.run(Order.execute({ id: 'a' })));
          expect(outcomeOf(exit)).toBe('defect');
          expect(Exit.isFailure(exit) ? Cause.pretty(exit.cause) : '').toContain('expected 6 to be 7');
          yield* Effect.sleep(QUIET);
          expect(runs).toBe(1);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      for (const [name, defect, stored] of [
        ['a plain object', { plainObject: true }, { plainObject: true }],
        ['a string', 'boom', 'boom'],
        ['null', null, null],
        ['a bigint', 42n, '42n'],
      ] as const) {
        test(`records a defect that is not an Error: ${name}`, (engine) =>
          Effect.gen(function* () {
            const app = yield* startProcess(
              engineLayer(
                engine,
                Order.toLayer(() => Effect.die(defect)),
              ),
            );
            const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
            const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
            expect(outcomeOfResult(result)).toBe('defect');
            expect(Cause.squash(causeOf(result))).toEqual(stored);
          }));
      }
    });

    describe('a run that dies, with CaptureDefects off', () => {
      test('keeps the execution open between tries, then completes it with the defect', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const workflows = FragileOrder.toLayer(() =>
            Effect.suspend(() => {
              runs++;
              return Effect.die(new Error('bug'));
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows, { defectAttempts: 2 }));
          const executionId = yield* app.run(FragileOrder.execute({ id: 'a' }, { discard: true }));
          yield* eventually(
            Effect.sync(() => runs),
            (count) => count === 1,
          );
          // The first try died. Its job waits for the retry, and the execution has no result yet.
          yield* eventually(countsOf(engine), (counts) => counts.delayed === 1 && counts.active === 0);
          expect(Option.isNone(yield* app.run(FragileOrder.poll(executionId)))).toBe(true);
          expect((yield* storedExecution(engine, FragileOrder, executionId))?.result).toBeUndefined();

          const result = yield* awaitResult(app.run(FragileOrder.poll(executionId)), 'Complete');
          expect(outcomeOfResult(result)).toBe('defect');
          expect(Cause.pretty(causeOf(result))).toContain('bug');
          expect(runs).toBe(2);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('completes normally when the retry succeeds, without repeating the activities that finished', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let runs = 0;
          const workflows = FragileOrder.toLayer(() =>
            Effect.gen(function* () {
              const run = ++runs;
              yield* step(log, 'charge');
              if (run === 1) {
                return yield* Effect.die(new Error('a passing bug'));
              }
              return yield* step(log, 'ship');
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          expect(yield* app.run(FragileOrder.execute({ id: 'a' }))).toBe('ship');
          expect(runs).toBe(2);
          expect(log).toEqual(['charge', 'ship']);
        }));

      test('records the defect of the first run when defectAttempts is 1', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const workflows = FragileOrder.toLayer(() =>
            Effect.suspend(() => {
              runs++;
              return Effect.die(new Error('bug'));
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows, { defectAttempts: 1 }));
          const exit = yield* Effect.exit(app.run(FragileOrder.execute({ id: 'a' })));
          expect(outcomeOf(exit)).toBe('defect');
          yield* Effect.sleep(QUIET);
          expect(runs).toBe(1);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('runs the workflow finalizer once, in the run that completes the execution, when every try dies', (engine) =>
        Effect.gen(function* () {
          const finalized: Array<number> = [];
          let runs = 0;
          const workflows = FragileOrder.toLayer(() =>
            Effect.gen(function* () {
              const run = ++runs;
              yield* Workflow.addFinalizer(() => Effect.sync(() => finalized.push(run)));
              yield* DurableDeferred.await(Approved);
              return yield* Effect.die(new Error('bug'));
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows, { defectAttempts: 2 }));
          const executionId = yield* app.run(FragileOrder.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(FragileOrder.poll(executionId)), 'Suspended');
          yield* app.run(complete(Approved, FragileOrder, executionId));
          const result = yield* awaitResult(app.run(FragileOrder.poll(executionId)), 'Complete');
          expect(outcomeOfResult(result)).toBe('defect');
          expect(runs).toBe(3);
          expect(finalized).toEqual([3]);
        }));

      test('compensates a step once when every try dies', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const workflows = FragileOrder.toLayer(() =>
            Effect.gen(function* () {
              yield* compensated(log, 'charge');
              return yield* Effect.die(new Error('bug'));
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows, { defectAttempts: 2 }));
          const exit = yield* Effect.exit(app.run(FragileOrder.execute({ id: 'a' })));
          expect(outcomeOf(exit)).toBe('defect');
          expect(log).toEqual(['charge', 'undo charge']);
        }));

      test('finalizes and compensates once for a step recorded in a deferred, over suspensions and tries', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const Charged = DurableDeferred.make('charged', { success: Schema.String });
          const workflows = FragileOrder.toLayer(() =>
            Effect.gen(function* () {
              yield* Workflow.addFinalizer(() => Effect.sync(() => log.push('finalized'))).pipe(
                Effect.andThen(compensated(log, 'charge')),
                DurableDeferred.into(Charged),
              );
              yield* durableSleep('pause', '50 millis');
              return yield* Effect.die(new Error('bug'));
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows, { defectAttempts: 2 }));
          const executionId = yield* app.run(FragileOrder.execute({ id: 'a' }, { discard: true }));
          const result = yield* awaitResult(app.run(FragileOrder.poll(executionId)), 'Complete');
          expect(outcomeOfResult(result)).toBe('defect');
          expect(log).toEqual(['charge', 'undo charge', 'finalized']);
        }));

      test('releases what each try holds, and finalizes and compensates only in the try whose defect is recorded', (engine) =>
        Effect.gen(function* () {
          const events: Array<string> = [];
          let runs = 0;
          const workflows = FragileOrder.toLayer(() =>
            Effect.gen(function* () {
              const run = ++runs;
              yield* Workflow.addFinalizer((exit) =>
                Effect.sync(() => events.push(`finalizer ${run} ${outcomeOf(exit)}`)),
              );
              yield* Effect.acquireRelease(
                Effect.sync(() => events.push(`acquired ${run}`)),
                () => Effect.sync(() => events.push(`released ${run}`)),
              ).pipe(Workflow.provideScope);
              yield* step(events, 'charge').pipe(
                Order.withCompensation(() => Effect.sync(() => events.push(`refund in try ${run}`))),
              );
              return yield* Effect.die(new Error('bug'));
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows, { defectAttempts: 3 }));
          const executionId = yield* app.run(FragileOrder.execute({ id: 'a' }, { discard: true }));
          const result = yield* awaitResult(app.run(FragileOrder.poll(executionId)), 'Complete', '15 seconds');
          expect(outcomeOfResult(result)).toBe('defect');
          expect(events).toEqual([
            'acquired 1',
            'charge',
            'released 1',
            'acquired 2',
            'released 2',
            'acquired 3',
            'refund in try 3',
            'released 3',
            'finalizer 3 defect',
          ]);
        }));

      test('retries a run whose workflow finalizer dies, then records that defect', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          let finalizations = 0;
          const workflows = FragileOrder.toLayer(() =>
            Effect.gen(function* () {
              runs++;
              yield* Workflow.addFinalizer(() =>
                Effect.suspend(() => {
                  finalizations++;
                  return Effect.die(new Error('cleanup failed'));
                }),
              );
              return yield* new Declined({ reason: 'refused' });
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows, { defectAttempts: 2 }));
          const executionId = yield* app.run(FragileOrder.execute({ id: 'a' }, { discard: true }));
          const result = yield* awaitResult(app.run(FragileOrder.poll(executionId)), 'Complete');
          // The typed failure is not the result: the run never got to report it.
          expect(outcomeOfResult(result)).toBe('defect');
          expect(Cause.pretty(causeOf(result))).toContain('cleanup failed');
          expect(runs).toBe(2);
          expect(finalizations).toBe(2);
        }));
    });

    describe('SuspendOnFailure', () => {
      test('lets the body see that it is suspending, and why, when an activity dies', (engine) =>
        Effect.gen(function* () {
          const seen: Array<{ readonly isSuspended: boolean; readonly cause: string }> = [];
          const workflows = FlakyOrder.toLayer(() =>
            Effect.gen(function* () {
              const instance = yield* WorkflowEngine.WorkflowInstance;
              yield* Effect.addFinalizer(() =>
                Effect.sync(() =>
                  seen.push({
                    isSuspended: instance.suspended,
                    cause: instance.cause === undefined ? '' : Cause.pretty(instance.cause),
                  }),
                ),
              );
              return yield* Activity.make({ name: 'fail', success: Schema.String, execute: Effect.die('boom') });
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(FlakyOrder.execute({ id: 'a' }, { discard: true }));
          const parked = yield* awaitResult(app.run(FlakyOrder.poll(executionId)), 'Suspended');
          expect(seen).toHaveLength(1);
          expect(seen[0]?.isSuspended).toBe(true);
          expect(seen[0]?.cause).toContain('boom');
          // The stored result carries the cause too, for whoever looks at the execution.
          expect(parked._tag === 'Suspended' && parked.failed).toBe(true);
          expect(parked._tag === 'Suspended' && parked.cause !== undefined ? Cause.pretty(parked.cause) : '').toContain(
            'boom',
          );
        }));

      test('parks on a typed failure of the body, and a resume runs the body again from its stored activities', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let runs = 0;
          let isBankDown = true;
          const workflows = FlakyOrder.toLayer(() =>
            Effect.gen(function* () {
              runs++;
              yield* compensated(log, 'reserve');
              if (isBankDown) {
                return yield* new Declined({ reason: 'bank offline' });
              }
              return 'paid';
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(FlakyOrder.execute({ id: 'a' }, { discard: true }));
          const parked = yield* awaitResult(app.run(FlakyOrder.poll(executionId)), 'Suspended');
          expect(parked._tag === 'Suspended' && parked.failed).toBe(true);
          yield* Effect.sleep(QUIET);
          expect(runs).toBe(1);
          // Parked is not failed: nothing is compensated.
          expect(log).toEqual(['reserve']);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);

          isBankDown = false;
          yield* app.run(FlakyOrder.resume(executionId));
          expect(yield* awaitResult(app.run(FlakyOrder.poll(executionId)), 'Complete')).toEqual(succeeded('paid'));
          expect(runs).toBe(2);
          expect(log).toEqual(['reserve']);
        }));

      test('parks on a defect without retrying it, even with CaptureDefects off', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const Both = FlakyOrder.annotate(Workflow.CaptureDefects, false);
          const workflows = Both.toLayer(() =>
            Effect.suspend(() => {
              runs++;
              return Effect.die(new Error('bug'));
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows, { defectAttempts: 3 }));
          const executionId = yield* app.run(Both.execute({ id: 'a' }, { discard: true }));
          const parked = yield* awaitResult(app.run(Both.poll(executionId)), 'Suspended');
          expect(parked._tag === 'Suspended' && parked.failed).toBe(true);
          // No retry is waiting for its backoff.
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
          expect(runs).toBe(1);
        }));

      test('stays parked when a child it started with discard completes, with its record untouched', (engine) =>
        Effect.gen(function* () {
          let failures = 0;
          const workflows = Layer.mergeAll(
            FlakyOrder.toLayer(({ id }) =>
              Effect.gen(function* () {
                yield* Shipment.execute({ id }, { discard: true });
                return yield* Activity.make({
                  name: 'fail',
                  success: Schema.String,
                  execute: Effect.suspend(() => {
                    failures++;
                    return Effect.die('boom');
                  }),
                });
              }),
            ),
            Shipment.toLayer(() => DurableDeferred.await(Packed)),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(FlakyOrder.execute({ id: 'a' }, { discard: true }));
          const shipmentId = yield* app.run(Shipment.executionId({ id: 'a' }));
          const parked = yield* awaitResult(app.run(FlakyOrder.poll(executionId)), 'Suspended');
          yield* awaitResult(app.run(Shipment.poll(shipmentId)), 'Suspended');
          const before = yield* storedExecution(engine, FlakyOrder, executionId);

          yield* app.run(complete(Packed, Shipment, shipmentId));
          yield* awaitResult(app.run(Shipment.poll(shipmentId)), 'Complete');
          yield* Effect.sleep(QUIET);
          expect(failures).toBe(1);
          expect(yield* storedExecution(engine, FlakyOrder, executionId)).toEqual(before);
          expect(yield* app.run(FlakyOrder.poll(executionId))).toEqual(Option.some(parked));

          yield* app.run(FlakyOrder.resume(executionId));
          yield* eventually(
            Effect.sync(() => failures),
            (count) => count === 2,
          );
        }));

      test('stays parked when a timer it had set fires', (engine) =>
        Effect.gen(function* () {
          const failNow = yield* Deferred.make<void>();
          let failures = 0;
          const workflows = FlakyOrder.toLayer(() =>
            Effect.gen(function* () {
              // The timer is set, and the run goes on to fail before it fires.
              yield* Effect.raceAll([durableSleep('tick', '400 millis'), Deferred.await(failNow)]);
              return yield* Activity.make({
                name: 'fail',
                success: Schema.String,
                execute: Effect.suspend(() => {
                  failures++;
                  return Effect.die('boom');
                }),
              });
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(FlakyOrder.execute({ id: 'a' }, { discard: true }));
          yield* eventually(countsOf(engine), (counts) => counts.delayed === 1);
          yield* Deferred.succeed(failNow, undefined);
          const parked = yield* awaitResult(app.run(FlakyOrder.poll(executionId)), 'Suspended');
          expect(parked._tag === 'Suspended' && parked.failed).toBe(true);
          expect(failures).toBe(1);

          yield* eventually(countsOf(engine), (counts) => counts.delayed === 0 && counts.active === 0);
          yield* Effect.sleep(QUIET);
          expect(failures).toBe(1);
          expect(yield* app.run(FlakyOrder.poll(executionId))).toEqual(Option.some(parked));
          expect(yield* countsOf(engine)).toEqual(NO_JOBS);

          yield* app.run(FlakyOrder.resume(executionId));
          yield* eventually(
            Effect.sync(() => failures),
            (count) => count === 2,
          );
        }));

      test('stores a resume that arrives while a run is in progress, and runs again once that run suspends', (engine) =>
        Effect.gen(function* () {
          const isRunning = yield* Deferred.make<void>();
          const finish = yield* Deferred.make<void>();
          let runs = 0;
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              runs++;
              yield* Deferred.succeed(isRunning, undefined);
              yield* Deferred.await(finish);
              return yield* DurableDeferred.await(Approved);
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* Deferred.await(isRunning);

          yield* app.run(Order.resume(executionId));
          // By the time resume returns, the request is in the store beside the run it has to wait for.
          const record = yield* storedExecution(engine, Order, executionId);
          expect(record?.wake).toBe(WakeMode.EXPLICIT);
          expect(record?.run).toBeDefined();
          expect(runs).toBe(1);

          yield* Deferred.succeed(finish, undefined);
          yield* eventually(
            Effect.sync(() => runs),
            (count) => count === 2,
          );
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          yield* Effect.sleep(QUIET);
          expect(runs).toBe(2);
          yield* app.run(complete(Approved, Order, executionId, 'approved'));
          expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(succeeded('approved'));
        }));

      test('fails and parks in a second process after the one that started it stopped', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const process = (label: string) =>
            engineLayer(
              engine,
              FlakyOrder.toLayer(() =>
                Effect.gen(function* () {
                  yield* DurableDeferred.await(Approved);
                  return yield* Activity.make({
                    name: 'charge',
                    success: Schema.String,
                    execute: Effect.suspend(() => {
                      log.push(`${label} charge`);
                      return Effect.die('boom');
                    }),
                  });
                }),
              ),
              { worker: QUICK_SHUTDOWN },
            );
          const one = yield* startProcess(process('one'));
          const executionId = yield* one.run(FlakyOrder.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(one.run(FlakyOrder.poll(executionId)), 'Suspended');
          yield* one.stop;

          const two = yield* startProcess(process('two'));
          yield* two.run(complete(Approved, FlakyOrder, executionId));
          yield* eventually(
            Effect.sync(() => log.length),
            (length) => length === 1,
          );
          const parked = yield* awaitResult(two.run(FlakyOrder.poll(executionId)), 'Suspended');
          expect(parked._tag === 'Suspended' && parked.failed).toBe(true);
          expect(log).toEqual(['two charge']);
        }));

      test('wakes a parent when its failure-suspended child is resumed', (engine) =>
        Effect.gen(function* () {
          let attempts = 0;
          const workflows = Layer.mergeAll(
            // Awaited from an activity, whose own result must not inherit the child's failure.
            Invoice.toLayer(({ id }) =>
              Activity.make({
                name: 'order',
                success: Schema.String,
                error: Declined,
                execute: FlakyOrder.execute({ id }),
              }),
            ),
            FlakyOrder.toLayer(() =>
              Activity.make({
                name: 'flaky',
                success: Schema.String,
                execute: Effect.suspend(() =>
                  ++attempts === 1 ? Effect.die('boom') : Effect.succeed(`paid on try ${attempts}`),
                ),
              }),
            ),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Invoice.execute({ id: 'a' }, { discard: true }));
          const orderId = yield* app.run(FlakyOrder.executionId({ id: 'a' }));
          const child = yield* awaitResult(app.run(FlakyOrder.poll(orderId)), 'Suspended');
          expect(child._tag === 'Suspended' && child.failed).toBe(true);
          const parent = yield* awaitResult(app.run(Invoice.poll(executionId)), 'Suspended');
          // The parent waits. It did not fail itself, so the child's completion can wake it.
          expect(parent._tag === 'Suspended' && parent.failed).not.toBe(true);

          yield* app.run(FlakyOrder.resume(orderId));
          expect(yield* awaitResult(app.run(Invoice.poll(executionId)), 'Complete')).toEqual(
            succeeded('paid on try 2'),
          );
        }));

      test('keeps an explicit resume that arrived behind an automatic wake while the run was still busy', (engine) =>
        Effect.gen(function* () {
          const isCleaningUp = yield* Deferred.make<void>();
          const finishCleanup = yield* Deferred.make<void>();
          let failures = 0;
          const workflows = FlakyOrder.toLayer(() =>
            Activity.make({
              name: 'fail',
              success: Schema.String,
              execute: Effect.suspend(() => {
                failures++;
                return Effect.die('boom');
              }),
            }).pipe(
              Effect.ensuring(Effect.andThen(Deferred.succeed(isCleaningUp, undefined), Deferred.await(finishCleanup))),
            ),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(FlakyOrder.execute({ id: 'a' }, { discard: true }));
          yield* Deferred.await(isCleaningUp);
          // An automatic wake alone would leave the failed run parked. The resume behind it must not be lost.
          yield* app.run(complete(Approved, FlakyOrder, executionId));
          yield* app.run(FlakyOrder.resume(executionId));
          expect((yield* storedExecution(engine, FlakyOrder, executionId))?.wake).toBe(WakeMode.EXPLICIT);
          expect(failures).toBe(1);

          yield* Deferred.succeed(finishCleanup, undefined);
          yield* eventually(
            Effect.sync(() => failures),
            (count) => count === 2,
          );
          yield* Effect.sleep(QUIET);
          expect(failures).toBe(2);
        }));
    });

    describe('finalizers and scopes', () => {
      /** A workflow that suspends twice and records what each run acquires, releases and finalizes. */
      function tracked() {
        const seen = {
          acquired: [] as Array<number>,
          released: [] as Array<number>,
          finalized: [] as Array<number>,
          bodyClosed: [] as Array<number>,
        };
        const workflows = Order.toLayer(() =>
          Effect.gen(function* () {
            const run = seen.acquired.length + 1;
            yield* Workflow.addFinalizer(() => Effect.sync(() => seen.finalized.push(run)));
            yield* Effect.addFinalizer(() => Effect.sync(() => seen.bodyClosed.push(run)));
            yield* Effect.acquireRelease(
              Effect.sync(() => seen.acquired.push(run)),
              () => Effect.sync(() => seen.released.push(run)),
            ).pipe(Workflow.provideScope);
            yield* DurableDeferred.await(Approved);
            yield* DurableDeferred.await(Packed);
            return 'done';
          }),
        );
        return { seen, workflows };
      }

      /** Waits until run `run` of a tracked workflow has ended as suspended. */
      function suspendedAfter(
        seen: { readonly bodyClosed: ReadonlyArray<number> },
        poll: Effect.Effect<Option.Option<Workflow.Result<string, Declined>>>,
        run: number,
      ) {
        return eventually(
          Effect.sync(() => seen.bodyClosed.length),
          (length) => length === run,
        ).pipe(Effect.andThen(awaitResult(poll, 'Suspended')));
      }

      test('releases what an activity holds when it suspends, and runs only the completing try’s workflow finalizer', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const workflows = Order.toLayer(() =>
            Activity.make({
              name: 'pack',
              success: Schema.String,
              execute: Effect.gen(function* () {
                yield* Workflow.addFinalizer(() => Effect.sync(() => log.push('finalized')));
                yield* Effect.acquireRelease(
                  Effect.sync(() => log.push('acquired')),
                  () => Effect.sync(() => log.push('released')),
                ).pipe(Workflow.provideScope);
                return yield* DurableDeferred.await(Approved);
              }),
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          expect(log).toEqual(['acquired', 'released']);
          yield* app.run(complete(Approved, Order, executionId, 'ok'));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
          expect(log).toEqual(['acquired', 'released', 'acquired', 'released', 'finalized']);
        }));

      test('releases what a run holds at each suspension, and runs only the completing run’s workflow finalizer', (engine) =>
        Effect.gen(function* () {
          const { seen, workflows } = tracked();
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          const poll = app.run(Order.poll(executionId));

          yield* suspendedAfter(seen, poll, 1);
          expect(seen).toEqual({ acquired: [1], released: [1], finalized: [], bodyClosed: [1] });

          yield* app.run(complete(Approved, Order, executionId));
          yield* suspendedAfter(seen, poll, 2);
          expect(seen).toEqual({ acquired: [1, 2], released: [1, 2], finalized: [], bodyClosed: [1, 2] });

          yield* app.run(complete(Packed, Order, executionId));
          expect(yield* awaitResult(poll, 'Complete')).toEqual(succeeded('done'));
          // Effect's in-memory engine keeps every run's scope to the end: released [3, 2, 1], finalized [3, 2, 1].
          expect(seen).toEqual({
            acquired: [1, 2, 3],
            released: [1, 2, 3],
            finalized: [3],
            bodyClosed: [1, 2, 3],
          });
        }));

      test('has nothing left to release, and runs no workflow finalizer, when the process stops while suspended', (engine) =>
        Effect.gen(function* () {
          const { seen, workflows } = tracked();
          const app = yield* startProcess(engineLayer(engine, workflows, { worker: QUICK_SHUTDOWN }));
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          const poll = client.run(Order.poll(executionId));
          yield* suspendedAfter(seen, poll, 1);
          yield* client.run(complete(Approved, Order, executionId));
          yield* suspendedAfter(seen, poll, 2);

          yield* app.stop;
          expect(seen).toEqual({ acquired: [1, 2], released: [1, 2], finalized: [], bodyClosed: [1, 2] });
          expect((yield* awaitResult(poll, 'Suspended'))._tag).toBe('Suspended');
        }));

      test('releases a run’s resources in the process that stops mid-activity, and leaves finalizers and compensations to the process that completes', (engine) =>
        Effect.gen(function* () {
          const events: Array<string> = [];
          const process = (label: string) =>
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* Workflow.addFinalizer((exit) =>
                    Effect.sync(() => events.push(`${label} finalizer ${outcomeOf(exit)}`)),
                  );
                  yield* Effect.acquireRelease(
                    Effect.sync(() => events.push(`${label} acquired`)),
                    (_, exit) => Effect.sync(() => events.push(`${label} released ${outcomeOf(exit)}`)),
                  ).pipe(Workflow.provideScope);
                  yield* Activity.make({
                    name: 'reserve',
                    execute: Effect.sync(() => events.push(`${label} reserve`)),
                  }).pipe(Order.withCompensation(() => Effect.sync(() => events.push(`${label} compensation`))));
                  yield* Activity.make({
                    name: 'slow',
                    execute: Effect.gen(function* () {
                      events.push(`${label} slow`);
                      yield* label === 'one' ? Effect.never : Effect.void;
                    }),
                  });
                  return `finished by ${label}`;
                }),
              ),
              { worker: QUICK_SHUTDOWN },
            );
          const one = yield* startProcess(process('one'));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* eventually(
            Effect.sync(() => events.includes('one slow')),
            isTrue,
          );
          yield* one.stop;
          expect(events).toEqual(['one acquired', 'one reserve', 'one slow', 'one released interrupt']);

          const two = yield* startProcess(process('two'));
          expect(yield* awaitResult(two.run(Order.poll(executionId)), 'Complete')).toEqual(
            succeeded('finished by two'),
          );
          expect(events.slice(4)).toEqual([
            'two acquired',
            'two slow',
            'two released success',
            'two finalizer success',
          ]);
        }));

      test('leaves a compensation recorded in a deferred to the next process when one stops while it compensates', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const Charged = DurableDeferred.make('charged', { success: Schema.String });
          const isCompensating = yield* Deferred.make<void>();
          const finish = yield* Deferred.make<void>();
          const process = (label: string) =>
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* step(log, 'charge').pipe(
                    Order.withCompensation(() => Effect.sync(() => log.push(`${label} refund`))),
                    DurableDeferred.into(Charged),
                  );
                  yield* step(log, 'ship').pipe(
                    Order.withCompensation(() =>
                      Effect.andThen(Deferred.succeed(isCompensating, undefined), Deferred.await(finish)),
                    ),
                  );
                  return yield* new Declined({ reason: 'lost' });
                }),
              ),
              { worker: QUICK_SHUTDOWN },
            );
          const one = yield* startProcess(process('one'));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* Deferred.await(isCompensating);
          const stopping = yield* Effect.forkScoped(one.stop);
          // The process gives its run up after the 50 ms of its shutdown timeout, in the middle of a compensation.
          yield* Effect.sleep('300 millis');
          yield* Deferred.succeed(finish, undefined);
          yield* Fiber.join(stopping);
          expect(log).toEqual(['charge', 'ship']);

          const two = yield* startProcess(process('two'));
          yield* awaitResult(two.run(Order.poll(executionId)), 'Complete');
          expect(log).toEqual(['charge', 'ship', 'two refund']);
        }));

      test('gives the workflow finalizer the exit the execution completes with', (engine) =>
        Effect.gen(function* () {
          const exits: Record<string, Exit.Exit<unknown, unknown>> = {};
          const workflows = Order.toLayer(({ id }) =>
            Effect.gen(function* () {
              yield* Workflow.addFinalizer((exit) =>
                Effect.sync(() => {
                  exits[id] = exit;
                }),
              );
              yield* durableSleep('think', '100 millis');
              return id === 'bad' ? yield* new Declined({ reason: 'no funds' }) : `done ${id}`;
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          expect(yield* app.run(Order.execute({ id: 'good' }))).toBe('done good');
          yield* Effect.flip(app.run(Order.execute({ id: 'bad' })));
          expect(exits['good']).toEqual(Exit.succeed('done good'));
          const failure = exits['bad'] ?? Exit.void;
          expect(outcomeOf(failure)).toBe('typed failure');
          expect(Exit.findErrorOption(failure)).toEqual(Option.some(new Declined({ reason: 'no funds' })));
        }));

      test('runs finalizers and compensations of the completing run together, last registered first', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              yield* Workflow.addFinalizer(() => Effect.sync(() => log.push('finalizer one')));
              yield* compensated(log, 'reserve');
              yield* durableSleep('think', '100 millis');
              yield* Workflow.addFinalizer(() => Effect.sync(() => log.push('finalizer two')));
              yield* compensated(log, 'charge');
              return yield* new Declined({ reason: 'no funds' });
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          yield* Effect.flip(app.run(Order.execute({ id: 'a' })));
          expect(log).toEqual(['reserve', 'charge', 'undo charge', 'finalizer two', 'undo reserve', 'finalizer one']);
        }));

      test('turns the result into a defect when the completing run’s workflow finalizer dies', (engine) =>
        Effect.gen(function* () {
          const finalized: Array<number> = [];
          let runs = 0;
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              const run = ++runs;
              yield* Workflow.addFinalizer(() =>
                Effect.suspend(() => {
                  finalized.push(run);
                  return run === 2 ? Effect.die(new Error('finalizer defect')) : Effect.void;
                }),
              );
              return yield* DurableDeferred.await(Approved);
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          yield* app.run(complete(Approved, Order, executionId));

          // The body succeeded, and the execution is never stored as a success.
          const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
          expect(outcomeOfResult(result)).toBe('defect');
          expect(Cause.pretty(causeOf(result))).toContain('finalizer defect');
          expect(outcomeOf(yield* Effect.exit(app.run(Order.execute({ id: 'a' }))))).toBe('defect');
          // Effect's in-memory engine would also run the first run's finalizer here: [2, 1].
          expect(finalized).toEqual([2]);
        }));

      test('completes as interrupted when a workflow finalizer interrupts, whatever the body did', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              runs++;
              yield* Workflow.addFinalizer(() => Effect.interrupt);
              return yield* new Declined({ reason: 'refused' });
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
          expect(outcomeOfResult(result)).toBe('interrupt');
          yield* Effect.sleep(QUIET);
          expect(runs).toBe(1);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('runs the compensations of a workflow that interrupts itself', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              yield* compensated(log, 'reserve');
              return yield* Effect.interrupt;
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
          expect(outcomeOfResult(result)).toBe('interrupt');
          expect(log).toEqual(['reserve', 'undo reserve']);
        }));
    });
  });
}
