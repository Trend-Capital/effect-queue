import { describe, expect, it } from '@effect/vitest';
import { Cause, Deferred, Duration, Effect, Exit, Fiber, Layer, Option, Schema } from 'effect';
import type { Scope } from 'effect';
import { Activity, DurableClock, DurableDeferred, Workflow, WorkflowEngine } from 'effect/workflow';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { QueueWorkflowEngineOptions } from '../../src/workflow/queue-workflow.engine.ts';
import { activityKey, EXECUTION_KEY } from '../../src/workflow/workflow-state.util.ts';
import { InterruptMode, WakeMode } from '../../src/workflow/workflow.type.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually, NO_JOBS } from '../support/job-test.util.ts';
import {
  awaitResult,
  countsOf,
  engineLayer,
  executionWritten,
  hookedBackend,
  isSuspendedCommit,
  startProcess,
  storedExecution,
  storedValue,
  storeDown,
  withBackend,
} from './workflow-test.util.ts';

/** Long enough for something that should not happen to have happened. */
const QUIET = '300 millis';
const QUICK_SHUTDOWN: QueueWorkflowEngineOptions['worker'] = {
  blockTimeout: '100 millis',
  stalledInterval: '100 millis',
  shutdownTimeout: '50 millis',
};

class PaymentDeclined extends Schema.TaggedError<PaymentDeclined>()('PaymentDeclined', { reason: Schema.String }) {}

const Order = Workflow.make('Order', {
  payload: { id: Schema.String },
  success: Schema.String,
  error: PaymentDeclined,
  idempotencyKey: ({ id }) => id,
});

/** An order that a failure parks instead of failing. */
const FlakyOrder = Order.annotate(Workflow.SuspendOnFailure, true);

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

/** The same `charge` activity in every process, recording which process really ran it. */
function chargeIn(log: Array<string>, label: string, id: string) {
  return Activity.make({
    name: 'charge',
    success: Schema.String,
    execute: Effect.sync(() => {
      log.push(`${label} charge`);
      return `charge-${id}`;
    }),
  });
}

/** A step whose compensation records `undo <the step's result>`. */
function compensated(log: Array<string>, name: string, result = name) {
  return step(log, name, result).pipe(Order.withCompensation((value) => Effect.sync(() => log.push(`undo ${value}`))));
}

/** A sleep that always goes through the engine, however short. */
function durableSleep(name: string, duration: Duration.Input) {
  return DurableClock.sleep({ name, duration, inMemoryThreshold: Duration.zero });
}

function causeOf(result: Workflow.Result<unknown, unknown>): Cause.Cause<unknown> | undefined {
  return result._tag === 'Complete' && Exit.isFailure(result.exit) ? result.exit.cause : undefined;
}

function isInterrupted(result: Workflow.Result<unknown, unknown>): boolean {
  const cause = causeOf(result);
  return cause !== undefined && Cause.hasInterruptsOnly(cause);
}

function interruptUnsafe(workflow: Workflow.Any, executionId: string) {
  return Effect.flatMap(Effect.service(WorkflowEngine.WorkflowEngine), (engine) =>
    engine.interruptUnsafe(workflow, executionId),
  );
}

function isTrue(value: boolean): boolean {
  return value;
}

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`interrupting a workflow on ${backendName}`, () => {
    function test(
      title: string,
      body: (engine: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
      timeout = 20_000,
    ) {
      it.live(title, () => runTest(backendLayer, body(uniqueQueueName('workflow'))), timeout);
    }

    describe('when the interrupt arrives', () => {
      test('before the first run: completes as interrupted without running an activity', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let runs = 0;
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              runs++;
              yield* compensated(log, 'charge');
              return yield* step(log, 'ship');
            }),
          );
          // Started and interrupted while no process runs workflows.
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* client.run(Order.interrupt(executionId));
          expect(Option.isNone(yield* client.run(Order.poll(executionId)))).toBe(true);

          const app = yield* startProcess(engineLayer(engine, workflows));
          expect(isInterrupted(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete'))).toBe(true);
          expect(log).toEqual([]);
          expect(runs).toBe(1);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('while it waits for a deferred: a caller waiting in execute is told it was interrupted', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              yield* compensated(log, 'charge');
              yield* DurableDeferred.await(Approved);
              return yield* step(log, 'ship');
            }),
          );
          yield* startProcess(engineLayer(engine, workflows));
          const client = yield* startProcess(engineLayer(engine));
          const caller = yield* Effect.forkScoped(client.run(Order.execute({ id: 'a' })));
          const executionId = yield* client.run(Order.executionId({ id: 'a' }));
          yield* awaitResult(client.run(Order.poll(executionId)), 'Suspended');

          yield* client.run(Order.interrupt(executionId));
          const exit = yield* Fiber.await(caller).pipe(Effect.timeout('10 seconds'));
          expect(Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)).toBe(true);
          expect(isInterrupted(yield* awaitResult(client.run(Order.poll(executionId)), 'Complete'))).toBe(true);
          expect(log).toEqual(['charge', 'undo charge']);
        }));

      test('while it sleeps: completes at once, and the timer that fires later starts nothing', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let runs = 0;
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              runs++;
              yield* compensated(log, 'charge');
              yield* durableSleep('cooling off', '500 millis');
              return yield* step(log, 'ship');
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual({
            ...NO_JOBS,
            delayed: 1,
          });

          yield* app.run(Order.interrupt(executionId));
          expect(isInterrupted(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete'))).toBe(true);
          expect(log).toEqual(['charge', 'undo charge']);
          const runsAtCompletion = runs;

          // The timer is not cancelled. When it fires it finds the execution complete.
          yield* eventually(countsOf(engine), (counts) => counts.delayed === 0 && counts.active === 0);
          yield* Effect.sleep(QUIET);
          expect(runs).toBe(runsAtCompletion);
          expect(log).toEqual(['charge', 'undo charge']);
          expect(yield* countsOf(engine)).toEqual(NO_JOBS);
        }));

      test('during an activity: lets it finish, stores its result, compensates it and starts nothing new', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const isCharging = yield* Deferred.make<void>();
          const finishCharging = yield* Deferred.make<void>();
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              yield* Activity.make({
                name: 'charge',
                success: Schema.String,
                execute: Effect.gen(function* () {
                  log.push('charge authorised');
                  yield* Deferred.succeed(isCharging, undefined);
                  yield* Deferred.await(finishCharging);
                  // The second half of the activity runs although the interrupt arrived during the first.
                  log.push('charge captured');
                  return 'charge-1';
                }),
              }).pipe(Order.withCompensation((chargeId) => Effect.sync(() => log.push(`refund ${chargeId}`))));
              return yield* step(log, 'ship');
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* Deferred.await(isCharging);
          yield* app.run(Order.interrupt(executionId));
          yield* Effect.sleep(QUIET);
          expect(Option.isNone(yield* app.run(Order.poll(executionId)))).toBe(true);
          expect(log).toEqual(['charge authorised']);

          yield* Deferred.succeed(finishCharging, undefined);
          expect(isInterrupted(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete'))).toBe(true);
          expect(log).toEqual(['charge authorised', 'charge captured', 'refund charge-1']);
          expect(yield* storedValue(engine, Order, executionId, activityKey('charge', 1))).toBeDefined();
          expect(yield* storedValue(engine, Order, executionId, activityKey('ship', 1))).toBeUndefined();
        }));

      test('during the last stretch of a run: lets a run that never suspends again finish with its result', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const isCharging = yield* Deferred.make<void>();
          const finishCharging = yield* Deferred.make<void>();
          const workflows = Order.toLayer(() =>
            Activity.make({
              name: 'charge',
              success: Schema.String,
              execute: Effect.gen(function* () {
                yield* Deferred.succeed(isCharging, undefined);
                yield* Deferred.await(finishCharging);
                return 'charge-1';
              }),
            }).pipe(Order.withCompensation((chargeId) => Effect.sync(() => log.push(`refund ${chargeId}`)))),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* Deferred.await(isCharging);
          yield* app.run(Order.interrupt(executionId));
          yield* Deferred.succeed(finishCharging, undefined);

          // A safe interrupt only takes effect where the run would suspend, and this run never does.
          expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('charge-1') }),
          );
          expect(log).toEqual([]);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('while an activity of it waits for a child: completes as interrupted, and the child goes on', (engine) =>
        Effect.gen(function* () {
          const workflows = Layer.mergeAll(
            Order.toLayer(({ id }) =>
              Activity.make({ name: 'await shipment', success: Schema.String, execute: Shipment.execute({ id }) }),
            ),
            Shipment.toLayer(() => DurableDeferred.await(Packed)),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          const shipmentId = yield* app.run(Shipment.executionId({ id: 'a' }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          yield* awaitResult(app.run(Shipment.poll(shipmentId)), 'Suspended');

          yield* app.run(Order.interrupt(executionId));
          expect(isInterrupted(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete'))).toBe(true);
          // The replay for the interrupt does not run the activity, so it never reaches the child to stop it.
          yield* Effect.sleep(QUIET);
          expect((yield* awaitResult(app.run(Shipment.poll(shipmentId)), 'Suspended'))._tag).toBe('Suspended');
          yield* app.run(complete(Packed, Shipment, shipmentId, 'packed'));
          expect(yield* awaitResult(app.run(Shipment.poll(shipmentId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('packed') }),
          );
        }));

      test('from the body itself, for one of its branches: the other branch and the workflow go on', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              const isSlowRunning = yield* Deferred.make<void>();
              const slow = yield* Activity.make({
                name: 'slow',
                execute: Effect.sync(() => log.push('slow started')).pipe(
                  Effect.andThen(Deferred.succeed(isSlowRunning, undefined)),
                  Effect.andThen(Effect.never),
                ),
              }).pipe(Effect.forkChild({ startImmediately: true }));
              const quick = yield* step(log, 'quick').pipe(Effect.forkChild({ startImmediately: true }));
              const result = yield* Fiber.join(quick);
              // On a replay `quick` is read from the store, and could be back before `slow` has begun.
              yield* Deferred.await(isSlowRunning);
              yield* Fiber.interrupt(slow);
              // The replay after this sleep takes the same path: the branch it cut short has no stored result.
              yield* durableSleep('settle', '100 millis');
              return result;
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('quick');
          // The two branches start side by side, in either order. `quick` runs once; `slow` starts again on the replay.
          expect(log.toSorted()).toEqual(['quick', 'slow started', 'slow started']);
          const executionId = yield* app.run(Order.executionId({ id: 'a' }));
          expect(yield* storedValue(engine, Order, executionId, activityKey('slow', 1))).toBeUndefined();
        }));

      for (const how of ['interrupt', 'interruptUnsafe'] as const) {
        test(`while it compensates a failure: ${how} runs no compensation twice`, (engine) =>
          Effect.gen(function* () {
            const log: Array<string> = [];
            let runs = 0;
            const isCompensating = yield* Deferred.make<void>();
            const finishCompensating = yield* Deferred.make<void>();
            const workflows = Order.toLayer(() =>
              Effect.gen(function* () {
                runs++;
                yield* step(log, 'charge').pipe(
                  Order.withCompensation(() =>
                    Effect.gen(function* () {
                      log.push('refund started');
                      yield* Deferred.succeed(isCompensating, undefined);
                      yield* Deferred.await(finishCompensating);
                      log.push('refund finished');
                    }),
                  ),
                );
                return yield* new PaymentDeclined({ reason: 'no funds' });
              }),
            );
            const app = yield* startProcess(engineLayer(engine, workflows));
            const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
            yield* Deferred.await(isCompensating);
            // An unsafe interrupt waits for the run it stops, which is busy compensating.
            const interrupting = yield* Effect.forkScoped(
              app.run(how === 'interrupt' ? Order.interrupt(executionId) : interruptUnsafe(Order, executionId)),
            );
            yield* Effect.sleep(QUIET);
            expect(log).toEqual(['charge', 'refund started']);
            yield* Deferred.succeed(finishCompensating, undefined);
            yield* Fiber.join(interrupting);

            const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
            // A safe interrupt is too late to change the outcome. An unsafe one makes it the outcome.
            expect(result).toEqual(
              how === 'interrupt'
                ? new Workflow.Complete({ exit: Exit.fail(new PaymentDeclined({ reason: 'no funds' })) })
                : expect.objectContaining({ _tag: 'Complete' }),
            );
            expect(isInterrupted(result)).toBe(how === 'interruptUnsafe');
            yield* Effect.sleep(QUIET);
            expect(log).toEqual(['charge', 'refund started', 'refund finished']);
            expect(runs).toBe(1);
            expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
          }));
      }

      test('twice: completes once and compensates once', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              yield* compensated(log, 'charge');
              return yield* DurableDeferred.await(Approved);
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');

          yield* Effect.all(
            [
              app.run(Order.interrupt(executionId)),
              client.run(Order.interrupt(executionId)),
              app.run(Order.interrupt(executionId)),
            ],
            { concurrency: 'unbounded' },
          );
          const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
          expect(isInterrupted(result)).toBe(true);

          // Already interrupted: asking again, resuming it or completing what it waited for does nothing.
          yield* client.run(Order.interrupt(executionId));
          yield* client.run(interruptUnsafe(Order, executionId));
          yield* client.run(Order.resume(executionId));
          yield* client.run(complete(Approved, Order, executionId));
          yield* Effect.sleep(QUIET);
          expect(yield* app.run(Order.poll(executionId))).toEqual(Option.some(result));
          expect(log).toEqual(['charge', 'undo charge']);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('after it completed: changes nothing', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const workflows = Order.toLayer(() => compensated(log, 'charge'));
          const app = yield* startProcess(engineLayer(engine, workflows));
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('charge');
          const executionId = yield* app.run(Order.executionId({ id: 'a' }));
          const before = yield* storedExecution(engine, Order, executionId);

          yield* app.run(Order.interrupt(executionId));
          yield* app.run(interruptUnsafe(Order, executionId));
          yield* Effect.sleep(QUIET);
          expect(yield* storedExecution(engine, Order, executionId)).toEqual(before);
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('charge');
          expect(log).toEqual(['charge']);
          expect(yield* countsOf(engine)).toEqual(NO_JOBS);
        }));

      test('for an execution that never existed: creates nothing', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => Effect.sync(() => `run ${++runs}`)),
            ),
          );
          const executionId = yield* app.run(Order.executionId({ id: 'a' }));
          yield* app.run(Order.interrupt(executionId));
          yield* app.run(interruptUnsafe(Order, executionId));
          yield* Effect.sleep(QUIET);
          expect(yield* storedExecution(engine, Order, executionId)).toBeUndefined();
          expect(yield* countsOf(engine)).toEqual(NO_JOBS);
          // The interrupt was for nothing, so it does not wait for an execution that starts later.
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('run 1');
        }));
    });

    describe('compensation', () => {
      for (const ending of ['fails', 'is interrupted'] as const) {
        test(`runs in reverse order with each step's result and the cause, when the workflow ${ending}`, (engine) =>
          Effect.gen(function* () {
            const log: Array<string> = [];
            const causes: Array<Cause.Cause<unknown>> = [];
            const undoable = (name: string) =>
              step(log, name, `${name}-1`).pipe(
                Order.withCompensation((value, cause) =>
                  Effect.sync(() => {
                    log.push(`undo ${value}`);
                    causes.push(cause);
                  }),
                ),
              );
            const workflows = Order.toLayer(() =>
              Effect.gen(function* () {
                yield* undoable('reserve');
                yield* undoable('charge');
                // The steps before this sleep are compensated from their stored results, the one after it from its run.
                yield* durableSleep('settle', '100 millis');
                yield* undoable('label');
                if (ending === 'fails') {
                  return yield* new PaymentDeclined({ reason: 'chargeback' });
                }
                return yield* DurableDeferred.await(Approved);
              }),
            );
            const app = yield* startProcess(engineLayer(engine, workflows));
            const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
            if (ending === 'is interrupted') {
              yield* eventually(
                Effect.sync(() => log.includes('label')),
                isTrue,
              );
              yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
              expect(log).toEqual(['reserve', 'charge', 'label']);
              yield* app.run(Order.interrupt(executionId));
            }
            const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
            expect(log).toEqual(['reserve', 'charge', 'label', 'undo label-1', 'undo charge-1', 'undo reserve-1']);
            expect(causes).toHaveLength(3);
            if (ending === 'fails') {
              expect(result).toEqual(
                new Workflow.Complete({ exit: Exit.fail(new PaymentDeclined({ reason: 'chargeback' })) }),
              );
              expect(causes.map((cause) => Cause.squash(cause))).toEqual(
                Array.from({ length: 3 }, () => new PaymentDeclined({ reason: 'chargeback' })),
              );
            } else {
              expect(isInterrupted(result)).toBe(true);
              expect(causes.map((cause) => Cause.hasInterruptsOnly(cause))).toEqual([true, true, true]);
            }
          }));
      }

      test('does not run when the workflow succeeds, nor when it suspends on the way', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              yield* compensated(log, 'reserve');
              yield* durableSleep('settle', '100 millis');
              yield* compensated(log, 'charge');
              yield* DurableDeferred.await(Approved);
              return 'shipped';
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* eventually(
            Effect.sync(() => log.includes('charge')),
            isTrue,
          );
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          yield* app.run(complete(Approved, Order, executionId));
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('shipped');
          expect(log).toEqual(['reserve', 'charge']);
        }));

      test('covers only the steps that finished: not the one that failed, nor those after it', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              yield* compensated(log, 'reserve');
              yield* Activity.make({
                name: 'charge',
                success: Schema.String,
                error: PaymentDeclined,
                execute: Effect.suspend(() => {
                  log.push('charge');
                  return Effect.fail(new PaymentDeclined({ reason: 'no funds' }));
                }),
              }).pipe(Order.withCompensation(() => Effect.sync(() => log.push('undo charge'))));
              return yield* compensated(log, 'ship');
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const error = yield* Effect.flip(app.run(Order.execute({ id: 'a' })));
          // The caller gets the typed error itself, after the compensation ran.
          expect(error).toBeInstanceOf(PaymentDeclined);
          expect(error.reason).toBe('no funds');
          expect(log).toEqual(['reserve', 'charge', 'undo reserve']);
        }));

      test('runs the others when one of several dies, and the result carries its defect', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              yield* compensated(log, 'reserve');
              yield* step(log, 'charge').pipe(
                Order.withCompensation(() =>
                  Effect.suspend(() => {
                    log.push('undo charge');
                    return Effect.die(new Error('refund refused'));
                  }),
                ),
              );
              yield* compensated(log, 'label');
              return yield* new PaymentDeclined({ reason: 'chargeback' });
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
          expect(log).toEqual(['reserve', 'charge', 'label', 'undo label', 'undo charge', 'undo reserve']);
          const cause = causeOf(result) ?? Cause.empty;
          expect(Cause.hasDies(cause)).toBe(true);
          expect(Cause.pretty(cause)).toContain('refund refused');
          // The failure that set the compensations off is still there.
          expect(Cause.findErrorOption(cause)).toEqual(Option.some(new PaymentDeclined({ reason: 'chargeback' })));
        }));

      for (const ending of ['fails', 'is interrupted'] as const) {
        test(`can take its time and run an activity of its own, when the workflow ${ending}`, (engine) =>
          Effect.gen(function* () {
            const log: Array<string> = [];
            const workflows = Order.toLayer(() =>
              Effect.gen(function* () {
                yield* step(log, 'charge').pipe(
                  Order.withCompensation(() =>
                    Effect.gen(function* () {
                      yield* Effect.sleep('150 millis');
                      const refundId = yield* step(log, 'refund', 'refund-1');
                      log.push(`refunded ${refundId}`);
                    }),
                  ),
                );
                if (ending === 'fails') {
                  return yield* new PaymentDeclined({ reason: 'chargeback' });
                }
                return yield* DurableDeferred.await(Approved);
              }),
            );
            const app = yield* startProcess(engineLayer(engine, workflows));
            const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
            if (ending === 'is interrupted') {
              yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
              yield* app.run(Order.interrupt(executionId));
            }
            const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
            expect(isInterrupted(result)).toBe(ending === 'is interrupted');
            // The execution is not complete until its compensation is.
            expect(log).toEqual(['charge', 'refund', 'refunded refund-1']);
            expect(yield* storedValue(engine, Order, executionId, activityKey('refund', 1))).toBeDefined();
          }));
      }

      /** A workflow whose compensation waits on a durable timer half way through. */
      function refundThatClears(log: Array<string>, ending: 'fails' | 'is interrupted') {
        return Order.toLayer(() =>
          Effect.gen(function* () {
            yield* step(log, 'charge').pipe(
              Order.withCompensation(() =>
                Effect.gen(function* () {
                  log.push('refund requested');
                  yield* durableSleep('refund clears', '200 millis');
                  log.push('refund cleared');
                }),
              ),
            );
            if (ending === 'fails') {
              return yield* new PaymentDeclined({ reason: 'chargeback' });
            }
            return yield* DurableDeferred.await(Approved);
          }),
        );
      }

      test('can sleep durably when the workflow fails: the run suspends in it, and a replay finishes it', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const app = yield* startProcess(engineLayer(engine, refundThatClears(log, 'fails')));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.fail(new PaymentDeclined({ reason: 'chargeback' })) }),
          );
          // What the compensation does before its sleep is done again by the replay.
          expect(log).toEqual(['charge', 'refund requested', 'refund requested', 'refund cleared']);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('can sleep durably when the workflow is interrupted: the run suspends in it, and a replay finishes it', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const app = yield* startProcess(engineLayer(engine, refundThatClears(log, 'is interrupted')));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          yield* app.run(Order.interrupt(executionId));
          // Not complete while its compensation waits: the result only appears with the refund cleared.
          expect(isInterrupted(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete'))).toBe(true);
          expect(log).toEqual(['charge', 'refund requested', 'refund requested', 'refund cleared']);
          yield* Effect.sleep(QUIET);
          expect(log).toEqual(['charge', 'refund requested', 'refund requested', 'refund cleared']);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      for (const ending of ['fails', 'is interrupted'] as const) {
        test(`holds up the ones after it while it sleeps, when the workflow ${ending}`, (engine) =>
          Effect.gen(function* () {
            const log: Array<string> = [];
            const Labelled = DurableDeferred.make('labelled', { success: Schema.String });
            /** A step whose compensation sleeps before it is done. */
            const slowlyCompensated = (name: string) =>
              step(log, name).pipe(
                Order.withCompensation(() =>
                  Effect.andThen(
                    durableSleep(`undo ${name}`, '50 millis'),
                    Effect.sync(() => log.push(`undo ${name}`)),
                  ),
                ),
              );
            const workflows = Order.toLayer(() =>
              Effect.gen(function* () {
                yield* compensated(log, 'charge');
                yield* slowlyCompensated('label').pipe(DurableDeferred.into(Labelled));
                yield* compensated(log, 'pack');
                yield* slowlyCompensated('ship');
                if (ending === 'fails') {
                  return yield* new PaymentDeclined({ reason: 'chargeback' });
                }
                return yield* DurableDeferred.await(Approved);
              }),
            );
            const app = yield* startProcess(engineLayer(engine, workflows));
            const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
            if (ending === 'is interrupted') {
              yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
              yield* app.run(Order.interrupt(executionId));
            }
            const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
            expect(isInterrupted(result)).toBe(ending === 'is interrupted');
            const undone = log.slice(4);
            // Those before a wait run again in the replay that ends it. None runs ahead of its turn.
            expect([...new Set(undone)]).toEqual(['undo ship', 'undo pack', 'undo label', 'undo charge']);
            expect(undone.filter((entry) => entry === 'undo charge')).toHaveLength(1);
          }));
      }

      for (const how of ['interrupt', 'interruptUnsafe'] as const) {
        test(`goes on with an activity after it slept, though ${how} came while it did`, (engine) =>
          Effect.gen(function* () {
            const log: Array<string> = [];
            const workflows = Order.toLayer(() =>
              Effect.gen(function* () {
                yield* step(log, 'charge').pipe(
                  Order.withCompensation(() =>
                    Effect.andThen(DurableDeferred.await(Approved), Effect.asVoid(step(log, 'refund'))),
                  ),
                );
                return yield* new PaymentDeclined({ reason: 'chargeback' });
              }),
            );
            const app = yield* startProcess(engineLayer(engine, workflows));
            const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
            yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
            yield* app.run(how === 'interrupt' ? Order.interrupt(executionId) : interruptUnsafe(Order, executionId));
            yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
            yield* app.run(complete(Approved, Order, executionId));
            const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
            expect(result).toEqual(
              new Workflow.Complete({ exit: Exit.fail(new PaymentDeclined({ reason: 'chargeback' })) }),
            );
            expect(log).toEqual(['charge', 'refund']);
          }));
      }

      test('can run an activity when the step it undoes was recorded in a deferred', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const Charged = DurableDeferred.make('charged', { success: Schema.String });
          const workflows = Order.toLayer(() =>
            step(log, 'charge').pipe(
              Order.withCompensation(() => Effect.asVoid(step(log, 'refund'))),
              DurableDeferred.into(Charged),
              Effect.andThen(DurableDeferred.await(Approved)),
            ),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          yield* app.run(Order.interrupt(executionId));
          expect(isInterrupted(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete'))).toBe(true);
          expect(log).toEqual(['charge', 'refund']);
        }));

      test('runs for the earlier steps when a later activity times out, and the workflow fails with the timeout', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              yield* compensated(log, 'reserve');
              return yield* Activity.make({
                name: 'charge',
                success: Schema.String,
                error: PaymentDeclined,
                execute: Effect.never.pipe(
                  Effect.timeoutOrElse({
                    duration: '150 millis',
                    orElse: () => Effect.fail(new PaymentDeclined({ reason: 'timed out' })),
                  }),
                ),
              });
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const error = yield* Effect.flip(app.run(Order.execute({ id: 'a' })));
          expect(error).toEqual(new PaymentDeclined({ reason: 'timed out' }));
          expect(log).toEqual(['reserve', 'undo reserve']);
        }));

      test('is rebuilt from stored results by the process that completes an interrupt recorded while none was up', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const process = (label: string) =>
            engineLayer(
              engine,
              Order.toLayer(({ id }) =>
                Effect.gen(function* () {
                  yield* chargeIn(log, label, id).pipe(
                    Order.withCompensation((chargeId) => Effect.sync(() => log.push(`${label} refund ${chargeId}`))),
                  );
                  return yield* DurableDeferred.await(Approved);
                }),
              ),
              { worker: QUICK_SHUTDOWN },
            );
          const one = yield* startProcess(process('one'));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(one.run(Order.poll(executionId)), 'Suspended');
          yield* one.stop;

          const client = yield* startProcess(engineLayer(engine));
          yield* client.run(Order.interrupt(executionId));
          // The interrupt is stored with the run that will apply it; until then the execution has no result to show.
          const pending = yield* storedExecution(engine, Order, executionId);
          expect(pending?.interrupt).toBe(InterruptMode.SAFE);
          expect(pending?.wake).toBe(WakeMode.EXPLICIT);
          expect(Option.isNone(yield* client.run(Order.poll(executionId)))).toBe(true);
          yield* client.stop;
          expect(log).toEqual(['one charge']);

          const two = yield* startProcess(process('two'));
          expect(isInterrupted(yield* awaitResult(two.run(Order.poll(executionId)), 'Complete'))).toBe(true);
          expect(log).toEqual(['one charge', 'two refund charge-a']);
        }));

      test('runs once, in the process that fails the workflow, for a step that another process performed', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const process = (label: string) =>
            engineLayer(
              engine,
              Order.toLayer(({ id }) =>
                Effect.gen(function* () {
                  yield* chargeIn(log, label, id).pipe(
                    Order.withCompensation((chargeId) => Effect.sync(() => log.push(`${label} refund ${chargeId}`))),
                  );
                  const reason = yield* DurableDeferred.await(Approved);
                  return yield* new PaymentDeclined({ reason });
                }),
              ),
              { worker: QUICK_SHUTDOWN },
            );
          const one = yield* startProcess(process('one'));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(one.run(Order.poll(executionId)), 'Suspended');
          yield* one.stop;

          const two = yield* startProcess(process('two'));
          yield* two.run(complete(Approved, Order, executionId, 'rejected'));
          expect(yield* awaitResult(two.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.fail(new PaymentDeclined({ reason: 'rejected' })) }),
          );
          expect(log).toEqual(['one charge', 'two refund charge-a']);
        }));

      test('runs in the next process when the one that took a safe interrupt stops mid-activity', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const process = (label: string) =>
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* step(log, 'reserve').pipe(
                    Order.withCompensation(() => Effect.sync(() => log.push(`${label} undo reserve`))),
                  );
                  yield* Activity.make({
                    name: 'slow',
                    execute: Effect.gen(function* () {
                      log.push(`${label} slow`);
                      yield* label === 'one' ? Effect.never : Effect.void;
                    }),
                  });
                  return 'finished';
                }),
              ),
              { worker: QUICK_SHUTDOWN },
            );
          const one = yield* startProcess(process('one'));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* eventually(
            Effect.sync(() => log.includes('one slow')),
            isTrue,
          );
          yield* one.run(Order.interrupt(executionId));
          yield* one.stop;
          expect(log).toEqual(['reserve', 'one slow']);

          const two = yield* startProcess(process('two'));
          expect(isInterrupted(yield* awaitResult(two.run(Order.poll(executionId)), 'Complete'))).toBe(true);
          // The interrupted activity is not started again; what was done before it is undone.
          expect(log).toEqual(['reserve', 'one slow', 'two undo reserve']);
        }));

      test('runs when a workflow parked by a failure is interrupted, without trying the failed activity again', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let attempts = 0;
          const workflows = FlakyOrder.toLayer(() =>
            Effect.gen(function* () {
              yield* compensated(log, 'reserve');
              return yield* Activity.make({
                name: 'charge',
                success: Schema.String,
                execute: Effect.suspend(() => {
                  attempts++;
                  return Effect.die('boom');
                }),
              });
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(FlakyOrder.execute({ id: 'a' }, { discard: true }));
          const parked = yield* awaitResult(app.run(FlakyOrder.poll(executionId)), 'Suspended');
          expect(parked._tag === 'Suspended' && parked.failed).toBe(true);
          expect(log).toEqual(['reserve']);

          yield* app.run(FlakyOrder.interrupt(executionId));
          const result = yield* awaitResult(app.run(FlakyOrder.poll(executionId)), 'Complete');
          expect(isInterrupted(result)).toBe(true);
          expect(attempts).toBe(1);
          expect(log).toEqual(['reserve', 'undo reserve']);
        }));
    });

    describe('interruptUnsafe', () => {
      test('stops a suspended execution, tells its caller, and still compensates', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              yield* compensated(log, 'charge');
              return yield* DurableDeferred.await(Approved);
            }),
          );
          yield* startProcess(engineLayer(engine, workflows));
          const client = yield* startProcess(engineLayer(engine));
          const caller = yield* Effect.forkScoped(client.run(Order.execute({ id: 'a' })));
          const executionId = yield* client.run(Order.executionId({ id: 'a' }));
          yield* awaitResult(client.run(Order.poll(executionId)), 'Suspended');

          yield* client.run(interruptUnsafe(Order, executionId));
          const exit = yield* Fiber.await(caller).pipe(Effect.timeout('10 seconds'));
          expect(Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)).toBe(true);
          expect(isInterrupted(yield* awaitResult(client.run(Order.poll(executionId)), 'Complete'))).toBe(true);
          expect(log).toEqual(['charge', 'undo charge']);
        }));

      test("cuts a later activity short, compensates the earlier step once and runs the last run's finalizer", (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const finalizerExits: Array<Exit.Exit<unknown, unknown>> = [];
          const compensationCauses: Array<Cause.Cause<unknown>> = [];
          const isSecondRunning = yield* Deferred.make<void>();
          let runs = 0;
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              runs++;
              yield* Workflow.addFinalizer((exit) => Effect.sync(() => finalizerExits.push(exit)));
              yield* step(log, 'first').pipe(
                Order.withCompensation((_, cause) => Effect.sync(() => compensationCauses.push(cause))),
              );
              yield* DurableDeferred.await(Approved);
              yield* Activity.make({
                name: 'second',
                execute: Effect.gen(function* () {
                  log.push('second');
                  yield* Deferred.succeed(isSecondRunning, undefined);
                  return yield* Effect.never;
                }),
              });
              return yield* step(log, 'third');
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          yield* app.run(complete(Approved, Order, executionId));
          yield* Deferred.await(isSecondRunning);

          yield* app.run(interruptUnsafe(Order, executionId));
          expect(isInterrupted(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete'))).toBe(true);
          expect(log).toEqual(['first', 'second']);
          expect(compensationCauses.map((cause) => Cause.hasInterruptsOnly(cause))).toEqual([true]);
          // Effect's in-memory engine runs one finalizer per run here. The run that suspended skipped its own.
          expect(runs).toBe(2);
          expect(finalizerExits.map((exit) => Exit.hasInterrupts(exit))).toEqual([true]);
          expect(yield* storedValue(engine, Order, executionId, activityKey('second', 1))).toBeUndefined();
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('after a timer woke a replay of a run that was still busy: compensates once, finalizes the last run', (engine) =>
        Effect.gen(function* () {
          const registered: Array<number> = [];
          const finalized: Array<number> = [];
          const isWaiting = yield* Deferred.make<void>();
          let compensations = 0;
          let wokeInRun = 0;
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              const run = registered.length + 1;
              registered.push(run);
              yield* Workflow.addFinalizer(() => Effect.sync(() => finalized.push(run)));
              yield* Effect.void.pipe(Order.withCompensation(() => Effect.sync(() => compensations++)));
              yield* Effect.all(
                [
                  Activity.make({
                    name: 'waiting',
                    execute: Effect.andThen(Deferred.succeed(isWaiting, undefined), Effect.never),
                  }),
                  Effect.gen(function* () {
                    yield* Deferred.await(isWaiting);
                    yield* durableSleep('wake', '50 millis');
                    wokeInRun = run;
                  }),
                ],
                { concurrency: 'unbounded', discard: true },
              );
              return 'never';
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* eventually(
            Effect.sync(() => wokeInRun),
            (run) => run > 0,
          );
          // The timer's wake cut the first run's activity short, and the replay is busy in it again.
          expect(wokeInRun).toBeGreaterThan(1);
          expect(finalized).toEqual([]);
          expect(compensations).toBe(0);

          yield* app.run(interruptUnsafe(Order, executionId));
          expect(isInterrupted(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete'))).toBe(true);
          expect(compensations).toBe(1);
          // Effect's in-memory engine finalizes every run it registered; here only the last one does.
          expect(finalized).toEqual([registered.length]);
        }));

      test('completes a run stuck in a promise that never settles', (engine) =>
        Effect.gen(function* () {
          let isStuck = false;
          const workflows = Order.toLayer(() =>
            Activity.make({
              name: 'stuck',
              success: Schema.String,
              execute: Effect.promise(async () => {
                isStuck = true;
                return await new Promise<string>(() => undefined);
              }),
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* eventually(
            Effect.sync(() => isStuck),
            isTrue,
          );
          yield* app.run(interruptUnsafe(Order, executionId));
          expect(isInterrupted(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete'))).toBe(true);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('compensates every finished step when it stops a replay that is still on its way through them', (engine) =>
        Effect.gen(function* () {
          const STEPS = 100;
          const log: Array<string> = [];
          let undone = 0;
          const isReading = yield* Deferred.make<void>();
          const letGo = yield* Deferred.make<void>();
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              for (let i = 0; i < STEPS; i++) {
                yield* step(log, `step ${i}`).pipe(Order.withCompensation(() => Effect.sync(() => undone++)));
              }
              yield* DurableDeferred.await(Approved);
              return yield* Effect.never;
            }),
          );
          const backend = yield* hookedBackend({
            beforeGetStateGroup: () => Effect.andThen(Deferred.succeed(isReading, undefined), Deferred.await(letGo)),
          });
          const app = yield* startProcess(withBackend(engineLayer(engine, workflows), backend));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          yield* app.run(complete(Approved, Order, executionId));
          yield* Deferred.await(isReading);
          yield* app.run(interruptUnsafe(Order, executionId));
          yield* Deferred.succeed(letGo, undefined);
          expect(isInterrupted(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete'))).toBe(true);
          expect(log).toHaveLength(STEPS);
          expect(undone).toBe(STEPS);
        }));

      for (const ending of ['fails', 'is interrupted'] as const) {
        test(`lets the activity of a compensation finish, after the workflow ${ending}`, (engine) =>
          Effect.gen(function* () {
            const log: Array<string> = [];
            const isRefunding = yield* Deferred.make<void>();
            const finish = yield* Deferred.make<void>();
            const refund = Activity.make({
              name: 'refund',
              execute: Effect.gen(function* () {
                yield* Deferred.succeed(isRefunding, undefined);
                yield* Deferred.await(finish);
                log.push('refunded');
              }),
            });
            const workflows = Order.toLayer(() =>
              Effect.gen(function* () {
                yield* step(log, 'charge').pipe(Order.withCompensation(() => refund));
                if (ending === 'fails') {
                  return yield* new PaymentDeclined({ reason: 'chargeback' });
                }
                return yield* DurableDeferred.await(Approved);
              }),
            );
            const app = yield* startProcess(engineLayer(engine, workflows));
            const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
            if (ending === 'is interrupted') {
              yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
              yield* app.run(Order.interrupt(executionId));
            }
            yield* Deferred.await(isRefunding);
            const interrupting = yield* Effect.forkScoped(app.run(interruptUnsafe(Order, executionId)));
            yield* Effect.sleep(QUIET);
            yield* Deferred.succeed(finish, undefined);
            yield* Fiber.join(interrupting);
            expect(isInterrupted(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete'))).toBe(true);
            expect(log).toEqual(['charge', 'refunded']);
          }));
      }

      test('waits for an activity that cannot be interrupted, then completes as interrupted', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const isRunning = yield* Deferred.make<void>();
          const finish = yield* Deferred.make<void>();
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              yield* Activity.make({
                name: 'transfer',
                execute: Effect.uninterruptible(
                  Effect.gen(function* () {
                    yield* Deferred.succeed(isRunning, undefined);
                    yield* Deferred.await(finish);
                    log.push('transferred');
                  }),
                ),
              });
              return yield* step(log, 'next');
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* Deferred.await(isRunning);
          const interrupting = yield* Effect.forkScoped(app.run(interruptUnsafe(Order, executionId)));
          yield* Effect.sleep(QUIET);
          expect(interrupting.pollUnsafe()).toBeUndefined();
          expect(Option.isNone(yield* app.run(Order.poll(executionId)))).toBe(true);

          yield* Deferred.succeed(finish, undefined);
          yield* Fiber.join(interrupting);
          expect(isInterrupted(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete'))).toBe(true);
          expect(log).toEqual(['transferred']);
        }));

      test('from another process: the run ends as interrupted when it finishes, though it would have succeeded', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const isRunning = yield* Deferred.make<void>();
          const finish = yield* Deferred.make<void>();
          const workflows = Order.toLayer(() =>
            Activity.make({
              name: 'charge',
              success: Schema.String,
              execute: Effect.gen(function* () {
                yield* Deferred.succeed(isRunning, undefined);
                yield* Deferred.await(finish);
                log.push('charged');
                return 'charge-1';
              }),
            }).pipe(Order.withCompensation((chargeId) => Effect.sync(() => log.push(`refund ${chargeId}`)))),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* Deferred.await(isRunning);

          yield* client.run(interruptUnsafe(Order, executionId));
          // A safe interrupt afterwards does not soften the unsafe one.
          yield* client.run(Order.interrupt(executionId));
          expect((yield* storedExecution(engine, Order, executionId))?.interrupt).toBe(InterruptMode.UNSAFE);
          // Only the process that performs a run can stop it at once.
          yield* Effect.sleep(QUIET);
          expect(Option.isNone(yield* client.run(Order.poll(executionId)))).toBe(true);
          expect(log).toEqual([]);

          yield* Deferred.succeed(finish, undefined);
          expect(isInterrupted(yield* awaitResult(client.run(Order.poll(executionId)), 'Complete'))).toBe(true);
          expect(log).toEqual(['charged', 'refund charge-1']);
        }));
    });
  });
}

describe('interrupting a workflow while a write is held or a read fails', () => {
  function test(title: string, body: (engine: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
    it.live(title, () => runTest(MemoryBackend.layer, body(uniqueQueueName('workflow'))), 20_000);
  }

  test('does not lose an interrupt that arrives while a replay stores that it suspended', (engine) =>
    Effect.gen(function* () {
      const isHeld = yield* Deferred.make<void>();
      const letGo = yield* Deferred.make<void>();
      const workflows = Order.toLayer(() =>
        Effect.andThen(DurableDeferred.await(Approved), DurableDeferred.await(Packed)),
      );
      let suspensions = 0;
      const backend = yield* hookedBackend({
        // The first run's suspension goes through. The replay's is held.
        beforePutState: (call) =>
          isSuspendedCommit(call) && ++suspensions === 2
            ? Effect.andThen(Deferred.succeed(isHeld, undefined), Deferred.await(letGo))
            : Effect.void,
      });
      const app = yield* startProcess(withBackend(engineLayer(engine, workflows), backend));
      const client = yield* startProcess(engineLayer(engine));
      const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
      yield* awaitResult(client.run(Order.poll(executionId)), 'Suspended');

      yield* client.run(complete(Approved, Order, executionId));
      yield* Deferred.await(isHeld);
      yield* client.run(Order.interrupt(executionId));
      yield* Effect.sleep(QUIET);
      yield* Deferred.succeed(letGo, undefined);
      expect(isInterrupted(yield* awaitResult(client.run(Order.poll(executionId)), 'Complete'))).toBe(true);
    }));

  test('does not lose an interrupt that arrives, after a wake, while a failure is being stored as a suspension', (engine) =>
    Effect.gen(function* () {
      const isHeld = yield* Deferred.make<void>();
      const letGo = yield* Deferred.make<void>();
      let failures = 0;
      const workflows = FlakyOrder.toLayer(() =>
        Effect.all(
          [
            Activity.make({ name: 'await approval', execute: Effect.asVoid(DurableDeferred.await(Approved)) }),
            Activity.make({
              name: 'fail',
              execute: Effect.suspend(() => {
                failures++;
                return Effect.die('boom');
              }),
            }),
          ],
          { concurrency: 'unbounded', discard: true },
        ).pipe(Effect.as('done')),
      );
      let holds = 0;
      const backend = yield* hookedBackend({
        beforePutState: (call) =>
          Reflect.get(Object(executionWritten(call)?.result), 'failed') === true && holds++ === 0
            ? Effect.andThen(Deferred.succeed(isHeld, undefined), Deferred.await(letGo))
            : Effect.void,
      });
      const app = yield* startProcess(withBackend(engineLayer(engine, workflows), backend));
      const client = yield* startProcess(engineLayer(engine));
      const executionId = yield* app.run(FlakyOrder.execute({ id: 'a' }, { discard: true }));
      yield* Deferred.await(isHeld);

      // A wake the failed run would ignore, then the interrupt, both while its result is on the way to the store.
      yield* client.run(complete(Approved, FlakyOrder, executionId));
      expect((yield* storedExecution(engine, FlakyOrder, executionId))?.wake).toBe(WakeMode.AUTOMATIC);
      yield* client.run(FlakyOrder.interrupt(executionId));
      yield* Effect.sleep(QUIET);
      yield* Deferred.succeed(letGo, undefined);

      expect(isInterrupted(yield* awaitResult(client.run(FlakyOrder.poll(executionId)), 'Complete'))).toBe(true);
      expect(failures).toBe(1);
    }));

  for (const lookup of ['the stored activity result', 'the interrupt'] as const) {
    test(`applies a stored interrupt in a fresh process whose first read of ${lookup} fails`, (engine) =>
      Effect.gen(function* () {
        const log: Array<string> = [];
        let attempts = 0;
        const workflows = FlakyOrder.toLayer(() =>
          Effect.gen(function* () {
            yield* compensated(log, 'reserve');
            return yield* Activity.make({
              name: 'flaky',
              success: Schema.String,
              execute: Effect.suspend(() => (++attempts === 1 ? Effect.die('boom') : Effect.succeed('recovered'))),
            });
          }),
        );
        const one = yield* startProcess(engineLayer(engine, workflows, { worker: QUICK_SHUTDOWN }));
        const executionId = yield* one.run(FlakyOrder.execute({ id: 'a' }, { discard: true }));
        yield* awaitResult(one.run(FlakyOrder.poll(executionId)), 'Suspended');
        yield* one.stop;

        const client = yield* startProcess(engineLayer(engine));
        yield* client.run(FlakyOrder.interrupt(executionId));
        expect(Option.isNone(yield* client.run(FlakyOrder.poll(executionId)))).toBe(true);

        let lookups = 0;
        const backend = yield* hookedBackend({
          // Suspended, so that the engine's retry of the read is a new read.
          beforeGetState: (call) =>
            Effect.suspend(() => {
              const isLookup =
                lookup === 'the interrupt'
                  ? call.keys.length === 1 && call.keys[0] === EXECUTION_KEY
                  : call.keys.includes(activityKey('flaky', 1));
              return isLookup && lookups++ === 0 ? Effect.fail(storeDown()) : Effect.void;
            }),
        });
        yield* startProcess(withBackend(engineLayer(engine, workflows), backend));
        const result = yield* awaitResult(client.run(FlakyOrder.poll(executionId)), 'Complete');
        // A read that failed is not taken for "not interrupted", nor for "no result yet".
        expect(isInterrupted(result)).toBe(true);
        // The read that failed was made again.
        expect(lookups).toBeGreaterThan(1);
        expect(attempts).toBe(1);
        expect(log).toEqual(['reserve', 'undo reserve']);
      }));
  }

  test('does not take a store outage at the end of a run for a failure of the workflow', (engine) =>
    Effect.gen(function* () {
      const log: Array<string> = [];
      let isDown = false;
      const workflows = Order.toLayer(() =>
        Effect.gen(function* () {
          const charged = yield* step(log, 'charge');
          // The store goes away for longer than a few quick retries, with nothing left for the run to do.
          isDown = true;
          yield* Effect.sync(() =>
            setTimeout(() => {
              isDown = false;
            }, 800),
          );
          return charged;
        }),
      );
      const down = Effect.suspend(() => (isDown ? Effect.fail(storeDown()) : Effect.void));
      const backend = yield* hookedBackend({ beforeGetState: () => down, beforePutState: () => down });
      const app = yield* startProcess(withBackend(engineLayer(engine, workflows), backend));
      const client = yield* startProcess(engineLayer(engine));
      const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
      expect(yield* awaitResult(client.run(Order.poll(executionId)), 'Complete')).toEqual(
        new Workflow.Complete({ exit: Exit.succeed('charge') }),
      );
      expect(log).toEqual(['charge']);
    }));

  test('applies an interrupt whose read at the end of a run meets a store outage', (engine) =>
    Effect.gen(function* () {
      const log: Array<string> = [];
      let isDown = false;
      const workflows = Order.toLayer(() =>
        Effect.gen(function* () {
          yield* compensated(log, 'charge');
          // The store is away when the run suspends and looks for an interrupt.
          isDown = true;
          yield* Effect.sync(() =>
            setTimeout(() => {
              isDown = false;
            }, 800),
          );
          return yield* DurableDeferred.await(Approved);
        }),
      );
      const down = Effect.suspend(() => (isDown ? Effect.fail(storeDown()) : Effect.void));
      const backend = yield* hookedBackend({ beforeGetState: () => down, beforePutState: () => down });
      // Interrupted before any process runs it, so its only run has the interrupt to find.
      const client = yield* startProcess(engineLayer(engine));
      const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
      yield* client.run(Order.interrupt(executionId));
      yield* startProcess(withBackend(engineLayer(engine, workflows), backend));
      expect(isInterrupted(yield* awaitResult(client.run(Order.poll(executionId)), 'Complete'))).toBe(true);
      expect(log).toEqual([]);
    }));
});
