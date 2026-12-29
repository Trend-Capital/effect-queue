import { describe, expect, it } from '@effect/vitest';
import { Cause, Deferred, Effect, Exit, Fiber, Layer, Schema } from 'effect';
import type { Duration, Scope } from 'effect';
import { Activity, DurableClock, DurableDeferred, Workflow, WorkflowEngine } from 'effect/workflow';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { ClaimResult, QueueBackendShape } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobStep from '../../src/workflow/job-step.service.ts';
import type { QueueWorkflowEngineOptions } from '../../src/workflow/queue-workflow.engine.ts';
import { groupOf } from '../../src/workflow/workflow-state.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually } from '../support/job-test.util.ts';
import { wrapBackend } from '../support/worker-test.util.ts';
import {
  awaitResult,
  engineLayer,
  executionWritten,
  hookedBackend,
  jobIdsOf,
  startProcess,
  storeDown,
  storedExecution,
  withBackend,
} from './workflow-test.util.ts';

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

const Parked = Workflow.make('Parked', {
  payload: { id: Schema.String },
  success: Schema.String,
  error: Schema.String,
  idempotencyKey: ({ id }) => id,
}).annotate(Workflow.SuspendOnFailure, true);

const Approved = DurableDeferred.make('approved', { success: Schema.String });

function approve(workflow: Workflow.Any, executionId: string, value = 'yes') {
  return DurableDeferred.succeed(Approved, {
    token: DurableDeferred.tokenFromExecutionId(Approved, { workflow, executionId }),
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

function durableSleep(name: string, duration: Duration.Input) {
  return DurableClock.sleep({ name, duration, inMemoryThreshold: 0 });
}

function until(isTrue: () => boolean, timeout: Duration.Input = '10 seconds') {
  return eventually(Effect.sync(isTrue), (value) => value, timeout);
}

const succeeded = (value: string) => new Workflow.Complete({ exit: Exit.succeed(value) });

function endOf(result: Workflow.Result<unknown, unknown>): unknown {
  if (result._tag !== 'Complete') {
    return result._tag;
  }
  const { exit } = result;
  if (Exit.isSuccess(exit)) {
    return exit.value;
  }
  return Cause.hasInterruptsOnly(exit.cause) ? 'interrupted' : exit.cause;
}

/** Locks of its runs lapse soon after it stops renewing them, and it stops at once. */
const FRAGILE: QueueWorkflowEngineOptions['worker'] = {
  blockTimeout: '100 millis',
  stalledInterval: '100 millis',
  lockDuration: '300 millis',
  shutdownTimeout: '50 millis',
};

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`workflows when something comes late on ${backendName}`, () => {
    function test(title: string, body: (engine: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
      it.live(title, () => runTest(backendLayer, body(uniqueQueueName('late'))), 30_000);
    }

    const isForgotten = (engine: string, workflow: Workflow.Any, executionId: string) =>
      eventually(storedExecution(engine, workflow, executionId), (record) => record === undefined, '10 seconds');

    const storedKeys = (engine: string, workflow: Workflow.Any, executionId: string) =>
      Effect.flatMap(Effect.service(QueueBackend), (backend) =>
        backend.getStateGroup(engine, groupOf(workflow._tag, executionId)),
      ).pipe(Effect.map((entries) => [...entries.keys()].sort()));

    /**
     * A process that loses touch with the queue after its first claim: it renews no lock and is not told, and claims
     * nothing more, as a host that was suspended. Its state writes still arrive.
     */
    const outOfTouch = Effect.sync(() => ({ hasClaimed: false })).pipe(
      Effect.flatMap((seen) =>
        wrapBackend((backend) => ({
          extendLocks: () => Effect.succeed([]),
          claim: (queue, options) =>
            Effect.suspend(() =>
              seen.hasClaimed
                ? Effect.succeed<ClaimResult>({ _tag: 'Empty', nextDelayedInMs: undefined })
                : Effect.tap(backend.claim(queue, options), (result) =>
                    Effect.sync(() => {
                      seen.hasClaimed = result._tag === 'Claimed';
                    }),
                  ),
            ),
        })),
      ),
    );

    describe('a deferred', () => {
      test('is not lost when its execution starts, and looks for it, while it is being completed', (engine) =>
        Effect.gen(function* () {
          const isHeld = yield* Deferred.make<void>();
          const mayGo = yield* Deferred.make<void>();
          const backend = yield* hookedBackend({
            beforePutState: () => Effect.andThen(Deferred.succeed(isHeld, undefined), Deferred.await(mayGo)),
          });
          const signaller = yield* startProcess(withBackend(engineLayer(engine), backend));
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => DurableDeferred.await(Approved)),
            ),
          );
          const executionId = yield* app.run(Order.executionId({ id: 'a' }));
          const approving = yield* Effect.forkChild(signaller.run(approve(Order, executionId)));
          yield* Deferred.await(isHeld);

          yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          yield* Deferred.succeed(mayGo, undefined);
          yield* Fiber.join(approving);
          expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(succeeded('yes'));
        }));

      test('is not lost when an execution parked by a failure is resumed while it is being completed', (engine) =>
        Effect.gen(function* () {
          const isHeld = yield* Deferred.make<void>();
          const mayGo = yield* Deferred.make<void>();
          const backend = yield* hookedBackend({
            beforePutState: () => Effect.andThen(Deferred.succeed(isHeld, undefined), Deferred.await(mayGo)),
          });
          let runs = 0;
          const signaller = yield* startProcess(withBackend(engineLayer(engine), backend));
          const app = yield* startProcess(
            engineLayer(
              engine,
              Parked.toLayer(() =>
                Effect.suspend(() => (++runs === 1 ? Effect.fail('no') : DurableDeferred.await(Approved))),
              ),
            ),
          );
          const executionId = yield* app.run(Parked.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Parked.poll(executionId)), 'Suspended');
          const approving = yield* Effect.forkChild(signaller.run(approve(Parked, executionId)));
          yield* Deferred.await(isHeld);

          yield* app.run(Parked.resume(executionId));
          yield* until(() => runs === 2);
          yield* awaitResult(app.run(Parked.poll(executionId)), 'Suspended');
          yield* Deferred.succeed(mayGo, undefined);
          yield* Fiber.join(approving);
          expect(yield* awaitResult(app.run(Parked.poll(executionId)), 'Complete')).toEqual(succeeded('yes'));
        }));
    });

    test('two deferreds completed at the same time are both stored when the store refuses one of them at first', (engine) =>
      Effect.gen(function* () {
        const Paid = DurableDeferred.make('paid', { success: Schema.String });
        const isRefused = yield* Deferred.make<void>();
        const mayGo = yield* Deferred.make<void>();
        let writes = 0;
        const backend = yield* hookedBackend({
          beforePutState: () =>
            Effect.suspend(() =>
              ++writes > 1
                ? Effect.void
                : Deferred.succeed(isRefused, undefined).pipe(
                    Effect.andThen(Deferred.await(mayGo)),
                    Effect.andThen(Effect.fail(storeDown('the write was refused'))),
                  ),
            ),
        });
        const signaller = yield* startProcess(withBackend(engineLayer(engine), backend));
        const client = yield* startProcess(engineLayer(engine));
        const workflows = Order.toLayer(() =>
          Effect.map(
            Effect.all([DurableDeferred.await(Approved), DurableDeferred.await(Paid)], { concurrency: 'unbounded' }),
            (both) => both.join(' and '),
          ),
        );
        const one = yield* startProcess(engineLayer(engine, workflows));
        const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
        yield* awaitResult(one.run(Order.poll(executionId)), 'Suspended');
        // Both ask for a run that no process takes yet, so both write the same record.
        yield* one.stop;
        const approving = yield* Effect.forkChild(signaller.run(approve(Order, executionId, 'approved')));
        yield* Deferred.await(isRefused);
        const token = DurableDeferred.tokenFromExecutionId(Paid, { workflow: Order, executionId });
        yield* client.run(DurableDeferred.succeed(Paid, { token, value: 'paid' }));
        yield* Deferred.succeed(mayGo, undefined);
        yield* Fiber.join(approving);

        yield* startProcess(engineLayer(engine, workflows));
        expect(yield* awaitResult(client.run(Order.poll(executionId)), 'Complete')).toEqual(
          succeeded('approved and paid'),
        );
      }));

    describe('retention', () => {
      test('wakes the parent of an execution before it forgets it, if the process that should have died', (engine) =>
        Effect.gen(function* () {
          const isHeld = yield* Deferred.make<void>();
          let isDead = false;
          let childRuns = 0;
          const workflows = Layer.mergeAll(
            Order.toLayer(({ id }) => Shipment.execute({ id })),
            Shipment.toLayer(() =>
              Effect.map(DurableDeferred.await(Approved), () => {
                childRuns++;
                return `shipped ${childRuns}`;
              }),
            ),
          );
          const hooked = yield* hookedBackend({
            // It dies after it stored that the child completed.
            beforePutState: (call) =>
              Effect.suspend(() => {
                if (!call.group.startsWith('Order/') || executionWritten(call)?.wake !== 'automatic') {
                  return Effect.void;
                }
                isDead = true;
                return Effect.andThen(Deferred.succeed(isHeld, undefined), Effect.never);
              }),
          });
          const backend: QueueBackendShape = {
            ...hooked,
            claim: (queue, options) => Effect.suspend(() => (isDead ? Effect.never : hooked.claim(queue, options))),
          };
          // The lock of the dead process holds much longer than the child is kept.
          const one = yield* startProcess(
            withBackend(
              engineLayer(engine, workflows, { retention: '100 millis', worker: { shutdownTimeout: '50 millis' } }),
              backend,
            ),
          );
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          const childId = yield* one.run(Shipment.executionId({ id: 'a' }));
          yield* awaitResult(one.run(Order.poll(executionId)), 'Suspended');
          yield* awaitResult(one.run(Shipment.poll(childId)), 'Suspended');
          yield* one.run(approve(Shipment, childId));
          yield* Deferred.await(isHeld);

          const two = yield* startProcess(engineLayer(engine, workflows));
          yield* isForgotten(engine, Shipment, childId);
          expect(yield* awaitResult(two.run(Order.poll(executionId)), 'Complete')).toEqual(succeeded('shipped 1'));
          expect(childRuns).toBe(1);
        }));

      test('does not forget an execution that started over while an earlier job was forgetting the one before', (engine) =>
        Effect.gen(function* () {
          const isHeld = yield* Deferred.make<void>();
          const mayGo = yield* Deferred.make<void>();
          const removed = yield* Deferred.make<void>();
          const workflows = Order.toLayer(() => DurableDeferred.await(Approved));
          const slow = yield* wrapBackend((real) => ({
            extendLocks: () => Effect.succeed([]),
            // Once it is slow it leaves the job to the other process, and does not take it again itself.
            claim: (queue, options) =>
              Effect.flatMap(Deferred.isDone(isHeld), (isSlow) =>
                isSlow
                  ? Effect.delay(
                      Effect.succeed<ClaimResult>({ _tag: 'Empty', nextDelayedInMs: undefined }),
                      '50 millis',
                    )
                  : real.claim(queue, options),
              ),
            removeState: (queue, group, check) =>
              Deferred.succeed(isHeld, undefined).pipe(
                Effect.andThen(Deferred.await(mayGo)),
                Effect.andThen(real.removeState(queue, group, check)),
                Effect.tap(Deferred.succeed(removed, undefined)),
                Effect.uninterruptible,
              ),
          }));
          const one = yield* startProcess(
            withBackend(engineLayer(engine, workflows, { retention: '50 millis', worker: FRAGILE }), slow),
          );
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(one.run(Order.poll(executionId)), 'Suspended');
          yield* one.run(approve(Order, executionId));
          yield* Deferred.await(isHeld);

          // The lock lapses, and another process forgets the execution. It is started again.
          const two = yield* startProcess(engineLayer(engine, workflows));
          yield* isForgotten(engine, Order, executionId);
          yield* two.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(two.run(Order.poll(executionId)), 'Suspended');
          yield* Deferred.succeed(mayGo, undefined);
          yield* Deferred.await(removed);
          expect(yield* storedExecution(engine, Order, executionId)).toBeDefined();
          yield* two.run(approve(Order, executionId, 'again'));
          expect(yield* awaitResult(two.run(Order.poll(executionId)), 'Complete')).toEqual(succeeded('again'));
        }));

      test('tells a caller that waits when the result is gone, and does not run the workflow again', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const workflows = Order.toLayer(() =>
            Effect.sync(() => {
              runs++;
              return `run ${runs}`;
            }).pipe(Effect.tap(durableSleep('nap', '300 millis'))),
          );
          // The caller reads only while `isOpen`: it hears of nothing between the start and the end.
          let isOpen = true;
          const backend = yield* hookedBackend({
            beforeGetState: () =>
              eventually(
                Effect.sync(() => isOpen),
                (open) => open,
                '20 seconds',
              ).pipe(Effect.orDie, Effect.asVoid),
          });
          const caller = yield* startProcess(withBackend(engineLayer(engine), backend));
          const waiting = yield* Effect.forkChild(Effect.exit(caller.run(Order.execute({ id: 'a' }))));
          const executionId = yield* caller.run(Order.executionId({ id: 'a' }));
          yield* eventually(storedExecution(engine, Order, executionId), (record) => record !== undefined);
          isOpen = false;
          yield* startProcess(engineLayer(engine, workflows, { retention: 0 }));
          yield* until(() => runs > 0);
          yield* isForgotten(engine, Order, executionId);
          const before = runs;
          isOpen = true;
          const exit = yield* Fiber.join(waiting);
          expect(Exit.isFailure(exit) ? String(Cause.squash(exit.cause)) : exit.value).toContain('no longer stored');
          expect(runs).toBe(before);
        }));
    });

    describe('a process that comes back after its run was taken over', () => {
      for (const isRestarted of [false, true]) {
        test(`leaves nothing behind once the execution was forgotten${isRestarted ? ' and started over' : ''}`, (engine) =>
          Effect.gen(function* () {
            const mayGo = yield* Deferred.make<void>();
            const log: Array<string> = [];
            const workflows = (label: string, wait: Effect.Effect<unknown>) =>
              Layer.mergeAll(
                Order.toLayer(({ id }) =>
                  Effect.gen(function* () {
                    const first = yield* Activity.make({
                      name: 'slow',
                      success: Schema.String,
                      execute: Effect.sync(() => log.push(`${label} begins`)).pipe(
                        Effect.andThen(wait),
                        Effect.andThen(Effect.sync(() => log.push(`${label} ends`))),
                        Effect.as(label),
                        Effect.uninterruptible,
                      ),
                    });
                    yield* Shipment.execute({ id }, { discard: true });
                    yield* step(log, `after ${label}`);
                    return first;
                  }),
                ),
                Shipment.toLayer(() => Effect.succeed('shipped')),
              );
            const lost = yield* outOfTouch;
            const one = yield* startProcess(
              withBackend(
                engineLayer(engine, workflows('old', Deferred.await(mayGo)), {
                  retention: '50 millis',
                  worker: FRAGILE,
                }),
                lost,
              ),
            );
            const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
            const childId = yield* one.run(Shipment.executionId({ id: 'a' }));
            yield* until(() => log.includes('old begins'));

            const second = yield* Deferred.make<void>();
            let isSecond = false;
            const two = yield* startProcess(
              engineLayer(
                engine,
                workflows(
                  'new',
                  Effect.suspend(() => (isSecond ? Deferred.await(second) : Effect.void)),
                ),
                { retention: '50 millis' },
              ),
            );
            yield* until(() => log.includes('after new'));
            yield* isForgotten(engine, Order, executionId);
            yield* isForgotten(engine, Shipment, childId);
            if (isRestarted) {
              isSecond = true;
              yield* two.run(Order.execute({ id: 'a' }, { discard: true }));
              yield* until(() => log.filter((entry) => entry === 'new begins').length === 2);
            }
            yield* Deferred.succeed(mayGo, undefined);
            yield* until(() => log.includes('old ends'));
            yield* Effect.sleep('300 millis');
            expect(log).not.toContain('after old');
            expect(yield* storedKeys(engine, Order, executionId)).toEqual(isRestarted ? ['execution', 'payload'] : []);
            expect(yield* storedKeys(engine, Shipment, childId)).toEqual([]);
            yield* Deferred.succeed(second, undefined);
          }));
      }
    });

    describe('an interrupt whose compensation waits', () => {
      /** An order that waits for `wait`, with two compensations. The second to run sleeps before it does something. */
      const order = <R>(log: Array<string>, wait: Effect.Effect<unknown, never, R>) =>
        Order.toLayer(() =>
          Effect.gen(function* () {
            yield* step(log, 'reserve').pipe(
              Workflow.withCompensation(() =>
                Effect.gen(function* () {
                  yield* durableSleep('before release', '400 millis');
                  yield* step(log, 'release');
                }),
              ),
            );
            yield* step(log, 'charge').pipe(Workflow.withCompensation(() => Effect.asVoid(step(log, 'refund'))));
            return String(yield* wait);
          }),
        );

      for (const how of ['interrupt', 'interruptUnsafe'] as const) {
        for (const isRestarted of [false, true]) {
          test(`stands when what the workflow waited for comes meanwhile (${how}${isRestarted ? ', another process' : ''})`, (engine) =>
            Effect.gen(function* () {
              const log: Array<string> = [];
              const workflows = order(log, DurableDeferred.await(Approved));
              const one = yield* startProcess(engineLayer(engine, workflows, { worker: FRAGILE }));
              const client = yield* startProcess(engineLayer(engine));
              const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
              yield* awaitResult(client.run(Order.poll(executionId)), 'Suspended');
              yield* client.run(
                how === 'interrupt'
                  ? Order.interrupt(executionId)
                  : Effect.flatMap(Effect.service(WorkflowEngine.WorkflowEngine), (service) =>
                      service.interruptUnsafe(Order, executionId),
                    ),
              );
              yield* until(() => log.includes('refund'));
              if (isRestarted) {
                yield* one.stop;
              }
              yield* client.run(approve(Order, executionId));
              if (isRestarted) {
                yield* startProcess(engineLayer(engine, workflows));
              }
              const result = yield* awaitResult(client.run(Order.poll(executionId)), 'Complete');
              expect(endOf(result)).toBe('interrupted');
              expect(log).toEqual(['reserve', 'charge', 'refund', 'release']);
              // Nothing asks for another run of it.
              expect(yield* eventually(jobIdsOf(engine, JobState.ACTIVE), (ids) => ids.length === 0)).toEqual([]);
            }));
        }
      }

      test('stands when the sleep of the workflow ends meanwhile', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const workflows = order(log, durableSleep('nap', '300 millis'));
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          yield* app.run(Order.interrupt(executionId));
          const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
          expect(endOf(result)).toBe('interrupted');
          expect(log).toEqual(['reserve', 'charge', 'refund', 'release']);
        }));

      test('is not taken for a failure of the child that it interrupts', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const causes: Array<string> = [];
          const workflows = Layer.mergeAll(
            Order.toLayer(({ id }) =>
              Effect.gen(function* () {
                yield* step(log, 'reserve').pipe(
                  Workflow.withCompensation((_, cause) =>
                    Effect.gen(function* () {
                      causes.push(Cause.hasInterruptsOnly(cause) ? 'interrupt' : String(Cause.squash(cause)));
                      yield* durableSleep('before release', '100 millis');
                      yield* step(log, 'release');
                    }),
                  ),
                );
                return yield* Shipment.execute({ id });
              }),
            ),
            Shipment.toLayer(() => DurableDeferred.await(Approved)),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          const childId = yield* app.run(Shipment.executionId({ id: 'a' }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          yield* awaitResult(app.run(Shipment.poll(childId)), 'Suspended');
          yield* app.run(Order.interrupt(executionId));
          const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
          expect(endOf(result)).toBe('interrupted');
          expect(endOf(yield* awaitResult(app.run(Shipment.poll(childId)), 'Complete'))).toBe('interrupted');
          expect(log).toEqual(['reserve', 'release']);
          expect(new Set(causes)).toEqual(new Set(['interrupt']));
        }));
    });

    describe('an outcome whose compensation or finalizer waits', () => {
      /** A step that ends first, and a signal. The race is not a durable one: nothing records who won. */
      const raceWithSignal = <E>(log: Array<string>, end: Effect.Effect<string, E>) =>
        Effect.raceFirst(
          Effect.andThen(DurableDeferred.await(Approved), step(log, 'ship')),
          Effect.andThen(step(log, 'check'), end),
        );

      /** Two steps with a wait between them. */
      const inTwoParts = (log: Array<string>) =>
        Effect.gen(function* () {
          yield* step(log, 'notify');
          yield* durableSleep('before release', '400 millis');
          yield* step(log, 'release');
        });

      /** Runs the order, and gives the signal as soon as the first part of its end is done. */
      const signalMeanwhile = (
        engine: string,
        log: Array<string>,
        workflow: Layer.Layer<never, never, WorkflowEngine.WorkflowEngine>,
      ) =>
        Effect.gen(function* () {
          const app = yield* startProcess(engineLayer(engine, workflow));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => log.includes('notify'));
          yield* app.run(approve(Order, executionId));
          return endOf(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete'));
        });

      test('stays a failure when what lost against it comes meanwhile', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const order = Order.toLayer(() =>
            Effect.gen(function* () {
              yield* step(log, 'reserve').pipe(Workflow.withCompensation(() => inTwoParts(log)));
              return yield* raceWithSignal(log, Effect.fail('refused'));
            }),
          );
          expect(yield* signalMeanwhile(engine, log, order)).toEqual(Cause.fail('refused'));
          expect(log).toEqual(['reserve', 'check', 'notify', 'release']);
        }));

      test('stays the same success when what lost against it comes meanwhile', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const order = Order.toLayer(() =>
            Effect.andThen(
              Workflow.addFinalizer(() => inTwoParts(log)),
              raceWithSignal(log, Effect.succeed('checked')),
            ),
          );
          expect(yield* signalMeanwhile(engine, log, order)).toBe('checked');
          expect(log).toEqual(['check', 'notify', 'release']);
        }));
    });

    describe("the engine's own jobs", () => {
      test('are put back by a resume when they were drained or cancelled', (engine) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const log: Array<string> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* step(log, 'one');
                  yield* durableSleep('nap', '1 second');
                  return yield* step(log, 'two');
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          expect(yield* backend.drain(engine, { delayed: true })).toBe(1);
          yield* app.run(Order.resume(executionId));
          const [timer] = yield* eventually(jobIdsOf(engine, JobState.DELAYED), (ids) => ids.length === 1);
          expect(yield* backend.cancel(engine, timer ?? '', {})).toBe('cancelled');
          // A cancelled job is not kept, or its id would be taken for ever.
          expect(yield* jobIdsOf(engine, JobState.CANCELLED)).toEqual([]);
          yield* app.run(Order.resume(executionId));
          expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(succeeded('two'));
          expect(log).toEqual(['one', 'two']);
        }));

      test('run a run again on a resume when it was cancelled while it ran', (engine) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          let starts = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Activity.make({
                  name: 'work',
                  success: Schema.String,
                  execute: Effect.suspend(() => (++starts === 1 ? Effect.never : Effect.succeed('done'))),
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => starts === 1);
          const [run] = yield* jobIdsOf(engine, JobState.ACTIVE);
          expect(yield* backend.cancel(engine, run ?? '', {})).toBe('requested');
          yield* eventually(jobIdsOf(engine, JobState.ACTIVE), (ids) => ids.length === 0);
          yield* app.run(Order.resume(executionId));
          expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(succeeded('done'));
        }));

      test('fit in one slot for a parent, its child and their timers, with the queue limited and paused on the way', (engine) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const log: Array<string> = [];
          yield* backend.setLimits(engine, { concurrency: 1, rate: { max: 5, durationMs: 100 } });
          const app = yield* startProcess(
            engineLayer(
              engine,
              Layer.mergeAll(
                Order.toLayer(({ id }) =>
                  Effect.gen(function* () {
                    yield* durableSleep('nap', '20 millis');
                    return yield* Shipment.execute({ id });
                  }),
                ),
                Shipment.toLayer(({ id }) => Effect.andThen(durableSleep('pack', '20 millis'), step(log, id))),
              ),
            ),
          );
          const ids = Array.from({ length: 5 }, (_, i) => `order-${i}`);
          const executionIds = yield* Effect.forEach(ids, (id) => app.run(Order.execute({ id }, { discard: true })));
          yield* backend.pause(engine);
          yield* Effect.sleep('200 millis');
          yield* backend.resume(engine);
          for (const [i, executionId] of executionIds.entries()) {
            expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(succeeded(`order-${i}`));
          }
          expect([...log].sort()).toEqual(ids);
        }));
    });

    for (const how of ['is detached from the workflow', 'has lost the job of the engine that waits for it'] as const) {
      test(`a step whose job ${how} fails, and does not wait for ever`, (engine) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const queue = JobQueue.define({
            name: uniqueQueueName('late-step'),
            payload: Schema.Struct({ id: Schema.String }),
            result: Schema.String,
          });
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(({ id }) =>
                JobStep.run(queue, { name: 'work', payload: { id } }).pipe(
                  Effect.catchTag('JobStepError', (error) => Effect.succeed(`${error.queue}: ${error.reason}`)),
                ),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          const [job] = (yield* queue.getJobs(JobState.WAITING)).jobs;
          if (how === 'is detached from the workflow') {
            expect(yield* backend.detachChild(queue.name, job?.id ?? '')).toBe('detached');
          } else {
            // Both have one id.
            expect(yield* backend.remove(engine, job?.id ?? '')).toBe('removed');
            yield* app.run(Order.resume(executionId));
          }
          expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(
            succeeded(`${queue.name}: the job was detached from the workflow`),
          );
          yield* queue.obliterate();
        }));
    }
  });
}
