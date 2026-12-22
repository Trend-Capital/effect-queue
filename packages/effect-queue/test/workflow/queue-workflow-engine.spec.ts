import { describe, expect, it } from '@effect/vitest';
import { Cause, Duration, Effect, Exit, Layer, Option, Schedule, Schema } from 'effect';
import type { Scope } from 'effect';
import { Activity, DurableClock, DurableDeferred, Workflow, WorkflowEngine } from 'effect/workflow';
import { awaitResult, countsOf, engineLayer, startProcess } from './workflow-test.util.ts';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import * as QueueWorkflowEngine from '../../src/workflow/queue-workflow.engine.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually } from '../support/job-test.util.ts';
import { timed } from '../support/worker-test.util.ts';

const NO_JOBS = { waiting: 0, delayed: 0, active: 0, completed: 0, failed: 0 };

const Order = Workflow.make('Order', {
  payload: { id: Schema.String },
  success: Schema.String,
  error: Schema.String,
  idempotencyKey: ({ id }) => id,
});

/** Only a finished run can tell a caller the result: its retry schedule never comes round. */
const Patient = Workflow.make('Patient', {
  payload: { id: Schema.String },
  success: Schema.String,
  idempotencyKey: ({ id }) => id,
  suspendedRetrySchedule: Schedule.spaced('1 hour'),
});

const Shipment = Workflow.make('Shipment', {
  payload: { id: Schema.String },
  success: Schema.String,
  idempotencyKey: ({ id }) => id,
});

class Declined extends Schema.TaggedError<Declined>()('Declined', { reason: Schema.String }) {}

/** Schemas whose stored form differs from their type: dates as strings, an error as a tagged object. */
const Invoice = Workflow.make('Invoice', {
  payload: { id: Schema.String, dueAt: Schema.Date },
  success: Schema.Struct({ paidAt: Schema.Date, total: Schema.Number }),
  error: Declined,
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
  return DurableClock.sleep({ name, duration, inMemoryThreshold: Duration.zero });
}

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`QueueWorkflowEngine on ${backendName}`, () => {
    function test(
      title: string,
      body: (engine: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
      timeout = 20_000,
    ) {
      it.live(title, () => runTest(backendLayer, body(uniqueQueueName('workflow'))), timeout);
    }

    describe('running a workflow', () => {
      test('runs its activities in order and returns the result', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(({ id }) =>
                Effect.gen(function* () {
                  const reserved = yield* step(log, 'reserve', `reserved ${id}`);
                  const charged = yield* step(log, 'charge', `charged ${id}`);
                  return `${reserved}, ${charged}`;
                }),
              ),
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('reserved a, charged a');
          expect(log).toEqual(['reserve', 'charge']);
        }));

      test('returns the stored result when the same payload is executed again, without running', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(({ id }) => {
                runs++;
                return step(log, 'reserve', `reserved ${id}`);
              }),
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('reserved a');
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('reserved a');
          expect(yield* app.run(Order.execute({ id: 'b' }))).toBe('reserved b');
          expect(runs).toBe(2);
          expect(log).toEqual(['reserve', 'reserve']);
        }));

      test('fails with the typed error of an activity that fails', (engine) =>
        Effect.gen(function* () {
          let attempts = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Activity.make({
                  name: 'charge',
                  success: Schema.String,
                  error: Schema.String,
                  execute: Effect.suspend(() => {
                    attempts++;
                    return Effect.fail('card declined');
                  }),
                }),
              ),
            ),
          );
          expect(yield* Effect.flip(app.run(Order.execute({ id: 'a' })))).toBe('card declined');
          // The failure is the stored result: asking again does not charge again.
          expect(yield* Effect.flip(app.run(Order.execute({ id: 'a' })))).toBe('card declined');
          expect(attempts).toBe(1);
        }));

      test('stores payloads, activity results, results and errors through their schemas', (engine) =>
        Effect.gen(function* () {
          const seen: Array<unknown> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Invoice.toLayer(({ dueAt, id }) =>
                Effect.gen(function* () {
                  const paidAt = yield* Activity.make({
                    name: 'pay',
                    success: Schema.Date,
                    error: Declined,
                    execute:
                      id === 'bad'
                        ? Effect.fail(new Declined({ reason: 'no funds' }))
                        : Effect.succeed(new Date(dueAt.getTime() + 60_000)),
                  });
                  // The replay after the sleep reads the payload and the activity's result back from the store.
                  yield* durableSleep('settle', '100 millis');
                  seen.push(dueAt, paidAt);
                  return { paidAt, total: 42 };
                }),
              ),
            ),
          );
          const dueAt = new Date('2026-12-03T10:00:00.000Z');
          const paid = yield* app.run(Invoice.execute({ id: 'good', dueAt }));
          expect(paid).toEqual({ paidAt: new Date('2026-12-03T10:01:00.000Z'), total: 42 });
          expect(paid.paidAt).toBeInstanceOf(Date);
          expect(seen).toEqual([dueAt, new Date('2026-12-03T10:01:00.000Z')]);

          const declined = yield* Effect.flip(app.run(Invoice.execute({ id: 'bad', dueAt })));
          expect(declined).toBeInstanceOf(Declined);
          expect(declined.reason).toBe('no funds');
        }));

      test('leaves no job behind once the execution completes', (engine) =>
        Effect.gen(function* () {
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* durableSleep('pause', '50 millis');
                  return 'done';
                }),
              ),
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('done');
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('reports no result for an execution that was never started', (engine) =>
        Effect.gen(function* () {
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => Effect.succeed('done')),
            ),
          );
          expect(Option.isNone(yield* app.run(Order.poll('never-started')))).toBe(true);
          // Resuming or interrupting it is a no-op, not an error.
          yield* app.run(Order.resume('never-started'));
          yield* app.run(Order.interrupt('never-started'));
          expect(yield* countsOf(engine)).toEqual(NO_JOBS);
        }));
    });

    describe('suspending and replaying', () => {
      test('sleeps as a delayed job and replays without repeating finished activities', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  runs++;
                  const before = yield* step(log, 'before');
                  yield* durableSleep('pause', '400 millis');
                  const after = yield* step(log, 'after');
                  return `${before}/${after}`;
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          expect((yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended'))._tag).toBe('Suspended');
          // Asleep, the execution is one delayed job and holds no worker.
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual({
            ...NO_JOBS,
            delayed: 1,
          });
          const [waited, result] = yield* timed(app.run(Order.execute({ id: 'a' })));
          expect(result).toBe('before/after');
          expect(waited).toBeGreaterThan(200);
          expect(runs).toBe(2);
          expect(log).toEqual(['before', 'after']);
        }));

      test('waits for a deferred that another process completes with a token', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const worker = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* step(log, 'request approval');
                  const by = yield* DurableDeferred.await(Approved);
                  return `approved by ${by}`;
                }),
              ),
            ),
          );
          // A process with no workflows registered: it can start, signal and read executions, and runs none.
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(client.run(Order.poll(executionId)), 'Suspended');
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);

          yield* client.run(approve(Order, executionId, 'grace'));
          const result = yield* awaitResult(worker.run(Order.poll(executionId)), 'Complete');
          expect(result).toEqual(new Workflow.Complete({ exit: Exit.succeed('approved by grace') }));
          expect(log).toEqual(['request approval']);
        }));

      test('uses a deferred completed before the workflow reaches it', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  runs++;
                  yield* durableSleep('pause', '200 millis');
                  return yield* DurableDeferred.await(Approved);
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* app.run(approve(Order, executionId, 'early'));
          // A second completion of the same deferred changes nothing.
          yield* app.run(approve(Order, executionId, 'late'));
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('early');
          expect(runs).toBeLessThanOrEqual(3);
        }));

      test('wakes a caller in another process as soon as the execution completes', (engine) =>
        Effect.gen(function* () {
          const worker = yield* startProcess(
            engineLayer(
              engine,
              Patient.toLayer(({ id }) =>
                Effect.gen(function* () {
                  yield* durableSleep('pause', '300 millis');
                  return `done ${id}`;
                }),
              ),
            ),
          );
          const client = yield* startProcess(engineLayer(engine));
          const [waited, result] = yield* timed(client.run(Patient.execute({ id: 'a' })));
          expect(result).toBe('done a');
          // The caller's own schedule would look again in an hour.
          expect(waited).toBeLessThan(5_000);
          expect(yield* worker.run(Patient.execute({ id: 'a' }))).toBe('done a');
        }));

      test('retries an activity on a durable schedule, one attempt per replay', (engine) =>
        Effect.gen(function* () {
          const attempts: Array<number> = [];
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => {
                runs++;
                return Activity.make({
                  name: 'call api',
                  success: Schema.String,
                  error: Schema.String,
                  execute: Effect.gen(function* () {
                    const attempt = yield* Activity.CurrentAttempt;
                    attempts.push(attempt);
                    return attempt < 3 ? yield* Effect.fail('unavailable') : 'ok';
                  }),
                }).pipe(
                  Activity.retry({ schedule: Schedule.spaced('100 millis') }),
                  Effect.provideService(DurableClock.InMemoryThreshold, Duration.zero),
                );
              }),
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('ok');
          expect(attempts).toEqual([1, 2, 3]);
          expect(runs).toBe(3);
        }));

      test('loses no wake when many deferreds are completed at once', (engine) =>
        Effect.gen(function* () {
          const gates = Array.from({ length: 12 }, (_, i) =>
            DurableDeferred.make(`gate-${i}`, { success: Schema.Number }),
          );
          let running = 0;
          let mostRunning = 0;
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              running++;
              mostRunning = Math.max(mostRunning, running);
              yield* Effect.addFinalizer(() => Effect.sync(() => running--));
              let sum = 0;
              for (const gate of gates) {
                sum += yield* DurableDeferred.await(gate);
              }
              return String(sum);
            }).pipe(Effect.scoped),
          );
          // Two processes compete for every run.
          const first = yield* startProcess(engineLayer(engine, workflows));
          yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* first.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* Effect.forEach(
            gates,
            (gate, i) =>
              first.run(
                DurableDeferred.succeed(gate, {
                  token: DurableDeferred.tokenFromExecutionId(gate, { workflow: Order, executionId }),
                  value: i,
                }),
              ),
            { concurrency: 'unbounded' },
          );
          expect(yield* first.run(Order.execute({ id: 'a' }))).toBe('66');
          // However the wakes interleave, the execution is never replayed by two runs at once.
          expect(mostRunning).toBe(1);
        }));
    });

    describe('child workflows', () => {
      test('suspends the parent until its child completes, then uses the result', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let parentRuns = 0;
          const workflows = Layer.mergeAll(
            Order.toLayer(({ id }) =>
              Effect.gen(function* () {
                parentRuns++;
                yield* step(log, 'pack');
                const tracking = yield* Shipment.execute({ id });
                return `shipped ${tracking}`;
              }),
            ),
            Shipment.toLayer(({ id }) =>
              Effect.gen(function* () {
                yield* durableSleep('label', '200 millis');
                yield* step(log, 'label');
                return `track-${id}`;
              }),
            ),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('shipped track-a');
          expect(log).toEqual(['pack', 'label']);
          expect(parentRuns).toBe(2);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test("fails the parent with its child's typed error", (engine) =>
        Effect.gen(function* () {
          const workflows = Layer.mergeAll(
            Order.toLayer(({ id }) =>
              Invoice.execute({ id, dueAt: new Date(0) }).pipe(
                Effect.map(({ total }) => `paid ${total}`),
                Effect.catchTag('Declined', (declined) => Effect.fail(`declined: ${declined.reason}`)),
              ),
            ),
            Invoice.toLayer(() =>
              Effect.gen(function* () {
                yield* durableSleep('think', '100 millis');
                return yield* Effect.fail(new Declined({ reason: 'no funds' }));
              }),
            ),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          expect(yield* Effect.flip(app.run(Order.execute({ id: 'a' })))).toBe('declined: no funds');
        }));

      test('gives a child that already completed to a new parent without running it', (engine) =>
        Effect.gen(function* () {
          let childRuns = 0;
          const workflows = Layer.mergeAll(
            Order.toLayer(({ id }) => Shipment.execute({ id: 'shared' }).pipe(Effect.map((t) => `${id}:${t}`))),
            Shipment.toLayer(() =>
              Effect.sync(() => {
                childRuns++;
                return 'track';
              }),
            ),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('a:track');
          expect(yield* app.run(Order.execute({ id: 'b' }))).toBe('b:track');
          expect(childRuns).toBe(1);
        }));
      for (const isDiscarded of [false, true]) {
        test(`does not start a ${isDiscarded ? 'discarded ' : ''}child again when its state expired before the parent replays`, (engine) =>
          Effect.gen(function* () {
            let childRuns = 0;
            let parentRuns = 0;
            const workflows = Layer.mergeAll(
              Order.toLayer(({ id }) =>
                Effect.gen(function* () {
                  parentRuns++;
                  const tracking = isDiscarded
                    ? yield* Shipment.execute({ id }, { discard: true }).pipe(Effect.as('sent'))
                    : yield* Shipment.execute({ id });
                  // Long enough for the child, which is complete, to be forgotten.
                  yield* durableSleep('later', '900 millis');
                  return tracking;
                }),
              ),
              Shipment.toLayer(({ id }) =>
                Effect.sync(() => {
                  childRuns++;
                  return `track-${id}`;
                }),
              ),
            );
            const app = yield* startProcess(engineLayer(engine, workflows, { retention: '200 millis' }));
            const childId = yield* app.run(Shipment.executionId({ id: 'a' }));
            const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
            yield* awaitResult(app.run(Shipment.poll(childId)), 'Complete');
            yield* eventually(app.run(Shipment.poll(childId)), Option.isNone);

            const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
            expect(result).toEqual(new Workflow.Complete({ exit: Exit.succeed(isDiscarded ? 'sent' : 'track-a') }));
            expect(childRuns).toBe(1);
            expect(parentRuns).toBeGreaterThan(1);
          }));
      }
    });

    describe('interrupting', () => {
      test('completes a suspended execution as interrupted and runs its compensation once', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* step(log, 'charge').pipe(
                    Order.withCompensation((charged) => Effect.sync(() => log.push(`refund ${charged}`))),
                  );
                  yield* DurableDeferred.await(Approved);
                  yield* step(log, 'ship');
                  return 'shipped';
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          expect(log).toEqual(['charge']);

          yield* app.run(Order.interrupt(executionId));
          const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
          expect(result._tag === 'Complete' && Exit.isFailure(result.exit)).toBe(true);
          expect(
            result._tag === 'Complete' && Exit.isFailure(result.exit) && Cause.hasInterruptsOnly(result.exit.cause),
          ).toBe(true);
          expect(log).toEqual(['charge', 'refund charge']);

          // Completing what it waited for afterwards wakes nothing.
          yield* app.run(approve(Order, executionId, 'too late'));
          yield* Effect.sleep('200 millis');
          expect(log).toEqual(['charge', 'refund charge']);
        }));

      test('stops a running execution at its next activity', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let isSlowRunning = false;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* Activity.make({
                    name: 'slow',
                    execute: Effect.gen(function* () {
                      isSlowRunning = true;
                      log.push('slow');
                      yield* Effect.sleep('400 millis');
                    }),
                  });
                  yield* step(log, 'never');
                  return 'finished';
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* eventually(
            Effect.sync(() => isSlowRunning),
            (isRunning) => isRunning,
          );
          yield* app.run(Order.interrupt(executionId));
          const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
          expect(result._tag === 'Complete' && Exit.isFailure(result.exit)).toBe(true);
          expect(log).toEqual(['slow']);
        }));
      test('interruptUnsafe stops a run that is stuck in an activity', (engine) =>
        Effect.gen(function* () {
          let isStuck = false;
          const app = yield* startProcess(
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
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* eventually(
            Effect.sync(() => isStuck),
            (isRunning) => isRunning,
          );
          // A safe interrupt waits for the activity, which never ends.
          yield* app.run(Order.interrupt(executionId));
          yield* Effect.sleep('200 millis');
          expect(Option.isNone(yield* app.run(Order.poll(executionId)))).toBe(true);

          yield* app.run(
            Effect.flatMap(Effect.service(WorkflowEngine.WorkflowEngine), (service) =>
              service.interruptUnsafe(Order, executionId),
            ),
          );
          const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
          expect(
            result._tag === 'Complete' && Exit.isFailure(result.exit) && Cause.hasInterruptsOnly(result.exit.cause),
          ).toBe(true);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));
    });

    describe('failures', () => {
      test('suspends a SuspendOnFailure workflow on a failure and runs it again only on resume', (engine) =>
        Effect.gen(function* () {
          const Flaky = Order.annotate(Workflow.SuspendOnFailure, true);
          let isBroken = true;
          let attempts = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Flaky.toLayer(() =>
                Activity.make({
                  name: 'call',
                  success: Schema.String,
                  error: Schema.String,
                  execute: Effect.suspend(() => {
                    attempts++;
                    return isBroken ? Effect.fail('broken') : Effect.succeed('fixed');
                  }),
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Flaky.execute({ id: 'a' }, { discard: true }));
          const suspended = yield* awaitResult(app.run(Flaky.poll(executionId)), 'Suspended');
          expect(suspended._tag === 'Suspended' && suspended.failed).toBe(true);
          expect(attempts).toBe(1);

          // What it does not wait for cannot wake it.
          yield* app.run(approve(Flaky, executionId, 'someone'));
          yield* Effect.sleep('200 millis');
          expect(attempts).toBe(1);

          isBroken = false;
          yield* app.run(Flaky.resume(executionId));
          const result = yield* awaitResult(app.run(Flaky.poll(executionId)), 'Complete');
          expect(result).toEqual(new Workflow.Complete({ exit: Exit.succeed('fixed') }));
          expect(attempts).toBe(2);
        }));

      test('completes a workflow that interrupts itself as interrupted, after one run', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.suspend(() => {
                  runs++;
                  return Effect.interrupt;
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
          expect(
            result._tag === 'Complete' && Exit.isFailure(result.exit) && Cause.hasInterruptsOnly(result.exit.cause),
          ).toBe(true);
          yield* Effect.sleep('200 millis');
          expect(runs).toBe(1);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('tries a run that dies again, then completes the execution with the defect', (engine) =>
        Effect.gen(function* () {
          const Fragile = Order.annotate(Workflow.CaptureDefects, false);
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Fragile.toLayer(() =>
                Effect.suspend(() => {
                  runs++;
                  return Effect.die(new Error('bug'));
                }),
              ),
              { defectAttempts: 2 },
            ),
          );
          const exit = yield* Effect.exit(app.run(Fragile.execute({ id: 'a' })));
          expect(runs).toBe(2);
          expect(Exit.isFailure(exit) && Cause.hasDies(exit.cause)).toBe(true);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));
    });

    describe('processes', () => {
      test('hands a run to another process when its own stops mid-activity', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const process = (label: string) =>
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* step(log, 'first');
                  yield* Activity.make({
                    name: 'slow',
                    execute: Effect.gen(function* () {
                      log.push(`${label} slow`);
                      // Never finishes in the process that stops.
                      yield* label === 'one' ? Effect.never : Effect.void;
                    }),
                  });
                  return `finished by ${label}`;
                }).pipe(
                  Order.withCompensation(() => Effect.sync(() => log.push('compensated'))),
                  Workflow.provideScope,
                ),
              ),
              { worker: { blockTimeout: '100 millis', stalledInterval: '100 millis', shutdownTimeout: '50 millis' } },
            );
          const one = yield* startProcess(process('one'));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* eventually(
            Effect.sync(() => log),
            (entries) => entries.includes('one slow'),
          );
          yield* one.stop;

          const two = yield* startProcess(process('two'));
          const result = yield* awaitResult(two.run(Order.poll(executionId)), 'Complete');
          expect(result).toEqual(new Workflow.Complete({ exit: Exit.succeed('finished by two') }));
          // The finished activity is not repeated, the cut-short one is, and stopping compensates nothing.
          expect(log).toEqual(['first', 'one slow', 'two slow']);
        }));

      test('finishes a sleep that began in a process that has since stopped', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const process = engineLayer(
            engine,
            Order.toLayer(() =>
              Effect.gen(function* () {
                yield* step(log, 'before');
                yield* durableSleep('pause', '500 millis');
                yield* step(log, 'after');
                return 'done';
              }),
            ),
          );
          const one = yield* startProcess(process);
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(one.run(Order.poll(executionId)), 'Suspended');
          yield* one.stop;
          // Nothing runs the timer while no process is up.
          yield* Effect.sleep('700 millis');

          const two = yield* startProcess(process);
          expect(yield* two.run(Order.execute({ id: 'a' }))).toBe('done');
          expect(log).toEqual(['before', 'after']);
        }));

      test('takes over a run whose process crashed while it held the job', (engine) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const log: Array<string> = [];
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          // A worker that claims the run and is never heard from again.
          const claimed = yield* backend.claim(engine, { token: 'crashed', lockMs: 100 });
          expect(claimed._tag).toBe('Claimed');

          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => step(log, 'work')),
            ),
          );
          const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
          expect(result).toEqual(new Workflow.Complete({ exit: Exit.succeed('work') }));
          expect(log).toEqual(['work']);
        }));

      test('puts a run back when its workflow is not registered here, for a process that has it', (engine) =>
        Effect.gen(function* () {
          // Runs a worker, but knows nothing of orders.
          const other = yield* startProcess(
            engineLayer(
              engine,
              Shipment.toLayer(() => Effect.succeed('shipped')),
            ),
          );
          const executionId = yield* other.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* eventually(countsOf(engine), (counts) => counts.delayed === 1);
          expect(Option.isNone(yield* other.run(Order.poll(executionId)))).toBe(true);

          yield* other.stop;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => Effect.succeed('ordered')),
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('ordered');
        }));

      test('keeps the executions of two engine names apart', (engine) =>
        Effect.gen(function* () {
          const otherEngine = `${engine}-other`;
          const one = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => Effect.succeed('one')),
            ),
          );
          const two = yield* startProcess(
            engineLayer(
              otherEngine,
              Order.toLayer(() => Effect.succeed('two')),
            ),
          );
          expect(yield* one.run(Order.execute({ id: 'a' }))).toBe('one');
          expect(yield* two.run(Order.execute({ id: 'a' }))).toBe('two');
        }));
    });

    describe('retention', () => {
      test('forgets a completed execution after its retention, so the payload runs again', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => Effect.sync(() => `run ${++runs}`)),
              { retention: '300 millis' },
            ),
          );
          const executionId = yield* app.run(Order.executionId({ id: 'a' }));
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('run 1');
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('run 1');
          yield* eventually(app.run(Order.poll(executionId)), Option.isNone);
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('run 2');
        }));
    });
  });
}

describe('QueueWorkflowEngine options', () => {
  it('rejects invalid options when the layer is made', () => {
    expect(() => QueueWorkflowEngine.layer({ name: '' })).toThrow(RangeError);
    expect(() => QueueWorkflowEngine.layer({ name: 'bad{name}' })).toThrow(RangeError);
    expect(() => QueueWorkflowEngine.layer({ concurrency: 0 })).toThrow(RangeError);
    expect(() => QueueWorkflowEngine.layer({ defectAttempts: 0 })).toThrow(RangeError);
    expect(() => QueueWorkflowEngine.layer({ retention: -1 })).toThrow(RangeError);
    expect(() => QueueWorkflowEngine.layer({ retention: Number.NaN })).toThrow(RangeError);
    expect(() => QueueWorkflowEngine.layer({ worker: { lockDuration: 0 } })).toThrow(RangeError);
    expect(Layer.isLayer(QueueWorkflowEngine.layer({ name: 'billing', concurrency: 5, retention: '7 days' }))).toBe(
      true,
    );
  });

  it.live('rejects an execution id that cannot be stored, as a defect', () => {
    const program = Effect.gen(function* () {
      const app = yield* startProcess(
        engineLayer(
          uniqueQueueName('workflow'),
          Order.toLayer(() => Effect.succeed('x')),
        ),
      );
      const exit = yield* Effect.exit(app.run(Order.resume('x'.repeat(300))));
      expect(Exit.isFailure(exit) && Cause.hasDies(exit.cause)).toBe(true);
    });
    return runTest(MemoryBackend.layer, program);
  });
});
