import { describe, expect, it } from '@effect/vitest';
import {
  Cause,
  Clock,
  Context,
  DateTime,
  Deferred,
  Duration,
  Effect,
  Equal,
  Exit,
  Fiber,
  Layer,
  Logger,
  Option,
  Schedule,
  Schema,
  Stream,
} from 'effect';
import type { Scope } from 'effect';
import { RpcTest } from 'effect/rpc';
import { TestClock } from 'effect/testing';
import {
  Activity,
  DurableClock,
  DurableDeferred,
  Workflow,
  WorkflowEngine,
  WorkflowProxy,
  WorkflowProxyServer,
} from 'effect/workflow';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import { WakeMode } from '../../src/workflow/workflow.type.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually, NO_JOBS } from '../support/job-test.util.ts';
import { timed, wrapBackend } from '../support/worker-test.util.ts';
import {
  awaitResult,
  clockJobIdOf,
  countsOf,
  engineLayer,
  FAST_ENGINE,
  hookedBackend,
  jobIdsOf,
  startProcess,
  storeDown,
  storedExecution,
  storedValue,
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

/** A service that two workflows are given different implementations of. */
class Store extends Context.Service<Store, { readonly name: string }>()('test/Store') {}

/** Only a finished run can tell a caller the result: its retry schedule never comes round. */
const Patient = Workflow.make('Patient', {
  payload: { id: Schema.String },
  success: Schema.String,
  idempotencyKey: ({ id }) => id,
  suspendedRetrySchedule: Schedule.spaced('1 hour'),
});

/** The same executions as `Patient`, for a caller that looks again every 300 ms. */
const Checked = Workflow.make('Patient', {
  payload: { id: Schema.String },
  success: Schema.String,
  idempotencyKey: ({ id }) => id,
  suspendedRetrySchedule: Schedule.spaced('300 millis'),
});

class Declined extends Schema.TaggedError<Declined>()('Declined', { reason: Schema.String }) {}

const Payment = Workflow.make('Payment', {
  payload: { id: Schema.String },
  success: Schema.Number,
  error: Declined,
  idempotencyKey: ({ id }) => id,
});

/** The key is one field of the payload: two payloads can differ and be the same execution. */
const Note = Workflow.make('Note', {
  payload: { id: Schema.String, text: Schema.String },
  success: Schema.String,
  idempotencyKey: ({ id }) => id,
});

const ParcelFields = {
  note: Schema.optional(Schema.String),
  label: Schema.Uint8Array,
  sentAt: Schema.Date,
  sizes: Schema.Array(Schema.Number),
  route: Schema.Struct({ from: Schema.String, via: Schema.NullOr(Schema.String) }),
};

/** A payload and a result whose stored forms differ from their types, with a key that may be absent. */
const Parcel = Workflow.make('Parcel', {
  payload: { id: Schema.String, ...ParcelFields },
  success: Schema.Struct(ParcelFields),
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

/** A gate a test opens by hand, to hold an activity inside a run. */
function makeGate() {
  const deferred = Deferred.makeUnsafe<void>();
  return { wait: Deferred.await(deferred), open: Deferred.succeed(deferred, undefined) };
}

function until(read: () => boolean, timeout: Duration.Input = '5 seconds') {
  return eventually(Effect.sync(read), (isTrue) => isTrue, timeout);
}

/** Waits until the engine has no job that is waiting or active, and returns its counts. */
function settledCounts(engine: string) {
  return eventually(countsOf(engine), (counts) => counts.active === 0 && counts.waiting === 0);
}

function isInterrupted(result: Workflow.Result<unknown, unknown>): boolean {
  return result._tag === 'Complete' && Exit.isFailure(result.exit) && Cause.hasInterruptsOnly(result.exit.cause);
}

function defectOf(exit: Exit.Exit<unknown, unknown>): unknown {
  return Exit.isFailure(exit) && Cause.hasDies(exit.cause) ? Cause.squash(exit.cause) : undefined;
}

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`Starting workflows on ${backendName}`, () => {
    function test(
      title: string,
      body: (engine: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
      timeout = 20_000,
    ) {
      it.live(title, () => runTest(backendLayer, body(uniqueQueueName('workflow'))), timeout);
    }

    describe('starting an execution', () => {
      test('gives an execution the id its payload hashes to, in every process and inside the workflow', (engine) =>
        Effect.gen(function* () {
          let seenInside: string | undefined;
          const worker = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer((_, executionId) =>
                Effect.gen(function* () {
                  seenInside = (yield* WorkflowEngine.WorkflowInstance).executionId;
                  return executionId;
                }),
              ),
            ),
          );
          const client = yield* startProcess(engineLayer(engine));
          const expected = yield* Order.executionId({ id: 'a' });
          expect(yield* client.run(Order.execute({ id: 'a' }, { discard: true }))).toBe(expected);
          expect(yield* worker.run(Order.execute({ id: 'a' }, { discard: true }))).toBe(expected);
          expect(yield* client.run(Order.execute({ id: 'a' }))).toBe(expected);
          expect(seenInside).toBe(expected);

          // Another key, and the same key under another workflow, are other executions.
          expect(yield* Order.executionId({ id: 'b' })).not.toBe(expected);
          expect(yield* Shipment.executionId({ id: 'a' })).not.toBe(expected);
          expect(yield* storedValue(engine, Order, expected, 'payload')).toBe('{"id":"a"}');
        }));

      test('joins the running execution when its payload is started again', (engine) =>
        Effect.gen(function* () {
          const gate = makeGate();
          let bodyRuns = 0;
          let activityRuns = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(({ id }) => {
                bodyRuns++;
                return Activity.make({
                  name: 'work',
                  success: Schema.String,
                  execute: Effect.gen(function* () {
                    activityRuns++;
                    yield* gate.wait;
                    return `done ${id}`;
                  }),
                });
              }),
            ),
          );
          const first = yield* app.run(Order.execute({ id: 'a' })).pipe(Effect.forkScoped);
          yield* until(() => activityRuns === 1);
          const second = yield* app.run(Order.execute({ id: 'a' })).pipe(Effect.forkScoped);
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          expect(executionId).toBe(yield* Order.executionId({ id: 'a' }));

          yield* Effect.sleep('300 millis');
          // Still the one run, in progress: the later starts added nothing and nobody has an answer yet.
          expect(yield* countsOf(engine)).toEqual({ ...NO_JOBS, active: 1 });
          expect(Option.isNone(yield* app.run(Order.poll(executionId)))).toBe(true);
          expect([first.pollUnsafe(), second.pollUnsafe()]).toEqual([undefined, undefined]);

          yield* gate.open;
          expect(yield* Fiber.join(first)).toBe('done a');
          expect(yield* Fiber.join(second)).toBe('done a');
          expect([bodyRuns, activityRuns]).toEqual([1, 1]);
          expect(yield* settledCounts(engine)).toEqual(NO_JOBS);
        }));

      test('gives one result to callers in two processes that start a payload while it runs', (engine) =>
        Effect.gen(function* () {
          const gate = makeGate();
          let activityRuns = 0;
          const worker = yield* startProcess(
            engineLayer(
              engine,
              Payment.toLayer(() =>
                Activity.make({
                  name: 'charge',
                  success: Schema.Number,
                  execute: Effect.gen(function* () {
                    activityRuns++;
                    yield* gate.wait;
                    return 42;
                  }),
                }),
              ),
            ),
          );
          const client = yield* startProcess(engineLayer(engine));
          const fromClient = yield* client.run(Payment.execute({ id: 'a' })).pipe(Effect.forkScoped);
          yield* until(() => activityRuns === 1);
          const fromWorker = yield* worker.run(Payment.execute({ id: 'a' })).pipe(Effect.forkScoped);
          yield* Effect.sleep('100 millis');
          yield* gate.open;
          expect(yield* Fiber.join(fromClient)).toBe(42);
          expect(yield* Fiber.join(fromWorker)).toBe(42);
          expect(activityRuns).toBe(1);
        }));

      test('runs the workflow once when many callers start one payload at the same moment', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let bodyRuns = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(({ id }) => {
                bodyRuns++;
                return step(log, 'work', `done ${id}`);
              }),
            ),
          );
          const [results, executionIds] = yield* Effect.all(
            [
              Effect.all(
                Array.from({ length: 12 }, () => app.run(Order.execute({ id: 'a' }))),
                { concurrency: 'unbounded' },
              ),
              Effect.all(
                Array.from({ length: 6 }, () => app.run(Order.execute({ id: 'a' }, { discard: true }))),
                { concurrency: 'unbounded' },
              ),
            ],
            { concurrency: 'unbounded' },
          );
          expect(new Set(results)).toEqual(new Set(['done a']));
          expect(new Set(executionIds)).toEqual(new Set([yield* Order.executionId({ id: 'a' })]));
          expect(yield* settledCounts(engine)).toEqual(NO_JOBS);
          expect(bodyRuns).toBe(1);
          expect(log).toEqual(['work']);
        }));

      test('runs the workflow once when two processes start one payload at the same moment', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let bodyRuns = 0;
          let running = 0;
          let mostRunning = 0;
          const workflows = Order.toLayer(({ id }) =>
            Effect.gen(function* () {
              bodyRuns++;
              mostRunning = Math.max(mostRunning, ++running);
              yield* Effect.addFinalizer(() => Effect.sync(() => running--));
              yield* Effect.sleep('100 millis');
              return yield* step(log, 'work', `done ${id}`);
            }).pipe(Effect.scoped),
          );
          const one = yield* startProcess(engineLayer(engine, workflows));
          const two = yield* startProcess(engineLayer(engine, workflows));
          const results = yield* Effect.all(
            Array.from({ length: 16 }, (_, i) => (i % 2 === 0 ? one : two).run(Order.execute({ id: 'a' }))),
            { concurrency: 'unbounded' },
          );
          expect(new Set(results)).toEqual(new Set(['done a']));
          expect(yield* settledCounts(engine)).toEqual(NO_JOBS);
          expect([bodyRuns, mostRunning]).toEqual([1, 1]);
          expect(log).toEqual(['work']);
        }));

      test('keeps the first payload when its key is started again with other fields', (engine) =>
        Effect.gen(function* () {
          const seen: Array<string> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Note.toLayer(({ text }) =>
                Effect.gen(function* () {
                  seen.push(text);
                  yield* DurableDeferred.await(Approved);
                  return text;
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Note.execute({ id: 'a', text: 'first' }, { discard: true }));
          yield* awaitResult(app.run(Note.poll(executionId)), 'Suspended');
          expect(yield* app.run(Note.execute({ id: 'a', text: 'second' }, { discard: true }))).toBe(executionId);
          yield* app.run(approve(Note, executionId, 'grace'));
          expect(yield* app.run(Note.execute({ id: 'a', text: 'second' }))).toBe('first');
          expect(yield* app.run(Note.execute({ id: 'a', text: 'third' }))).toBe('first');
          expect(new Set(seen)).toEqual(new Set(['first']));
          expect(yield* storedValue(engine, Note, executionId, 'payload')).toBe('{"id":"a","text":"first"}');
        }));

      test('stores a start made before any process runs workflows, and runs it once one does', (engine) =>
        Effect.gen(function* () {
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          expect(Option.isNone(yield* client.run(Order.poll(executionId)))).toBe(true);
          expect(yield* jobIdsOf(engine, JobState.WAITING)).toEqual([`run/0/Order/${executionId}`]);
          expect(yield* storedExecution(engine, Order, executionId)).toEqual({
            id: expect.any(String) as string,
            workflowName: 'Order',
            parents: [],
            wake: WakeMode.EXPLICIT,
            generation: 0,
          });
          // Starting it again and signalling it are accepted too, and add no second job.
          expect(yield* client.run(Order.execute({ id: 'a' }, { discard: true }))).toBe(executionId);
          yield* client.run(approve(Order, executionId, 'grace'));
          expect(yield* countsOf(engine)).toEqual({ ...NO_JOBS, waiting: 1 });

          let runs = 0;
          yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => {
                runs++;
                return Effect.map(DurableDeferred.await(Approved), (by) => `approved by ${by}`);
              }),
            ),
          );
          const result = yield* awaitResult(client.run(Order.poll(executionId)), 'Complete');
          expect(result).toEqual(new Workflow.Complete({ exit: Exit.succeed('approved by grace') }));
          // The signal was there before the first run looked for it.
          expect(runs).toBe(1);
          expect(yield* settledCounts(engine)).toEqual(NO_JOBS);
        }));

      test('uses a deferred completed before its execution was started', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => {
                runs++;
                return Effect.map(DurableDeferred.await(Approved), (by) => `approved by ${by}`);
              }),
            ),
          );
          const executionId = yield* Order.executionId({ id: 'a' });
          yield* app.run(approve(Order, executionId, 'early'));
          // The signal alone starts nothing.
          expect(Option.isNone(yield* app.run(Order.poll(executionId)))).toBe(true);
          expect(yield* countsOf(engine)).toEqual(NO_JOBS);

          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('approved by early');
          expect(runs).toBe(1);
        }));

      test('completes an execution interrupted before any process ran it, without running an activity', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* client.run(Order.interrupt(executionId));
          expect(yield* countsOf(engine)).toEqual({ ...NO_JOBS, waiting: 1 });

          yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => step(log, 'charge')),
            ),
          );
          const result = yield* awaitResult(client.run(Order.poll(executionId)), 'Complete');
          expect(isInterrupted(result)).toBe(true);
          expect(log).toEqual([]);
        }));

      test('carries optional, binary, date and nested values through the payload and the result', (engine) =>
        Effect.gen(function* () {
          const seen: Array<unknown> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Parcel.toLayer(({ id: _id, ...fields }) =>
                Effect.gen(function* () {
                  seen.push(fields);
                  // The run after the sleep decodes the payload from the store again.
                  yield* durableSleep('pause', '100 millis');
                  return fields;
                }),
              ),
            ),
          );
          const full = {
            note: 'fragile ✓',
            label: new Uint8Array([0, 1, 127, 128, 255]),
            sentAt: new Date('2026-12-03T10:00:00.123Z'),
            sizes: [0, -1.5, 1e21, Number.MAX_SAFE_INTEGER],
            route: { from: 'Kyiv', via: 'Lviv' },
          };
          const bare = { label: new Uint8Array(), sentAt: new Date(0), sizes: [], route: { from: '', via: null } };

          const fullResult = yield* app.run(Parcel.execute({ id: 'full', ...full }));
          expect(fullResult).toEqual(full);
          expect(fullResult.label).toBeInstanceOf(Uint8Array);
          expect(fullResult.sentAt).toBeInstanceOf(Date);

          const bareResult = yield* app.run(Parcel.execute({ id: 'bare', ...bare }));
          expect(bareResult).toEqual(bare);
          expect('note' in bareResult).toBe(false);
          // Both runs of each execution saw the payload the caller gave.
          expect(seen).toEqual([full, full, bare, bare]);
        }));

      test('rejects a payload that does not fit the schema, as a defect, and stores nothing', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => Effect.sync(() => `run ${++runs}`)),
            ),
          );
          const wrong = JSON.parse('{"id":42}') as { id: string };
          for (const start of [
            Order.execute(wrong),
            Order.execute(wrong, { discard: true }),
            Order.executionId(wrong),
          ]) {
            const exit = yield* Effect.exit(app.run(start));
            expect(defectOf(exit)).toBeDefined();
          }
          expect(yield* countsOf(engine)).toEqual(NO_JOBS);
          expect(runs).toBe(0);
        }));

      test('completes an execution with a defect when its stored payload does not fit the schema that runs it', (engine) =>
        Effect.gen(function* () {
          // Two deployments disagree about the payload of one workflow name.
          const NumberedOrder = Workflow.make('Order', {
            payload: { id: Schema.Number },
            success: Schema.String,
            error: Schema.String,
            idempotencyKey: ({ id }) => String(id),
          });
          let runs = 0;
          yield* startProcess(
            engineLayer(
              engine,
              NumberedOrder.toLayer(() => Effect.sync(() => `run ${++runs}`)),
            ),
          );
          const client = yield* startProcess(engineLayer(engine));
          const exit = yield* Effect.exit(client.run(Order.execute({ id: 'a' })));
          expect(defectOf(exit)).toBeDefined();
          expect(runs).toBe(0);

          const executionId = yield* Order.executionId({ id: 'a' });
          const result = yield* awaitResult(client.run(Order.poll(executionId)), 'Complete');
          expect(result._tag === 'Complete' && defectOf(result.exit) !== undefined).toBe(true);
          expect(yield* settledCounts(engine)).toEqual(NO_JOBS);
        }));

      test('fails a workflow that waits for its own execution, and lets one start itself without waiting', (engine) =>
        Effect.gen(function* () {
          const Self = Workflow.make('Self', {
            payload: { key: Schema.String, isDiscarded: Schema.Boolean },
            success: Schema.String,
            idempotencyKey: ({ key }) => key,
          });
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Self.toLayer((payload) => {
                runs++;
                return Self.execute(
                  { ...payload, isDiscarded: !payload.isDiscarded },
                  { discard: payload.isDiscarded },
                );
              }),
            ),
          );
          const discardedId = yield* app.run(Self.execute({ key: 'discard', isDiscarded: true }, { discard: true }));
          expect(yield* awaitResult(app.run(Self.poll(discardedId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed(discardedId) }),
          );
          expect(runs).toBe(1);
          expect(yield* storedExecution(engine, Self, discardedId)).toMatchObject({ parents: [] });

          const awaitedId = yield* app.run(Self.execute({ key: 'await', isDiscarded: false }, { discard: true }));
          const awaited = yield* awaitResult(app.run(Self.poll(awaitedId)), 'Complete');
          const defect = awaited._tag === 'Complete' ? String(defectOf(awaited.exit)) : '';
          expect(defect).toContain('Self');
          expect(defect).toContain(awaitedId);
          expect(yield* settledCounts(engine)).toEqual(NO_JOBS);
        }));

      test('runs a child once when its parent starts it twice at once, and again after it completed', (engine) =>
        Effect.gen(function* () {
          let childRuns = 0;
          const workflows = Layer.mergeAll(
            Order.toLayer(({ id }) =>
              Effect.gen(function* () {
                const both = yield* Effect.all([Shipment.execute({ id }), Shipment.execute({ id })], {
                  concurrency: 'unbounded',
                });
                const again = yield* Shipment.execute({ id });
                const againId = yield* Shipment.execute({ id }, { discard: true });
                return [...both, again, againId].join(',');
              }),
            ),
            Shipment.toLayer(({ id }) =>
              Effect.gen(function* () {
                childRuns++;
                yield* durableSleep('label', '150 millis');
                return `track-${id}`;
              }),
            ),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const childId = yield* Shipment.executionId({ id: 'a' });
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe(`track-a,track-a,track-a,${childId}`);
          // The child ran twice: once to its sleep and once from it.
          expect(childRuns).toBe(2);
          const parentId = yield* Order.executionId({ id: 'a' });
          expect((yield* storedExecution(engine, Shipment, childId))?.parents).toEqual([
            { workflowName: 'Order', executionId: parentId },
          ]);
        }));

      test('runs a workflow through a WorkflowProxy client, as the execution of its payload', (engine) =>
        Effect.gen(function* () {
          const workflows = [Order] as const;
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(({ id }) =>
                Effect.gen(function* () {
                  runs++;
                  return id === 'held' ? yield* DurableDeferred.await(Approved) : `done-${id}`;
                }),
              ),
            ),
          );
          yield* Effect.gen(function* () {
            const client = yield* RpcTest.makeClient(WorkflowProxy.toRpcGroup(workflows));
            expect(yield* client.Order({ id: 'proxy:id' })).toBe('done-proxy:id');
            const executionId = yield* Order.executionId({ id: 'proxy:id' });
            expect(yield* Order.poll(executionId)).toEqual(
              Option.some(new Workflow.Complete({ exit: Exit.succeed('done-proxy:id') })),
            );
            expect(yield* client.OrderDiscard({ id: 'proxy:id' })).toBe(executionId);
            expect(runs).toBe(1);

            const heldId = yield* client.OrderDiscard({ id: 'held' });
            yield* awaitResult(Order.poll(heldId), 'Suspended');
            yield* client.OrderResume({ executionId: heldId });
            yield* until(() => runs === 3);
            yield* approve(Order, heldId, 'grace');
            expect(yield* client.Order({ id: 'held' })).toBe('grace');
          }).pipe(Effect.provide(WorkflowProxyServer.layerRpcHandlers(workflows)), Effect.scoped, app.run);
        }));
    });

    describe('waiting for a result', () => {
      test('gives a completed result to any process, as often as it asks, without running again', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const process = engineLayer(
            engine,
            Order.toLayer(({ id }) => step(log, 'reserve', `reserved ${id}`)),
          );
          const one = yield* startProcess(process);
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          const complete = new Workflow.Complete({ exit: Exit.succeed('reserved a') });
          expect(yield* awaitResult(one.run(Order.poll(executionId)), 'Complete')).toEqual(complete);

          const client = yield* startProcess(engineLayer(engine));
          for (let i = 0; i < 3; i++) {
            expect(yield* client.run(Order.poll(executionId))).toEqual(Option.some(complete));
            expect(yield* client.run(Order.execute({ id: 'a' }))).toBe('reserved a');
          }
          expect(yield* client.run(Order.execute({ id: 'a' }, { discard: true }))).toBe(executionId);

          // A process started after the one that ran it has stopped reads the same result.
          yield* one.stop;
          const two = yield* startProcess(process);
          expect(yield* two.run(Order.poll(executionId))).toEqual(Option.some(complete));
          expect(yield* two.run(Order.execute({ id: 'a' }))).toBe('reserved a');
          expect(log).toEqual(['reserve']);
          expect(yield* settledCounts(engine)).toEqual(NO_JOBS);
        }));

      test('gives a stored failure to later callers in any process, as the typed error', (engine) =>
        Effect.gen(function* () {
          let attempts = 0;
          const worker = yield* startProcess(
            engineLayer(
              engine,
              Payment.toLayer(() =>
                Effect.suspend(() => {
                  attempts++;
                  return Effect.fail(new Declined({ reason: 'no funds' }));
                }),
              ),
            ),
          );
          const first = yield* Effect.flip(worker.run(Payment.execute({ id: 'a' })));
          expect(first).toBeInstanceOf(Declined);

          const client = yield* startProcess(engineLayer(engine));
          const later = yield* Effect.flip(client.run(Payment.execute({ id: 'a' })));
          expect(later).toBeInstanceOf(Declined);
          expect(later.reason).toBe('no funds');
          const polled = yield* client.run(Payment.poll(yield* Payment.executionId({ id: 'a' })));
          expect(polled).toEqual(
            Option.some(new Workflow.Complete({ exit: Exit.fail(new Declined({ reason: 'no funds' })) })),
          );
          expect(attempts).toBe(1);
        }));

      test('reports through poll whether an execution is unknown, running, suspended or complete', (engine) =>
        Effect.gen(function* () {
          const gate = makeGate();
          let entered = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* Activity.make({
                    name: 'hold',
                    execute: Effect.suspend(() => {
                      entered++;
                      return gate.wait;
                    }),
                  });
                  const by = yield* DurableDeferred.await(Approved);
                  return by === 'nobody' ? yield* Effect.fail('refused') : `approved by ${by}`;
                }),
              ),
            ),
          );
          expect(Option.isNone(yield* app.run(Order.poll(yield* Order.executionId({ id: 'unknown' }))))).toBe(true);

          const approved = yield* app.run(Order.execute({ id: 'approved' }, { discard: true }));
          yield* until(() => entered === 1);
          yield* Effect.sleep('100 millis');
          expect(Option.isNone(yield* app.run(Order.poll(approved)))).toBe(true);

          yield* gate.open;
          const suspended = yield* awaitResult(app.run(Order.poll(approved)), 'Suspended');
          expect(suspended).toEqual(new Workflow.Suspended({}));
          expect(yield* app.run(Order.poll(approved))).toEqual(Option.some(suspended));

          yield* app.run(approve(Order, approved, 'grace'));
          expect(yield* awaitResult(app.run(Order.poll(approved)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('approved by grace') }),
          );

          const refused = yield* app.run(Order.execute({ id: 'refused' }, { discard: true }));
          yield* app.run(approve(Order, refused, 'nobody'));
          expect(yield* awaitResult(app.run(Order.poll(refused)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.fail('refused') }),
          );

          const interrupted = yield* app.run(Order.execute({ id: 'interrupted' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(interrupted)), 'Suspended');
          yield* app.run(Order.interrupt(interrupted));
          expect(isInterrupted(yield* awaitResult(app.run(Order.poll(interrupted)), 'Complete'))).toBe(true);
        }));

      test('reports an execution suspended by a failure the same way before and after wakes that do not concern it', (engine) =>
        Effect.gen(function* () {
          const Flaky = Order.annotate(Workflow.SuspendOnFailure, true);
          let attempts = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Flaky.toLayer(() =>
                Effect.suspend(() => {
                  attempts++;
                  return Effect.fail('broken');
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Flaky.execute({ id: 'a' }, { discard: true }));
          const suspended = yield* awaitResult(app.run(Flaky.poll(executionId)), 'Suspended');
          expect(suspended).toMatchObject({ _tag: 'Suspended', failed: true });

          // A signal and another start of the payload are not what it waits for.
          yield* app.run(approve(Flaky, executionId, 'someone'));
          expect(yield* app.run(Flaky.execute({ id: 'a' }, { discard: true }))).toBe(executionId);
          yield* Effect.sleep('300 millis');
          expect(yield* app.run(Flaky.poll(executionId))).toEqual(Option.some(suspended));
          expect(attempts).toBe(1);
          expect(yield* countsOf(engine)).toEqual(NO_JOBS);
        }));

      test('reports no result while the first run is in progress, even once what it will wait for is there', (engine) =>
        Effect.gen(function* () {
          const gate = makeGate();
          let entered = 0;
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  runs++;
                  yield* Activity.make({
                    name: 'hold',
                    execute: Effect.suspend(() => {
                      entered++;
                      return gate.wait;
                    }),
                  });
                  return yield* DurableDeferred.await(Approved);
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => entered === 1);
          yield* app.run(approve(Order, executionId, 'grace'));
          yield* Effect.sleep('200 millis');
          expect(Option.isNone(yield* app.run(Order.poll(executionId)))).toBe(true);

          yield* gate.open;
          expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('grace') }),
          );
          // The signal arrived mid-run and the run found it: nothing was replayed for it.
          expect([entered, runs]).toEqual([1, 1]);
        }));

      test('reports no result for a suspended execution from the moment a run is asked for until it ends', (engine) =>
        Effect.gen(function* () {
          const process = engineLayer(
            engine,
            Order.toLayer(() => DurableDeferred.await(Approved)),
          );
          const worker = yield* startProcess(process);
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(client.run(Order.poll(executionId)), 'Suspended');
          yield* worker.stop;

          // Nobody is there to run it: the request stays, and the last result is no longer the answer.
          yield* client.run(Order.resume(executionId));
          yield* Effect.sleep('200 millis');
          expect(Option.isNone(yield* client.run(Order.poll(executionId)))).toBe(true);
          expect(yield* storedExecution(engine, Order, executionId)).toMatchObject({
            wake: WakeMode.EXPLICIT,
            result: { _tag: 'Suspended' },
          });

          yield* startProcess(process);
          expect((yield* awaitResult(client.run(Order.poll(executionId)), 'Suspended'))._tag).toBe('Suspended');
        }));

      test('keeps reporting a completed execution as complete, whatever arrives afterwards', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(({ id }) => Effect.sync(() => `run ${++runs} of ${id}`)),
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('run 1 of a');
          const executionId = yield* Order.executionId({ id: 'a' });
          const complete = yield* app.run(Order.poll(executionId));

          yield* app.run(Order.resume(executionId));
          yield* app.run(approve(Order, executionId, 'late'));
          yield* app.run(Order.interrupt(executionId));
          yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* Effect.sleep('300 millis');
          expect(yield* app.run(Order.poll(executionId))).toEqual(complete);
          expect(complete).toEqual(Option.some(new Workflow.Complete({ exit: Exit.succeed('run 1 of a') })));
          expect(yield* countsOf(engine)).toEqual(NO_JOBS);
          expect(runs).toBe(1);
        }));

      test('lets a workflow poll another execution from inside its body', (engine) =>
        Effect.gen(function* () {
          const workflows = Layer.mergeAll(
            Order.toLayer(({ id }) =>
              Effect.gen(function* () {
                const shipmentId = yield* Shipment.executionId({ id });
                const before = yield* Shipment.poll(shipmentId);
                yield* Shipment.execute({ id });
                const after = yield* Shipment.poll(shipmentId);
                return `${before._tag}, ${Option.isSome(after) && after.value._tag === 'Complete' ? 'Complete' : 'other'}`;
              }),
            ),
            Shipment.toLayer(({ id }) => Effect.succeed(`track-${id}`)),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
          // The body ran again once the child was complete, and that run found it complete before and after.
          expect(result).toEqual(new Workflow.Complete({ exit: Exit.succeed('Some, Complete') }));
        }));

      test('wakes a caller in a process that runs nothing, through every suspension of the execution', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let runs = 0;
          yield* startProcess(
            engineLayer(
              engine,
              Patient.toLayer(({ id }) =>
                Effect.gen(function* () {
                  runs++;
                  yield* durableSleep('first', '150 millis');
                  yield* step(log, 'between');
                  yield* durableSleep('second', '150 millis');
                  const by = yield* DurableDeferred.await(Approved);
                  yield* durableSleep('third', '150 millis');
                  return `done ${id} for ${by}`;
                }),
              ),
            ),
          );
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* Patient.executionId({ id: 'a' });
          const waiting = yield* client.run(Patient.execute({ id: 'a' })).pipe(Effect.forkScoped);
          yield* until(() => runs === 3);
          expect(waiting.pollUnsafe()).toBeUndefined();
          yield* client.run(approve(Patient, executionId, 'grace'));
          // The caller's own schedule would look again in an hour.
          expect(yield* Fiber.join(waiting).pipe(Effect.timeout('10 seconds'))).toBe('done a for grace');
          expect(runs).toBe(5);
          expect(log).toEqual(['between']);
        }));

      test('leaves the execution alone when a caller gives up waiting', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const worker = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => {
                runs++;
                return Effect.map(DurableDeferred.await(Approved), (by) => `approved by ${by}`);
              }),
            ),
          );
          const client = yield* startProcess(engineLayer(engine));
          const abandoned = yield* client.run(Order.execute({ id: 'a' })).pipe(Effect.forkScoped);
          const executionId = yield* Order.executionId({ id: 'a' });
          yield* awaitResult(client.run(Order.poll(executionId)), 'Suspended');
          yield* Fiber.interrupt(abandoned);
          // A deadline on the wait ends the wait, and nothing else.
          expect(yield* Effect.timeoutOption(client.run(Order.execute({ id: 'a' })), '300 millis')).toEqual(
            Option.none(),
          );
          expect(yield* Effect.timeoutOption(worker.run(Order.execute({ id: 'a' })), '300 millis')).toEqual(
            Option.none(),
          );
          expect((yield* client.run(Order.poll(executionId))).pipe(Option.map((result) => result._tag))).toEqual(
            Option.some('Suspended'),
          );
          expect(yield* countsOf(engine)).toEqual(NO_JOBS);
          expect(runs).toBe(1);

          yield* client.run(approve(Order, executionId, 'grace'));
          expect(yield* client.run(Order.execute({ id: 'a' }))).toBe('approved by grace');
          expect(runs).toBe(2);
        }));

      test('keeps a caller waiting while no process runs the workflow, and answers once one does', (engine) =>
        Effect.gen(function* () {
          const client = yield* startProcess(engineLayer(engine));
          const waiting = yield* client.run(Order.execute({ id: 'a' })).pipe(Effect.forkScoped);
          yield* Effect.sleep('500 millis');
          expect(waiting.pollUnsafe()).toBeUndefined();
          expect(yield* countsOf(engine)).toEqual({ ...NO_JOBS, waiting: 1 });

          yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(({ id }) => Effect.succeed(`done ${id}`)),
            ),
          );
          expect(yield* Fiber.join(waiting).pipe(Effect.timeout('10 seconds'))).toBe('done a');
        }));

      test('gives the result to a caller that never hears of the run ending, when its own schedule looks again', (engine) =>
        Effect.gen(function* () {
          const worker = yield* startProcess(
            engineLayer(
              engine,
              Patient.toLayer(() => DurableDeferred.await(Approved)),
            ),
          );
          // A client whose event stream stays silent: the completion never reaches it.
          const deaf = yield* wrapBackend(() => ({ subscribe: () => Effect.succeed(Stream.never) }));
          const client = yield* startProcess(withBackend(engineLayer(engine), deaf));
          const executionId = yield* worker.run(Patient.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(worker.run(Patient.poll(executionId)), 'Suspended');

          const checking = yield* client.run(Checked.execute({ id: 'a' })).pipe(Effect.forkScoped);
          const patient = yield* client.run(Patient.execute({ id: 'a' })).pipe(Effect.forkScoped);
          yield* Effect.sleep('100 millis');
          yield* worker.run(approve(Patient, executionId, 'grace'));
          yield* awaitResult(worker.run(Patient.poll(executionId)), 'Complete');

          expect(yield* Fiber.join(checking).pipe(Effect.timeout('10 seconds'))).toBe('grace');
          // The other caller only has the event to go by, and looks again in an hour.
          yield* Effect.sleep('400 millis');
          expect(patient.pollUnsafe()).toBeUndefined();
        }));
    });

    describe('a whole life', () => {
      test('retries, sleeps inside an activity, waits for a token, completes, and then only answers', (engine) =>
        Effect.gen(function* () {
          class SendEmailError extends Schema.TaggedError<SendEmailError>()('SendEmailError', {
            attempt: Schema.Number,
          }) {}
          const Email = Workflow.make('Email', {
            payload: { id: Schema.String, to: Schema.String },
            error: SendEmailError,
            idempotencyKey: ({ id }) => id,
          });
          const Trigger = DurableDeferred.make('trigger', { success: Schema.String });
          const sendAttempts: Array<number> = [];
          const flags = { finalizer: 0, compensation: 0, ensuring: 0, catchCause: 0, sleepRuns: 0, bodyRuns: 0 };
          let token: DurableDeferred.Token | undefined;
          let sleptUntil: DateTime.Utc | undefined;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Email.toLayer(() =>
                Effect.gen(function* () {
                  flags.bodyRuns++;
                  yield* Effect.addFinalizer(() => Effect.sync(() => flags.finalizer++));
                  yield* Activity.make({
                    name: 'SendEmail',
                    error: SendEmailError,
                    execute: Effect.gen(function* () {
                      const attempt = yield* Activity.CurrentAttempt;
                      sendAttempts.push(attempt);
                      if (attempt !== 5) {
                        return yield* new SendEmailError({ attempt });
                      }
                    }),
                  }).pipe(
                    Email.withCompensation(() => Effect.sync(() => flags.compensation++)),
                    Activity.retry({ times: 5 }),
                  );
                  sleptUntil = yield* Activity.make({
                    name: 'Sleep',
                    success: Schema.DateTimeUtc,
                    execute: Effect.gen(function* () {
                      flags.sleepRuns++;
                      yield* durableSleep('Some sleep', '300 millis');
                      return yield* DateTime.now;
                    }),
                  });
                  token = yield* DurableDeferred.token(Trigger);
                  yield* DurableDeferred.await(Trigger).pipe(
                    Effect.catchCause(() => Effect.sync(() => flags.catchCause++)),
                    Effect.ensuring(Effect.sync(() => flags.ensuring++)),
                  );
                }),
              ),
            ),
          );
          const caller = yield* app.run(Email.execute({ id: 'a', to: 'grace@example.com' })).pipe(Effect.forkScoped);
          const executionId = yield* Email.executionId({ id: 'a', to: 'grace@example.com' });
          yield* until(() => flags.ensuring === 1);
          yield* awaitResult(app.run(Email.poll(executionId)), 'Suspended');

          // Suspended at the deferred: the body's own scope has closed each time, nothing was compensated, and the
          // suspension could not be caught.
          expect(flags).toEqual({
            finalizer: 2,
            compensation: 0,
            ensuring: 1,
            catchCause: 0,
            sleepRuns: 2,
            bodyRuns: 2,
          });
          expect(sendAttempts).toEqual([1, 2, 3, 4, 5]);
          expect(sleptUntil !== undefined && DateTime.isUtc(sleptUntil)).toBe(true);
          expect(caller.pollUnsafe()).toBeUndefined();
          expect(token).toBe(DurableDeferred.tokenFromExecutionId(Trigger, { workflow: Email, executionId }));

          yield* app.run(
            DurableDeferred.done(Trigger, {
              token: Option.getOrThrow(Option.fromNullishOr(token)),
              exit: Exit.succeed('done'),
            }),
          );
          expect(yield* Fiber.join(caller).pipe(Effect.timeout('10 seconds'))).toBeUndefined();
          expect(yield* app.run(Email.execute({ id: 'a', to: 'grace@example.com' }))).toBeUndefined();
          expect(yield* app.run(Email.poll(executionId))).toEqual(
            Option.some(new Workflow.Complete({ exit: Exit.void })),
          );
          // The run that completed replayed everything from the store; the second execute ran nothing.
          expect(flags).toMatchObject({ bodyRuns: 3, sleepRuns: 2, compensation: 0, catchCause: 0 });
          expect(sendAttempts).toEqual([1, 2, 3, 4, 5]);
          expect(yield* settledCounts(engine)).toEqual(NO_JOBS);
        }));
    });

    describe('replaying', () => {
      test('runs the body from the top on every replay, and each finished activity once', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let bodyRuns = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  // Code outside an activity is not remembered: it runs on every replay.
                  bodyRuns++;
                  const collected: Array<string> = [];
                  for (const name of ['one', 'two', 'three', 'four']) {
                    collected.push(yield* step(log, name, `${name}@${bodyRuns}`));
                    yield* durableSleep(`after ${name}`, '100 millis');
                  }
                  return collected.join(' ');
                }),
              ),
            ),
          );
          // Each activity's result is the one from the run that first reached it.
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('one@1 two@2 three@3 four@4');
          expect(bodyRuns).toBe(5);
          expect(log).toEqual(['one', 'two', 'three', 'four']);
        }));

      test('resumes an execution from state written in the stored format', (engine) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const log: Array<string> = [];
          const executionId = yield* Order.executionId({ id: 'golden' });
          // What an earlier process left behind: suspended after `reserve`, waiting for `approved`.
          yield* backend.putState(engine, `Order/${executionId}`, {
            writes: [
              { key: 'payload', value: '{"id":"golden"}' },
              { key: 'activity/reserve/1', value: '{"_tag":"Success","value":"reserved long ago"}' },
              { key: 'execution', value: '{"parents":[],"generation":1,"result":{"_tag":"Suspended"}}' },
            ],
          });
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(({ id }) =>
                Effect.gen(function* () {
                  const reserved = yield* step(log, 'reserve', 'reserved just now');
                  const by = yield* DurableDeferred.await(Approved);
                  const charged = yield* step(log, 'charge', `charged ${id}`);
                  return `${reserved}, approved by ${by}, ${charged}`;
                }),
              ),
            ),
          );
          expect((yield* app.run(Order.poll(executionId))).pipe(Option.map((result) => result._tag))).toEqual(
            Option.some('Suspended'),
          );
          yield* app.run(approve(Order, executionId, 'grace'));
          expect(yield* app.run(Order.execute({ id: 'golden' }))).toBe(
            'reserved long ago, approved by grace, charged golden',
          );
          expect(log).toEqual(['charge']);
          expect(yield* storedValue(engine, Order, executionId, 'activity/charge/1')).toBe(
            '{"_tag":"Success","value":"charged golden"}',
          );
          expect(yield* storedValue(engine, Order, executionId, 'deferred/approved')).toBe(
            '{"_tag":"Success","value":"grace"}',
          );
          expect(yield* storedExecution(engine, Order, executionId)).toEqual({
            parents: [],
            generation: 1,
            result: {
              _tag: 'Complete',
              exit: { _tag: 'Success', value: 'reserved long ago, approved by grace, charged golden' },
            },
          });
        }));

      test('replays by activity name, without noticing that the code changed', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const version = (label: string, second: string) =>
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  const reserved = yield* step(log, 'reserve', `reserved by ${label}`);
                  yield* DurableDeferred.await(Approved);
                  const next = yield* step(log, second, `${second} by ${label}`);
                  return `${reserved}, ${next}`;
                }),
              ),
            );
          const old = yield* startProcess(version('v1', 'charge'));
          const executionId = yield* old.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(old.run(Order.poll(executionId)), 'Suspended');
          yield* old.stop;

          // The new code keeps the first activity's name and renames the second.
          const current = yield* startProcess(version('v2', 'charge card'));
          yield* current.run(approve(Order, executionId, 'grace'));
          expect(yield* current.run(Order.execute({ id: 'a' }))).toBe('reserved by v1, charge card by v2');
          expect(log).toEqual(['reserve', 'charge card']);
        }));

      test('completes the execution with the defect when the code that replays it dies', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const old = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => Effect.andThen(step(log, 'reserve'), DurableDeferred.await(Approved))),
            ),
          );
          const executionId = yield* old.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(old.run(Order.poll(executionId)), 'Suspended');
          yield* old.stop;

          const broken = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => Effect.andThen(step(log, 'reserve'), Effect.die(new Error('replay bug')))),
            ),
          );
          yield* broken.run(Order.resume(executionId));
          const result = yield* awaitResult(broken.run(Order.poll(executionId)), 'Complete');
          const defect = result._tag === 'Complete' ? defectOf(result.exit) : undefined;
          expect(defect).toBeInstanceOf(Error);
          expect(String(defect)).toContain('replay bug');
          expect(log).toEqual(['reserve']);
        }));
    });

    describe('engine names and workflow names', () => {
      test('keeps the executions, signals and jobs of two engine names apart', (engine) =>
        Effect.gen(function* () {
          const otherEngine = `${engine}-other`;
          const process = (name: string) =>
            engineLayer(
              name,
              Order.toLayer(() => Effect.map(DurableDeferred.await(Approved), (by) => `${by} on ${name}`)),
            );
          const one = yield* startProcess(process(engine));
          const two = yield* startProcess(process(otherEngine));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(one.run(Order.poll(executionId)), 'Suspended');
          // The other name has never heard of it.
          expect(Option.isNone(yield* two.run(Order.poll(executionId)))).toBe(true);
          expect(yield* storedExecution(otherEngine, Order, executionId)).toBeUndefined();

          expect(yield* two.run(Order.execute({ id: 'a' }, { discard: true }))).toBe(executionId);
          yield* awaitResult(two.run(Order.poll(executionId)), 'Suspended');
          yield* two.run(approve(Order, executionId, 'grace'));
          expect(yield* awaitResult(two.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed(`grace on ${otherEngine}`) }),
          );
          // The signal did not cross over.
          yield* Effect.sleep('200 millis');
          expect((yield* one.run(Order.poll(executionId))).pipe(Option.map((result) => result._tag))).toEqual(
            Option.some('Suspended'),
          );
          yield* one.run(approve(Order, executionId, 'ada'));
          expect(yield* one.run(Order.execute({ id: 'a' }))).toBe(`ada on ${engine}`);
        }));

      test("keeps two workflows apart when one is asked about the other's execution id", (engine) =>
        Effect.gen(function* () {
          const workflows = Layer.mergeAll(
            Order.toLayer(() => DurableDeferred.await(Approved)),
            Shipment.toLayer(() => DurableDeferred.await(Approved)),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const orderId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(orderId)), 'Suspended');
          expect(Option.isNone(yield* app.run(Shipment.poll(orderId)))).toBe(true);
          // Signalling, resuming or interrupting the shipment with that id leaves the order alone.
          yield* app.run(approve(Shipment, orderId, 'wrong workflow'));
          yield* app.run(Shipment.resume(orderId));
          yield* app.run(Shipment.interrupt(orderId));
          yield* Effect.sleep('200 millis');
          expect((yield* app.run(Order.poll(orderId))).pipe(Option.map((result) => result._tag))).toEqual(
            Option.some('Suspended'),
          );
          yield* app.run(approve(Order, orderId, 'grace'));
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('grace');
        }));

      test('cuts each of two workflows with one execution id short for its own signal', (engine) =>
        Effect.gen(function* () {
          const isBusy = [yield* Deferred.make<void>(), yield* Deferred.make<void>()] as const;
          /** Waits for the signal while an activity runs that only ends by being interrupted. */
          const signalled = (busy: Deferred.Deferred<void>) =>
            Effect.raceFirst(
              DurableDeferred.await(Approved),
              Activity.make({
                name: 'busy',
                success: Schema.String,
                execute: Effect.andThen(Deferred.succeed(busy, undefined), Effect.never),
              }),
            );
          const workflows = Layer.mergeAll(
            Order.toLayer(() => signalled(isBusy[0])),
            Shipment.toLayer(() => signalled(isBusy[1])),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const service = yield* app.run(Effect.service(WorkflowEngine.WorkflowEngine));
          const options = { executionId: 'same', payload: { id: 'a' }, discard: true } as const;
          yield* service.execute(Order, options);
          yield* Deferred.await(isBusy[0]);
          yield* service.execute(Shipment, options);
          yield* Deferred.await(isBusy[1]);
          yield* app.run(approve(Order, 'same', 'first'));
          expect(yield* awaitResult(app.run(Order.poll('same')), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('first') }),
          );
          yield* app.run(approve(Shipment, 'same', 'second'));
          expect(yield* awaitResult(app.run(Shipment.poll('same')), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('second') }),
          );
        }));

      test('runs a workflow whose name has spaces, slashes, braces and letters outside ASCII', (engine) =>
        Effect.gen(function* () {
          const Odd = Workflow.make('Order {v2}: résumé/📦 #1', {
            payload: { id: Schema.String },
            success: Schema.String,
            idempotencyKey: ({ id }) => id,
            suspendedRetrySchedule: Schedule.spaced('1 hour'),
          });
          const log: Array<string> = [];
          yield* startProcess(
            engineLayer(
              engine,
              Odd.toLayer(({ id }) =>
                Effect.gen(function* () {
                  const packed = yield* step(log, 'pack', `packed ${id}`);
                  yield* durableSleep('pause', '150 millis');
                  const by = yield* DurableDeferred.await(Approved);
                  return `${packed}, approved by ${by}`;
                }),
              ),
            ),
          );
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* Odd.executionId({ id: 'a' });
          // The caller is told of each run ending by the id of its job, which holds the name.
          const waiting = yield* client.run(Odd.execute({ id: 'a' })).pipe(Effect.forkScoped);
          yield* eventually(
            storedValue(engine, Odd, executionId, 'deferred/DurableClock/pause'),
            (fired) => fired !== undefined,
          );
          yield* awaitResult(client.run(Odd.poll(executionId)), 'Suspended');
          yield* client.run(approve(Odd, executionId, 'grace'));
          expect(yield* Fiber.join(waiting).pipe(Effect.timeout('10 seconds'))).toBe('packed a, approved by grace');
          expect(log).toEqual(['pack']);
          expect(yield* settledCounts(engine)).toEqual(NO_JOBS);
        }));

      test('gives each workflow the services it was registered with, whichever registered first', (engine) =>
        Effect.gen(function* () {
          const reads = Effect.map(Store, ({ name }) => name);
          const workflows = Layer.mergeAll(
            Order.toLayer(() => reads).pipe(Layer.provide(Layer.succeed(Store, { name: 'orders' }))),
            Shipment.toLayer(() => reads).pipe(Layer.provide(Layer.succeed(Store, { name: 'shipments' }))),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('orders');
          expect(yield* app.run(Shipment.execute({ id: 'a' }))).toBe('shipments');
        }));

      test('gives a workflow its own service where the whole app has another one', (engine) =>
        Effect.gen(function* () {
          const reads = Effect.map(Store, ({ name }) => name);
          const workflows = Layer.mergeAll(
            Order.toLayer(() => reads).pipe(Layer.provide(Layer.succeed(Store, { name: 'orders' }))),
            Shipment.toLayer(() => reads),
          );
          const app = yield* startProcess(
            engineLayer(engine, workflows).pipe(Layer.provide(Layer.succeed(Store, { name: 'app' }))),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('orders');
          expect(yield* app.run(Shipment.execute({ id: 'a' }))).toBe('app');
        }));

      test('runs the latest registration of a workflow name, without a warning', (engine) =>
        Effect.gen(function* () {
          const NumberedOrder = Workflow.make('Order', {
            payload: { id: Schema.Number },
            success: Schema.String,
            idempotencyKey: ({ id }) => String(id),
          });
          const warnings: Array<unknown> = [];
          const logger = Logger.make<unknown, void>((options) => {
            if (options.logLevel === 'Warn') {
              warnings.push(options.message);
            }
          });
          const app = yield* startProcess(engineLayer(engine));
          yield* Effect.gen(function* () {
            const service = yield* WorkflowEngine.WorkflowEngine;
            yield* service.register(Order, () => Effect.succeed('first'));
            yield* service.register(Order, () => Effect.succeed('second'));
            expect(yield* Order.execute({ id: 'a' })).toBe('second');
            // Effect's cluster engine warns here: the same name with another payload.
            yield* service.register(NumberedOrder, ({ id }) => Effect.succeed(`number ${id}`));
            expect(yield* NumberedOrder.execute({ id: 7 })).toBe('number 7');
          }).pipe(Effect.withLogger(logger), app.run);
          expect(warnings).toEqual([]);
        }));
    });

    describe('retention', () => {
      test('never forgets an execution that has not completed', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* step(log, 'reserve');
                  return yield* DurableDeferred.await(Approved);
                }),
              ),
              { retention: '150 millis' },
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          // Several retention periods pass while it is suspended.
          yield* Effect.sleep('700 millis');
          expect((yield* app.run(Order.poll(executionId))).pipe(Option.map((result) => result._tag))).toEqual(
            Option.some('Suspended'),
          );
          expect(yield* countsOf(engine)).toEqual(NO_JOBS);
          expect(yield* storedValue(engine, Order, executionId, 'activity/reserve/1')).toBeDefined();

          yield* app.run(approve(Order, executionId, 'grace'));
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('grace');
          expect(log).toEqual(['reserve']);
          // Only now does the retention start.
          yield* eventually(app.run(Order.poll(executionId)), Option.isNone);
        }));

      test('forgets a failed execution too, with everything stored for it', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* step(log, 'reserve');
                  const by = yield* DurableDeferred.await(Approved);
                  return yield* Effect.fail(`refused by ${by}`);
                }),
              ),
              { retention: '400 millis' },
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          yield* app.run(approve(Order, executionId, 'grace'));
          expect(yield* Effect.flip(app.run(Order.execute({ id: 'a' })))).toBe('refused by grace');
          const recordId = (yield* storedExecution(engine, Order, executionId))?.id ?? '';
          expect(yield* jobIdsOf(engine, JobState.DELAYED)).toEqual([`expire/Order/${executionId}/${recordId}`]);

          yield* eventually(app.run(Order.poll(executionId)), Option.isNone);
          for (const key of ['execution', 'payload', 'activity/reserve/1', 'deferred/approved']) {
            expect(yield* storedValue(engine, Order, executionId, key)).toBeUndefined();
          }
          expect(yield* settledCounts(engine)).toEqual(NO_JOBS);

          // Forgotten, the payload is a new execution with the same id, and nothing of the old one answers it.
          expect(yield* app.run(Order.execute({ id: 'a' }, { discard: true }))).toBe(executionId);
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          expect(log).toEqual(['reserve', 'reserve']);
        }));

      test('leaves an execution started over alone when the process that forgot the one before it dies in between', (engine) =>
        Effect.gen(function* () {
          const isForgotten = yield* Deferred.make<void>();
          const letGo = yield* Deferred.make<void>();
          // The first time an execution was removed, the process can no longer tell the queue so, nor keep its lock.
          const dying = yield* hookedBackend({
            beforeComplete: (_, id) =>
              Effect.flatMap(Deferred.isDone(isForgotten), (isDone) =>
                id.startsWith('expire/') && !isDone
                  ? Effect.andThen(Deferred.succeed(isForgotten, undefined), Deferred.await(letGo))
                  : Effect.void,
              ),
            beforeExtendLocks: () => Effect.fail(storeDown()),
          });
          const app = yield* startProcess(
            withBackend(
              engineLayer(
                engine,
                Order.toLayer(() => DurableDeferred.await(Approved)),
                { retention: '300 millis', worker: { ...FAST_ENGINE.worker, lockDuration: '1 second' } },
              ),
              dying,
            ),
          );
          yield* Effect.addFinalizer(() => Deferred.succeed(letGo, undefined));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          yield* app.run(approve(Order, executionId, 'grace'));
          yield* Deferred.await(isForgotten);

          yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          const second = yield* storedExecution(engine, Order, executionId);
          // The job that removed the first execution is taken over, and performed again.
          yield* eventually(countsOf(engine), (counts) => Equal.equals(counts, NO_JOBS), '10 seconds');
          expect((yield* storedExecution(engine, Order, executionId))?.id).toBe(second?.id);
          expect(second?.id).toBeDefined();
        }));

      test('keeps a completed execution, and schedules nothing, when no retention is set', (engine) =>
        Effect.gen(function* () {
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(({ id }) => Effect.succeed(`done ${id}`)),
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('done a');
          expect(yield* settledCounts(engine)).toEqual(NO_JOBS);
          yield* Effect.sleep('400 millis');
          expect(yield* storedExecution(engine, Order, yield* Order.executionId({ id: 'a' }))).toEqual({
            id: expect.any(String) as string,
            workflowName: 'Order',
            parents: [],
            generation: 0,
            result: { _tag: 'Complete', exit: { _tag: 'Success', value: 'done a' } },
          });
        }));

      test('starts a forgotten payload over with none of the timers of the execution before it', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  runs++;
                  yield* durableSleep('pause', '1500 millis');
                  return 'slept through';
                }),
              ),
              { retention: '100 millis' },
            ),
          );
          // An execution that ends, interrupted, with most of its sleep still to go.
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          yield* app.run(Order.interrupt(executionId));
          expect(isInterrupted(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete'))).toBe(true);
          yield* eventually(app.run(Order.poll(executionId)), Option.isNone);
          yield* Effect.sleep('600 millis');

          const [waited, result] = yield* timed(app.run(Order.execute({ id: 'a' })));
          expect(result).toBe('slept through');
          // Two runs of the old execution, and two of the new one: to its sleep and from it.
          expect(runs).toBe(4);
          expect(waited).toBeGreaterThanOrEqual(1_450);
          // The old timer came due during that sleep, and was nobody's.
          const timers = (yield* jobIdsOf(engine, JobState.DELAYED)).filter((id) => id.startsWith('clock/'));
          expect(timers).toEqual([]);
        }));

      test('stores nothing when the timer of a forgotten execution comes due', (engine) =>
        Effect.gen(function* () {
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => Effect.as(durableSleep('pause', '700 millis'), 'slept through')),
              { retention: '100 millis' },
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          const timerId = yield* clockJobIdOf(engine, Order, executionId, 'pause');
          expect(yield* jobIdsOf(engine, JobState.DELAYED)).toEqual([timerId]);
          yield* app.run(Order.interrupt(executionId));
          yield* eventually(storedExecution(engine, Order, executionId), (record) => record === undefined);

          // Whatever becomes of the timer, once it is gone no state is left for a later execution to find.
          expect(yield* eventually(countsOf(engine), (counts) => counts.delayed === 0, '3 seconds')).toMatchObject({
            completed: 0,
            failed: 0,
          });
          expect(yield* settledCounts(engine)).toEqual(NO_JOBS);
          for (const key of ['execution', 'payload', 'deferred/DurableClock/pause']) {
            expect(yield* storedValue(engine, Order, executionId, key)).toBeUndefined();
          }
        }));

      test('starts over with a fresh state when a forgotten payload is executed again', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  const run = ++runs;
                  const reserved = yield* step(log, 'reserve', `reserved in run ${run}`);
                  return `${reserved}, finished in run ${run}`;
                }),
              ),
              { retention: '300 millis' },
            ),
          );
          const executionId = yield* Order.executionId({ id: 'a' });
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('reserved in run 1, finished in run 1');
          // Asking again inside the retention neither runs it nor keeps it any longer.
          const [waited] = yield* timed(
            Effect.gen(function* () {
              expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('reserved in run 1, finished in run 1');
              yield* eventually(app.run(Order.poll(executionId)), Option.isNone);
            }),
          );
          expect(waited).toBeLessThan(3_000);
          // The old activity result went with it.
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('reserved in run 2, finished in run 2');
          expect(log).toEqual(['reserve', 'reserve']);
        }));
    });
  });
}

describe('Starting workflows on memory with TestClock', () => {
  /** Execution ids are hashed with real promises, which the test clock does not drive. */
  const settle = TestClock.withLive(Effect.sleep('2 millis'));

  /** Moves the test clock on in steps until `isDone`, letting real promises settle around each step. */
  function advanceUntil(isDone: () => boolean, step: Duration.Input, maxSteps = 100) {
    return Effect.gen(function* () {
      for (let i = 0; i < maxSteps && !isDone(); i++) {
        yield* settle;
        yield* TestClock.adjust(step);
        yield* settle;
      }
      expect(isDone()).toBe(true);
    });
  }

  it.effect(
    'keeps a completed execution for the whole of a long retention, and forgets it when that ends',
    () => {
      let runs = 0;
      const program = Effect.gen(function* () {
        const app = yield* startProcess(
          engineLayer(
            uniqueQueueName('workflow'),
            Order.toLayer(() => Effect.sync(() => `run ${++runs}`)),
            { retention: '1 hour' },
          ),
        );
        const executionId = yield* Order.executionId({ id: 'a' });
        const poll = app.run(Order.poll(executionId));
        let polled = yield* poll;
        const look = Effect.gen(function* () {
          polled = yield* poll;
        });
        yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
        yield* settle;
        yield* look;
        expect(polled).toEqual(Option.some(new Workflow.Complete({ exit: Exit.succeed('run 1') })));

        yield* TestClock.adjust('59 minutes');
        yield* settle;
        yield* look;
        expect(Option.isSome(polled)).toBe(true);

        yield* TestClock.adjust('1 minute');
        for (let i = 0; i < 50 && Option.isSome(polled); i++) {
          yield* settle;
          yield* TestClock.adjust('100 millis');
          yield* look;
        }
        expect(Option.isNone(polled)).toBe(true);
        expect(runs).toBe(1);
      });
      return runTest(MemoryBackend.layer, program);
    },
    20_000,
  );

  it.effect(
    'shows a caller that missed the event of a short run its result at once',
    () => {
      const program = Effect.gen(function* () {
        const engine = uniqueQueueName('workflow');
        yield* startProcess(
          engineLayer(
            engine,
            Order.toLayer(({ id }) => Effect.succeed(`done ${id}`)),
          ),
        );
        const deaf = yield* wrapBackend(() => ({ subscribe: () => Effect.succeed(Stream.never) }));
        const client = yield* startProcess(withBackend(engineLayer(engine), deaf));
        const waiting = yield* client.run(Order.execute({ id: 'a' })).pipe(Effect.forkScoped);
        yield* settle;
        const startedAt = yield* Clock.currentTimeMillis;
        yield* advanceUntil(() => waiting.pollUnsafe() !== undefined, '1 millis', 100);
        expect(yield* Fiber.join(waiting)).toBe('done a');
        const waited = (yield* Clock.currentTimeMillis) - startedAt;
        // Without the event, its first look at the store is after ten milliseconds.
        expect(waited).toBe(10);
      });
      return runTest(MemoryBackend.layer, program);
    },
    20_000,
  );

  it.effect(
    'looks less and less often for the result of a long run, but at least every five seconds',
    () => {
      const program = Effect.gen(function* () {
        const engine = uniqueQueueName('workflow');
        const finish = yield* Deferred.make<string>();
        yield* startProcess(
          engineLayer(
            engine,
            Order.toLayer(() =>
              Activity.make({ name: 'long', success: Schema.String, execute: Deferred.await(finish) }),
            ),
          ),
        );
        let reads = 0;
        const deaf = yield* wrapBackend((backend) => ({
          subscribe: () => Effect.succeed(Stream.never),
          getState: (...args) => Effect.suspend(() => (reads++, backend.getState(...args))),
        }));
        const client = yield* startProcess(withBackend(engineLayer(engine), deaf));
        const waiting = yield* client.run(Order.execute({ id: 'a' })).pipe(Effect.forkScoped);
        yield* settle;
        const readsAtFirst = reads;
        const startedAt = yield* Clock.currentTimeMillis;
        const isPast = (ms: number) => Effect.map(Clock.currentTimeMillis, (now) => now - startedAt >= ms);
        while (!(yield* isPast(15_000))) {
          yield* TestClock.adjust('100 millis');
          yield* settle;
        }
        // Ten milliseconds and then half as long again each time comes to five seconds after 16 looks.
        expect(reads - readsAtFirst).toBeGreaterThan(8);
        expect(reads - readsAtFirst).toBeLessThanOrEqual(17);
        const readsSoFar = reads;
        while (!(yield* isPast(65_000))) {
          yield* TestClock.adjust('1 second');
          yield* settle;
        }
        expect(reads - readsSoFar).toBeGreaterThanOrEqual(9);
        expect(reads - readsSoFar).toBeLessThanOrEqual(11);
        yield* Deferred.succeed(finish, 'done');
        yield* advanceUntil(() => waiting.pollUnsafe() !== undefined, '1 second', 6);
        expect(yield* Fiber.join(waiting)).toBe('done');
      });
      return runTest(MemoryBackend.layer, program);
    },
    20_000,
  );
});

describe('Workflow names and execution ids', () => {
  it.effect('derives an execution id from the workflow name and the idempotency key alone', () =>
    Effect.gen(function* () {
      const Keyed = Workflow.make('Order', { payload: {}, idempotencyKey: () => '42' });
      // The value Effect's own tests pin: state stored under it stays reachable across versions.
      expect(yield* Keyed.executionId({})).toBe('0f62355133496e612090fb5d4307a4d2');
      expect(yield* Order.executionId({ id: '42' })).toBe('0f62355133496e612090fb5d4307a4d2');
      expect(yield* Shipment.executionId({ id: '42' })).not.toBe('0f62355133496e612090fb5d4307a4d2');
    }),
  );

  it.live('serves a workflow name from its latest registration, and from the one before once that is gone', () => {
    const program = Effect.gen(function* () {
      const engine = uniqueQueueName('workflow');
      const app = yield* startProcess(engineLayer(engine));
      const register = (answer: string) =>
        app.run(
          Effect.flatMap(Effect.service(WorkflowEngine.WorkflowEngine), (service) =>
            service.register(Order, () => Effect.succeed(answer)),
          ),
        );
      yield* register('first');
      yield* Effect.scoped(
        Effect.gen(function* () {
          yield* register('second');
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('second');
        }),
      );
      // The first registration is still in scope, and runs the name again.
      expect(yield* app.run(Order.execute({ id: 'b' }))).toBe('first');
      yield* register('third');
      expect(yield* app.run(Order.execute({ id: 'c' }))).toBe('third');
    });
    return runTest(MemoryBackend.layer, program);
  });

  it.live('rejects a workflow name that cannot be stored, when it is registered and when it is started', () => {
    const program = Effect.gen(function* () {
      const TooLong = Workflow.make('x'.repeat(201), {
        payload: { id: Schema.String },
        idempotencyKey: ({ id }) => id,
      });
      const engine = uniqueQueueName('workflow');
      const registering = yield* Effect.exit(
        startProcess(
          engineLayer(
            engine,
            TooLong.toLayer(() => Effect.void),
          ),
        ),
      );
      expect(defectOf(registering)).toBeInstanceOf(RangeError);

      const client = yield* startProcess(engineLayer(engine));
      for (const call of [TooLong.execute({ id: 'a' }), TooLong.execute({ id: 'a' }, { discard: true })]) {
        expect(defectOf(yield* Effect.exit(client.run(call)))).toBeInstanceOf(RangeError);
      }
      expect(defectOf(yield* Effect.exit(client.run(TooLong.poll('a'))))).toBeInstanceOf(RangeError);
      expect(yield* countsOf(engine)).toEqual(NO_JOBS);
    });
    return runTest(MemoryBackend.layer, program);
  });
});
