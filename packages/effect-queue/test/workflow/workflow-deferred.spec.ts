import { describe, expect, it } from '@effect/vitest';
import { Cause, Deferred, Duration, Effect, Exit, Fiber, Option, Schema } from 'effect';
import type { Scope } from 'effect';
import { TestClock } from 'effect/testing';
import { Activity, DurableClock, DurableDeferred, Workflow, WorkflowEngine } from 'effect/workflow';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import { activityKey, deferredKey } from '../../src/workflow/workflow-state.util.ts';
import { WakeMode } from '../../src/workflow/workflow.type.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually, NO_JOBS } from '../support/job-test.util.ts';
import { timed } from '../support/worker-test.util.ts';
import {
  awaitResult,
  clockJobIdOf,
  countsOf,
  engineLayer,
  executionWritten,
  hookedBackend,
  isCompleteCommit,
  isSuspendedCommit,
  jobIdsOf,
  startProcess,
  storedExecution,
  storedValue,
  withBackend,
} from './workflow-test.util.ts';
import type { StateWriteCall } from './workflow-test.util.ts';

class Declined extends Schema.TaggedError<Declined>()('Declined', { reason: Schema.String }) {}

const Order = Workflow.make('Order', {
  payload: { id: Schema.String },
  success: Schema.String,
  error: Schema.String,
  idempotencyKey: ({ id }) => id,
});

/** A workflow whose own error is the typed one a deferred can fail with. */
const Claim = Workflow.make('Claim', {
  payload: { id: Schema.String },
  success: Schema.String,
  error: Declined,
  idempotencyKey: ({ id }) => id,
});

const Approved = DurableDeferred.make('approved', { success: Schema.String });
const Verdict = DurableDeferred.make('verdict', { success: Schema.String, error: Declined });
const First = DurableDeferred.make('first', { success: Schema.String });
const Second = DurableDeferred.make('second', { success: Schema.String });

function tokenOf(deferred: DurableDeferred.Any, executionId: string, workflow: Workflow.Any = Order) {
  return DurableDeferred.tokenFromExecutionId(deferred as typeof Approved, { workflow, executionId });
}

function succeed(deferred: typeof Approved, executionId: string, value: string, workflow: Workflow.Any = Order) {
  return DurableDeferred.succeed(deferred, { token: tokenOf(deferred, executionId, workflow), value });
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

/** An activity that takes `duration` and notes when it starts. */
function slow(name: string, duration: Duration.Input, onStart: () => void = () => undefined) {
  return Activity.make({
    name,
    success: Schema.String,
    execute: Effect.sync(onStart).pipe(Effect.andThen(Effect.sleep(duration)), Effect.as(name)),
  });
}

/** A sleep that always goes through the engine, however short. */
function durableSleep(name: string, duration: Duration.Input) {
  return DurableClock.sleep({ name, duration, inMemoryThreshold: Duration.zero });
}

/** A durable race between branches that each give a string. */
function raceOf<R>(
  name: string,
  effects: readonly [Effect.Effect<string, never, R>, ...Array<Effect.Effect<string, never, R>>],
) {
  return DurableDeferred.raceAll({ name, success: Schema.String, error: Schema.Never, effects });
}

/** Waits until something a workflow notes in the test's own memory holds. */
function until(holds: () => boolean) {
  return eventually(Effect.sync(holds), (isHolding) => isHolding);
}

function complete(value: string) {
  return new Workflow.Complete({ exit: Exit.succeed(value) });
}

function isInterrupted(result: Workflow.Result<unknown, unknown>): boolean {
  return result._tag === 'Complete' && Exit.isFailure(result.exit) && Cause.hasInterruptsOnly(result.exit.cause);
}

/** An exit in words, so that a workflow can return what its await gave it. */
function describeExit(exit: Exit.Exit<string, Declined>): string {
  if (Exit.isSuccess(exit)) {
    return `success ${exit.value}`;
  }
  return exit.cause.reasons
    .map((reason) =>
      Cause.isFailReason(reason)
        ? `fail ${reason.error.reason}`
        : Cause.isDieReason(reason)
          ? `die ${String(reason.defect)}`
          : 'interrupt',
    )
    .join(' + ');
}

/** A workflow body that reports the exit its await of `Verdict` gets. */
function awaitVerdict(onRun: () => void = () => undefined) {
  return Effect.suspend(() => {
    onRun();
    return DurableDeferred.await(Verdict).pipe(Effect.exit, Effect.map(describeExit));
  });
}

function settleVerdict(executionId: string, exit: Exit.Exit<string, Declined>) {
  return DurableDeferred.done(Verdict, { token: tokenOf(Verdict, executionId), exit });
}

const ACCEPTED: Exit.Exit<string, Declined> = Exit.succeed('ok');
const REFUSED: Exit.Exit<string, Declined> = Exit.fail(new Declined({ reason: 'no' }));

const VERDICTS: ReadonlyArray<readonly [string, Exit.Exit<string, Declined>, string]> = [
  ['a value', ACCEPTED, 'success ok'],
  ['a typed failure', REFUSED, 'fail no'],
  ['a defect', Exit.die('boom'), 'die boom'],
  ['an interrupt', Exit.interrupt(), 'interrupt'],
  [
    'a failure and a defect together',
    Exit.failCause(Cause.combine(Cause.fail(new Declined({ reason: 'no' })), Cause.die('boom'))),
    'fail no + die boom',
  ],
];

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`durable deferreds on ${backendName}`, () => {
    type Body = (engine: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>;

    function test(title: string, body: Body, timeout = 20_000) {
      it.live(title, () => runTest(backendLayer, body(uniqueQueueName('workflow'))), timeout);
    }

    describe('completing a deferred', () => {
      test("delivers a structured value through the deferred's schema", (engine) =>
        Effect.gen(function* () {
          const Packed = DurableDeferred.make('packed', {
            success: Schema.Struct({ packedAt: Schema.Date, weights: Schema.Array(Schema.Number) }),
          });
          const worker = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  const { packedAt, weights } = yield* DurableDeferred.await(Packed);
                  return `${packedAt instanceof Date ? packedAt.toISOString() : 'not a date'} ${weights.join('+')}`;
                }),
              ),
            ),
          );
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(client.run(Order.poll(executionId)), 'Suspended');
          yield* client.run(
            DurableDeferred.succeed(Packed, {
              token: tokenOf(Packed, executionId),
              value: { packedAt: new Date('2026-12-03T10:00:00.000Z'), weights: [1, 2.5] },
            }),
          );
          expect(yield* worker.run(Order.execute({ id: 'a' }))).toBe('2026-12-03T10:00:00.000Z 1+2.5');
          const stored = yield* storedValue(engine, Order, executionId, deferredKey('packed'));
          expect(JSON.parse(stored ?? 'null')).toEqual({
            _tag: 'Success',
            value: { packedAt: '2026-12-03T10:00:00.000Z', weights: [1, 2.5] },
          });
        }));

      test('completes a deferred that carries no value', (engine) =>
        Effect.gen(function* () {
          const Ping = DurableDeferred.make('ping');
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                DurableDeferred.await(Ping).pipe(Effect.map((nothing) => `pinged with ${String(nothing)}`)),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          yield* app.run(DurableDeferred.done(Ping, { token: tokenOf(Ping, executionId), exit: Exit.void }));
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('pinged with undefined');
        }));

      test('fails the await with the typed error the deferred is failed with', (engine) =>
        Effect.gen(function* () {
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                DurableDeferred.await(Verdict).pipe(
                  Effect.catchTag('Declined', (declined) =>
                    Effect.succeed(`${declined instanceof Declined ? 'declined' : 'unknown'}: ${declined.reason}`),
                  ),
                ),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          yield* app.run(
            DurableDeferred.fail(Verdict, {
              token: tokenOf(Verdict, executionId),
              error: new Declined({ reason: 'no stock' }),
            }),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('declined: no stock');
        }));

      test('fails the workflow with the reason a deferred is failed with, when nothing catches it', (engine) =>
        Effect.gen(function* () {
          const worker = yield* startProcess(
            engineLayer(
              engine,
              Claim.toLayer(() => DurableDeferred.await(Verdict)),
            ),
          );
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* client.run(Claim.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(client.run(Claim.poll(executionId)), 'Suspended');
          yield* client.run(
            DurableDeferred.fail(Verdict, {
              token: tokenOf(Verdict, executionId, Claim),
              error: new Declined({ reason: 'just because' }),
            }),
          );
          const error = yield* Effect.flip(worker.run(Claim.execute({ id: 'a' })));
          expect(error).toBeInstanceOf(Declined);
          expect(error.reason).toBe('just because');
          // The caller in the other process is told the same.
          expect((yield* Effect.flip(client.run(Claim.execute({ id: 'a' })))).reason).toBe('just because');
        }));

      test('lets a workflow do durable work after a deferred failed before any worker was up', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let runs = 0;
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* client.run(Claim.execute({ id: 'a' }, { discard: true }));
          yield* client.run(
            DurableDeferred.fail(Verdict, {
              token: tokenOf(Verdict, executionId, Claim),
              error: new Declined({ reason: 'recalled' }),
            }),
          );
          expect(Option.isNone(yield* client.run(Claim.poll(executionId)))).toBe(true);

          const worker = yield* startProcess(
            engineLayer(
              engine,
              Claim.toLayer(() =>
                Effect.suspend(() => {
                  runs++;
                  return DurableDeferred.await(Verdict).pipe(
                    Effect.tapError(() =>
                      durableSleep('cool off', '100 millis').pipe(Effect.andThen(step(log, 'tidy up'))),
                    ),
                  );
                }),
              ),
            ),
          );
          const error = yield* Effect.flip(worker.run(Claim.execute({ id: 'a' })));
          expect(error.reason).toBe('recalled');
          expect(log).toEqual(['tidy up']);
          // The failure was there when the first run looked: only the sleep suspended it.
          expect(runs).toBe(2);
        }));

      for (const [kind, exit, expected] of VERDICTS) {
        test(`hands the workflow ${kind} given to DurableDeferred.done`, (engine) =>
          Effect.gen(function* () {
            const app = yield* startProcess(
              engineLayer(
                engine,
                Order.toLayer(() => awaitVerdict()),
              ),
            );
            const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
            yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
            yield* app.run(settleVerdict(executionId, exit));
            expect(yield* app.run(Order.execute({ id: 'a' }))).toBe(expected);
            expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
          }));
      }

      test('hands the workflow the Error a deferred died with', (engine) =>
        Effect.gen(function* () {
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => awaitVerdict()),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          yield* app.run(settleVerdict(executionId, Exit.die(new Error('bang'))));
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('die Error: bang');
        }));

      test('interrupts the workflow when nothing catches an interrupt given to a deferred', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.suspend(() => {
                  runs++;
                  return DurableDeferred.await(Approved);
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          yield* app.run(
            DurableDeferred.done(Approved, { token: tokenOf(Approved, executionId), exit: Exit.interrupt() }),
          );
          expect(isInterrupted(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete'))).toBe(true);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
          expect(runs).toBe(2);
        }));

      for (const [kind, first, second, expected] of [
        ['a failure follows a success', ACCEPTED, REFUSED, 'success ok'],
        ['a success follows a failure', REFUSED, ACCEPTED, 'fail no'],
        ['another value follows a success', ACCEPTED, Exit.succeed('later'), 'success ok'],
      ] as const) {
        test(`keeps the first completion when ${kind}`, (engine) =>
          Effect.gen(function* () {
            let runs = 0;
            const worker = yield* startProcess(
              engineLayer(
                engine,
                Order.toLayer(() => awaitVerdict(() => runs++)),
              ),
            );
            const client = yield* startProcess(engineLayer(engine));
            const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
            yield* awaitResult(client.run(Order.poll(executionId)), 'Suspended');
            yield* client.run(settleVerdict(executionId, first));
            const stored = yield* storedValue(engine, Order, executionId, deferredKey('verdict'));
            yield* client.run(settleVerdict(executionId, second));
            expect(yield* worker.run(Order.execute({ id: 'a' }))).toBe(expected);
            expect(yield* storedValue(engine, Order, executionId, deferredKey('verdict'))).toBe(stored);

            // Once more after the execution completed: nothing is stored, nothing runs.
            yield* worker.run(settleVerdict(executionId, second));
            expect(yield* storedValue(engine, Order, executionId, deferredKey('verdict'))).toBe(stored);
            expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
            expect(yield* client.run(Order.execute({ id: 'a' }))).toBe(expected);
            expect(runs).toBe(2);
          }));
      }

      test('stores exactly one of two completions sent at the same moment from two processes', (engine) =>
        Effect.gen(function* () {
          const worker = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => DurableDeferred.await(Approved)),
            ),
          );
          const left = yield* startProcess(engineLayer(engine));
          const right = yield* startProcess(engineLayer(engine));
          const executionId = yield* left.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(left.run(Order.poll(executionId)), 'Suspended');
          yield* Effect.all(
            [left.run(succeed(Approved, executionId, 'left')), right.run(succeed(Approved, executionId, 'right'))],
            { concurrency: 'unbounded' },
          );
          const result = yield* worker.run(Order.execute({ id: 'a' }));
          expect(['left', 'right']).toContain(result);
          const stored = yield* storedValue(engine, Order, executionId, deferredKey('approved'));
          expect(JSON.parse(stored ?? 'null')).toEqual({ _tag: 'Success', value: result });
        }));

      test('keeps a completion made before the execution exists, by a process with no workflows', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const client = yield* startProcess(engineLayer(engine));
          const token = yield* DurableDeferred.tokenFromPayload(Approved, { workflow: Order, payload: { id: 'a' } });
          yield* client.run(DurableDeferred.succeed(Approved, { token, value: 'early' }));
          // A second completion changes nothing here either.
          yield* client.run(DurableDeferred.succeed(Approved, { token, value: 'late' }));
          const executionId = yield* client.run(Order.executionId({ id: 'a' }));
          expect(token).toBe(tokenOf(Approved, executionId));
          // Nothing exists to run yet: the value waits in the store.
          expect(yield* countsOf(engine)).toEqual(NO_JOBS);
          expect(yield* storedExecution(engine, Order, executionId)).toBeUndefined();
          expect(Option.isNone(yield* client.run(Order.poll(executionId)))).toBe(true);

          const worker = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.suspend(() => {
                  runs++;
                  return DurableDeferred.await(Approved);
                }),
              ),
            ),
          );
          expect(yield* worker.run(Order.execute({ id: 'a' }))).toBe('early');
          expect(runs).toBe(1);
        }));

      test('reads a deferred completed while an earlier activity was running, without a replay', (engine) =>
        Effect.gen(function* () {
          const release = yield* Deferred.make<void>();
          let runs = 0;
          let isPreparing = false;
          const worker = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  runs++;
                  yield* Activity.make({
                    name: 'prepare',
                    execute: Effect.suspend(() => {
                      isPreparing = true;
                      return Deferred.await(release);
                    }),
                  });
                  return yield* DurableDeferred.await(Approved);
                }),
              ),
            ),
          );
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => isPreparing);
          yield* client.run(succeed(Approved, executionId, 'in time'));
          yield* Deferred.succeed(release, undefined);
          expect(yield* awaitResult(worker.run(Order.poll(executionId)), 'Complete')).toEqual(complete('in time'));
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
          expect(runs).toBe(1);
        }));

      test('gives every await of one deferred the same value, in parallel and in sequence', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  runs++;
                  const together = yield* Effect.all(
                    [DurableDeferred.await(Approved), DurableDeferred.await(Approved)],
                    { concurrency: 'unbounded' },
                  );
                  const again = yield* DurableDeferred.await(Approved);
                  return [...together, again].join(',');
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          yield* app.run(succeed(Approved, executionId, 'grace'));
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('grace,grace,grace');
          // One completion unblocks all three waits in one replay.
          expect(runs).toBe(2);
        }));

      test('completes its own deferred from an activity and reads it back in the same run', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  runs++;
                  yield* Activity.make({
                    name: 'decide',
                    execute: Effect.gen(function* () {
                      const token = yield* DurableDeferred.token(Approved);
                      yield* DurableDeferred.succeed(Approved, { token, value: 'myself' });
                    }),
                  });
                  return yield* DurableDeferred.await(Approved);
                }),
              ),
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('myself');
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
          expect(runs).toBe(1);
        }));

      test('does not replay for a deferred the run completes itself and does not await', (engine) =>
        Effect.gen(function* () {
          const Checkpoint = DurableDeferred.make('checkpoint');
          let activations = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  activations++;
                  const service = yield* WorkflowEngine.WorkflowEngine;
                  if (Option.isNone(yield* service.deferredResult(Checkpoint))) {
                    const token = yield* DurableDeferred.token(Checkpoint);
                    yield* DurableDeferred.done(Checkpoint, { token, exit: Exit.void });
                  }
                  return yield* DurableDeferred.await(Approved);
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          // Suspended with no job left: nothing more can run until the deferred it waits for is completed.
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
          expect(yield* storedValue(engine, Order, executionId, deferredKey('checkpoint'))).toBeDefined();
          expect(activations).toBe(1);

          yield* app.run(succeed(Approved, executionId, 'done'));
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('done');
          expect(activations).toBe(2);
        }));

      test('stores a completion for an execution that has finished, and runs nothing', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => Effect.sync(() => `run ${++runs}`)),
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('run 1');
          const executionId = yield* app.run(Order.executionId({ id: 'a' }));
          yield* eventually(countsOf(engine), (counts) => counts.active === 0);
          const record = yield* storedExecution(engine, Order, executionId);

          yield* app.run(succeed(Approved, executionId, 'too late'));
          expect(yield* countsOf(engine)).toEqual(NO_JOBS);
          expect(yield* storedExecution(engine, Order, executionId)).toEqual(record);
          expect(yield* app.run(Order.poll(executionId))).toEqual(Option.some(complete('run 1')));
          expect(runs).toBe(1);
        }));
    });

    describe('names', () => {
      const NAMES = [
        'gate',
        'Gate',
        'gate ',
        ' gate',
        'gate/1',
        'gate/1/2',
        'deferred/gate',
        'a b:c%d"e\'f',
        'ünï-çødé',
        'é',
        'é',
        '💥',
        '{curly}',
        'back\\slash',
        'line\nbreak',
        'tab\tstop',
        '*',
        '?',
        '[x]',
        'x'.repeat(300),
      ];

      test('keeps deferreds apart under names with unusual characters, or that differ by a hair', (engine) =>
        Effect.gen(function* () {
          const gates = NAMES.map((name) => DurableDeferred.make(name, { success: Schema.String }));
          let runs = 0;
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* client.run(Order.executionId({ id: 'a' }));
          yield* Effect.forEach(gates, (gate, i) => client.run(succeed(gate, executionId, String(i))), {
            concurrency: 5,
          });
          const worker = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  runs++;
                  const values: Array<string> = [];
                  for (const gate of gates) {
                    values.push(yield* DurableDeferred.await(gate));
                  }
                  return values.join(',');
                }),
              ),
            ),
          );
          expect(yield* worker.run(Order.execute({ id: 'a' }))).toBe(NAMES.map((_, i) => String(i)).join(','));
          expect(runs).toBe(1);
        }));
    });

    describe('waking', () => {
      test('sees every deferred completed while no process was up, in one run', (engine) =>
        Effect.gen(function* () {
          const Third = DurableDeferred.make('third', { success: Schema.String });
          let runs = 0;
          const waiter = engineLayer(
            engine,
            Order.toLayer(() =>
              Effect.gen(function* () {
                runs++;
                const first = yield* DurableDeferred.await(First);
                const rest = yield* Effect.all([DurableDeferred.await(Second), DurableDeferred.await(Third)], {
                  concurrency: 'unbounded',
                });
                return [first, ...rest].join('/');
              }),
            ),
          );
          const one = yield* startProcess(waiter);
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(one.run(Order.poll(executionId)), 'Suspended');
          yield* one.stop;

          yield* client.run(succeed(Third, executionId, 'c'));
          yield* client.run(succeed(First, executionId, 'a'));
          yield* client.run(succeed(Second, executionId, 'b'));
          // Three wakes are one job.
          expect(yield* countsOf(engine)).toEqual({ ...NO_JOBS, waiting: 1 });
          runs = 0;
          const two = yield* startProcess(waiter);
          expect(yield* two.run(Order.execute({ id: 'a' }))).toBe('a/b/c');
          expect(runs).toBe(1);
        }));

      test('loses no wake when two processes complete twenty deferreds and two others compete for the runs', (engine) =>
        Effect.gen(function* () {
          const gates = Array.from({ length: 20 }, (_, i) =>
            DurableDeferred.make(`gate-${i}`, { success: Schema.Number }),
          );
          let running = 0;
          let mostRunning = 0;
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              running++;
              mostRunning = Math.max(mostRunning, running);
              yield* Effect.addFinalizer(() => Effect.sync(() => running--));
              const values = yield* Effect.all(
                gates.map((gate) => DurableDeferred.await(gate)),
                { concurrency: 'unbounded' },
              );
              return values.join(',');
            }).pipe(Effect.scoped),
          );
          const worker = yield* startProcess(engineLayer(engine, workflows));
          yield* startProcess(engineLayer(engine, workflows));
          const left = yield* startProcess(engineLayer(engine));
          const right = yield* startProcess(engineLayer(engine));
          const executionId = yield* left.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* Effect.forEach(
            gates,
            (gate, i) =>
              (i % 2 === 0 ? left : right).run(
                DurableDeferred.succeed(gate, { token: tokenOf(gate, executionId), value: i }),
              ),
            { concurrency: 'unbounded' },
          );
          expect(yield* worker.run(Order.execute({ id: 'a' }))).toBe(gates.map((_, i) => i).join(','));
          expect(mostRunning).toBe(1);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('keeps two executions of one workflow apart: each sees only its own completions', (engine) =>
        Effect.gen(function* () {
          const steps = [0, 1, 2].map((i) => DurableDeferred.make(`step-${i}`, { success: Schema.String }));
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(({ id }) =>
                Effect.gen(function* () {
                  // Rebuilt by every replay, from the stored completions alone.
                  const seen: Array<string> = [];
                  for (const next of steps) {
                    seen.push(yield* DurableDeferred.await(next));
                  }
                  return `${id}:${seen.join('')}`;
                }),
              ),
            ),
          );
          const left = yield* app.run(Order.execute({ id: 'left' }, { discard: true }));
          const right = yield* app.run(Order.execute({ id: 'right' }, { discard: true }));
          const completions: ReadonlyArray<readonly [string, number, string]> = [
            [left, 0, 'a'],
            [right, 0, 'x'],
            [right, 1, 'y'],
            [left, 1, 'b'],
            [left, 2, 'c'],
            [right, 2, 'z'],
          ];
          for (const [executionId, index, value] of completions) {
            yield* app.run(succeed(steps[index]!, executionId, value));
          }
          expect(yield* app.run(Order.execute({ id: 'left' }))).toBe('left:abc');
          expect(yield* app.run(Order.execute({ id: 'right' }))).toBe('right:xyz');
        }));

      test('does not lose a deferred an activity waits for, completed while a sibling keeps the run busy', (engine) =>
        Effect.gen(function* () {
          const siblingStarted = yield* Deferred.make<void>();
          const releaseSibling = yield* Deferred.make<void>();
          let activations = 0;
          let isParked = false;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.suspend(() => {
                  activations++;
                  return Effect.all(
                    [
                      Activity.make({
                        name: 'await gate',
                        success: Schema.String,
                        execute: Deferred.await(siblingStarted).pipe(
                          Effect.andThen(DurableDeferred.await(Approved)),
                          Effect.onInterrupt(() =>
                            Effect.sync(() => {
                              isParked = true;
                            }),
                          ),
                        ),
                      }),
                      Activity.make({
                        name: 'block',
                        success: Schema.String,
                        execute: Deferred.succeed(siblingStarted, undefined).pipe(
                          Effect.andThen(Deferred.await(releaseSibling)),
                          Effect.as('blocked'),
                        ),
                      }),
                    ],
                    { concurrency: 'unbounded' },
                  ).pipe(Effect.map((parts) => parts.join('/')));
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => isParked);
          expect(Option.isNone(yield* app.run(Order.poll(executionId)))).toBe(true);

          yield* app.run(succeed(Approved, executionId, 'done'));
          // The sibling still holds the run.
          expect(Option.isNone(yield* app.run(Order.poll(executionId)))).toBe(true);
          expect(activations).toBe(1);

          yield* Deferred.succeed(releaseSibling, undefined);
          expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(complete('done/blocked'));
          expect(activations).toBe(2);
        }));

      test('wakes a run for the deferred it waits on after an unrelated one was completed', (engine) =>
        Effect.gen(function* () {
          const Unrelated = DurableDeferred.make('unrelated', { success: Schema.String });
          let isAwaiting = false;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                // The second branch keeps the run in progress with no activity in flight.
                raceOf('mailbox', [
                  Effect.suspend(() => {
                    isAwaiting = true;
                    return DurableDeferred.await(Approved);
                  }),
                  Effect.never,
                ]),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => isAwaiting);
          yield* app.run(succeed(Unrelated, executionId, 'noise'));
          yield* app.run(succeed(Approved, executionId, 'signal'));
          expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(complete('signal'));
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('lets a deferred completed in another process win a race against an activity in flight', (engine) =>
        Effect.gen(function* () {
          let isWorking = false;
          const worker = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                raceOf('mixed', [
                  DurableDeferred.await(Approved),
                  slow('activity', '1200 millis', () => {
                    isWorking = true;
                  }),
                ]),
              ),
            ),
          );
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => isWorking);
          yield* client.run(succeed(Approved, executionId, 'signal'));
          expect(yield* awaitResult(worker.run(Order.poll(executionId)), 'Complete')).toEqual(complete('signal'));
        }));

      test('wakes a run waiting beside a branch that never ends, for a deferred another process completes', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          let isAwaiting = false;
          const worker = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.suspend(() => {
                  runs++;
                  return raceOf('mailbox', [
                    Effect.suspend(() => {
                      isAwaiting = true;
                      return DurableDeferred.await(Approved);
                    }),
                    Effect.never,
                  ]);
                }),
              ),
            ),
          );
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => isAwaiting);
          // Nothing in the worker's process tells the run: it finds the completion by looking in the store.
          yield* client.run(succeed(Approved, executionId, 'signal'));
          expect(yield* awaitResult(worker.run(Order.poll(executionId)), 'Complete')).toEqual(complete('signal'));
          expect(runs).toBe(2);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      for (const isOwnProcess of [true, false]) {
        test(`completes a SuspendOnFailure workflow whenever, around the start of an activity beside the wait, ${isOwnProcess ? 'its own' : 'another'} process completes the deferred`, (engine) =>
          Effect.gen(function* () {
            const Careful = Order.annotate(Workflow.SuspendOnFailure, true);
            const TURNS = 60;
            const DELAYS = 30;
            const starting = new Map<string, Deferred.Deferred<void>>();
            const workflows = Careful.toLayer(({ id }) =>
              Effect.map(
                Effect.all(
                  [
                    DurableDeferred.await(Approved),
                    Effect.gen(function* () {
                      yield* slow('first', '5 millis');
                      yield* Deferred.succeed(starting.get(id) ?? Deferred.makeUnsafe<void>(), undefined);
                      yield* slow('second', '5 millis');
                      return yield* slow('third', '1 millis');
                    }),
                  ],
                  { concurrency: 'unbounded' },
                ),
                ([by, last]) => `${by} ${last}`,
              ),
            );
            const app = yield* startProcess(engineLayer(engine, workflows));
            const client = isOwnProcess ? app : yield* startProcess(engineLayer(engine));
            const outcomes = yield* Effect.forEach(
              Array.from({ length: TURNS + DELAYS }, (_, i) => i),
              (i) =>
                Effect.gen(function* () {
                  const id = String(i);
                  const isStarting = yield* Deferred.make<void>();
                  starting.set(id, isStarting);
                  const executionId = yield* app.run(Careful.execute({ id }, { discard: true }));
                  yield* Deferred.await(isStarting);
                  // First by turns of the event loop, for what happens inside the process, then by milliseconds.
                  yield* i < TURNS
                    ? Effect.yieldNow.pipe(Effect.repeat({ times: i }))
                    : Effect.sleep(Duration.millis((i - TURNS) / 2));
                  yield* client.run(succeed(Approved, executionId, 'ok'));
                  return yield* awaitResult(client.run(Careful.poll(executionId)), 'Complete');
                }),
              { concurrency: 10 },
            );
            expect(outcomes).toEqual(outcomes.map(() => complete('ok third')));
          }));
      }
    });

    describe('races', () => {
      test('lets a deferred win a race while an activity branch is running', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          let isWorking = false;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.suspend(() => {
                  runs++;
                  return raceOf('mixed', [
                    DurableDeferred.await(Approved),
                    slow('activity', '2 seconds', () => {
                      isWorking = true;
                    }),
                  ]);
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => isWorking);
          yield* app.run(succeed(Approved, executionId, 'signal'));
          const [waited, result] = yield* timed(awaitResult(app.run(Order.poll(executionId)), 'Complete'));
          expect(result).toEqual(complete('signal'));
          // It did not wait for the activity: the completion replayed the run.
          expect(waited).toBeLessThan(1_500);
          expect(runs).toBe(2);
        }));

      test('lets the activity win when the deferred stays pending', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.suspend(() => {
                  runs++;
                  return raceOf('mixed', [DurableDeferred.await(Approved), slow('activity', '200 millis')]);
                }),
              ),
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('activity');
          expect(runs).toBe(1);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('does not replay the run when the deferred that lost a race is completed late', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          let tailRuns = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  runs++;
                  const winner = yield* raceOf('pick', [
                    DurableDeferred.await(Approved),
                    slow('activity', '100 millis'),
                  ]);
                  const tail = yield* slow('tail', '500 millis', () => tailRuns++);
                  return `${winner}:${tail}`;
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => tailRuns === 1);
          yield* app.run(succeed(Approved, executionId, 'too late'));
          expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(complete('activity:tail'));
          expect(tailRuns).toBe(1);
          expect(runs).toBe(1);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('wakes a race branch that is wrapped in DurableDeferred.into', (engine) =>
        Effect.gen(function* () {
          const Outcome = DurableDeferred.make('outcome', { success: Schema.String });
          let isWorking = false;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                raceOf('wrapped', [
                  DurableDeferred.await(Approved).pipe(DurableDeferred.into(Outcome)),
                  slow('activity', '2 seconds', () => {
                    isWorking = true;
                  }),
                ]),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => isWorking);
          yield* app.run(succeed(Approved, executionId, 'signal'));
          const [waited, result] = yield* timed(awaitResult(app.run(Order.poll(executionId)), 'Complete'));
          expect(result).toEqual(complete('signal'));
          expect(waited).toBeLessThan(1_500);
          expect(yield* storedValue(engine, Order, executionId, deferredKey('outcome'))).toBeDefined();
        }));

      test('does not cut a run short for a sleep inside an activity: the other activity wins', (engine) =>
        Effect.gen(function* () {
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Activity.raceAll('captured', [
                  Activity.make({
                    name: 'clock',
                    success: Schema.String,
                    execute: Effect.as(durableSleep('inner', '200 millis'), 'clock'),
                  }),
                  slow('slow', '800 millis'),
                ]),
              ),
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('slow');
        }));

      test('lets a sleep at workflow level win a race against an activity in flight', (engine) =>
        Effect.gen(function* () {
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                raceOf('bare', [Effect.as(durableSleep('timeout', '300 millis'), 'clock'), slow('slow', '3 seconds')]),
              ),
            ),
          );
          const [waited, result] = yield* timed(app.run(Order.execute({ id: 'a' })));
          expect(result).toBe('clock');
          expect(waited).toBeLessThan(2_000);
        }));

      test('lets an activity win a race against a sleep, without waiting for the sleep', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.suspend(() => {
                  runs++;
                  return raceOf('work', [
                    step(log, 'activity'),
                    Effect.as(durableSleep('timeout', '900 millis'), 'timer'),
                  ]);
                }),
              ),
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('activity');
          // A run that had waited for the timer would have suspended and been replayed.
          expect(runs).toBe(1);
          expect(log).toEqual(['activity']);
        }));

      test("runs the winning branch's own steps on the completed value, reusing its earlier activity", (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let isWorking = false;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                raceOf('steps', [
                  Effect.gen(function* () {
                    const prepared = yield* step(log, 'prepare');
                    const signal = yield* DurableDeferred.await(Approved);
                    return `${prepared}:${signal}!`;
                  }),
                  slow('activity', '2 seconds', () => {
                    isWorking = true;
                  }),
                ]),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => isWorking && log.length === 1);
          yield* app.run(succeed(Approved, executionId, 'signal'));
          expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(complete('prepare:signal!'));
          expect(log).toEqual(['prepare']);
        }));

      test('runs a branch with two awaits again for each completion, while the race stays open', (engine) =>
        Effect.gen(function* () {
          let branchRuns = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                raceOf('multi', [
                  Effect.gen(function* () {
                    branchRuns++;
                    const first = yield* DurableDeferred.await(First);
                    const second = yield* DurableDeferred.await(Second);
                    return `${first}:${second}`;
                  }),
                  Effect.never,
                ]),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => branchRuns === 1);
          yield* app.run(succeed(First, executionId, 'a'));
          yield* until(() => branchRuns === 2);
          yield* app.run(succeed(Second, executionId, 'b'));
          expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(complete('a:b'));
          expect(branchRuns).toBe(3);
        }));

      test('delivers a completion that lands while the run unwinds into suspension', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          let isUnwinding = false;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.suspend(() => {
                  runs++;
                  return raceOf('either', [DurableDeferred.await(First), DurableDeferred.await(Second)]).pipe(
                    // Cleanup that keeps the run going for a while after it decided to suspend.
                    Effect.ensuring(
                      Effect.suspend(() => {
                        isUnwinding = true;
                        return Effect.sleep('400 millis');
                      }),
                    ),
                  );
                }),
              ),
            ),
          );
          const caller = yield* Effect.forkScoped(app.run(Order.execute({ id: 'a' })));
          yield* until(() => isUnwinding);
          const executionId = yield* app.run(Order.executionId({ id: 'a' }));
          yield* app.run(succeed(Second, executionId, 'signal-b'));
          expect(yield* Fiber.join(caller)).toBe('signal-b');
          expect(runs).toBe(2);
        }));

      test('suspends when every branch of a race is pending, and resumes with whichever completes', (engine) =>
        Effect.gen(function* () {
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => raceOf('either', [DurableDeferred.await(First), DurableDeferred.await(Second)])),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
          yield* app.run(succeed(Second, executionId, 'signal-b'));
          expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(complete('signal-b'));
          // The loser, completed afterwards, changes nothing.
          yield* app.run(succeed(First, executionId, 'signal-a'));
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('signal-b');
        }));

      test('returns a recorded race winner on replay, even when another branch was completed after it', (engine) =>
        Effect.gen(function* () {
          // Where `DurableDeferred.raceAll` named `pick` records its winner.
          const Pick = DurableDeferred.make('raceAll/pick', { success: Schema.String });
          const racer = engineLayer(
            engine,
            Order.toLayer(() => raceOf('pick', [DurableDeferred.await(First), DurableDeferred.await(Second)])),
          );
          const one = yield* startProcess(racer);
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(one.run(Order.poll(executionId)), 'Suspended');
          yield* one.stop;

          // A winner its owner never got to act on, then the other branch.
          yield* client.run(succeed(Pick, executionId, 'idle'));
          yield* client.run(succeed(Second, executionId, 'text'));
          const two = yield* startProcess(racer);
          expect(yield* two.run(Order.execute({ id: 'a' }))).toBe('idle');
        }));

      test('replays a stored race winner in another process without entering the losing branch again', (engine) =>
        Effect.gen(function* () {
          const Tail = DurableDeferred.make('tail', { success: Schema.String });
          let enters = 0;
          const racer = engineLayer(
            engine,
            Order.toLayer(() =>
              Effect.gen(function* () {
                const winner = yield* raceOf('first', [
                  DurableDeferred.await(Approved),
                  Effect.suspend(() => {
                    enters++;
                    return Effect.never;
                  }),
                ]);
                const tail = yield* DurableDeferred.await(Tail);
                return `${winner}:${tail}`;
              }),
            ),
          );
          const one = yield* startProcess(racer);
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => enters > 0);
          yield* one.run(succeed(Approved, executionId, 'winner'));
          yield* awaitResult(one.run(Order.poll(executionId)), 'Suspended');
          const entersBefore = enters;
          yield* one.stop;

          const two = yield* startProcess(racer);
          yield* two.run(succeed(Tail, executionId, 'after-owner-death'));
          expect(yield* two.run(Order.execute({ id: 'a' }))).toBe('winner:after-owner-death');
          expect(enters).toBe(entersBefore);
        }));

      test('lets a signal win over a thirty-day timeout, without waiting for it', (engine) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                raceOf('wait', [
                  DurableDeferred.await(Approved),
                  Effect.as(durableSleep('timeout', '30 days'), 'timed out'),
                ]),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          const timerId = yield* clockJobIdOf(engine, Order, executionId, 'timeout');
          const timer = Option.getOrThrow(yield* backend.getJob(engine, timerId));
          expect((timer.processAt ?? Number.NaN) - timer.createdAt).toBe(30 * 24 * 60 * 60_000);

          yield* app.run(succeed(Approved, executionId, 'grace'));
          expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(complete('grace'));
          // The engine contract cannot cancel a timer: its job stays until it is due, and then wakes nothing
          // (see "timers nobody waits for any more" in workflow-timer.spec.ts).
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual({
            ...NO_JOBS,
            delayed: 1,
          });
          expect(yield* jobIdsOf(engine, JobState.DELAYED)).toEqual([timerId]);
        }));

      test('records one winner when a deferred and its timeout are both due at the same wake-up', (engine) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          // There is no rule between the two: the run that finds both ready may take either, and keeps to it.
          const racer = engineLayer(
            engine,
            Order.toLayer(() =>
              raceOf('wait', [
                DurableDeferred.await(Approved),
                Effect.as(durableSleep('timeout', '600 millis'), 'timed out'),
              ]),
            ),
          );
          const one = yield* startProcess(racer);
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(one.run(Order.poll(executionId)), 'Suspended');
          const timerId = yield* clockJobIdOf(engine, Order, executionId, 'timeout');
          const dueAt = Option.getOrThrow(yield* backend.getJob(engine, timerId)).processAt ?? Number.NaN;
          yield* one.stop;

          yield* eventually(backend.time(engine), (now) => now > dueAt);
          yield* client.run(succeed(Approved, executionId, 'grace'));
          const two = yield* startProcess(racer);
          const winner = yield* two.run(Order.execute({ id: 'a' }));
          expect(['grace', 'timed out']).toContain(winner);
          expect(yield* two.run(Order.execute({ id: 'a' }))).toBe(winner);
        }));

      test('times out a wait that nothing completes, and carries on', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  const outcome = yield* raceOf('wait', [
                    DurableDeferred.await(Approved),
                    Effect.as(durableSleep('timeout', '200 millis'), 'timed out'),
                  ]);
                  yield* step(log, 'carry on');
                  return outcome;
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(complete('timed out'));
          expect(log).toEqual(['carry on']);
          // The approval that comes too late is not the result.
          yield* app.run(succeed(Approved, executionId, 'grace'));
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('timed out');
          expect(log).toEqual(['carry on']);
        }));

      test('interrupts every activity of the losing side when a timeout wins', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let started = 0;
          let interrupted = 0;
          const stuck = (name: string) =>
            Activity.make({
              name,
              success: Schema.String,
              execute: Effect.suspend(() => {
                started++;
                return Effect.never;
              }).pipe(Effect.onInterrupt(() => Effect.sync(() => interrupted++))),
            });
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  const outcome = yield* raceOf('guard', [
                    Effect.all([stuck('one'), stuck('two')], { concurrency: 'unbounded' }).pipe(Effect.as('finished')),
                    Effect.as(durableSleep('timeout', '300 millis'), 'timed out'),
                  ]);
                  yield* step(log, 'carry on');
                  return outcome;
                }),
              ),
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('timed out');
          expect(log).toEqual(['carry on']);
          expect(started).toBeGreaterThanOrEqual(2);
          yield* until(() => interrupted === started);
          const executionId = yield* app.run(Order.executionId({ id: 'a' }));
          expect(yield* storedValue(engine, Order, executionId, activityKey('one', 1))).toBeUndefined();
          expect(yield* storedValue(engine, Order, executionId, activityKey('two', 1))).toBeUndefined();
        }));

      for (const [kind, body] of [
        [
          'a durable race',
          () =>
            raceOf('race', [
              Workflow.wrapActivityResult(Effect.as(Effect.sleep('300 millis'), 'timer'), () => false),
              DurableDeferred.await(First).pipe(Effect.as('cancel')),
            ]),
        ],
        [
          'DurableDeferred.into',
          () =>
            Effect.as(Effect.sleep('300 millis'), 'timer').pipe(
              DurableDeferred.into(DurableDeferred.make('outcome', { success: Schema.String })),
            ),
        ],
      ] as const) {
        test(`carries on past ${kind} while a sibling waits on a deferred, running the next step once`, (engine) =>
          Effect.gen(function* () {
            const nextSteps: Array<string> = [];
            const app = yield* startProcess(
              engineLayer(
                engine,
                Order.toLayer(() =>
                  Effect.all(
                    [
                      body().pipe(Effect.flatMap((label) => step(nextSteps, label, `${label}:next`))),
                      DurableDeferred.await(Approved),
                    ],
                    { concurrency: 'unbounded' },
                  ).pipe(Effect.map(([continued]) => continued)),
                ),
              ),
            );
            const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
            // The next step runs before the sibling's deferred is completed.
            yield* until(() => nextSteps.length === 1);
            yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
            yield* app.run(succeed(Approved, executionId, 'event'));
            expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(complete('timer:next'));
            expect(nextSteps).toEqual(['timer']);
          }));
      }

      test('lets a sibling finish its next step before a DurableDeferred.into body parks the run', (engine) =>
        Effect.gen(function* () {
          const Outcome = DurableDeferred.make('outcome', { success: Schema.String });
          const nextSteps: Array<string> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.all(
                  [
                    Workflow.wrapActivityResult(Effect.sleep('100 millis'), () => false).pipe(
                      Effect.andThen(step(nextSteps, 'sibling', 'sibling:next')),
                    ),
                    DurableDeferred.await(Approved).pipe(DurableDeferred.into(Outcome)),
                  ],
                  { concurrency: 'unbounded' },
                ).pipe(Effect.map((parts) => parts.join(':'))),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          expect(nextSteps).toEqual(['sibling']);
          yield* app.run(succeed(Approved, executionId, 'gate'));
          expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(
            complete('sibling:next:gate'),
          );
          expect(nextSteps).toEqual(['sibling']);
        }));

      test('fails with one of two failed deferreds awaited together, and keeps to it', (engine) =>
        Effect.gen(function* () {
          const Left = DurableDeferred.make('left', { success: Schema.String, error: Schema.String });
          const Right = DurableDeferred.make('right', { success: Schema.String, error: Schema.String });
          const waiter = engineLayer(
            engine,
            Order.toLayer(() =>
              Effect.all([DurableDeferred.await(Left), DurableDeferred.await(Right)], {
                concurrency: 'unbounded',
              }).pipe(Effect.map((parts) => parts.join('/'))),
            ),
          );
          const one = yield* startProcess(waiter);
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(one.run(Order.poll(executionId)), 'Suspended');
          yield* one.stop;

          yield* client.run(DurableDeferred.fail(Right, { token: tokenOf(Right, executionId), error: 'right failed' }));
          yield* client.run(DurableDeferred.fail(Left, { token: tokenOf(Left, executionId), error: 'left failed' }));
          // Both failures are there when the run looks. Whichever read answers first is the workflow's error: the
          // first listed on memory and Redis, either on Postgres, whose reads go out on separate connections.
          const two = yield* startProcess(waiter);
          const error = yield* Effect.flip(two.run(Order.execute({ id: 'a' })));
          expect(['left failed', 'right failed']).toContain(error);
          expect(yield* Effect.flip(client.run(Order.execute({ id: 'a' })))).toBe(error);
        }));

      test('sees a completed deferred and an overdue timer together after a time with no process', (engine) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          let runs = 0;
          const waiter = engineLayer(
            engine,
            Order.toLayer(() =>
              Effect.suspend(() => {
                runs++;
                return Effect.all(
                  [
                    Effect.as(durableSleep('pause', '800 millis'), 'slept'),
                    // A moment later, so that the timer is registered before this wait suspends the run.
                    Effect.sleep('100 millis').pipe(Effect.andThen(DurableDeferred.await(Approved))),
                  ],
                  { concurrency: 'unbounded' },
                ).pipe(Effect.map((parts) => parts.join('/')));
              }),
            ),
          );
          const one = yield* startProcess(waiter);
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          const timerId = yield* clockJobIdOf(engine, Order, executionId, 'pause');
          const timer = yield* eventually(backend.getJob(engine, timerId), Option.isSome);
          const dueAt = Option.getOrThrow(timer).processAt ?? Number.NaN;
          yield* awaitResult(one.run(Order.poll(executionId)), 'Suspended');
          yield* one.stop;

          yield* eventually(backend.time(engine), (now) => now > dueAt);
          yield* client.run(succeed(Approved, executionId, 'grace'));
          runs = 0;
          const two = yield* startProcess(waiter);
          expect(yield* two.run(Order.execute({ id: 'a' }))).toBe('slept/grace');
          // One run if the timer's job was served first, two if the run was.
          expect(runs).toBeLessThanOrEqual(2);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));
    });
  });
}

describe('durable deferreds on memory: what lands while a run commits', () => {
  type Body = (engine: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>;

  function test(title: string, body: Body) {
    it.live(title, () => runTest(MemoryBackend.layer, body(uniqueQueueName('workflow'))), 20_000);
  }

  /**
   * Holds back the first state write that `matches`. `held` returns once that write is waiting, and it goes through
   * when `release` runs. `seen` collects every matching write, held or not.
   */
  function holdWrite(matches: (call: StateWriteCall) => boolean) {
    return Effect.gen(function* () {
      const held = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const seen: Array<StateWriteCall> = [];
      return {
        seen,
        held: Deferred.await(held).pipe(Effect.timeout('5 seconds')),
        release: Deferred.succeed(release, undefined),
        beforePutState: (call: StateWriteCall) =>
          Effect.suspend(() => {
            if (!matches(call)) {
              return Effect.void;
            }
            seen.push(call);
            return seen.length > 1
              ? Effect.void
              : Deferred.succeed(held, undefined).pipe(Effect.andThen(Deferred.await(release)));
          }),
      };
    });
  }

  function writes(key: string) {
    return (call: StateWriteCall) => call.writes.some((write) => write.key === key);
  }

  for (const completer of ['another process', "the run's own process"]) {
    test(`wakes a discarded execution for a deferred ${completer} completes while Suspended is stored`, (engine) =>
      Effect.gen(function* () {
        let runs = 0;
        const hold = yield* holdWrite(isSuspendedCommit);
        const backend = yield* hookedBackend({ beforePutState: hold.beforePutState });
        const worker = yield* startProcess(
          withBackend(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.suspend(() => {
                  runs++;
                  return DurableDeferred.await(Approved);
                }),
              ),
            ),
            backend,
          ),
        );
        const client = yield* startProcess(engineLayer(engine));
        // Discarded: no caller's retry would start the run that the completion owes.
        const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
        yield* hold.held;
        yield* (completer === 'another process' ? client : worker).run(succeed(Approved, executionId, 'signal'));
        expect(Option.isNone(yield* client.run(Order.poll(executionId)))).toBe(true);
        expect(runs).toBe(1);

        yield* hold.release;
        expect(yield* awaitResult(client.run(Order.poll(executionId)), 'Complete')).toEqual(complete('signal'));
        expect(runs).toBe(2);
        expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
      }));
  }

  /** A workflow on its second await, with the write of that second suspension held back. */
  function heldOnSecondAwait(engine: string) {
    return Effect.gen(function* () {
      const counter = { runs: 0 };
      const hold = yield* holdWrite((call) => isSuspendedCommit(call) && counter.runs === 2);
      const backend = yield* hookedBackend({ beforePutState: hold.beforePutState });
      const worker = yield* startProcess(
        withBackend(
          engineLayer(
            engine,
            Order.toLayer(() =>
              Effect.gen(function* () {
                counter.runs++;
                const first = yield* DurableDeferred.await(First);
                const second = yield* DurableDeferred.await(Second);
                return `${first}/${second}`;
              }),
            ),
          ),
          backend,
        ),
      );
      const client = yield* startProcess(engineLayer(engine));
      const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
      yield* awaitResult(client.run(Order.poll(executionId)), 'Suspended');
      yield* client.run(succeed(First, executionId, 'first'));
      yield* hold.held;
      return { client, worker, executionId, hold, counter };
    });
  }

  test('wakes a replay for the deferred it reached, completed while its Suspended is being stored', (engine) =>
    Effect.gen(function* () {
      const { client, counter, executionId, hold } = yield* heldOnSecondAwait(engine);
      yield* client.run(succeed(Second, executionId, 'second'));
      yield* hold.release;
      expect(yield* awaitResult(client.run(Order.poll(executionId)), 'Complete')).toEqual(complete('first/second'));
      expect(counter.runs).toBe(3);
    }));

  test('interrupts a replay whose Suspended is being stored when the interrupt arrives', (engine) =>
    Effect.gen(function* () {
      const { client, executionId, hold } = yield* heldOnSecondAwait(engine);
      yield* client.run(Order.interrupt(executionId));
      yield* hold.release;
      expect(isInterrupted(yield* awaitResult(client.run(Order.poll(executionId)), 'Complete'))).toBe(true);
      expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
    }));

  test('lets a replay that can finish do so when an interrupt and its deferred both arrive in that window', (engine) =>
    Effect.gen(function* () {
      const { client, executionId, hold } = yield* heldOnSecondAwait(engine);
      yield* client.run(Order.interrupt(executionId));
      yield* client.run(succeed(Second, executionId, 'second'));
      yield* hold.release;
      const result = yield* awaitResult(client.run(Order.poll(executionId)), 'Complete');
      // A safe interrupt takes effect where the run would suspend, and this one no longer does.
      expect(result).toEqual(complete('first/second'));
      expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
      expect(yield* client.run(Order.poll(executionId))).toEqual(Option.some(result));
    }));

  test('changes nothing with a completion that lands while the final result is being stored', (engine) =>
    Effect.gen(function* () {
      let runs = 0;
      const hold = yield* holdWrite(isCompleteCommit);
      const backend = yield* hookedBackend({ beforePutState: hold.beforePutState });
      yield* startProcess(
        withBackend(
          engineLayer(
            engine,
            Order.toLayer(() => Effect.sync(() => `run ${++runs}`)),
          ),
          backend,
        ),
      );
      const client = yield* startProcess(engineLayer(engine));
      const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
      yield* hold.held;
      yield* client.run(succeed(Approved, executionId, 'late'));
      // The completion asked for a run, as it must while the execution is not complete.
      expect((yield* storedExecution(engine, Order, executionId))?.wake).toBe(WakeMode.AUTOMATIC);

      yield* hold.release;
      expect(yield* awaitResult(client.run(Order.poll(executionId)), 'Complete')).toEqual(complete('run 1'));
      expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
      expect((yield* storedExecution(engine, Order, executionId))?.wake).toBeUndefined();
      expect(runs).toBe(1);
    }));

  test('drops a wake that was worked out before another completion finished the execution', (engine) =>
    Effect.gen(function* () {
      let runs = 0;
      const hold = yield* holdWrite(writes(deferredKey('first')));
      const backend = yield* hookedBackend({ beforePutState: hold.beforePutState });
      const worker = yield* startProcess(
        engineLayer(
          engine,
          Order.toLayer(() =>
            Effect.suspend(() => {
              runs++;
              return raceOf('either', [DurableDeferred.await(First), DurableDeferred.await(Second)]);
            }),
          ),
        ),
      );
      const stale = yield* startProcess(withBackend(engineLayer(engine), backend));
      const executionId = yield* worker.run(Order.execute({ id: 'a' }, { discard: true }));
      yield* awaitResult(worker.run(Order.poll(executionId)), 'Suspended');

      // It has read the suspended execution and decided to wake it; its write is held back.
      const late = yield* Effect.forkScoped(stale.run(succeed(First, executionId, 'first')));
      yield* hold.held;
      yield* worker.run(succeed(Second, executionId, 'second'));
      const result = yield* awaitResult(worker.run(Order.poll(executionId)), 'Complete');
      expect(result).toEqual(complete('second'));
      yield* eventually(countsOf(engine), (counts) => counts.active === 0);
      const record = yield* storedExecution(engine, Order, executionId);
      const runsToComplete = runs;

      yield* hold.release;
      yield* Fiber.join(late);
      // The held write carried a wake and a job; the one that went through carries neither.
      expect(hold.seen.map((call) => [executionWritten(call)?.wake, call.jobs.length])).toEqual([
        [WakeMode.AUTOMATIC, 1],
        [undefined, 0],
      ]);
      expect(yield* countsOf(engine)).toEqual(NO_JOBS);
      expect(yield* storedExecution(engine, Order, executionId)).toEqual(record);
      expect(yield* worker.run(Order.poll(executionId))).toEqual(Option.some(result));
      expect(yield* storedValue(engine, Order, executionId, deferredKey('first'))).toBeDefined();
      expect(runs).toBe(runsToComplete);
    }));

  test('works a wake out again when the execution ran and suspended since it was read', (engine) =>
    Effect.gen(function* () {
      let runs = 0;
      const hold = yield* holdWrite(writes(deferredKey('second')));
      const backend = yield* hookedBackend({ beforePutState: hold.beforePutState });
      const worker = yield* startProcess(
        engineLayer(
          engine,
          Order.toLayer(() =>
            Effect.gen(function* () {
              runs++;
              const first = yield* DurableDeferred.await(First);
              const second = yield* DurableDeferred.await(Second);
              return `${first}/${second}`;
            }),
          ),
        ),
      );
      const stale = yield* startProcess(withBackend(engineLayer(engine), backend));
      const executionId = yield* worker.run(Order.execute({ id: 'a' }, { discard: true }));
      yield* awaitResult(worker.run(Order.poll(executionId)), 'Suspended');

      const late = yield* Effect.forkScoped(stale.run(succeed(Second, executionId, 'second')));
      yield* hold.held;
      // Meanwhile the execution runs once more, and suspends on the deferred whose completion is held back.
      yield* worker.run(succeed(First, executionId, 'first'));
      yield* until(() => runs === 2);
      yield* awaitResult(worker.run(Order.poll(executionId)), 'Suspended');

      yield* hold.release;
      yield* Fiber.join(late);
      expect(yield* awaitResult(worker.run(Order.poll(executionId)), 'Complete')).toEqual(complete('first/second'));
      expect(runs).toBe(3);
      // The write that went through asks for the job of the execution's current generation, not the one it first saw.
      const [heldJob, writtenJob] = hold.seen.map((call) => call.jobs[0]?.id);
      expect(hold.seen).toHaveLength(2);
      expect(writtenJob).not.toBe(heldJob);
    }));

  test('works a wake out again when the first run began, and suspended, since the execution was read', (engine) =>
    Effect.gen(function* () {
      let runs = 0;
      const hold = yield* holdWrite(writes(deferredKey('approved')));
      const backend = yield* hookedBackend({ beforePutState: hold.beforePutState });
      const client = yield* startProcess(engineLayer(engine));
      const stale = yield* startProcess(withBackend(engineLayer(engine), backend));
      const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));

      // It read an execution that already asks for its first run. It writes the execution all the same, so that the
      // write is refused if that run starts first: the run may look for the deferred before it is stored.
      const late = yield* Effect.forkScoped(stale.run(succeed(Approved, executionId, 'signal')));
      yield* hold.held;
      const worker = yield* startProcess(
        engineLayer(
          engine,
          Order.toLayer(() =>
            Effect.suspend(() => {
              runs++;
              return DurableDeferred.await(Approved);
            }),
          ),
        ),
      );
      yield* awaitResult(worker.run(Order.poll(executionId)), 'Suspended');
      expect(runs).toBe(1);

      yield* hold.release;
      yield* Fiber.join(late);
      expect(yield* awaitResult(worker.run(Order.poll(executionId)), 'Complete')).toEqual(complete('signal'));
      expect(runs).toBe(2);
      expect(hold.seen).toHaveLength(2);
    }));

  test('gives a race to a completion from another process when the owner dies storing its Suspended', (engine) =>
    Effect.gen(function* () {
      let runs = 0;
      const workflows = Order.toLayer(() =>
        Effect.suspend(() => {
          runs++;
          return raceOf('either', [DurableDeferred.await(First), DurableDeferred.await(Second)]);
        }),
      );
      // Never released: the owner stops with this write still on its way.
      const hold = yield* holdWrite(isSuspendedCommit);
      const backend = yield* hookedBackend({ beforePutState: hold.beforePutState });
      const owner = yield* startProcess(
        withBackend(
          engineLayer(engine, workflows, {
            worker: { blockTimeout: '100 millis', stalledInterval: '100 millis', shutdownTimeout: '50 millis' },
          }),
          backend,
        ),
      );
      const client = yield* startProcess(engineLayer(engine));
      const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
      yield* hold.held;

      const other = yield* startProcess(engineLayer(engine, workflows));
      yield* other.run(succeed(Second, executionId, 'late-winner'));
      yield* owner.stop;
      expect(yield* awaitResult(other.run(Order.poll(executionId)), 'Complete')).toEqual(complete('late-winner'));
      expect(runs).toBeGreaterThanOrEqual(2);
      expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
    }));
});

describe('durable deferreds on memory: names and tokens the engine cannot take', () => {
  function test(title: string, body: (engine: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
    it.live(title, () => runTest(MemoryBackend.layer, body(uniqueQueueName('workflow'))), 20_000);
  }

  test('rejects a deferred name too long to store, as a defect for whoever completes or awaits it', (engine) =>
    Effect.gen(function* () {
      const TooLong = DurableDeferred.make('x'.repeat(301), { success: Schema.String });
      const app = yield* startProcess(
        engineLayer(
          engine,
          Order.toLayer(() => DurableDeferred.await(TooLong)),
        ),
      );
      const executionId = yield* app.run(Order.executionId({ id: 'a' }));
      const completed = yield* Effect.exit(app.run(succeed(TooLong, executionId, 'never stored')));
      expect(Exit.isFailure(completed) && Cause.hasDies(completed.cause)).toBe(true);
      expect(Exit.isFailure(completed) ? Cause.squash(completed.cause) : undefined).toBeInstanceOf(RangeError);

      const awaited = yield* Effect.exit(app.run(Order.execute({ id: 'a' })));
      expect(Exit.isFailure(awaited) && Cause.hasDies(awaited.cause)).toBe(true);
      expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
    }));

  test('rejects a token that is not one, as a defect', (engine) =>
    Effect.gen(function* () {
      const client = yield* startProcess(engineLayer(engine));
      const exit = yield* Effect.exit(
        client.run(
          DurableDeferred.succeed(Approved, {
            // oxlint-disable-next-line effecttsgo/schema-sync-in-effect -- it throws on purpose, for a defect
            token: Schema.decodeSync(DurableDeferred.Token)('not a token'),
            value: 'x',
          }),
        ),
      );
      expect(Exit.isFailure(exit) && Cause.hasDies(exit.cause)).toBe(true);
      expect(yield* countsOf(engine)).toEqual(NO_JOBS);
    }));
});

describe('durable deferreds on memory with TestClock', () => {
  /** An idle worker that only wakes for a due timer, so days of test time cost a handful of steps. */
  const IDLE = { worker: { blockTimeout: '1 hour', stalledInterval: '1 hour' } } as const;
  /** Lets what does not wait on the test clock (hashing an execution id uses real promises) come to rest. */
  const settle = TestClock.withLive(Effect.sleep('10 millis'));

  it.effect(
    'lets a signal sent after a thousand seconds beat a timeout of two thousand',
    () => {
      const program = Effect.gen(function* () {
        const engine = uniqueQueueName('workflow');
        const app = yield* startProcess(
          engineLayer(
            engine,
            Order.toLayer(() =>
              raceOf('wait', [
                DurableDeferred.await(Approved),
                Effect.as(durableSleep('timeout', 2_000_000), 'timed out'),
              ]),
            ),
            IDLE,
          ),
        );
        const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
        yield* settle;
        yield* TestClock.adjust(1_000_000);
        yield* settle;
        expect((yield* app.run(Order.poll(executionId))).pipe(Option.map((result) => result._tag))).toEqual(
          Option.some('Suspended'),
        );
        yield* app.run(succeed(Approved, executionId, 'grace'));
        yield* settle;
        expect(yield* app.run(Order.poll(executionId))).toEqual(Option.some(complete('grace')));

        // The timeout fires a thousand seconds later, and changes nothing.
        yield* TestClock.adjust(1_000_000);
        yield* settle;
        expect(yield* app.run(Order.poll(executionId))).toEqual(Option.some(complete('grace')));
        expect(yield* countsOf(engine)).toEqual(NO_JOBS);
      });
      return runTest(MemoryBackend.layer, program);
    },
    20_000,
  );
});
