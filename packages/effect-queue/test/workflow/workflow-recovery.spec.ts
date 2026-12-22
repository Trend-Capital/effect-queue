import { describe, expect, it } from '@effect/vitest';
import { Cause, Effect, Exit, Fiber, Latch, Layer, Option, Schema } from 'effect';
import type { Duration, Scope } from 'effect';
import { Activity, DurableClock, DurableDeferred, Workflow } from 'effect/workflow';
import type { WorkflowEngine } from 'effect/workflow';
import {
  awaitResult,
  countsOf,
  engineLayer,
  executionWritten,
  hookedBackend,
  jobIdsOf,
  startProcess,
  storeDown,
  storedExecution,
  storedValue,
  withBackend,
} from './workflow-test.util.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { ClaimResult, QueueBackendShape } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { JobCounts } from '../../src/job/job.type.ts';
import type { QueueWorkflowEngineOptions } from '../../src/workflow/queue-workflow.engine.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually } from '../support/job-test.util.ts';
import { timed, wrapBackend } from '../support/worker-test.util.ts';

const NO_JOBS = { waiting: 0, delayed: 0, active: 0, completed: 0, failed: 0 };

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

const Probe = Workflow.make('Probe', {
  payload: { id: Schema.String },
  success: Schema.String,
  idempotencyKey: ({ id }) => id,
});

type Gate = DurableDeferred.DurableDeferred<typeof Schema.String>;

const Approved: Gate = DurableDeferred.make('approved', { success: Schema.String });
const Packed: Gate = DurableDeferred.make('packed', { success: Schema.String });

/** Completes `gate` of an execution the way any process that knows its id can. */
function open(gate: Gate, workflow: Workflow.Any, executionId: string, value: string) {
  return DurableDeferred.succeed(gate, {
    token: DurableDeferred.tokenFromExecutionId(gate, { workflow, executionId }),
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

/** Engine options for a process whose runs change hands quickly: short waits, and whatever the test adds. */
function quick(worker: NonNullable<QueueWorkflowEngineOptions['worker']> = {}): QueueWorkflowEngineOptions {
  return { worker: { blockTimeout: '100 millis', stalledInterval: '100 millis', ...worker } };
}

/** A process that gives its runs up at once when it stops, and whose locks lapse soon after it stops renewing them. */
const FRAGILE = quick({ lockDuration: '300 millis', shutdownTimeout: '50 millis' });

/**
 * A process that can crash: after `crash` its store answers nothing, so it settles no job, renews no lock and writes
 * no state, like a process that died or was cut off from the store.
 */
function startCrashableProcess<E>(layer: Layer.Layer<WorkflowEngine.WorkflowEngine, E, QueueBackend>) {
  return Effect.gen(function* () {
    let isCrashed = false;
    const real = yield* QueueBackend;
    const check = Effect.suspend(() => (isCrashed ? Effect.fail(storeDown('the process crashed')) : Effect.void));
    const guard = <A, E2, R>(effect: Effect.Effect<A, E2, R>) => Effect.andThen(check, effect);
    const backend: QueueBackendShape = {
      ...real,
      add: (queue, jobs) => guard(real.add(queue, jobs)),
      claim: (queue, options) => guard(real.claim(queue, options)),
      waiter: (queue) =>
        guard(real.waiter(queue)).pipe(
          Effect.map((waiter) => ({ await: (timeoutMs: number) => guard(waiter.await(timeoutMs)) })),
        ),
      complete: (queue, options) => guard(real.complete(queue, options)),
      retry: (queue, options) => guard(real.retry(queue, options)),
      fail: (queue, options) => guard(real.fail(queue, options)),
      extendLocks: (queue, locks, lockMs) => guard(real.extendLocks(queue, locks, lockMs)),
      recoverStalled: (queue, options) => guard(real.recoverStalled(queue, options)),
      getState: (queue, group, keys) => guard(real.getState(queue, group, keys)),
      putState: (queue, group, options) => guard(real.putState(queue, group, options)),
      removeState: (queue, group) => guard(real.removeState(queue, group)),
    };
    const process = yield* startProcess(withBackend(layer, backend));
    // The test is over: lets what is left of the process settle and stop without waiting out its retries.
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        isCrashed = false;
      }),
    );
    return {
      ...process,
      crash: Effect.sync(() => {
        isCrashed = true;
      }),
      /** The store answers again: the process was cut off, not dead. */
      recover: Effect.sync(() => {
        isCrashed = false;
      }),
    };
  });
}

/**
 * The backend for a process that loses touch with the queue after its first claim: it renews no lock and claims
 * nothing more, while its state reads and writes still arrive. Its run goes on without learning it was taken over,
 * as in the moment between a partition healing and the next lock renewal.
 */
const outOfTouch = Effect.sync(() => ({ hasClaimed: false })).pipe(
  Effect.flatMap((seen) =>
    wrapBackend((backend) => ({
      extendLocks: () => Effect.fail(storeDown('cannot renew')),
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

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`QueueWorkflowEngine recovery on ${backendName}`, () => {
    function test(
      title: string,
      body: (engine: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
      timeout = 30_000,
    ) {
      it.live(title, () => runTest(backendLayer, body(uniqueQueueName('workflow'))), timeout);
    }

    describe('a process that stops', () => {
      test('lets a run in progress finish within its shutdown timeout, so nothing runs twice', (engine) =>
        Effect.gen(function* () {
          const events: Array<string> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* Workflow.addFinalizer(() => Effect.sync(() => events.push('finalized')));
                  yield* Activity.make({
                    name: 'slow',
                    execute: Effect.gen(function* () {
                      events.push('slow starts');
                      yield* Effect.sleep('400 millis');
                      events.push('slow ends');
                    }),
                  });
                  yield* step(events, 'after');
                  return 'done';
                }),
              ),
              quick({ shutdownTimeout: '20 seconds' }),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => events.includes('slow starts'));
          const [waited] = yield* timed(app.stop);
          expect(events).toEqual(['slow starts', 'slow ends', 'after', 'finalized']);
          expect(waited).toBeLessThan(10_000);

          // No other process had to take anything over.
          const client = yield* startProcess(engineLayer(engine));
          expect(yield* client.run(Order.poll(executionId))).toEqual(
            Option.some(new Workflow.Complete({ exit: Exit.succeed('done') })),
          );
          expect(yield* leftover(engine)).toEqual(NO_JOBS);
        }));

      test('interrupts a run that outlives its shutdown timeout and puts its job back, without counting an attempt', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let isCutShort = false;
          const process = (label: string) =>
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* Activity.make({
                    name: 'stuck',
                    execute: Effect.gen(function* () {
                      log.push(`${label} stuck`);
                      yield* label === 'one'
                        ? Effect.never.pipe(
                            Effect.onInterrupt(() =>
                              Effect.sync(() => {
                                isCutShort = true;
                              }),
                            ),
                          )
                        : Effect.void;
                    }),
                  });
                  return `finished by ${label}`;
                }),
              ),
              // One attempt: a release that counted as one would fail the job instead of handing it on.
              { ...quick({ shutdownTimeout: '300 millis' }), defectAttempts: 1 },
            );
          const one = yield* startProcess(process('one'));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => log.includes('one stuck'));
          const [waited] = yield* timed(one.stop);
          expect(waited).toBeGreaterThanOrEqual(250);
          expect(waited).toBeLessThan(10_000);
          expect(isCutShort).toBe(true);
          expect(yield* countsOf(engine)).toEqual({ ...NO_JOBS, waiting: 1 });
          expect(yield* jobIdsOf(engine, JobState.WAITING)).toEqual([`run/0/Order/${executionId}`]);
          // The run never reported: its token stays on the record for whoever takes over.
          const abandoned = yield* storedExecution(engine, Order, executionId);
          expect(abandoned?.run).toBeDefined();
          expect(abandoned?.result).toBeUndefined();

          const two = yield* startProcess(process('two'));
          expect(yield* awaitResult(two.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('finished by two') }),
          );
          expect(log).toEqual(['one stuck', 'two stuck']);
          expect(yield* leftover(engine)).toEqual(NO_JOBS);
        }));

      test('leaves a run it never started for another process, which runs it once', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const process = (label: string) =>
            engineLayer(
              engine,
              Order.toLayer(({ id }) =>
                Activity.make({
                  name: 'work',
                  success: Schema.String,
                  execute: Effect.gen(function* () {
                    log.push(`${label} works on ${id}`);
                    yield* label === 'one' && id === 'blocker' ? Effect.never : Effect.void;
                    return `${id} done`;
                  }),
                }),
              ),
              { ...quick({ shutdownTimeout: '50 millis' }), concurrency: 1 },
            );
          const one = yield* startProcess(process('one'));
          const blockerId = yield* one.run(Order.execute({ id: 'blocker' }, { discard: true }));
          yield* until(() => log.includes('one works on blocker'));
          // Its only slot is taken, so this run waits in the queue.
          const queuedId = yield* one.run(Order.execute({ id: 'queued' }, { discard: true }));
          yield* eventually(countsOf(engine), (counts) => counts.waiting === 1 && counts.active === 1);

          const [waited] = yield* timed(one.stop);
          expect(waited).toBeLessThan(10_000);
          expect(log).toEqual(['one works on blocker']);

          const two = yield* startProcess(process('two'));
          expect(yield* awaitResult(two.run(Order.poll(queuedId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('queued done') }),
          );
          yield* awaitResult(two.run(Order.poll(blockerId)), 'Complete');
          expect(log.filter((entry) => entry.endsWith('works on queued'))).toEqual(['two works on queued']);
          expect(yield* leftover(engine)).toEqual(NO_JOBS);
        }));

      test('stops at once while its executions sleep, and their timers fire on time in the next process', (engine) =>
        Effect.gen(function* () {
          const wokeAt = new Map<string, number>();
          const process = engineLayer(
            engine,
            Order.toLayer(({ id }) =>
              Effect.gen(function* () {
                yield* durableSleep('pause', '700 millis');
                yield* Activity.make({ name: 'wake', execute: Effect.sync(() => wokeAt.set(id, Date.now())) });
                return `${id} woke`;
              }),
            ),
          );
          const ids = ['a', 'b', 'c'];
          const one = yield* startProcess(process);
          const startedAt = Date.now();
          const executionIds = yield* Effect.forEach(ids, (id) => one.run(Order.execute({ id }, { discard: true })));
          yield* Effect.forEach(executionIds, (executionId) =>
            awaitResult(one.run(Order.poll(executionId)), 'Suspended'),
          );
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual({
            ...NO_JOBS,
            delayed: 3,
          });
          // Nothing is in progress, so the default 30 second shutdown timeout is not waited for.
          const [waited] = yield* timed(one.stop);
          expect(waited).toBeLessThan(5_000);

          const two = yield* startProcess(process);
          for (const [index, executionId] of executionIds.entries()) {
            expect(yield* awaitResult(two.run(Order.poll(executionId)), 'Complete')).toEqual(
              new Workflow.Complete({ exit: Exit.succeed(`${ids[index] ?? ''} woke`) }),
            );
          }
          for (const id of ids) {
            expect((wokeAt.get(id) ?? 0) - startedAt).toBeGreaterThanOrEqual(650);
          }
          expect(yield* leftover(engine)).toEqual(NO_JOBS);
        }));

      test('interrupts a caller that waits in execute through it', (engine) =>
        Effect.gen(function* () {
          let isStuck = false;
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
              quick({ shutdownTimeout: '50 millis' }),
            ),
          );
          const client = yield* startProcess(engineLayer(engine));
          const caller = yield* client.run(Order.execute({ id: 'a' })).pipe(Effect.forkScoped);
          yield* until(() => isStuck);
          // Long enough for the caller to be waiting on the run in progress.
          yield* Effect.sleep('300 millis');
          expect(caller.pollUnsafe()).toBeUndefined();

          yield* client.stop;
          const exit = yield* Fiber.await(caller).pipe(Effect.timeout('5 seconds'));
          expect(Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)).toBe(true);
        }));

      test('starts and stops with nothing to do, leaving the queue as it found it', (engine) =>
        Effect.gen(function* () {
          const process = engineLayer(
            engine,
            Order.toLayer(() => Effect.succeed('done')),
          );
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          expect(yield* countsOf(engine)).toEqual({ ...NO_JOBS, waiting: 1 });

          // A client-only process claims nothing, running or stopping.
          const idle = yield* startProcess(engineLayer(engine));
          const [waited] = yield* timed(idle.stop);
          expect(waited).toBeLessThan(5_000);
          // Stopping twice is harmless.
          yield* idle.stop;
          expect(yield* countsOf(engine)).toEqual({ ...NO_JOBS, waiting: 1 });

          const app = yield* startProcess(process);
          yield* awaitResult(client.run(Order.poll(executionId)), 'Complete');
          yield* app.stop;
          yield* app.stop;
          expect(yield* leftover(engine)).toEqual(NO_JOBS);
        }));
    });

    describe('a run handed to another process', () => {
      for (const [kind, Handed] of [
        ['a workflow', Order],
        ['a SuspendOnFailure workflow', Order.annotate(Workflow.SuspendOnFailure, true)],
      ] as const) {
        test(`replays ${kind} whose process stops mid-body: resources released per run, nothing compensated`, (engine) =>
          Effect.gen(function* () {
            const events: Array<string> = [];
            const compensated: Array<string> = [];
            let shipRuns = 0;
            let isReady = false;
            const process = (label: string) =>
              engineLayer(
                engine,
                Handed.toLayer(({ id }) =>
                  Effect.gen(function* () {
                    yield* Effect.succeed(id).pipe(
                      Handed.withCompensation((value) => Effect.sync(() => compensated.push(value))),
                    );
                    yield* Effect.acquireRelease(
                      Effect.sync(() => events.push(`${label} acquire`)),
                      () => Effect.sync(() => events.push(`${label} release`)),
                    ).pipe(Workflow.provideScope);
                    isReady = true;
                    // Held here in the process that stops.
                    yield* label === 'one' ? Effect.never : Effect.void;
                    return yield* Activity.make({
                      name: 'ship',
                      success: Schema.String,
                      execute: Effect.sync(() => {
                        shipRuns++;
                        return `completed:${id}`;
                      }),
                    });
                  }),
                ),
                quick({ shutdownTimeout: '50 millis' }),
              );
            const one = yield* startProcess(process('one'));
            const executionId = yield* one.run(Handed.execute({ id: 'a' }, { discard: true }));
            yield* until(() => isReady);
            // The other process is already up when the first one goes.
            const two = yield* startProcess(process('two'));
            yield* one.stop;

            expect(yield* awaitResult(two.run(Handed.poll(executionId)), 'Complete')).toEqual(
              new Workflow.Complete({ exit: Exit.succeed('completed:a') }),
            );
            expect(shipRuns).toBe(1);
            expect(compensated).toEqual([]);
            expect(events).toEqual(['one acquire', 'one release', 'two acquire', 'two release']);
            expect(yield* leftover(engine)).toEqual(NO_JOBS);
          }));
      }

      test('passes an execution along three processes, each replaying it and running only the next step', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let runs = 0;
          const process = engineLayer(
            engine,
            Order.toLayer(() =>
              Effect.gen(function* () {
                runs++;
                const reserved = yield* step(log, 'reserve');
                const charged = yield* step(log, `charge for ${yield* DurableDeferred.await(Approved)}`);
                const shipped = yield* step(log, `ship in ${yield* DurableDeferred.await(Packed)}`);
                return [reserved, charged, shipped].join(', ');
              }),
            ),
          );
          const client = yield* startProcess(engineLayer(engine));
          const one = yield* startProcess(process);
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(client.run(Order.poll(executionId)), 'Suspended');
          yield* one.stop;

          const two = yield* startProcess(process);
          yield* client.run(open(Approved, Order, executionId, 'grace'));
          yield* awaitResult(client.run(Order.poll(executionId)), 'Suspended');
          yield* two.stop;
          expect(log).toEqual(['reserve', 'charge for grace']);

          yield* startProcess(process);
          yield* client.run(open(Packed, Order, executionId, 'a box'));
          expect(yield* awaitResult(client.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('reserve, charge for grace, ship in a box') }),
          );
          expect(log).toEqual(['reserve', 'charge for grace', 'ship in a box']);
          expect(runs).toBe(3);
          expect(yield* leftover(engine)).toEqual(NO_JOBS);
        }));

      test('applies a timer that came due and a deferred completed while no process was running', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let runs = 0;
          const process = engineLayer(
            engine,
            Order.toLayer(() =>
              Effect.gen(function* () {
                runs++;
                yield* step(log, 'before');
                yield* durableSleep('timer', '200 millis');
                const by = yield* DurableDeferred.await(Approved);
                yield* step(log, 'after');
                return `approved by ${by}`;
              }),
            ),
          );
          const client = yield* startProcess(engineLayer(engine));
          const one = yield* startProcess(process);
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(client.run(Order.poll(executionId)), 'Suspended');
          yield* one.stop;

          yield* client.run(open(Approved, Order, executionId, 'grace'));
          // The timer comes due with nobody to fire it.
          yield* Effect.sleep('400 millis');
          expect(yield* jobIdsOf(engine, JobState.WAITING)).toEqual([`run/1/Order/${executionId}`]);
          const timers = yield* jobIdsOf(engine, JobState.DELAYED);
          expect(timers.map((id) => id.startsWith(`clock/Order/${executionId}/timer/`))).toEqual([true]);
          expect(log).toEqual(['before']);

          yield* startProcess(process);
          expect(yield* awaitResult(client.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('approved by grace') }),
          );
          expect(log).toEqual(['before', 'after']);
          // The new process needs one run, or two when its first looked before the timer's job had been handled.
          expect(runs).toBeLessThanOrEqual(3);
          expect(yield* leftover(engine)).toEqual(NO_JOBS);
        }));

      test('gives a deferred completed before any run the same value in every process that replays it', (engine) =>
        Effect.gen(function* () {
          const seen: Array<string> = [];
          const process = (label: string) =>
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  const by = yield* DurableDeferred.await(Approved);
                  seen.push(`${label} saw ${by}`);
                  yield* durableSleep('pause', '300 millis');
                  return by;
                }),
              ),
            );
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* client.run(open(Approved, Order, executionId, 'early'));
          yield* client.run(open(Approved, Order, executionId, 'late'));

          const one = yield* startProcess(process('one'));
          yield* awaitResult(client.run(Order.poll(executionId)), 'Suspended');
          yield* one.stop;
          yield* startProcess(process('two'));
          expect(yield* awaitResult(client.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('early') }),
          );
          expect(seen).toEqual(['one saw early', 'two saw early']);
        }));

      test('reads a completed execution from a process started later, without running anything', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const process = (label: string) =>
            engineLayer(
              engine,
              Order.toLayer(({ id }) => {
                log.push(`${label} runs`);
                return step(log, `${label} reserves`, `reserved ${id}`);
              }),
            );
          const one = yield* startProcess(process('one'));
          expect(yield* one.run(Order.execute({ id: 'a' }))).toBe('reserved a');
          const executionId = yield* one.run(Order.executionId({ id: 'a' }));
          yield* one.stop;

          const two = yield* startProcess(process('two'));
          expect(yield* two.run(Order.poll(executionId))).toEqual(
            Option.some(new Workflow.Complete({ exit: Exit.succeed('reserved a') })),
          );
          expect(yield* two.run(Order.execute({ id: 'a' }))).toBe('reserved a');
          yield* Effect.sleep('300 millis');
          expect(log).toEqual(['one runs', 'one reserves']);
          expect(yield* countsOf(engine)).toEqual(NO_JOBS);
        }));

      test('wakes an execution whose process stopped as soon as another process completes its deferred', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const workflows = Order.toLayer(() =>
            Effect.gen(function* () {
              yield* step(log, 'before');
              return `approved by ${yield* DurableDeferred.await(Approved)}`;
            }),
          );
          const client = yield* startProcess(engineLayer(engine));
          const one = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(client.run(Order.poll(executionId)), 'Suspended');
          yield* one.stop;

          // Neither its idle wait nor its stalled sweep would find the run in time: only the wake's own job does.
          yield* startProcess(
            engineLayer(engine, workflows, { worker: { blockTimeout: '20 seconds', stalledInterval: '1 hour' } }),
          );
          // Long enough for the new process to be idle.
          yield* Effect.sleep('300 millis');
          const [waited, result] = yield* timed(
            Effect.andThen(
              client.run(open(Approved, Order, executionId, 'grace')),
              awaitResult(client.run(Order.poll(executionId)), 'Complete'),
            ),
          );
          expect(result).toEqual(new Workflow.Complete({ exit: Exit.succeed('approved by grace') }));
          expect(waited).toBeLessThan(5_000);
          expect(log).toEqual(['before']);
        }));

      test('runs an activity that starts while its process is stopping once, there or in the next process', (engine) =>
        Effect.gen(function* () {
          let executions = 0;
          let isHeld = false;
          let isClosing = false;
          const process = (label: string) =>
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  if (label === 'one') {
                    isHeld = true;
                    yield* Effect.sleep('20 millis').pipe(Effect.repeat({ until: () => isClosing }));
                  }
                  return yield* DurableDeferred.raceAll({
                    name: 'steer',
                    success: Schema.String,
                    error: Schema.Never,
                    effects: [
                      Activity.make({
                        name: 'work',
                        success: Schema.String,
                        execute: Effect.sync(() => {
                          executions++;
                          return 'done';
                        }),
                      }),
                      DurableDeferred.await(Approved).pipe(Effect.as('steered')),
                    ],
                  });
                }),
              ),
              quick({ shutdownTimeout: '20 seconds' }),
            );
          const one = yield* startProcess(process('one'));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => isHeld);
          const stopping = yield* one.stop.pipe(Effect.forkScoped);
          // Long enough for the shutdown to be waiting for the run.
          yield* Effect.sleep('300 millis');
          isClosing = true;
          yield* Fiber.join(stopping);

          const two = yield* startProcess(process('two'));
          expect(yield* awaitResult(two.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('done') }),
          );
          expect(executions).toBe(1);
          expect(yield* leftover(engine)).toEqual(NO_JOBS);
        }));
    });

    describe('a process that crashes or loses its lock', () => {
      test('runs a crashed run again from the stalled sweep alone, under the same attempt, and keeps one result', (engine) =>
        Effect.gen(function* () {
          const attempts: Array<number> = [];
          const process = (label: string) =>
            engineLayer(
              engine,
              Order.toLayer(() =>
                Activity.make({
                  name: 'compute',
                  success: Schema.String,
                  execute: Effect.gen(function* () {
                    attempts.push(yield* Activity.CurrentAttempt);
                    return yield* label === 'one' ? Effect.never : Effect.succeed('42');
                  }),
                }),
              ),
              FRAGILE,
            );
          const one = yield* startCrashableProcess(process('one'));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => attempts.length === 1);
          expect((yield* storedExecution(engine, Order, executionId))?.run).toBeDefined();
          yield* one.crash;

          // Nobody calls execute, resume or a deferred: the lapsed lock is all the next process has to go on.
          const two = yield* startProcess(process('two'));
          expect(yield* awaitResult(two.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('42') }),
          );
          expect(attempts).toEqual([1, 1]);
          expect(yield* storedValue(engine, Order, executionId, 'activity/compute/1')).toBeDefined();
          expect(yield* storedValue(engine, Order, executionId, 'activity/compute/2')).toBeUndefined();
          expect(yield* leftover(engine)).toEqual(NO_JOBS);
        }));

      test('takes a run over however often the processes that claim it crash', (engine) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const log: Array<string> = [];
          const release = Latch.makeUnsafe(false);
          // One slot, held by another execution, so the process sweeps stalled jobs but cannot claim the run itself.
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(({ id }) =>
                Effect.gen(function* () {
                  if (id === 'blocker') {
                    log.push('blocker runs');
                    yield* release.await;
                  }
                  return yield* step(log, `work on ${id}`);
                }),
              ),
              { ...quick(), concurrency: 1 },
            ),
          );
          yield* app.run(Order.execute({ id: 'blocker' }, { discard: true }));
          yield* until(() => log.includes('blocker runs'));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          const runJob = `run/0/Order/${executionId}`;
          for (const crash of [1, 2, 3]) {
            yield* eventually(jobIdsOf(engine, JobState.WAITING), (ids) => ids.includes(runJob));
            const claimed = yield* backend.claim(engine, { token: `crashed-${crash}`, lockMs: 100 });
            expect(claimed._tag === 'Claimed' ? claimed.jobs.map((job) => job.id) : []).toEqual([runJob]);
          }
          yield* eventually(jobIdsOf(engine, JobState.WAITING), (ids) => ids.includes(runJob));

          yield* release.open;
          expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('work on a') }),
          );
          expect(log.filter((entry) => entry === 'work on a')).toEqual(['work on a']);
          expect(yield* leftover(engine)).toEqual(NO_JOBS);
        }));

      test('with maxStalledCount set, loses the job of a run that stalls too often, until the execution is executed again', (engine) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const log: Array<string> = [];
          const release = Latch.makeUnsafe(false);
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(({ id }) =>
                Effect.gen(function* () {
                  if (id === 'blocker') {
                    log.push('blocker runs');
                    yield* release.await;
                  }
                  return yield* step(log, `work on ${id}`);
                }),
              ),
              { ...quick({ maxStalledCount: 0 }), concurrency: 1 },
            ),
          );
          yield* app.run(Order.execute({ id: 'blocker' }, { discard: true }));
          yield* until(() => log.includes('blocker runs'));
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          const claimed = yield* backend.claim(engine, { token: 'crashed', lockMs: 100 });
          expect(claimed._tag).toBe('Claimed');
          // The sweep fails the stalled job, and the engine keeps no failed jobs.
          yield* eventually(countsOf(engine), (counts) => counts.active === 1 && counts.waiting === 0);
          yield* release.open;
          yield* Effect.sleep('400 millis');
          expect(Option.isNone(yield* app.run(Order.poll(executionId)))).toBe(true);
          expect((yield* storedExecution(engine, Order, executionId))?.wake).toBe('explicit');
          expect(yield* leftover(engine)).toEqual(NO_JOBS);

          // The run is still owed, so asking for the execution again brings its job back.
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('work on a');
          expect(log.filter((entry) => entry === 'work on a')).toEqual(['work on a']);
        }));

      test('takes a crashed run over at the first stalled sweep after its lock lapsed', (engine) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const log: Array<string> = [];
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          const claimed = yield* backend.claim(engine, { token: 'crashed', lockMs: 500 });
          expect(claimed._tag).toBe('Claimed');
          const claimedAt = Date.now();

          // Its first sweep, as it starts, finds the lock still held; the next one is 1.5 seconds later.
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => step(log, 'work')),
              { worker: { blockTimeout: '100 millis', stalledInterval: '1500 millis' } },
            ),
          );
          yield* Effect.sleep('1 second');
          expect(log).toEqual([]);
          expect(Option.isNone(yield* app.run(Order.poll(executionId)))).toBe(true);

          yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
          expect(Date.now() - claimedAt).toBeGreaterThanOrEqual(1_300);
          expect(log).toEqual(['work']);
        }));

      test('does not take a run that outlives its lock duration for stalled while its lock is renewed', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let runs = 0;
          const process = engineLayer(
            engine,
            Order.toLayer(() =>
              Effect.gen(function* () {
                runs++;
                yield* Activity.make({
                  name: 'slow',
                  execute: Effect.gen(function* () {
                    log.push('slow');
                    yield* Effect.sleep('1500 millis');
                  }),
                });
                return `approved by ${yield* DurableDeferred.await(Approved)}`;
              }),
            ),
            quick({ lockDuration: '500 millis', lockRenewInterval: '50 millis' }),
          );
          // A second process sweeps for stalled jobs all the while.
          const one = yield* startProcess(process);
          yield* startProcess(process);
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(one.run(Order.poll(executionId)), 'Suspended');
          expect(runs).toBe(1);
          expect(log).toEqual(['slow']);
          expect(yield* leftover(engine)).toEqual(NO_JOBS);

          yield* one.run(open(Approved, Order, executionId, 'grace'));
          expect(yield* awaitResult(one.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('approved by grace') }),
          );
          expect(runs).toBe(2);
          expect(log).toEqual(['slow']);
        }));

      test('interrupts a run once it learns its lock was lost, compensating nothing, and the process that took over finishes it', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let isCutShort = false;
          const process = (label: string) =>
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* step(log, 'charge').pipe(
                    Order.withCompensation(() => Effect.sync(() => log.push(`${label} refunds`))),
                  );
                  yield* Activity.make({
                    name: 'slow',
                    execute: Effect.gen(function* () {
                      log.push(`${label} slow`);
                      yield* label === 'one'
                        ? Effect.never.pipe(
                            Effect.onInterrupt(() =>
                              Effect.sync(() => {
                                isCutShort = true;
                              }),
                            ),
                          )
                        : Effect.void;
                    }),
                  });
                  return `finished by ${label}`;
                }),
              ),
              FRAGILE,
            );
          const one = yield* startCrashableProcess(process('one'));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => log.includes('one slow'));
          yield* one.crash;

          const two = yield* startProcess(process('two'));
          expect(yield* awaitResult(two.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('finished by two') }),
          );
          expect(isCutShort).toBe(false);
          // Its renewals reach the store again, which tells it the job is no longer its own.
          yield* one.recover;
          yield* until(() => isCutShort);
          yield* Effect.sleep('300 millis');
          expect(log).toEqual(['charge', 'one slow', 'two slow']);
          expect(yield* two.run(Order.poll(executionId))).toEqual(
            Option.some(new Workflow.Complete({ exit: Exit.succeed('finished by two') })),
          );
          expect(yield* leftover(engine)).toEqual(NO_JOBS);
        }));

      for (const first of ['old', 'new'] as const) {
        test(`ignores the result of a run that was taken over, when the ${first} run finishes first`, (engine) =>
          Effect.gen(function* () {
            const log: Array<string> = [];
            const releases = { one: Latch.makeUnsafe(false), two: Latch.makeUnsafe(false) };
            const process = (label: 'one' | 'two') =>
              engineLayer(
                engine,
                Order.toLayer(() =>
                  Effect.gen(function* () {
                    log.push(`${label} runs`);
                    const value = yield* Activity.make({
                      name: 'slow',
                      success: Schema.String,
                      execute: Effect.gen(function* () {
                        log.push(`${label} slow`);
                        yield* releases[label].await;
                        return `computed by ${label}`;
                      }),
                    });
                    log.push(`${label} ends`);
                    return `${value}, finished by ${label}`;
                  }),
                ),
                FRAGILE,
              );
            const one = yield* startProcess(withBackend(process('one'), yield* outOfTouch));
            const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
            yield* until(() => log.includes('one slow'));
            const two = yield* startProcess(process('two'));
            yield* until(() => log.includes('two slow'));

            if (first === 'old') {
              yield* releases.one.open;
              yield* until(() => log.includes('one ends'));
              yield* Effect.sleep('300 millis');
              // The run that took over still owns the execution, and nothing was recorded for it.
              const record = yield* storedExecution(engine, Order, executionId);
              expect(record?.run).toBeDefined();
              expect(record?.result).toBeUndefined();
              expect(Option.isNone(yield* two.run(Order.poll(executionId)))).toBe(true);
              expect((yield* countsOf(engine)).active).toBe(1);
              yield* releases.two.open;
              // Both runs see the activity result that was stored first.
              expect(yield* awaitResult(two.run(Order.poll(executionId)), 'Complete')).toEqual(
                new Workflow.Complete({ exit: Exit.succeed('computed by one, finished by two') }),
              );
            } else {
              yield* releases.two.open;
              const result = new Workflow.Complete({ exit: Exit.succeed('computed by two, finished by two') });
              expect(yield* awaitResult(two.run(Order.poll(executionId)), 'Complete')).toEqual(result);
              yield* releases.one.open;
              yield* until(() => log.includes('one ends'));
              yield* Effect.sleep('300 millis');
              expect(yield* two.run(Order.poll(executionId))).toEqual(Option.some(result));
            }
            expect(log.filter((entry) => entry.endsWith('runs'))).toEqual(['one runs', 'two runs']);
            expect(yield* leftover(engine)).toEqual(NO_JOBS);
          }));
      }

      test('runs again only the activity that a crash cut short: finished ones keep their result, later ones run once', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const activity = (label: string, name: string, effect: Effect.Effect<void> = Effect.void) =>
            Activity.make({
              name,
              execute: Effect.suspend(() => {
                log.push(`${label} ${name}`);
                return effect;
              }),
            });
          const process = (label: string) =>
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* Effect.all(
                    [activity(label, 'slow', label === 'one' ? Effect.never : Effect.void), activity(label, 'quick')],
                    { concurrency: 'unbounded' },
                  );
                  yield* activity(label, 'after');
                  return `finished by ${label}`;
                }),
              ),
              FRAGILE,
            );
          const one = yield* startCrashableProcess(process('one'));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => log.includes('one slow'));
          yield* eventually(
            storedValue(engine, Order, executionId, 'activity/quick/1'),
            (stored) => stored !== undefined,
          );
          yield* one.crash;

          const two = yield* startProcess(process('two'));
          expect(yield* awaitResult(two.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('finished by two') }),
          );
          expect([...log].sort()).toEqual(['one quick', 'one slow', 'two after', 'two slow']);
          expect(yield* leftover(engine)).toEqual(NO_JOBS);
        }));

      test('compensates once when a run that was taken over fails after the run that replaced it', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const releases = { one: Latch.makeUnsafe(false), two: Latch.makeUnsafe(false) };
          const process = (label: 'one' | 'two') =>
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* step(log, 'charge').pipe(
                    Order.withCompensation(() => Effect.sync(() => log.push(`${label} refunds`))),
                  );
                  yield* Activity.make({
                    name: 'slow',
                    execute: Effect.gen(function* () {
                      log.push(`${label} slow`);
                      yield* releases[label].await;
                    }),
                  });
                  log.push(`${label} fails`);
                  return yield* Effect.fail('declined');
                }),
              ),
              FRAGILE,
            );
          const one = yield* startProcess(withBackend(process('one'), yield* outOfTouch));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => log.includes('one slow'));
          const two = yield* startProcess(process('two'));
          yield* until(() => log.includes('two slow'));

          yield* releases.two.open;
          expect(yield* awaitResult(two.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.fail('declined') }),
          );
          yield* releases.one.open;
          yield* until(() => log.includes('one fails'));
          yield* Effect.sleep('300 millis');
          expect(log.filter((entry) => entry.endsWith('refunds'))).toEqual(['two refunds']);
        }));

      test('does not let a finished run whose job cannot be completed disturb the run that follows it', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          let failures = 0;
          let isBroken = true;
          let isReplaying = false;
          const release = Latch.makeUnsafe(false);
          const stale = yield* hookedBackend({
            beforeComplete: (_queue, id) =>
              Effect.suspend(() => {
                if (isBroken && id.startsWith('run/0/')) {
                  failures++;
                  return Effect.fail(storeDown('cannot complete the job'));
                }
                return Effect.void;
              }),
          });
          const app = yield* startProcess(
            withBackend(
              engineLayer(
                engine,
                Order.toLayer(() =>
                  Effect.gen(function* () {
                    if (++runs === 1) {
                      return yield* DurableDeferred.await(Approved);
                    }
                    isReplaying = true;
                    yield* release.await;
                    return 'done';
                  }),
                ),
                quick(),
              ),
              stale,
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');

          yield* app.run(Order.resume(executionId));
          yield* until(() => isReplaying);
          // The first run's job is still failing to complete while the second run is in progress.
          yield* until(() => failures >= 2);
          yield* app.run(Order.resume(executionId));
          yield* release.open;
          expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('done') }),
          );
          expect(runs).toBe(2);

          isBroken = false;
          expect(
            yield* eventually(countsOf(engine), (counts) => counts.active + counts.waiting === 0, '10 seconds'),
          ).toEqual(NO_JOBS);
          expect(runs).toBe(2);
        }));

      test('drops a run whose lock it lost and goes on running other workflows', (engine) =>
        Effect.gen(function* () {
          let parentRuns = 0;
          let dropped = 0;
          let probeRuns = 0;
          let isRenewalDown = false;
          const flaky = yield* hookedBackend({
            beforeExtendLocks: () => (isRenewalDown ? Effect.fail(storeDown('cannot renew')) : Effect.void),
          });
          const workflows = Layer.mergeAll(
            Order.toLayer(({ id }) =>
              Effect.gen(function* () {
                parentRuns++;
                yield* Shipment.execute({ id }, { discard: true });
                return yield* Effect.never.pipe(Effect.onInterrupt(() => Effect.sync(() => dropped++)));
              }),
            ),
            Shipment.toLayer(() => Effect.succeed('shipped')),
            Probe.toLayer(() => Effect.sync(() => `probe ${++probeRuns}`)),
          );
          // Two slots: the run that lost its lock must give its slot up for the probe to run.
          const app = yield* startProcess(
            withBackend(engineLayer(engine, workflows, { ...FRAGILE, concurrency: 2 }), flaky),
          );
          yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          const childId = yield* app.run(Shipment.executionId({ id: 'a' }));
          yield* awaitResult(app.run(Shipment.poll(childId)), 'Complete');

          isRenewalDown = true;
          // The lock lapses and the stalled job is claimed again, by this same process.
          yield* until(() => parentRuns === 2);
          isRenewalDown = false;
          yield* until(() => dropped === 1, '3 seconds');
          expect(yield* app.run(Probe.execute({ id: 'p' })).pipe(Effect.timeout('5 seconds'))).toBe('probe 1');
          // The probe's caller hears of its result a moment before its job is settled. Then one job is left: the
          // parent's second run, still held.
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 1)).toEqual({
            ...NO_JOBS,
            active: 1,
          });
          expect(parentRuns).toBe(2);
          expect(dropped).toBe(1);
        }));

      test("completes with the right result after losing its lock mid-activity while a child's wake is pending", (engine) =>
        Effect.gen(function* () {
          let slowRuns = 0;
          let isRenewalDown = false;
          const flaky = yield* hookedBackend({
            beforeExtendLocks: () => (isRenewalDown ? Effect.fail(storeDown('cannot renew')) : Effect.void),
          });
          const workflows = Layer.mergeAll(
            Order.toLayer(({ id }) =>
              Effect.all(
                [
                  Shipment.execute({ id }),
                  Activity.make({
                    name: 'slow',
                    success: Schema.String,
                    execute: Effect.gen(function* () {
                      slowRuns++;
                      yield* Effect.sleep('1 second');
                      return '42';
                    }),
                  }),
                ],
                { concurrency: 2 },
              ).pipe(
                Effect.map(([, answer]) => answer),
                // A slow cleanup when the run is interrupted.
                Effect.onInterrupt(() => Effect.sleep('100 millis')),
              ),
            ),
            Shipment.toLayer(() => Effect.succeed('shipped')),
          );
          const app = yield* startProcess(
            withBackend(engineLayer(engine, workflows, { ...FRAGILE, concurrency: 4 }), flaky),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => slowRuns === 1);
          isRenewalDown = true;
          yield* until(() => slowRuns === 2);
          isRenewalDown = false;

          expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('42') }),
          );
          expect(yield* leftover(engine)).toEqual(NO_JOBS);
        }));
    });

    describe('interrupts and compensations across processes', () => {
      test('runs a compensation registered before a suspension once, in the process that fails the execution later', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const process = (label: string) =>
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* step(log, 'charge').pipe(
                    Order.withCompensation((charged) => Effect.sync(() => log.push(`${label} refunds ${charged}`))),
                  );
                  const by = yield* DurableDeferred.await(Approved);
                  return yield* Effect.fail(`rejected by ${by}`);
                }),
              ),
            );
          const client = yield* startProcess(engineLayer(engine));
          const one = yield* startProcess(process('one'));
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(client.run(Order.poll(executionId)), 'Suspended');
          yield* one.stop;

          yield* startProcess(process('two'));
          yield* client.run(open(Approved, Order, executionId, 'grace'));
          expect(yield* awaitResult(client.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.fail('rejected by grace') }),
          );
          expect(log).toEqual(['charge', 'two refunds charge']);
        }));

      test('completes an interrupted execution, compensating once, when its process stops right after the interrupt', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const process = (label: string) =>
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* step(log, 'charge').pipe(
                    Order.withCompensation((charged) => Effect.sync(() => log.push(`${label} refunds ${charged}`))),
                  );
                  return yield* DurableDeferred.await(Approved);
                }),
              ),
            );
          const one = yield* startProcess(process('one'));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(one.run(Order.poll(executionId)), 'Suspended');
          yield* one.run(Order.interrupt(executionId));
          // Whether the first process got to the interrupt before it stopped or not, it is applied once.
          yield* one.stop;

          const two = yield* startProcess(process('two'));
          const result = yield* awaitResult(two.run(Order.poll(executionId)), 'Complete');
          expect(isInterrupted(result)).toBe(true);
          expect(log).toHaveLength(2);
          expect(log[1]).toMatch(/^(one|two) refunds charge$/);
          expect(yield* leftover(engine)).toEqual(NO_JOBS);
        }));

      for (const [lookup, isLookup] of [
        [
          'the stored activity result and the interrupt',
          (keys: ReadonlyArray<string>) => keys.includes('activity/flaky/1'),
        ],
        ['the execution, when the body ends', (keys: ReadonlyArray<string>) => keys.join() === 'execution'],
      ] as const) {
        test(`applies an interrupt recorded while no process ran, in a new process whose first read of ${lookup} fails`, (engine) =>
          Effect.gen(function* () {
            const Flaky = Order.annotate(Workflow.SuspendOnFailure, true);
            let attempts = 0;
            let lookups = 0;
            const process = engineLayer(
              engine,
              Flaky.toLayer(() =>
                Activity.make({
                  name: 'flaky',
                  success: Schema.String,
                  execute: Effect.suspend(() =>
                    ++attempts === 1 ? Effect.die(new Error('boom')) : Effect.succeed('ok'),
                  ),
                }),
              ),
            );
            const client = yield* startProcess(engineLayer(engine));
            const one = yield* startProcess(process);
            const executionId = yield* client.run(Flaky.execute({ id: 'a' }, { discard: true }));
            const suspended = yield* awaitResult(client.run(Flaky.poll(executionId)), 'Suspended');
            expect(suspended._tag === 'Suspended' && suspended.failed).toBe(true);
            yield* one.stop;

            yield* client.run(Flaky.interrupt(executionId));
            // The interrupt asked for a run that nobody performs yet.
            expect(Option.isNone(yield* client.run(Flaky.poll(executionId)))).toBe(true);
            expect((yield* storedExecution(engine, Flaky, executionId))?.interrupt).toBe('safe');

            const unreliable = yield* hookedBackend({
              beforeGetState: (call) =>
                Effect.suspend(() =>
                  isLookup(call.keys) && ++lookups === 1 ? Effect.fail(storeDown('read failed')) : Effect.void,
                ),
            });
            yield* startProcess(withBackend(process, unreliable));
            const result = yield* awaitResult(client.run(Flaky.poll(executionId)), 'Complete');
            expect(
              result._tag === 'Complete' && Exit.isFailure(result.exit) && Cause.hasInterrupts(result.exit.cause),
            ).toBe(true);
            expect(lookups).toBeGreaterThanOrEqual(2);
            expect(attempts).toBe(1);
          }));
      }

      test('applies a safe interrupt recorded just before its process stops: the next one compensates and starts nothing new', (engine) =>
        Effect.gen(function* () {
          const compensated: Array<string> = [];
          let shipRuns = 0;
          let isReady = false;
          const process = (label: string) =>
            engineLayer(
              engine,
              Order.toLayer(({ id }) =>
                Effect.gen(function* () {
                  yield* Effect.succeed(id).pipe(
                    Order.withCompensation((value) => Effect.sync(() => compensated.push(`${label} undoes ${value}`))),
                  );
                  isReady = true;
                  yield* label === 'one' ? Effect.never : Effect.void;
                  return yield* Activity.make({
                    name: 'ship',
                    success: Schema.String,
                    execute: Effect.sync(() => `shipped ${++shipRuns}`),
                  });
                }),
              ),
              quick({ shutdownTimeout: '50 millis' }),
            );
          const one = yield* startProcess(process('one'));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => isReady);
          yield* one.run(Order.interrupt(executionId));
          yield* one.stop;
          expect(compensated).toEqual([]);

          const two = yield* startProcess(process('two'));
          const result = yield* awaitResult(two.run(Order.poll(executionId)), 'Complete');
          expect(isInterrupted(result)).toBe(true);
          expect(compensated).toEqual(['two undoes a']);
          // A pending interrupt replays the workflow to rebuild its compensations; it starts no activity.
          expect(shipRuns).toBe(0);
          expect(yield* leftover(engine)).toEqual(NO_JOBS);
        }));
    });

    describe('durable races across processes', () => {
      const Idle: Gate = DurableDeferred.make('idle', { success: Schema.String });
      const Text: Gate = DurableDeferred.make('text', { success: Schema.String });

      test('replays a stored race winner in another process, whatever completes afterwards', (engine) =>
        Effect.gen(function* () {
          const process = engineLayer(
            engine,
            Order.toLayer(() =>
              DurableDeferred.raceAll({
                name: 'pick',
                success: Schema.String,
                error: Schema.Never,
                effects: [DurableDeferred.await(Idle), DurableDeferred.await(Text)],
              }),
            ),
          );
          const client = yield* startProcess(engineLayer(engine));
          const one = yield* startProcess(process);
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(client.run(Order.poll(executionId)), 'Suspended');
          yield* one.stop;

          // The race's own result, stored as a race in a run would store it, and then the other branch.
          const winner: Gate = DurableDeferred.make('raceAll/pick', { success: Schema.String });
          yield* client.run(open(winner, Order, executionId, 'idle'));
          yield* client.run(open(Text, Order, executionId, 'text'));

          yield* startProcess(process);
          expect(yield* awaitResult(client.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('idle') }),
          );
        }));

      test('returns a stored race winner after its process stopped, without entering the losing branch again', (engine) =>
        Effect.gen(function* () {
          let enters = 0;
          const process = engineLayer(
            engine,
            Order.toLayer(() =>
              Effect.gen(function* () {
                const winner = yield* DurableDeferred.raceAll({
                  name: 'first',
                  success: Schema.String,
                  error: Schema.Never,
                  effects: [
                    DurableDeferred.await(Approved),
                    Effect.sync(() => enters++).pipe(Effect.andThen(Effect.never)),
                  ],
                });
                return `${winner}:${yield* DurableDeferred.await(Packed)}`;
              }),
            ),
            quick({ shutdownTimeout: '50 millis' }),
          );
          const client = yield* startProcess(engineLayer(engine));
          const one = yield* startProcess(process);
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => enters > 0);
          // Completed through the process that holds the run, which stops the branch that never ends.
          yield* one.run(open(Approved, Order, executionId, 'winner'));
          yield* awaitResult(client.run(Order.poll(executionId)), 'Suspended');
          const entersBefore = enters;
          yield* one.stop;

          yield* startProcess(process);
          yield* client.run(open(Packed, Order, executionId, 'after the owner stopped'));
          expect(yield* awaitResult(client.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('winner:after the owner stopped') }),
          );
          expect(enters).toBe(entersBefore);
        }));

      test('ends a race held by a branch that never finishes when another process completes its deferred', (engine) =>
        Effect.gen(function* () {
          let enters = 0;
          const process = engineLayer(
            engine,
            Order.toLayer(() =>
              DurableDeferred.raceAll({
                name: 'first',
                success: Schema.String,
                error: Schema.Never,
                effects: [
                  DurableDeferred.await(Approved),
                  Effect.sync(() => enters++).pipe(Effect.andThen(Effect.never)),
                ],
              }),
            ),
            quick({ shutdownTimeout: '50 millis' }),
          );
          const client = yield* startProcess(engineLayer(engine));
          yield* startProcess(process);
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => enters > 0);
          yield* client.run(open(Approved, Order, executionId, 'winner'));
          expect(yield* awaitResult(client.run(Order.poll(executionId)), 'Complete', '3 seconds')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('winner') }),
          );
        }));

      test('accepts a race completion from another process while the owner, which then dies, commits its suspension', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          let isCommitting = false;
          const commit = Latch.makeUnsafe(false);
          const process = (label: string) =>
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.suspend(() => {
                  runs++;
                  return DurableDeferred.raceAll({
                    name: 'late',
                    success: Schema.String,
                    error: Schema.Never,
                    effects: [DurableDeferred.await(Idle), DurableDeferred.await(Text)],
                  }).pipe(
                    // Holds the first process between deciding to suspend and saying so.
                    Effect.ensuring(
                      label === 'one'
                        ? Effect.sync(() => {
                            isCommitting = true;
                          }).pipe(Effect.andThen(commit.await))
                        : Effect.void,
                    ),
                  );
                }),
              ),
              FRAGILE,
            );
          const client = yield* startProcess(engineLayer(engine));
          const one = yield* startCrashableProcess(process('one'));
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => isCommitting);
          yield* client.run(open(Text, Order, executionId, 'late winner'));
          yield* one.crash;
          yield* commit.open;

          yield* startProcess(process('two'));
          expect(yield* awaitResult(client.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('late winner') }),
          );
          expect(runs).toBeGreaterThanOrEqual(2);
          expect(yield* leftover(engine)).toEqual(NO_JOBS);
        }));
    });

    describe('parents and children across processes', () => {
      test('wakes a parent whose child completed in a process that stopped before it could wake it', (engine) =>
        Effect.gen(function* () {
          let wakeFailures = 0;
          const workflows = Layer.mergeAll(
            Order.toLayer(({ id }) => Shipment.execute({ id }).pipe(Effect.map((tracking) => `shipped ${tracking}`))),
            Shipment.toLayer(() => DurableDeferred.await(Packed)),
          );
          // Every attempt of this process to wake a parent fails.
          const mute = yield* hookedBackend({
            beforePutState: (call) =>
              Effect.suspend(() => {
                const isParentWake =
                  call.group.startsWith('Order/') &&
                  call.writes.length === 1 &&
                  executionWritten(call)?.wake === 'automatic';
                if (!isParentWake) {
                  return Effect.void;
                }
                wakeFailures++;
                return Effect.fail(storeDown('cannot wake the parent'));
              }),
          });
          const client = yield* startProcess(engineLayer(engine));
          const one = yield* startProcess(
            withBackend(engineLayer(engine, workflows, quick({ shutdownTimeout: '50 millis' })), mute),
          );
          const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
          const childId = yield* client.run(Shipment.executionId({ id: 'a' }));
          yield* awaitResult(client.run(Order.poll(executionId)), 'Suspended');
          yield* awaitResult(client.run(Shipment.poll(childId)), 'Suspended');

          yield* client.run(open(Packed, Shipment, childId, 'a box'));
          yield* awaitResult(client.run(Shipment.poll(childId)), 'Complete');
          yield* until(() => wakeFailures >= 1);
          expect((yield* awaitResult(client.run(Order.poll(executionId)), 'Suspended'))._tag).toBe('Suspended');
          // The child's job is still held: its result is stored, its parent not yet woken.
          expect(yield* countsOf(engine)).toEqual({ ...NO_JOBS, active: 1 });
          yield* one.stop;

          yield* startProcess(engineLayer(engine, workflows));
          expect(yield* awaitResult(client.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('shipped a box') }),
          );
          expect(yield* leftover(engine)).toEqual(NO_JOBS);
        }));
    });

    describe('several processes', () => {
      test('puts a run back, without counting an attempt, whenever a process without its workflow claims it, until one that has it does', (engine) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const log: Array<string> = [];
          let turn = 'orders';
          let misclaims = 0;
          // Which of two processes wins a claim is chance, so the test deals the turns: a process claims only on its own.
          const claimingOnItsTurn = (name: string) =>
            wrapBackend((real) => ({
              claim: (queue, options) =>
                Effect.suspend(() =>
                  turn === name
                    ? Effect.tap(real.claim(queue, options), (result) =>
                        Effect.sync(() => {
                          misclaims += name === 'orders' && result._tag === 'Claimed' ? result.jobs.length : 0;
                        }),
                      )
                    : Effect.succeed<ClaimResult>({ _tag: 'Empty', nextDelayedInMs: undefined }),
                ),
            }));
          // Both run all along, each with one of the two workflows and a single attempt per run.
          yield* startProcess(
            withBackend(
              engineLayer(
                engine,
                Order.toLayer(() => step(log, 'order')),
                { defectAttempts: 1 },
              ),
              yield* claimingOnItsTurn('orders'),
            ),
          );
          yield* startProcess(
            withBackend(
              engineLayer(
                engine,
                Shipment.toLayer(() => step(log, 'label')),
                { defectAttempts: 1 },
              ),
              yield* claimingOnItsTurn('shipments'),
            ),
          );
          const client = yield* startProcess(engineLayer(engine));
          const executionId = yield* client.run(Shipment.execute({ id: 'a' }, { discard: true }));

          yield* until(() => misclaims >= 2);
          const [job] = yield* eventually(
            backend.getJobs(engine, JobState.DELAYED, { offset: 0, limit: 10 }),
            (jobs) => jobs.length === 1,
          );
          expect(job?.id).toBe(`run/0/Shipment/${executionId}`);
          expect(job?.attemptsMade).toBe(0);
          expect(job?.failedReason).toContain('not registered');
          // The execution itself is untouched: its run is still owed, and nobody began it.
          const record = yield* storedExecution(engine, Shipment, executionId);
          expect(record?.wake).toBe('explicit');
          expect(record?.run).toBeUndefined();

          turn = 'shipments';
          expect(yield* awaitResult(client.run(Shipment.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('label') }),
          );
          expect(log).toEqual(['label']);
          expect(yield* leftover(engine)).toEqual(NO_JOBS);
        }));

      test('three processes compete for many executions: each activity runs once, and no execution has two runs at once', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const running = new Map<string, number>();
          let mostRunning = 0;
          const workflows = Order.toLayer(({ id }) =>
            Effect.gen(function* () {
              running.set(id, (running.get(id) ?? 0) + 1);
              mostRunning = Math.max(mostRunning, running.get(id) ?? 0);
              yield* Effect.addFinalizer(() => Effect.sync(() => running.set(id, (running.get(id) ?? 0) - 1)));
              yield* step(log, `${id} reserve`);
              yield* durableSleep('pause', '100 millis');
              yield* step(log, `${id} charge`);
              const by = yield* DurableDeferred.await(Approved);
              yield* step(log, `${id} ship`);
              return `${id} approved by ${by}`;
            }).pipe(Effect.scoped),
          );
          const first = yield* startProcess(engineLayer(engine, workflows));
          yield* startProcess(engineLayer(engine, workflows));
          yield* startProcess(engineLayer(engine, workflows));
          const ids = Array.from({ length: 8 }, (_, index) => `order-${index}`);
          const executionIds = yield* Effect.forEach(ids, (id) => first.run(Order.execute({ id }, { discard: true })));
          yield* Effect.forEach(executionIds, (executionId) => first.run(open(Approved, Order, executionId, 'grace')), {
            concurrency: 'unbounded',
          });
          const results = yield* Effect.forEach(
            executionIds,
            (executionId) => awaitResult(first.run(Order.poll(executionId)), 'Complete'),
            { concurrency: 'unbounded' },
          );
          expect(results).toEqual(
            ids.map((id) => new Workflow.Complete({ exit: Exit.succeed(`${id} approved by grace`) })),
          );
          expect([...log].sort()).toEqual(ids.flatMap((id) => [`${id} charge`, `${id} reserve`, `${id} ship`]).sort());
          expect(mostRunning).toBe(1);
          expect(yield* leftover(engine)).toEqual(NO_JOBS);
        }));

      test('survives a rolling restart in the middle of multi-step workflows, running every step once', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const steps = ['reserve', 'charge', 'pack', 'label', 'ship'];
          // The default shutdown timeout: a process that stops lets its runs reach their next sleep first.
          const process = engineLayer(
            engine,
            Order.toLayer(({ id }) =>
              Effect.gen(function* () {
                for (const name of steps) {
                  yield* step(log, `${id} ${name}`);
                  yield* durableSleep(`after ${name}`, '150 millis');
                }
                return `${id} done`;
              }),
            ),
          );
          const ids = ['a', 'b', 'c', 'd'];
          const client = yield* startProcess(engineLayer(engine));
          let old = [yield* startProcess(process), yield* startProcess(process)];
          const executionIds = yield* Effect.forEach(ids, (id) => client.run(Order.execute({ id }, { discard: true })));
          // Each process is replaced in turn, twice over, while the executions are under way.
          for (let round = 0; round < 4; round++) {
            yield* Effect.sleep('120 millis');
            const [oldest, ...others] = old;
            yield* oldest?.stop ?? Effect.void;
            old = [...others, yield* startProcess(process)];
          }
          const results = yield* Effect.forEach(executionIds, (executionId) =>
            awaitResult(client.run(Order.poll(executionId)), 'Complete'),
          );
          expect(results).toEqual(ids.map((id) => new Workflow.Complete({ exit: Exit.succeed(`${id} done`) })));
          expect([...log].sort()).toEqual(ids.flatMap((id) => steps.map((name) => `${id} ${name}`)).sort());
          expect(yield* leftover(engine)).toEqual(NO_JOBS);
        }));

      test('runs no more executions at once than its concurrency, and a suspended execution holds no slot', (engine) =>
        Effect.gen(function* () {
          let working = 0;
          let mostWorking = 0;
          const release = Latch.makeUnsafe(false);
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(({ id }) =>
                Effect.gen(function* () {
                  yield* Activity.make({
                    name: 'work',
                    execute: Effect.gen(function* () {
                      mostWorking = Math.max(mostWorking, ++working);
                      yield* release.await;
                      working--;
                    }),
                  });
                  return `${id} approved by ${yield* DurableDeferred.await(Approved)}`;
                }),
              ),
              { ...quick(), concurrency: 2 },
            ),
          );
          const ids = ['a', 'b', 'c', 'd', 'e'];
          const executionIds = yield* Effect.forEach(ids, (id) => app.run(Order.execute({ id }, { discard: true })));
          yield* until(() => working === 2);
          yield* Effect.sleep('400 millis');
          expect(mostWorking).toBe(2);
          expect(yield* countsOf(engine)).toEqual({ ...NO_JOBS, active: 2, waiting: 3 });

          yield* release.open;
          yield* Effect.forEach(executionIds, (executionId) =>
            awaitResult(app.run(Order.poll(executionId)), 'Suspended'),
          );
          // Five executions wait for their approval at once, in a process with two slots.
          expect(yield* leftover(engine)).toEqual(NO_JOBS);
          expect(mostWorking).toBe(2);

          yield* Effect.forEach(executionIds, (executionId) => app.run(open(Approved, Order, executionId, 'grace')));
          const results = yield* Effect.forEach(executionIds, (executionId) =>
            awaitResult(app.run(Order.poll(executionId)), 'Complete'),
          );
          expect(results).toEqual(
            ids.map((id) => new Workflow.Complete({ exit: Exit.succeed(`${id} approved by grace`) })),
          );
        }));
    });
  });
}
