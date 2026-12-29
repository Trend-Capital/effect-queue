import { describe, expect, it } from '@effect/vitest';
import { Cause, Deferred, Duration, Effect, Exit, Fiber, Layer, Option, Schema } from 'effect';
import type { Scope } from 'effect';
import { Activity, DurableClock, DurableDeferred, Workflow, WorkflowEngine } from 'effect/workflow';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { QueueWorkflowEngineOptions } from '../../src/workflow/queue-workflow.engine.ts';
import { childKeyOf, groupOf } from '../../src/workflow/workflow-state.util.ts';
import { WakeMode } from '../../src/workflow/workflow.type.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually, NO_JOBS } from '../support/job-test.util.ts';
import {
  awaitResult,
  countsOf,
  engineLayer,
  executionWritten,
  hookedBackend,
  isCompleteCommit,
  startProcess,
  storedExecution,
  storedValue,
  withBackend,
} from './workflow-test.util.ts';

/** Long enough for a wake that should not happen to have happened. */
const QUIET = '300 millis';
const QUICK_SHUTDOWN: QueueWorkflowEngineOptions['worker'] = {
  blockTimeout: '100 millis',
  stalledInterval: '100 millis',
  shutdownTimeout: '50 millis',
};

class OutOfStock extends Schema.TaggedError<OutOfStock>()('OutOfStock', { item: Schema.String }) {}

const Parent = Workflow.make('Parent', {
  payload: { id: Schema.String },
  success: Schema.String,
  error: OutOfStock,
  idempotencyKey: ({ id }) => id,
});

const Child = Workflow.make('Child', {
  payload: { id: Schema.String },
  success: Schema.String,
  error: OutOfStock,
  idempotencyKey: ({ id }) => id,
});

const Grandchild = Workflow.make('Grandchild', {
  payload: { id: Schema.String },
  success: Schema.String,
  idempotencyKey: ({ id }) => id,
});

/** A child whose defects are not its result: a run that dies is tried again, then recorded. */
const FragileChild = Child.annotate(Workflow.CaptureDefects, false);

const Released = DurableDeferred.make('released', { success: Schema.String });
const ParentReleased = DurableDeferred.make('parent released', { success: Schema.String });

function release(
  deferred: typeof Released,
  workflow: Workflow.Any,
  executionId: string,
  value = 'go',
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

/** A sleep that always goes through the engine, however short. */
function durableSleep(name: string, duration: Duration.Input) {
  return DurableClock.sleep({ name, duration, inMemoryThreshold: Duration.zero });
}

function succeeded(value: string) {
  return new Workflow.Complete({ exit: Exit.succeed(value) });
}

function causeOf(result: Workflow.Result<unknown, unknown>): Cause.Cause<unknown> | undefined {
  return result._tag === 'Complete' && Exit.isFailure(result.exit) ? result.exit.cause : undefined;
}

function isInterrupted(result: Workflow.Result<unknown, unknown>): boolean {
  const cause = causeOf(result);
  return cause !== undefined && Cause.hasInterruptsOnly(cause);
}

/** Failed with a defect and nothing else: how a parent sees a child that was interrupted or died. */
function isDefect(result: Workflow.Result<unknown, unknown>): boolean {
  const cause = causeOf(result);
  return cause !== undefined && Cause.hasDies(cause) && !Cause.hasInterrupts(cause) && !Cause.hasFails(cause);
}

function interruptUnsafe(workflow: Workflow.Any, executionId: string) {
  return Effect.flatMap(Effect.service(WorkflowEngine.WorkflowEngine), (engine) =>
    engine.interruptUnsafe(workflow, executionId),
  );
}

/** The key under which a parent notes a child in its own state. */
function childNoteKey(childId: string): string {
  return childKeyOf(groupOf(Child._tag, childId));
}

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`child workflows on ${backendName}`, () => {
    function test(
      title: string,
      body: (engine: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
      timeout = 20_000,
    ) {
      it.live(title, () => runTest(backendLayer, body(uniqueQueueName('workflow'))), timeout);
    }

    describe('starting children', () => {
      test('starts one child without waiting and waits for another, and a client reads both by id', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) =>
              Effect.gen(function* () {
                const startedId = yield* Child.execute({ id: `${id}-started` }, { discard: true });
                const awaited = yield* Child.execute({ id: `${id}-awaited` });
                return `${startedId} ${awaited}`;
              }),
            ),
            Child.toLayer(({ id }) => step(log, `work ${id}`, `done ${id}`)),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const client = yield* startProcess(engineLayer(engine));
          const startedId = yield* client.run(Child.executionId({ id: 'a-started' }));
          const awaitedId = yield* client.run(Child.executionId({ id: 'a-awaited' }));

          expect(yield* app.run(Parent.execute({ id: 'a' }))).toBe(`${startedId} done a-awaited`);
          expect(yield* awaitResult(client.run(Child.poll(startedId)), 'Complete')).toEqual(
            succeeded('done a-started'),
          );
          expect(yield* awaitResult(client.run(Child.poll(awaitedId)), 'Complete')).toEqual(
            succeeded('done a-awaited'),
          );
          expect([...log].sort()).toEqual(['work a-awaited', 'work a-started']);
        }));

      test("dispatches every child started in parallel in the parent's first run", (engine) =>
        Effect.gen(function* () {
          const indexes = ['0', '1', '2', '3', '4', '5'];
          const started = new Set<string>();
          let parentRuns = 0;
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) =>
              Effect.gen(function* () {
                parentRuns++;
                const results = yield* Effect.forEach(indexes, (index) => Child.execute({ id: `${id}-${index}` }), {
                  concurrency: 'unbounded',
                });
                return results.join(',');
              }),
            ),
            Child.toLayer(({ id }) =>
              Effect.gen(function* () {
                started.add(id);
                return `${id}:${yield* DurableDeferred.await(Released)}`;
              }),
            ),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Parent.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Parent.poll(executionId)), 'Suspended');
          yield* eventually(
            Effect.sync(() => started.size),
            (size) => size === indexes.length,
          );
          // The first child to report that it is still running does not stop its siblings from being started.
          expect(parentRuns).toBe(1);

          yield* Effect.forEach(
            indexes,
            (index) =>
              Effect.flatMap(app.run(Child.executionId({ id: `a-${index}` })), (childId) =>
                app.run(release(Released, Child, childId)),
              ),
            { concurrency: 'unbounded' },
          );
          expect(yield* app.run(Parent.execute({ id: 'a' }))).toBe(indexes.map((index) => `a-${index}:go`).join(','));
          expect(parentRuns).toBeLessThanOrEqual(1 + indexes.length);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('runs children one after another, replaying the parent once for each', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let parentRuns = 0;
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) =>
              Effect.gen(function* () {
                parentRuns++;
                yield* step(log, 'prepare');
                const results: Array<string> = [];
                for (const index of ['1', '2', '3']) {
                  results.push(yield* Child.execute({ id: `${id}-${index}` }));
                  yield* step(log, `after ${index}`);
                }
                return results.join(',');
              }),
            ),
            Child.toLayer(({ id }) => step(log, `child ${id}`, `done ${id}`)),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          expect(yield* app.run(Parent.execute({ id: 'a' }))).toBe('done a-1,done a-2,done a-3');
          expect(log).toEqual(['prepare', 'child a-1', 'after 1', 'child a-2', 'after 2', 'child a-3', 'after 3']);
          expect(parentRuns).toBe(4);
        }));

      test('runs a grandchild under a child under a parent', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const runs = { parent: 0, child: 0, grandchild: 0 };
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) =>
              Effect.gen(function* () {
                runs.parent++;
                return `parent(${yield* Child.execute({ id })})`;
              }),
            ),
            Child.toLayer(({ id }) =>
              Effect.gen(function* () {
                runs.child++;
                yield* step(log, 'child before');
                const inner = yield* Grandchild.execute({ id });
                yield* step(log, 'child after');
                return `child(${inner})`;
              }),
            ),
            Grandchild.toLayer(({ id }) =>
              Effect.gen(function* () {
                runs.grandchild++;
                yield* durableSleep('think', '100 millis');
                yield* step(log, 'grandchild');
                return `grandchild ${id}`;
              }),
            ),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          expect(yield* app.run(Parent.execute({ id: 'a' }))).toBe('parent(child(grandchild a))');
          expect(log).toEqual(['child before', 'grandchild', 'child after']);
          expect(runs).toEqual({ parent: 2, child: 2, grandchild: 2 });
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('wakes every parent that waits for one shared child, and records them on the child', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) => Effect.map(Child.execute({ id: 'shared' }), (result) => `${id}:${result}`)),
            Child.toLayer(() =>
              Effect.gen(function* () {
                yield* step(log, 'work');
                return yield* DurableDeferred.await(Released);
              }),
            ),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const first = yield* app.run(Parent.execute({ id: 'a' }, { discard: true }));
          const second = yield* app.run(Parent.execute({ id: 'b' }, { discard: true }));
          yield* awaitResult(app.run(Parent.poll(first)), 'Suspended');
          yield* awaitResult(app.run(Parent.poll(second)), 'Suspended');

          const childId = yield* app.run(Child.executionId({ id: 'shared' }));
          const parents = (yield* storedExecution(engine, Child, childId))?.parents ?? [];
          expect(parents).toHaveLength(2);
          expect(parents).toEqual(
            expect.arrayContaining([
              { workflowName: 'Parent', executionId: first },
              { workflowName: 'Parent', executionId: second },
            ]),
          );

          yield* app.run(release(Released, Child, childId, 'ok'));
          expect(yield* awaitResult(app.run(Parent.poll(first)), 'Complete')).toEqual(succeeded('a:ok'));
          expect(yield* awaitResult(app.run(Parent.poll(second)), 'Complete')).toEqual(succeeded('b:ok'));
          expect(log).toEqual(['work']);
        }));

      test('starts a child once when the body starts it, then waits for it twice', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) =>
              Effect.gen(function* () {
                yield* Child.execute({ id }, { discard: true });
                const first = yield* Child.execute({ id });
                const second = yield* Child.execute({ id });
                return `${first}+${second}`;
              }),
            ),
            Child.toLayer(({ id }) =>
              Effect.gen(function* () {
                yield* durableSleep('think', '100 millis');
                return yield* step(log, 'work', `done ${id}`);
              }),
            ),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          expect(yield* app.run(Parent.execute({ id: 'a' }))).toBe('done a+done a');
          expect(log).toEqual(['work']);
        }));

      test('starts a child once when the body waits for it twice at the same time', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) =>
              Effect.map(
                Effect.all([Child.execute({ id }), Child.execute({ id })], { concurrency: 'unbounded' }),
                (results) => results.join('+'),
              ),
            ),
            Child.toLayer(({ id }) =>
              Effect.gen(function* () {
                yield* durableSleep('think', '100 millis');
                return yield* step(log, 'work', `done ${id}`);
              }),
            ),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          expect(yield* app.run(Parent.execute({ id: 'a' }))).toBe('done a+done a');
          expect(log).toEqual(['work']);
        }));

      test('lets a parent see that it is suspending when it parks on a child', (engine) =>
        Effect.gen(function* () {
          const seen: Array<boolean> = [];
          const ended: Array<string> = [];
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) =>
              Effect.gen(function* () {
                const instance = yield* WorkflowEngine.WorkflowInstance;
                yield* Effect.addFinalizer(() => Effect.sync(() => seen.push(instance.suspended)));
                const result = yield* Child.execute({ id });
                ended.push('parent');
                return result;
              }),
            ),
            Child.toLayer(() =>
              Effect.gen(function* () {
                const result = yield* DurableDeferred.await(Released);
                ended.push('child');
                return result;
              }),
            ),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Parent.execute({ id: 'a' }, { discard: true }));
          const childId = yield* app.run(Child.executionId({ id: 'a' }));
          yield* awaitResult(app.run(Parent.poll(executionId)), 'Suspended');
          yield* awaitResult(app.run(Child.poll(childId)), 'Suspended');
          expect(seen).toEqual([true]);
          expect(ended).toEqual([]);

          yield* app.run(release(Released, Child, childId, 'done'));
          expect(yield* awaitResult(app.run(Parent.poll(executionId)), 'Complete')).toEqual(succeeded('done'));
          expect(seen).toEqual([true, false]);
          expect(ended).toEqual(['child', 'parent']);
        }));

      test('lets a parent complete a deferred that its child waits for', (engine) =>
        Effect.gen(function* () {
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) =>
              Effect.gen(function* () {
                const childId = yield* Child.execute({ id }, { discard: true });
                yield* Activity.make({
                  name: 'release child',
                  execute: release(Released, Child, childId, `from parent ${id}`),
                });
                return yield* Child.execute({ id });
              }),
            ),
            Child.toLayer(() => Effect.map(DurableDeferred.await(Released), (value) => `child got ${value}`)),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          expect(yield* app.run(Parent.execute({ id: 'a' }))).toBe('child got from parent a');
        }));

      test('finishes in a second process a workflow that mixes an activity, a timer and a signalled child', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) =>
              Effect.gen(function* () {
                const [reserved, , shipped] = yield* Effect.all(
                  [step(log, 'reserve'), durableSleep('cool off', '300 millis'), Child.execute({ id })],
                  { concurrency: 'unbounded' },
                );
                const charged = yield* step(log, 'charge');
                return `${reserved}/${shipped}/${charged}`;
              }),
            ),
            Child.toLayer(() =>
              Effect.gen(function* () {
                yield* step(log, 'pack');
                return yield* DurableDeferred.await(Released);
              }),
            ),
          );
          const process = engineLayer(engine, workflows, { worker: QUICK_SHUTDOWN });
          const one = yield* startProcess(process);
          const executionId = yield* one.run(Parent.execute({ id: 'a' }, { discard: true }));
          const childId = yield* one.run(Child.executionId({ id: 'a' }));
          yield* awaitResult(one.run(Parent.poll(executionId)), 'Suspended');
          yield* awaitResult(one.run(Child.poll(childId)), 'Suspended');
          yield* one.stop;

          const two = yield* startProcess(process);
          yield* two.run(release(Released, Child, childId, 'shipped'));
          expect(yield* awaitResult(two.run(Parent.poll(executionId)), 'Complete')).toEqual(
            succeeded('reserve/shipped/charge'),
          );
          expect([...log].sort()).toEqual(['charge', 'pack', 'reserve']);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));
    });

    describe('children inside an activity', () => {
      for (const { concurrency, firstWave } of [
        { concurrency: 'unbounded' as const, firstWave: 5 },
        { concurrency: 2, firstWave: 2 },
      ]) {
        test(`suspends an activity that fans out to children with concurrency ${concurrency}, and replays it until all are done`, (engine) =>
          Effect.gen(function* () {
            const indexes = ['0', '1', '2', '3', '4'];
            const started = new Set<string>();
            let parentRuns = 0;
            let activityRuns = 0;
            let activityEnds = 0;
            const workflows = Layer.mergeAll(
              Parent.toLayer(({ id }) =>
                Effect.suspend(() => {
                  parentRuns++;
                  return Activity.make({
                    name: 'fan out',
                    success: Schema.String,
                    error: OutOfStock,
                    execute: Effect.suspend(() => {
                      activityRuns++;
                      return Effect.forEach(indexes, (index) => Child.execute({ id: `${id}-${index}` }), {
                        concurrency,
                      });
                    }).pipe(
                      Effect.map((results) => results.join(',')),
                      Effect.ensuring(Effect.sync(() => activityEnds++)),
                    ),
                  });
                }),
              ),
              Child.toLayer(({ id }) =>
                Effect.gen(function* () {
                  started.add(id);
                  return `${id}:${yield* DurableDeferred.await(Released)}`;
                }),
              ),
            );
            const app = yield* startProcess(engineLayer(engine, workflows));
            const executionId = yield* app.run(Parent.execute({ id: 'a' }, { discard: true }));
            yield* awaitResult(app.run(Parent.poll(executionId)), 'Suspended');
            yield* eventually(
              Effect.sync(() => started.size),
              (size) => size >= firstWave,
            );
            yield* Effect.sleep(QUIET);
            // Only as many children as the activity's concurrency allows are started by the first run.
            expect(started.size).toBe(firstWave);
            expect(parentRuns).toBe(1);
            expect(activityEnds).toBe(activityRuns);

            // Each child is released once it has started, which lets the next wave start.
            const releasing = yield* Effect.forkScoped(
              Effect.forEach(
                indexes,
                (index) =>
                  Effect.gen(function* () {
                    yield* eventually(
                      Effect.sync(() => started.has(`a-${index}`)),
                      (isStarted) => isStarted,
                      '15 seconds',
                    );
                    const childId = yield* app.run(Child.executionId({ id: `a-${index}` }));
                    yield* app.run(release(Released, Child, childId));
                  }),
                { concurrency: 'unbounded', discard: true },
              ),
            );
            expect(yield* awaitResult(app.run(Parent.poll(executionId)), 'Complete', '15 seconds')).toEqual(
              succeeded(indexes.map((index) => `a-${index}:go`).join(',')),
            );
            yield* Fiber.await(releasing);
            expect(activityEnds).toBe(activityRuns);
            expect(activityRuns).toBeLessThanOrEqual(parentRuns);
            // The activity is only stored once it finishes, so every replay before that runs it again.
            expect(activityRuns).toBeGreaterThan(1);
          }));
      }

      test('coalesces the wakes of many children that complete while the parent run is still busy', (engine) =>
        Effect.gen(function* () {
          const indexes = Array.from({ length: 32 }, (_, index) => String(index));
          const isCleaningUp = yield* Deferred.make<void>();
          const cleanupDone = yield* Deferred.make<void>();
          let parentRuns = 0;
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) =>
              Effect.suspend(() => {
                parentRuns++;
                return Activity.make({
                  name: 'children',
                  success: Schema.String,
                  error: OutOfStock,
                  execute: Effect.forEach(indexes, (index) => Child.execute({ id: `${id}-${index}` }), {
                    concurrency: 'unbounded',
                  }).pipe(
                    Effect.map((results) => results.join(',')),
                    // The run cannot end, and so cannot be woken, until the test lets this finish.
                    Effect.ensuring(
                      Effect.andThen(Deferred.succeed(isCleaningUp, undefined), Deferred.await(cleanupDone)),
                    ),
                  ),
                });
              }),
            ),
            Child.toLayer(({ id }) => Effect.as(durableSleep('work', '200 millis'), id)),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Parent.execute({ id: 'a' }, { discard: true }));
          yield* Deferred.await(isCleaningUp);
          yield* Effect.forEach(
            indexes,
            (index) =>
              Effect.flatMap(app.run(Child.executionId({ id: `a-${index}` })), (childId) =>
                awaitResult(app.run(Child.poll(childId)), 'Complete', '15 seconds'),
              ),
            { concurrency: 8 },
          );
          // Every child has asked for the parent to run again, and its first run is still in progress.
          const record = yield* storedExecution(engine, Parent, executionId);
          expect(record?.wake).toBe(WakeMode.AUTOMATIC);
          expect(record?.run).toBeDefined();
          expect(parentRuns).toBe(1);

          yield* Deferred.succeed(cleanupDone, undefined);
          expect(yield* awaitResult(app.run(Parent.poll(executionId)), 'Complete')).toEqual(
            succeeded(indexes.map((index) => `a-${index}`).join(',')),
          );
          // Thirty-two wakes are one more run.
          expect(parentRuns).toBe(2);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));
    });

    describe('discarded and detached children', () => {
      test('completes without waiting for a child it started with discard', (engine) =>
        Effect.gen(function* () {
          let parentRuns = 0;
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) =>
              Effect.suspend(() => {
                parentRuns++;
                return Child.execute({ id }, { discard: true });
              }),
            ),
            Child.toLayer(() => DurableDeferred.await(Released)),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const childId = yield* app.run(Child.executionId({ id: 'a' }));
          expect(yield* app.run(Parent.execute({ id: 'a' }))).toBe(childId);
          yield* awaitResult(app.run(Child.poll(childId)), 'Suspended');

          yield* app.run(release(Released, Child, childId, 'late'));
          expect(yield* awaitResult(app.run(Child.poll(childId)), 'Complete')).toEqual(succeeded('late'));
          // The child's completion finds its parent complete, and wakes nothing.
          yield* Effect.sleep(QUIET);
          expect(parentRuns).toBe(1);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('wakes a parent once when a child it started with discard completes', (engine) =>
        Effect.gen(function* () {
          let parentRuns = 0;
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) =>
              Effect.gen(function* () {
                parentRuns++;
                yield* Child.execute({ id }, { discard: true });
                return yield* DurableDeferred.await(ParentReleased);
              }),
            ),
            Child.toLayer(() => DurableDeferred.await(Released)),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Parent.execute({ id: 'a' }, { discard: true }));
          const childId = yield* app.run(Child.executionId({ id: 'a' }));
          yield* awaitResult(app.run(Parent.poll(executionId)), 'Suspended');
          yield* awaitResult(app.run(Child.poll(childId)), 'Suspended');
          expect(parentRuns).toBe(1);

          yield* app.run(release(Released, Child, childId));
          yield* awaitResult(app.run(Child.poll(childId)), 'Complete');
          yield* eventually(
            Effect.sync(() => parentRuns),
            (runs) => runs === 2,
          );
          yield* Effect.sleep(QUIET);
          expect(parentRuns).toBe(2);
          expect((yield* awaitResult(app.run(Parent.poll(executionId)), 'Suspended'))._tag).toBe('Suspended');

          yield* app.run(release(ParentReleased, Parent, executionId, 'finished'));
          expect(yield* awaitResult(app.run(Parent.poll(executionId)), 'Complete')).toEqual(succeeded('finished'));
        }));

      test('stores the defect of a discarded child that dies, and wakes its parent once', (engine) =>
        Effect.gen(function* () {
          let parentRuns = 0;
          let childRuns = 0;
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) =>
              Effect.gen(function* () {
                parentRuns++;
                yield* FragileChild.execute({ id }, { discard: true });
                return yield* DurableDeferred.await(ParentReleased);
              }),
            ),
            FragileChild.toLayer(() =>
              Effect.suspend(() => {
                childRuns++;
                return Effect.die(new Error('child bug'));
              }),
            ),
          );
          const app = yield* startProcess(engineLayer(engine, workflows, { defectAttempts: 2 }));
          const executionId = yield* app.run(Parent.execute({ id: 'a' }, { discard: true }));
          const childId = yield* app.run(FragileChild.executionId({ id: 'a' }));

          const child = yield* awaitResult(app.run(FragileChild.poll(childId)), 'Complete');
          expect(isDefect(child)).toBe(true);
          expect(childRuns).toBe(2);
          yield* eventually(
            Effect.sync(() => parentRuns),
            (runs) => runs === 2,
          );
          yield* Effect.sleep(QUIET);
          // One wake for the recorded defect, none for the try that was retried.
          expect(parentRuns).toBe(2);
          expect((yield* awaitResult(app.run(Parent.poll(executionId)), 'Suspended'))._tag).toBe('Suspended');
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      for (const outcome of ['completes', 'cannot store its result'] as const) {
        test(`does not wake the parent when a detached child ${outcome}`, (engine) =>
          Effect.gen(function* () {
            let parentRuns = 0;
            const workflows = Layer.mergeAll(
              Parent.toLayer(({ id }) =>
                Effect.gen(function* () {
                  parentRuns++;
                  yield* Child.execute({ id }, { discard: true, detached: true });
                  return yield* DurableDeferred.await(ParentReleased);
                }),
              ),
              Child.toLayer(() =>
                Effect.gen(function* () {
                  const result = yield* DurableDeferred.await(Released);
                  // A result its schema refuses kills the run, as a defect does.
                  return outcome === 'completes' ? result : (42 as unknown as string);
                }),
              ),
            );
            const app = yield* startProcess(engineLayer(engine, workflows, { defectAttempts: 1 }));
            const executionId = yield* app.run(Parent.execute({ id: 'a' }, { discard: true }));
            const childId = yield* app.run(Child.executionId({ id: 'a' }));
            yield* awaitResult(app.run(Parent.poll(executionId)), 'Suspended');
            yield* awaitResult(app.run(Child.poll(childId)), 'Suspended');
            // The parent keeps its own note of the child; the child does not know the parent.
            expect((yield* storedExecution(engine, Child, childId))?.parents).toEqual([]);
            expect(yield* storedValue(engine, Parent, executionId, childNoteKey(childId))).toBe('');

            yield* app.run(release(Released, Child, childId, 'alone'));
            const child = yield* awaitResult(app.run(Child.poll(childId)), 'Complete');
            expect(outcome === 'completes' ? child : isDefect(child)).toEqual(
              outcome === 'completes' ? succeeded('alone') : true,
            );
            yield* Effect.sleep(QUIET);
            expect(parentRuns).toBe(1);
            expect((yield* awaitResult(app.run(Parent.poll(executionId)), 'Suspended'))._tag).toBe('Suspended');
          }));
      }

      test('is not its own parent when it starts itself with discard', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const workflows = Parent.toLayer(({ id }) =>
            Effect.suspend(() => {
              runs++;
              return Parent.execute({ id }, { discard: true });
            }),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Parent.executionId({ id: 'a' }));
          expect(yield* app.run(Parent.execute({ id: 'a' }))).toBe(executionId);
          yield* Effect.sleep(QUIET);
          // Its own completion would otherwise wake it, and its own note would stand in for its result.
          expect(runs).toBe(1);
          expect((yield* storedExecution(engine, Parent, executionId))?.parents).toEqual([]);
          const ownNote = childKeyOf(groupOf(Parent._tag, executionId));
          expect(yield* storedValue(engine, Parent, executionId, ownNote)).toBeUndefined();
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('lets a detached child outlive its parent and fire its timer', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) =>
              Effect.as(Child.execute({ id }, { discard: true, detached: true }), `left ${id}`),
            ),
            Child.toLayer(() =>
              Effect.gen(function* () {
                yield* durableSleep('later', '400 millis');
                yield* step(log, 'late work');
                return 'finished alone';
              }),
            ),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const childId = yield* app.run(Child.executionId({ id: 'a' }));
          expect(yield* app.run(Parent.execute({ id: 'a' }))).toBe('left a');
          expect(log).toEqual([]);
          expect(yield* awaitResult(app.run(Child.poll(childId)), 'Complete')).toEqual(succeeded('finished alone'));
          expect(log).toEqual(['late work']);
        }));
    });

    describe('a child that fails', () => {
      test("fails the parent with its child's typed error, as an instance of the error's class", (engine) =>
        Effect.gen(function* () {
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) => Child.execute({ id })),
            Child.toLayer(({ id }) =>
              Effect.gen(function* () {
                yield* durableSleep('think', '100 millis');
                return yield* new OutOfStock({ item: `widget ${id}` });
              }),
            ),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const error = yield* Effect.flip(app.run(Parent.execute({ id: 'a' })));
          expect(error).toBeInstanceOf(OutOfStock);
          expect(error.item).toBe('widget a');
        }));

      test("lets the parent recover from its child's typed error, and replays the recovery from its note", (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          let childRuns = 0;
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) =>
              Effect.gen(function* () {
                const outcome = yield* Child.execute({ id }).pipe(
                  Effect.catchTag('OutOfStock', (error) => step(log, 'reorder', `reordered ${error.item}`)),
                );
                // The replay after this sleep meets the child's failure again, read from the parent's own state.
                yield* durableSleep('settle', '100 millis');
                return outcome;
              }),
            ),
            Child.toLayer(() =>
              Effect.suspend(() => {
                childRuns++;
                return Effect.fail(new OutOfStock({ item: 'widget' }));
              }),
            ),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          expect(yield* app.run(Parent.execute({ id: 'a' }))).toBe('reordered widget');
          expect(log).toEqual(['reorder']);
          expect(childRuns).toBe(1);
        }));

      test('fails the parent with a defect when its child dies', (engine) =>
        Effect.gen(function* () {
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) => Child.execute({ id })),
            Child.toLayer(() => Effect.die(new Error('child bug'))),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Parent.execute({ id: 'a' }, { discard: true }));
          const childId = yield* app.run(Child.executionId({ id: 'a' }));
          const parent = yield* awaitResult(app.run(Parent.poll(executionId)), 'Complete');
          expect(isDefect(parent)).toBe(true);
          expect(Cause.pretty(causeOf(parent) ?? Cause.empty)).toContain('child bug');
          expect(isDefect(yield* awaitResult(app.run(Child.poll(childId)), 'Complete'))).toBe(true);
        }));

      for (const how of ['interrupt', 'interruptUnsafe'] as const) {
        test(`fails the parent with a defect, not an interrupt, when its child is stopped with ${how}`, (engine) =>
          Effect.gen(function* () {
            const log: Array<string> = [];
            const workflows = Layer.mergeAll(
              Parent.toLayer(({ id }) =>
                Effect.gen(function* () {
                  yield* step(log, 'reserve').pipe(
                    Parent.withCompensation(() => Effect.sync(() => log.push('release'))),
                  );
                  return yield* Child.execute({ id });
                }),
              ),
              Child.toLayer(() => DurableDeferred.await(Released)),
            );
            const app = yield* startProcess(engineLayer(engine, workflows));
            const executionId = yield* app.run(Parent.execute({ id: 'a' }, { discard: true }));
            const childId = yield* app.run(Child.executionId({ id: 'a' }));
            yield* awaitResult(app.run(Parent.poll(executionId)), 'Suspended');
            yield* awaitResult(app.run(Child.poll(childId)), 'Suspended');

            yield* app.run(how === 'interrupt' ? Child.interrupt(childId) : interruptUnsafe(Child, childId));
            expect(isInterrupted(yield* awaitResult(app.run(Child.poll(childId)), 'Complete'))).toBe(true);
            const parent = yield* awaitResult(app.run(Parent.poll(executionId)), 'Complete');
            expect(isDefect(parent)).toBe(true);
            expect(Cause.pretty(causeOf(parent) ?? Cause.empty)).toContain('was interrupted');
            // The parent failed, so what it had done is compensated.
            expect(log).toEqual(['reserve', 'release']);
          }));
      }
    });

    describe('interrupting a parent', () => {
      test('interrupts the children it waits for or started, and leaves a detached child running', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) =>
              Effect.gen(function* () {
                yield* Child.execute({ id: `${id}-detached` }, { discard: true, detached: true });
                yield* Child.execute({ id: `${id}-discarded` }, { discard: true });
                return yield* Child.execute({ id: `${id}-awaited` });
              }),
            ),
            Child.toLayer(({ id }) =>
              Effect.gen(function* () {
                yield* step(log, `reserve ${id}`).pipe(
                  Child.withCompensation(() => Effect.sync(() => log.push(`release ${id}`))),
                );
                return yield* DurableDeferred.await(Released);
              }),
            ),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Parent.execute({ id: 'a' }, { discard: true }));
          const detachedId = yield* app.run(Child.executionId({ id: 'a-detached' }));
          const discardedId = yield* app.run(Child.executionId({ id: 'a-discarded' }));
          const awaitedId = yield* app.run(Child.executionId({ id: 'a-awaited' }));
          yield* awaitResult(app.run(Parent.poll(executionId)), 'Suspended');
          for (const childId of [detachedId, discardedId, awaitedId]) {
            yield* awaitResult(app.run(Child.poll(childId)), 'Suspended');
          }

          yield* app.run(Parent.interrupt(executionId));
          expect(isInterrupted(yield* awaitResult(app.run(Parent.poll(executionId)), 'Complete'))).toBe(true);
          expect(isInterrupted(yield* awaitResult(app.run(Child.poll(awaitedId)), 'Complete'))).toBe(true);
          expect(isInterrupted(yield* awaitResult(app.run(Child.poll(discardedId)), 'Complete'))).toBe(true);
          yield* Effect.sleep(QUIET);
          expect((yield* awaitResult(app.run(Child.poll(detachedId)), 'Suspended'))._tag).toBe('Suspended');
          expect(log.filter((entry) => entry.startsWith('release')).sort()).toEqual([
            'release a-awaited',
            'release a-discarded',
          ]);

          yield* app.run(release(Released, Child, detachedId, 'still here'));
          expect(yield* awaitResult(app.run(Child.poll(detachedId)), 'Complete')).toEqual(succeeded('still here'));
        }));

      test('interrupts the children it started inside a race or recorded in a deferred', (engine) =>
        Effect.gen(function* () {
          const Outcome = DurableDeferred.make('outcome', { success: Schema.String });
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) =>
              Effect.gen(function* () {
                yield* Child.execute({ id: `${id}-discarded` }, { discard: true }).pipe(DurableDeferred.into(Outcome));
                return yield* DurableDeferred.raceAll({
                  name: 'first',
                  success: Schema.String,
                  error: Schema.Never,
                  effects: [Child.execute({ id: `${id}-raced` }), DurableDeferred.await(ParentReleased)],
                });
              }),
            ),
            Child.toLayer(() => DurableDeferred.await(Released)),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Parent.execute({ id: 'a' }, { discard: true }));
          const childIds = [
            yield* app.run(Child.executionId({ id: 'a-discarded' })),
            yield* app.run(Child.executionId({ id: 'a-raced' })),
          ];
          for (const childId of childIds) {
            yield* awaitResult(app.run(Child.poll(childId)), 'Suspended');
          }
          yield* awaitResult(app.run(Parent.poll(executionId)), 'Suspended');

          yield* app.run(Parent.interrupt(executionId));
          expect(isInterrupted(yield* awaitResult(app.run(Parent.poll(executionId)), 'Complete'))).toBe(true);
          for (const childId of childIds) {
            expect(isInterrupted(yield* awaitResult(app.run(Child.poll(childId)), 'Complete'))).toBe(true);
          }
        }));

      test('carries the interrupt down to a grandchild', (engine) =>
        Effect.gen(function* () {
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) => Child.execute({ id })),
            Child.toLayer(({ id }) => Grandchild.execute({ id })),
            Grandchild.toLayer(() => DurableDeferred.await(Released)),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Parent.execute({ id: 'a' }, { discard: true }));
          const childId = yield* app.run(Child.executionId({ id: 'a' }));
          const grandchildId = yield* app.run(Grandchild.executionId({ id: 'a' }));
          yield* awaitResult(app.run(Grandchild.poll(grandchildId)), 'Suspended');
          yield* awaitResult(app.run(Parent.poll(executionId)), 'Suspended');

          yield* app.run(Parent.interrupt(executionId));
          expect(isInterrupted(yield* awaitResult(app.run(Parent.poll(executionId)), 'Complete'))).toBe(true);
          expect(isInterrupted(yield* awaitResult(app.run(Child.poll(childId)), 'Complete'))).toBe(true);
          expect(isInterrupted(yield* awaitResult(app.run(Grandchild.poll(grandchildId)), 'Complete'))).toBe(true);
          expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        }));

      test('interrupts the child it waits for when the parent is stopped with interruptUnsafe', (engine) =>
        Effect.gen(function* () {
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) => Child.execute({ id })),
            Child.toLayer(() => DurableDeferred.await(Released)),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Parent.execute({ id: 'a' }, { discard: true }));
          const childId = yield* app.run(Child.executionId({ id: 'a' }));
          yield* awaitResult(app.run(Parent.poll(executionId)), 'Suspended');
          yield* awaitResult(app.run(Child.poll(childId)), 'Suspended');

          yield* app.run(interruptUnsafe(Parent, executionId));
          expect(isInterrupted(yield* awaitResult(app.run(Parent.poll(executionId)), 'Complete'))).toBe(true);
          expect(isInterrupted(yield* awaitResult(app.run(Child.poll(childId)), 'Complete'))).toBe(true);
        }));

      test('leaves a child that already completed as it is', (engine) =>
        Effect.gen(function* () {
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) =>
              Effect.gen(function* () {
                const result = yield* Child.execute({ id });
                yield* DurableDeferred.await(ParentReleased);
                return result;
              }),
            ),
            Child.toLayer(({ id }) => Effect.succeed(`done ${id}`)),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Parent.execute({ id: 'a' }, { discard: true }));
          const childId = yield* app.run(Child.executionId({ id: 'a' }));
          yield* awaitResult(app.run(Child.poll(childId)), 'Complete');
          yield* awaitResult(app.run(Parent.poll(executionId)), 'Suspended');

          yield* app.run(Parent.interrupt(executionId));
          expect(isInterrupted(yield* awaitResult(app.run(Parent.poll(executionId)), 'Complete'))).toBe(true);
          expect(yield* awaitResult(app.run(Child.poll(childId)), 'Complete')).toEqual(succeeded('done a'));
        }));

      for (const how of ['waits for', 'starts with discard'] as const) {
        test(`starts no child that the parent ${how} only while it replays for the interrupt`, (engine) =>
          Effect.gen(function* () {
            const log: Array<string> = [];
            let parentRuns = 0;
            const workflows = Layer.mergeAll(
              Parent.toLayer(({ id }) =>
                Effect.gen(function* () {
                  parentRuns++;
                  if (how === 'waits for') {
                    return yield* Child.execute({ id });
                  }
                  yield* Child.execute({ id }, { discard: true });
                  return yield* DurableDeferred.await(ParentReleased);
                }),
              ),
              Child.toLayer(() => step(log, 'work')),
            );
            // Started and interrupted while no process runs workflows.
            const client = yield* startProcess(engineLayer(engine));
            const executionId = yield* client.run(Parent.execute({ id: 'a' }, { discard: true }));
            const childId = yield* client.run(Child.executionId({ id: 'a' }));
            yield* client.run(Parent.interrupt(executionId));

            const app = yield* startProcess(engineLayer(engine, workflows));
            expect(isInterrupted(yield* awaitResult(app.run(Parent.poll(executionId)), 'Complete'))).toBe(true);
            yield* Effect.sleep(QUIET);
            // The child was never created: no record, no note of it on the parent, no run.
            expect(yield* storedExecution(engine, Child, childId)).toBeUndefined();
            expect(yield* storedValue(engine, Parent, executionId, childNoteKey(childId))).toBeUndefined();
            expect(log).toEqual([]);
            expect(parentRuns).toBe(1);
            expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
          }));
      }

      test('starts no further child when the interrupt arrives together with the wake that leads to it', (engine) =>
        Effect.gen(function* () {
          const started: Array<string> = [];
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) =>
              Effect.gen(function* () {
                const first = yield* Child.execute({ id: `${id}-first` });
                yield* DurableDeferred.await(ParentReleased);
                const second = yield* Child.execute({ id: `${id}-second` });
                return `${first},${second}`;
              }),
            ),
            Child.toLayer(({ id }) =>
              Effect.sync(() => {
                started.push(id);
                return `done ${id}`;
              }),
            ),
          );
          const process = engineLayer(engine, workflows, { worker: QUICK_SHUTDOWN });
          const one = yield* startProcess(process);
          const executionId = yield* one.run(Parent.execute({ id: 'a' }, { discard: true }));
          const firstId = yield* one.run(Child.executionId({ id: 'a-first' }));
          const secondId = yield* one.run(Child.executionId({ id: 'a-second' }));
          yield* awaitResult(one.run(Child.poll(firstId)), 'Complete');
          yield* eventually(
            storedValue(engine, Parent, executionId, childNoteKey(firstId)),
            (note) => note !== undefined && note !== '',
          );
          yield* awaitResult(one.run(Parent.poll(executionId)), 'Suspended');
          yield* one.stop;

          // With no process up: what the parent waits for is completed, and the parent is interrupted.
          const client = yield* startProcess(engineLayer(engine));
          yield* client.run(release(ParentReleased, Parent, executionId));
          yield* client.run(Parent.interrupt(executionId));

          const two = yield* startProcess(process);
          expect(isInterrupted(yield* awaitResult(two.run(Parent.poll(executionId)), 'Complete'))).toBe(true);
          yield* Effect.sleep(QUIET);
          // The replay got past its wait and reached the second child, which it must not start any more.
          expect(yield* storedExecution(engine, Child, secondId)).toBeUndefined();
          expect(started).toEqual(['a-first']);
          expect(yield* two.run(Child.poll(firstId))).toEqual(Option.some(succeeded('done a-first')));
        }));
    });

    describe("the parent's note of a child", () => {
      test('holds that the child started, then the result the parent read', (engine) =>
        Effect.gen(function* () {
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) =>
              Effect.gen(function* () {
                const result = yield* Child.execute({ id });
                yield* DurableDeferred.await(ParentReleased);
                return result;
              }),
            ),
            Child.toLayer(() => DurableDeferred.await(Released)),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* app.run(Parent.execute({ id: 'a' }, { discard: true }));
          const childId = yield* app.run(Child.executionId({ id: 'a' }));
          yield* awaitResult(app.run(Parent.poll(executionId)), 'Suspended');
          expect(yield* storedValue(engine, Parent, executionId, childNoteKey(childId))).toBe('');

          yield* app.run(release(Released, Child, childId, 'child result'));
          const note = yield* eventually(
            storedValue(engine, Parent, executionId, childNoteKey(childId)),
            (value) => value !== '',
          );
          expect(JSON.parse(note ?? 'null')).toEqual((yield* storedExecution(engine, Child, childId))?.result);
          expect(JSON.parse(note ?? 'null')).toMatchObject({ _tag: 'Complete' });

          yield* app.run(release(ParentReleased, Parent, executionId));
          expect(yield* awaitResult(app.run(Parent.poll(executionId)), 'Complete')).toEqual(succeeded('child result'));
        }));

      test("replays a child's failure from the note after the child's own state has expired", (engine) =>
        Effect.gen(function* () {
          let childRuns = 0;
          let parentRuns = 0;
          const workflows = Layer.mergeAll(
            Parent.toLayer(({ id }) =>
              Effect.gen(function* () {
                parentRuns++;
                const outcome = yield* Child.execute({ id }).pipe(
                  Effect.catchTag('OutOfStock', (error) => Effect.succeed(`out of ${error.item}`)),
                );
                // Long enough for the child, which has failed, to be forgotten.
                yield* durableSleep('later', '900 millis');
                return outcome;
              }),
            ),
            Child.toLayer(() =>
              Effect.suspend(() => {
                childRuns++;
                return Effect.fail(new OutOfStock({ item: 'widget' }));
              }),
            ),
          );
          const app = yield* startProcess(engineLayer(engine, workflows, { retention: '200 millis' }));
          const childId = yield* app.run(Child.executionId({ id: 'a' }));
          const executionId = yield* app.run(Parent.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Parent.poll(executionId)), 'Suspended');
          yield* eventually(app.run(Child.poll(childId)), Option.isNone);

          expect(yield* awaitResult(app.run(Parent.poll(executionId)), 'Complete')).toEqual(succeeded('out of widget'));
          expect(childRuns).toBe(1);
          expect(parentRuns).toBeGreaterThan(1);
        }));

      test('has the result of a child that completed and expired while only another process could run', (engine) =>
        Effect.gen(function* () {
          let childCompletions = 0;
          const parentLayer = Parent.toLayer(({ id }) => Child.execute({ id }));
          const childLayer = Child.toLayer(() =>
            Effect.gen(function* () {
              const result = yield* DurableDeferred.await(Released);
              childCompletions++;
              return `${result} ${childCompletions}`;
            }),
          );
          const both = yield* startProcess(
            engineLayer(engine, Layer.mergeAll(parentLayer, childLayer), { worker: QUICK_SHUTDOWN }),
          );
          const executionId = yield* both.run(Parent.execute({ id: 'a' }, { discard: true }));
          const childId = yield* both.run(Child.executionId({ id: 'a' }));
          yield* awaitResult(both.run(Parent.poll(executionId)), 'Suspended');
          yield* awaitResult(both.run(Child.poll(childId)), 'Suspended');
          yield* both.stop;

          const childOnly = yield* startProcess(
            engineLayer(engine, childLayer, { retention: '200 millis', worker: QUICK_SHUTDOWN }),
          );
          yield* childOnly.run(release(Released, Child, childId, 'run'));
          // `poll` says nothing of an execution that still runs either, so this looks at what is stored.
          yield* eventually(storedExecution(engine, Child, childId), (record) => record === undefined, '10 seconds');
          expect(childCompletions).toBe(1);
          expect(yield* storedValue(engine, Parent, executionId, childNoteKey(childId))).toContain('run 1');
          yield* childOnly.stop;

          const again = yield* startProcess(engineLayer(engine, Layer.mergeAll(parentLayer, childLayer)));
          expect(yield* awaitResult(again.run(Parent.poll(executionId)), 'Complete')).toEqual(succeeded('run 1'));
          expect(childCompletions).toBe(1);
        }));

      for (const isBusy of [false, true]) {
        test(`has the result of a child it started and forgot while it ${isBusy ? 'was busy in one run' : 'slept'}`, (engine) =>
          Effect.gen(function* () {
            let childRuns = 0;
            const isForgotten = yield* Deferred.make<void>();
            const workflows = Layer.mergeAll(
              Parent.toLayer(({ id }) =>
                Effect.gen(function* () {
                  yield* Child.execute({ id }, { discard: true });
                  yield* DurableDeferred.await(ParentReleased);
                  if (isBusy) {
                    yield* Activity.make({ name: 'busy', execute: Deferred.await(isForgotten) });
                  }
                  return yield* Child.execute({ id });
                }),
              ),
              Child.toLayer(() =>
                Effect.andThen(
                  DurableDeferred.await(Released),
                  Effect.sync(() => `run ${++childRuns}`),
                ),
              ),
            );
            const app = yield* startProcess(engineLayer(engine, workflows, { retention: '500 millis' }));
            const executionId = yield* app.run(Parent.execute({ id: 'a' }, { discard: true }));
            const waiting = yield* Effect.forkScoped(app.run(Parent.execute({ id: 'a' })));
            const childId = yield* app.run(Child.executionId({ id: 'a' }));
            yield* awaitResult(app.run(Parent.poll(executionId)), 'Suspended');
            yield* awaitResult(app.run(Child.poll(childId)), 'Suspended');

            const releaseParent = app.run(release(ParentReleased, Parent, executionId));
            if (isBusy) {
              // The run in progress when the child completes read what the parent has stored before that.
              yield* releaseParent;
              yield* eventually(
                storedExecution(engine, Parent, executionId),
                (record) => record?.run !== undefined && record.wake === undefined,
              );
              yield* Effect.sleep(QUIET);
            }
            yield* app.run(release(Released, Child, childId));
            yield* eventually(storedExecution(engine, Child, childId), (record) => record === undefined);
            yield* isBusy ? Deferred.succeed(isForgotten, undefined) : releaseParent;
            expect(yield* Fiber.join(waiting)).toBe('run 1');
            expect(childRuns).toBe(1);
          }));
      }
    });
  });
}

describe('child workflows when a write is held or lost', () => {
  function test(title: string, body: (engine: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
    it.live(title, () => runTest(MemoryBackend.layer, body(uniqueQueueName('workflow'))), 20_000);
  }

  test("wakes a parent that polls a discarded child only once the child's result can be read", (engine) =>
    Effect.gen(function* () {
      const isHeld = yield* Deferred.make<void>();
      const letGo = yield* Deferred.make<void>();
      let parentRuns = 0;
      const workflows = Layer.mergeAll(
        Parent.toLayer(({ id }) =>
          Effect.gen(function* () {
            parentRuns++;
            const childId = yield* Child.execute({ id }, { discard: true });
            const polled = yield* Child.poll(childId);
            if (Option.isSome(polled) && polled.value._tag === 'Complete') {
              return yield* polled.value.exit;
            }
            // Never completed: a parent woken before the child's result is visible parks here for good.
            return yield* DurableDeferred.await(ParentReleased);
          }),
        ),
        Child.toLayer(() => DurableDeferred.await(Released)),
      );
      const childId = yield* Child.executionId({ id: 'a' });
      const backend = yield* hookedBackend({
        beforePutState: (call) =>
          call.group === groupOf(Child._tag, childId) && isCompleteCommit(call)
            ? Effect.andThen(Deferred.succeed(isHeld, undefined), Deferred.await(letGo))
            : Effect.void,
      });
      const app = yield* startProcess(withBackend(engineLayer(engine, workflows), backend));
      const client = yield* startProcess(engineLayer(engine));
      const executionId = yield* app.run(Parent.execute({ id: 'a' }, { discard: true }));
      yield* awaitResult(client.run(Parent.poll(executionId)), 'Suspended');
      yield* awaitResult(client.run(Child.poll(childId)), 'Suspended');

      yield* client.run(release(Released, Child, childId, 'done'));
      yield* Deferred.await(isHeld);
      yield* Effect.sleep(QUIET);
      expect(parentRuns).toBe(1);

      yield* Deferred.succeed(letGo, undefined);
      expect(yield* awaitResult(client.run(Child.poll(childId)), 'Complete')).toEqual(succeeded('done'));
      expect(yield* awaitResult(client.run(Parent.poll(executionId)), 'Complete')).toEqual(succeeded('done'));
      expect(parentRuns).toBe(2);
    }));

  test('wakes a parent that began to wait while the result of its child was being stored', (engine) =>
    Effect.gen(function* () {
      const isHeld = yield* Deferred.make<void>();
      const letGo = yield* Deferred.make<void>();
      const workflows = Layer.mergeAll(
        Parent.toLayer(({ id }) => Effect.map(Child.execute({ id: 'shared' }), (result) => `${id}:${result}`)),
        Child.toLayer(() => DurableDeferred.await(Released)),
      );
      const childId = yield* Child.executionId({ id: 'shared' });
      let holds = 0;
      const backend = yield* hookedBackend({
        // Only the first try is held: the write is refused once a parent has joined, and made again.
        beforePutState: (call) =>
          call.group === groupOf(Child._tag, childId) && isCompleteCommit(call) && holds++ === 0
            ? Effect.andThen(Deferred.succeed(isHeld, undefined), Deferred.await(letGo))
            : Effect.void,
      });
      const app = yield* startProcess(withBackend(engineLayer(engine, workflows), backend));
      const client = yield* startProcess(engineLayer(engine));
      const first = yield* app.run(Parent.execute({ id: 'a' }, { discard: true }));
      yield* awaitResult(client.run(Parent.poll(first)), 'Suspended');
      yield* awaitResult(client.run(Child.poll(childId)), 'Suspended');
      yield* client.run(release(Released, Child, childId, 'done'));
      yield* Deferred.await(isHeld);

      const second = yield* app.run(Parent.execute({ id: 'b' }, { discard: true }));
      yield* eventually(storedExecution(engine, Child, childId), (record) => record?.parents.length === 2);
      yield* Deferred.succeed(letGo, undefined);

      expect(yield* awaitResult(client.run(Parent.poll(first)), 'Complete')).toEqual(succeeded('a:done'));
      expect(yield* awaitResult(client.run(Parent.poll(second)), 'Complete')).toEqual(succeeded('b:done'));
    }));

  test("still wakes the parent when the child's process stops before it could", (engine) =>
    Effect.gen(function* () {
      const isHeld = yield* Deferred.make<void>();
      const workflows = Layer.mergeAll(
        Parent.toLayer(({ id }) => Effect.map(Child.execute({ id }), (result) => `parent got ${result}`)),
        Child.toLayer(() => DurableDeferred.await(Released)),
      );
      const process = engineLayer(engine, workflows, { worker: QUICK_SHUTDOWN });
      const backend = yield* hookedBackend({
        // The wake of the parent never gets through while this process lives.
        beforePutState: (call) =>
          call.group.startsWith(`${Parent._tag}/`) && executionWritten(call)?.wake === WakeMode.AUTOMATIC
            ? Effect.andThen(Deferred.succeed(isHeld, undefined), Effect.never)
            : Effect.void,
      });
      const one = yield* startProcess(withBackend(process, backend));
      const client = yield* startProcess(engineLayer(engine));
      const executionId = yield* one.run(Parent.execute({ id: 'a' }, { discard: true }));
      const childId = yield* one.run(Child.executionId({ id: 'a' }));
      yield* awaitResult(client.run(Parent.poll(executionId)), 'Suspended');
      yield* awaitResult(client.run(Child.poll(childId)), 'Suspended');

      yield* client.run(release(Released, Child, childId, 'done'));
      yield* Deferred.await(isHeld);
      // The child's result is stored, and its parent has not heard.
      expect((yield* storedExecution(engine, Child, childId))?.result).toMatchObject({ _tag: 'Complete' });
      yield* Effect.sleep(QUIET);
      expect((yield* storedExecution(engine, Parent, executionId))?.wake).toBeUndefined();
      yield* one.stop;

      const two = yield* startProcess(process);
      expect(yield* awaitResult(two.run(Parent.poll(executionId)), 'Complete')).toEqual(succeeded('parent got done'));
      expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
    }));
});
