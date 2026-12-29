import { describe, expect, it } from '@effect/vitest';
import { Cause, Deferred, Effect, Equal, Exit, Layer, Option, Ref, Schema } from 'effect';
import type { Scope } from 'effect';
import { Activity, DurableClock, DurableDeferred, Workflow } from 'effect/workflow';
import {
  JobQueue,
  JobState,
  JobType,
  JobWorker,
  MemoryBackend,
  QueueBackend,
  UnrecoverableError,
} from '../../src/index.ts';
import type { JobCounts } from '../../src/index.ts';
import { JobStep } from '../../src/workflow.ts';
import { JobStepError } from '../../src/workflow/job-step.error.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually, FAST, NO_JOBS } from '../support/job-test.util.ts';
import { awaitResult, countsOf, engineLayer, startProcess, storeDown, withBackend } from './workflow-test.util.ts';

const Order = Workflow.make('Order', {
  payload: { id: Schema.String },
  success: Schema.Array(Schema.String),
  error: JobStepError,
  idempotencyKey: ({ id }) => id,
});

function makeQueue(defaults: Parameters<typeof JobQueue.define>[0]['defaults'] = {}) {
  return JobQueue.define({
    name: uniqueQueueName('step'),
    payload: Schema.Struct({ item: Schema.NonEmptyString, at: Schema.Date }),
    result: Schema.Struct({ item: Schema.String, doneAt: Schema.Date }),
    defaults: { attempts: 1, removeOnComplete: false, removeOnFail: false, ...defaults },
  });
}

type StepQueue = ReturnType<typeof makeQueue>;

const AT = new Date(1_700_000_000_000);

/** A step whose job echoes `item`. */
function step(queue: StepQueue, name: string, options?: JobStep.JobStepOptions) {
  return JobStep.run(queue, { name, payload: { item: name, at: AT }, options }).pipe(
    Effect.map(({ doneAt, item }) => `${item}@${doneAt.getTime() - AT.getTime()}`),
  );
}

/** Works a queue until the test ends, noting each item it is given before `body` runs. */
function work(
  queue: StepQueue,
  body: (item: string, attempt: number) => Effect.Effect<void, UnrecoverableError | Error> = () => Effect.void,
) {
  return Effect.gen(function* () {
    const items = yield* Ref.make<ReadonlyArray<string>>([]);
    yield* JobWorker.run(
      queue,
      ({ attempt, payload }) =>
        Effect.gen(function* () {
          yield* Ref.update(items, (known) => [...known, payload.item]);
          yield* body(payload.item, attempt);
          return { item: payload.item, doneAt: new Date(payload.at.getTime() + 1) };
        }),
      { ...FAST, concurrency: 10 },
    ).pipe(Effect.forkScoped);
    return { items: Ref.get(items) };
  });
}

/** Waits for the engine to hold exactly these jobs: a run's own job goes a moment after its result is stored. */
function settled(engine: string, expected: JobCounts) {
  return eventually(countsOf(engine), (counts) => Equal.equals(counts, expected));
}

function reasonOf(exit: Exit.Exit<unknown, unknown>): string {
  const error = Exit.isFailure(exit) ? Cause.squash(exit.cause) : undefined;
  return error instanceof JobStepError ? error.reason : `not a JobStepError: ${String(error)}`;
}

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`job steps on ${backendName}`, () => {
    function test(title: string, body: (engine: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
      it.live(title, () => runTest(backendLayer, body(uniqueQueueName('workflow-step'))), 20_000);
    }

    test('suspends until the job is done, then goes on with its decoded result', (engine) =>
      Effect.gen(function* () {
        const queue = makeQueue();
        const app = yield* startProcess(
          engineLayer(
            engine,
            Order.toLayer(() => Effect.all([step(queue, 'charge', { priority: 3 }), step(queue, 'ship')])),
          ),
        );
        const id = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
        yield* app.run(awaitResult(Order.poll(id), 'Suspended'));
        // No worker yet: the engine holds only the job that waits for the step's.
        yield* settled(engine, { ...NO_JOBS, 'waiting-children': 1 });
        const [job, ...others] = (yield* queue.getJobs(JobState.WAITING)).jobs;
        expect(others).toEqual([]);
        expect(job?.payload).toEqual({ item: 'charge', at: AT });
        expect(job?.priority).toBe(3);
        expect(job?.id).toMatch(new RegExp(`^step/Order/${id}/charge/1/[0-9a-z]+$`));

        const { items } = yield* work(queue);
        expect(yield* app.run(Order.execute({ id: 'a' }))).toEqual(['charge@1', 'ship@1']);
        expect(yield* items).toEqual(['charge', 'ship']);
        yield* settled(engine, NO_JOBS);
      }));

    test('dispatches concurrent steps together, and keeps results whose jobs are deleted', (engine) =>
      Effect.gen(function* () {
        const queue = makeQueue({ removeOnComplete: true });
        const names = Array.from({ length: 8 }, (_, i) => `item-${i}`);
        const app = yield* startProcess(
          engineLayer(
            engine,
            Order.toLayer(() =>
              Effect.forEach(names, (name) => step(queue, name), { concurrency: 'unbounded' }).pipe(
                Effect.tap(DurableClock.sleep({ name: 'rest', duration: '50 millis', inMemoryThreshold: 0 })),
              ),
            ),
          ),
        );
        const id = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
        yield* app.run(awaitResult(Order.poll(id), 'Suspended'));
        expect((yield* queue.getCounts()).waiting).toBe(8);
        const { items } = yield* work(queue);
        expect(yield* app.run(Order.execute({ id: 'a' }))).toEqual(names.map((name) => `${name}@1`));
        expect([...(yield* items)].sort()).toEqual(names);
        expect(yield* queue.getCounts()).toEqual(NO_JOBS);
      }));

    test('fails with the reason once the job has used its attempts, and with a new job per workflow retry', (engine) =>
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 2, backoff: { type: 'fixed', delay: 10 } });
        const app = yield* startProcess(
          engineLayer(
            engine,
            Order.toLayer(({ id }) =>
              Effect.map(
                id === 'retried' ? step(queue, id).pipe(Activity.retry({ times: 1 })) : step(queue, id),
                (result) => [result],
              ),
            ),
          ),
        );
        const tries = yield* Ref.make(0);
        const { items } = yield* work(queue, (item) =>
          item === 'fatal'
            ? Effect.fail(new UnrecoverableError({ message: 'never again' }))
            : Effect.flatMap(
                Ref.updateAndGet(tries, (n) => n + 1),
                (n) => (item === 'retried' && n >= 6 ? Effect.void : Effect.fail(new Error(`try ${n}`))),
              ),
        );
        expect(reasonOf(yield* Effect.exit(app.run(Order.execute({ id: 'fails' }))))).toContain('try 2');
        expect(reasonOf(yield* Effect.exit(app.run(Order.execute({ id: 'fatal' }))))).toContain('never again');
        // Tries 3 and 4 are the first job's, 5 and 6 the second's.
        expect(yield* app.run(Order.execute({ id: 'retried' }))).toEqual(['retried@1']);
        expect(yield* items).toEqual(['fails', 'fails', 'fatal', 'retried', 'retried', 'retried', 'retried']);
        expect((yield* queue.getJobs(JobState.COMPLETED)).jobs.map((job) => job.id.split('/').at(-2))).toEqual(['2']);
      }));

    test('fails when the job is removed before it has finished', (engine) =>
      Effect.gen(function* () {
        const queue = makeQueue();
        const app = yield* startProcess(
          engineLayer(
            engine,
            Order.toLayer(() => Effect.map(step(queue, 'charge'), (result) => [result])),
          ),
        );
        const id = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
        yield* app.run(awaitResult(Order.poll(id), 'Suspended'));
        const [job] = (yield* queue.getJobs(JobState.WAITING)).jobs;
        expect(yield* queue.remove(job?.id ?? '')).toBe('removed');
        const error = yield* Effect.flip(app.run(Order.execute({ id: 'a' })));
        expect(error).toMatchObject({ _tag: 'JobStepError', queue: queue.name, jobId: job?.id });
        expect(error.message).toContain('removed');
      }));

    test('fails when the job is cancelled, whether it runs or not', (engine) =>
      Effect.gen(function* () {
        for (const isRunning of [false, true]) {
          const queue = makeQueue();
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => Effect.map(step(queue, 'charge'), (result) => [result])),
            ),
          );
          const orderId = String(isRunning);
          const id = yield* app.run(Order.execute({ id: orderId }, { discard: true }));
          yield* app.run(awaitResult(Order.poll(id), 'Suspended'));
          if (isRunning) {
            yield* work(queue, () => Effect.never);
          }
          const state = isRunning ? JobState.ACTIVE : JobState.WAITING;
          const { jobs } = yield* eventually(queue.getJobs(state), (page) => page.jobs.length === 1);
          const result = yield* queue.cancel(jobs[0]?.id ?? '', { reason: 'no stock' });
          expect(result).toBe(isRunning ? 'requested' : 'cancelled');
          const exit = yield* Effect.exit(app.run(Order.execute({ id: orderId })));
          expect(reasonOf(exit)).toBe('cancelled: no stock');
          yield* app.stop;
        }
      }));

    test('runs a job type of a group, and gives its own result', (engine) =>
      Effect.gen(function* () {
        const Charge = JobType.define({
          name: 'charge',
          payload: Schema.Struct({ cents: Schema.Finite }),
          result: Schema.Struct({ paidAt: Schema.Date }),
          defaults: { priority: 7 },
        });
        const Notify = JobType.define({ name: 'notify', payload: Schema.String });
        const Work = JobQueue.group({ name: uniqueQueueName('work'), jobs: [Charge, Notify] });
        const app = yield* startProcess(
          engineLayer(
            engine,
            Order.toLayer(() =>
              Effect.gen(function* () {
                const { paidAt } = yield* JobStep.run(Work.producer(Charge), { name: 'charge', payload: { cents: 5 } });
                const nothing = yield* JobStep.run(Work.producer(Notify), { name: 'notify', payload: 'paid' });
                return [paidAt.toISOString(), String(nothing)];
              }),
            ),
          ),
        );
        const id = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
        yield* app.run(awaitResult(Order.poll(id), 'Suspended'));
        expect((yield* Work.getJobs(JobState.WAITING)).jobs[0]).toMatchObject({ name: 'charge', priority: 7 });
        yield* JobWorker.runGroup(
          Work,
          {
            charge: { handler: () => Effect.succeed({ paidAt: AT }) },
            notify: { handler: () => Effect.void },
          },
          FAST,
        ).pipe(Effect.forkScoped);
        expect(yield* app.run(Order.execute({ id: 'a' }))).toEqual([AT.toISOString(), 'undefined']);
      }));

    test('outlives the process that started it, without running the job again', (engine) =>
      Effect.gen(function* () {
        const queue = makeQueue();
        const layer = engineLayer(
          engine,
          Order.toLayer(() => Effect.map(step(queue, 'charge'), (result) => [result])),
        );
        const first = yield* startProcess(layer);
        const id = yield* first.run(Order.execute({ id: 'a' }, { discard: true }));
        yield* first.run(awaitResult(Order.poll(id), 'Suspended'));
        yield* first.stop;
        const { items } = yield* work(queue);
        yield* eventually(queue.getCounts(), (counts) => counts.completed === 1);
        const second = yield* startProcess(layer);
        expect(yield* second.run(Order.execute({ id: 'a' }))).toEqual(['charge@1']);
        expect(yield* items).toEqual(['charge']);
      }));

    test('is left behind by an interrupt, which can still compensate with a job', (engine) =>
      Effect.gen(function* () {
        const queue = makeQueue();
        const app = yield* startProcess(
          engineLayer(
            engine,
            Order.toLayer(() =>
              Effect.gen(function* () {
                const charge = yield* step(queue, 'charge').pipe(
                  Order.withCompensation(() => Effect.ignore(step(queue, 'refund'))),
                );
                return [charge, yield* step(queue, 'ship'), yield* step(queue, 'never')];
              }),
            ),
          ),
        );
        const finishShipping = yield* Deferred.make<void>();
        const { items } = yield* work(queue, (item) =>
          item === 'ship' ? Deferred.await(finishShipping) : Effect.void,
        );
        const id = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
        yield* eventually(items, (known) => known.includes('ship'));
        yield* app.run(awaitResult(Order.poll(id), 'Suspended'));
        yield* app.run(Order.interrupt(id));
        const result = yield* app.run(awaitResult(Order.poll(id), 'Complete'));
        expect(result._tag === 'Complete' && Exit.hasInterrupts(result.exit)).toBe(true);
        expect(yield* items).toEqual(['charge', 'ship', 'refund']);
        // The job goes on, and its end changes nothing.
        yield* Deferred.succeed(finishShipping, undefined);
        yield* eventually(queue.getCounts(), (counts) => counts.completed === 3);
        yield* settled(engine, NO_JOBS);
        expect(yield* items).toEqual(['charge', 'ship', 'refund']);
      }));

    test('runs the job once when the store fails before, or answers nothing after, each call', (engine) =>
      Effect.gen(function* () {
        const queue = makeQueue();
        const { items } = yield* work(queue);
        const backend = yield* QueueBackend;
        const calls = { addFlow: 0, getChildren: 0 };
        /** The first call never reaches the store, and the second does without the engine hearing of it. */
        const flaky = <A, E>(name: keyof typeof calls, call: Effect.Effect<A, E>) =>
          Effect.suspend(() => {
            calls[name] += 1;
            return calls[name] === 1
              ? Effect.fail(storeDown())
              : calls[name] === 2
                ? Effect.andThen(call, Effect.fail(storeDown()))
                : call;
          });
        const app = yield* startProcess(
          withBackend(
            engineLayer(
              engine,
              Order.toLayer(() => Effect.map(step(queue, 'charge'), (result) => [result])),
            ),
            {
              ...backend,
              addFlow: (flow) => flaky('addFlow', backend.addFlow(flow)),
              getChildren: (name, id) => flaky('getChildren', backend.getChildren(name, id)),
            },
          ),
        );
        expect(yield* app.run(Order.execute({ id: 'a' }))).toEqual(['charge@1']);
        expect(yield* items).toEqual(['charge']);
        expect(calls).toEqual({ addFlow: 3, getChildren: 3 });
      }));

    test('dispatches nothing once an interrupt is pending', (engine) =>
      Effect.gen(function* () {
        const queue = makeQueue();
        const started = yield* Deferred.make<void>();
        const finish = yield* Deferred.make<void>();
        const app = yield* startProcess(
          engineLayer(
            engine,
            Order.toLayer(() =>
              Effect.gen(function* () {
                yield* Activity.make({
                  name: 'pack',
                  execute: Effect.andThen(Deferred.succeed(started, undefined), Deferred.await(finish)),
                });
                return [yield* step(queue, 'ship')];
              }),
            ),
          ),
        );
        const id = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
        yield* Deferred.await(started);
        yield* app.run(Order.interrupt(id));
        yield* Deferred.succeed(finish, undefined);
        const result = yield* app.run(awaitResult(Order.poll(id), 'Complete'));
        expect(result._tag === 'Complete' && Exit.hasInterrupts(result.exit)).toBe(true);
        expect(yield* queue.getCounts()).toEqual(NO_JOBS);
      }));

    test('runs a new job for an execution that starts over after its retention', (engine) =>
      Effect.gen(function* () {
        const queue = makeQueue();
        const { items } = yield* work(queue);
        const app = yield* startProcess(
          engineLayer(
            engine,
            Order.toLayer(() => Effect.map(step(queue, 'charge'), (result) => [result])),
            {
              // Long enough for the caller below to see the result.
              retention: '500 millis',
            },
          ),
        );
        const id = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
        yield* eventually(items, (known) => known.length === 1);
        yield* eventually(app.run(Order.poll(id)), Option.isNone);
        yield* settled(engine, NO_JOBS);
        expect(yield* app.run(Order.execute({ id: 'a' }))).toEqual(['charge@1']);
        expect(yield* items).toEqual(['charge', 'charge']);
      }));
  });
}

describe('job steps', () => {
  it('need an engine that can run them, which the types show', () => {
    const layer = Order.toLayer(() => Effect.map(step(makeQueue(), 'charge'), (result) => [result]));
    // Effect's own engine provides no runner. This stops compiling if the layer no longer asks for one.
    const isRunnerNeeded: JobStep.JobStepRunner extends Layer.Services<typeof layer> ? true : false = true;
    expect(isRunnerNeeded && Layer.isLayer(layer)).toBe(true);
  });

  it.effect('refuse the result of another job type', () =>
    Effect.gen(function* () {
      const Count = JobType.define({ name: 'count', payload: Schema.Void, result: Schema.Finite });
      const Total = JobType.define({ name: 'total', payload: Schema.Void, result: Schema.Finite });
      const { producer } = JobQueue.group({ name: 'numbers', jobs: [Count, Total] });
      const stored = JSON.stringify({ name: 'count', result: 3 });
      expect(yield* producer(Count).decodeResult(stored)).toBe(3);
      expect((yield* Effect.flip(producer(Total).decodeResult(stored)))._tag).toBe('SchemaError');
    }),
  );

  function onMemory(title: string, body: (engine: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
    it.live(title, () => runTest(MemoryBackend.layer, body(uniqueQueueName('workflow-step'))), 20_000);
  }

  onMemory('loses a race against a timer, and wins one', (engine) =>
    Effect.gen(function* () {
      const queue = makeQueue();
      const app = yield* startProcess(
        engineLayer(
          engine,
          Order.toLayer(({ id }) =>
            DurableDeferred.raceAll({
              name: 'first',
              success: Schema.mutable(Schema.Array(Schema.String)),
              error: JobStepError,
              effects: [
                Effect.map(step(queue, 'charge'), (result) => [result]),
                Effect.as(
                  DurableClock.sleep({
                    name: 'limit',
                    duration: id === 'slow' ? '50 millis' : '1 minute',
                    inMemoryThreshold: 0,
                  }),
                  ['too slow'],
                ),
              ],
            }),
          ),
        ),
      );
      expect(yield* app.run(Order.execute({ id: 'slow' }))).toEqual(['too slow']);
      yield* work(queue);
      expect(yield* app.run(Order.execute({ id: 'quick' }))).toEqual(['charge@1']);
    }),
  );

  onMemory('is one step for one name, and can be awaited inside an activity', (engine) =>
    Effect.gen(function* () {
      const queue = makeQueue();
      const { items } = yield* work(queue);
      const app = yield* startProcess(
        engineLayer(
          engine,
          Order.toLayer(() =>
            Effect.gen(function* () {
              const outside = yield* Effect.all([step(queue, 'charge'), step(queue, 'charge')]);
              const inside = yield* Activity.make({
                name: 'both',
                success: Schema.String,
                error: JobStepError,
                execute: step(queue, 'ship'),
              });
              return [...outside, inside];
            }),
          ),
        ),
      );
      expect(yield* app.run(Order.execute({ id: 'a' }))).toEqual(['charge@1', 'charge@1', 'ship@1']);
      expect(yield* items).toEqual(['charge', 'ship']);
    }),
  );

  onMemory('dies for a name, a payload or options that cannot be stored', (engine) =>
    Effect.gen(function* () {
      const queue = makeQueue();
      const app = yield* startProcess(
        engineLayer(
          engine,
          Order.toLayer(({ id }) => {
            const name = id === 'name' ? 'x'.repeat(256) : 'charge';
            const item = id === 'payload' ? '' : 'charge';
            const options = id === 'options' ? { attempts: 0 } : {};
            return Effect.as(JobStep.run(queue, { name, payload: { item, at: AT }, options }), []);
          }),
        ),
      );
      for (const [id, message] of [
        ['name', 'at most 255 characters'],
        ['payload', 'length'],
        ['options', 'attempts'],
      ] as const) {
        const exit = yield* Effect.exit(app.run(Order.execute({ id })));
        expect(Exit.isFailure(exit) && Cause.hasDies(exit.cause)).toBe(true);
        expect(Exit.isFailure(exit) ? String(Cause.squash(exit.cause)) : '').toContain(message);
      }
      expect(yield* queue.getCounts()).toEqual(NO_JOBS);
    }),
  );

  onMemory('fits the longest names', (engine) =>
    Effect.gen(function* () {
      const queue = makeQueue();
      yield* work(queue);
      const Long = Workflow.make(`Long${'g'.repeat(130)}`, {
        payload: { id: Schema.String },
        success: Schema.String,
        error: JobStepError,
        idempotencyKey: ({ id }) => id,
      });
      const name = 'n'.repeat(255);
      const app = yield* startProcess(engineLayer(engine, Layer.mergeAll(Long.toLayer(() => step(queue, name)))));
      expect(yield* app.run(Long.execute({ id: 'a' }))).toBe(`${name}@1`);
    }),
  );
});
