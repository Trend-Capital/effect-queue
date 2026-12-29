import { describe, expect, it } from '@effect/vitest';
import { Cause, Context, Deferred, Duration, Effect, Exit, Layer, Option, Schedule, Schema } from 'effect';
import type { Scope } from 'effect';
import { Activity, DurableClock, DurableDeferred, Workflow } from 'effect/workflow';
import type { WorkflowEngine } from 'effect/workflow';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually, NO_JOBS } from '../support/job-test.util.ts';
import { timed } from '../support/worker-test.util.ts';
import {
  awaitResult,
  clockJobIdOf,
  countsOf,
  engineLayer,
  hookedBackend,
  jobIdsOf,
  startProcess,
  storeDown,
  storedValue,
  withBackend,
} from './workflow-test.util.ts';

/** Stops a process without waiting long for a run that never ends. */
const QUICK_STOP = {
  worker: { blockTimeout: '100 millis', stalledInterval: '100 millis', shutdownTimeout: '50 millis' },
} as const;

const Order = Workflow.make('Order', {
  payload: { id: Schema.String },
  success: Schema.String,
  error: Schema.String,
  idempotencyKey: ({ id }) => id,
});

const Shipment = Workflow.make('Shipment', {
  payload: { id: Schema.String, sleepMs: Schema.Number },
  success: Schema.String,
  idempotencyKey: ({ id }) => id,
});

/** A workflow whose result is whatever the test wants to look at, as JSON text. */
const Probe = Workflow.make('Probe', {
  payload: { id: Schema.String },
  success: Schema.String,
  idempotencyKey: ({ id }) => id,
});

class CardDeclined extends Schema.TaggedError<CardDeclined>()('CardDeclined', {
  reason: Schema.String,
  details: Schema.Array(Schema.Union([Schema.String, Schema.Number, Schema.Boolean])),
}) {}

class Unavailable extends Schema.TaggedError<Unavailable>()('Unavailable', { attempt: Schema.Number }) {}

class Forbidden extends Schema.TaggedError<Forbidden>()('Forbidden', { message: Schema.String }) {}

const Rejected = Schema.TaggedStruct('Rejected', { code: Schema.Number });

const Checkout = Workflow.make('Checkout', {
  payload: { id: Schema.String },
  success: Schema.String,
  error: Schema.Union([CardDeclined, Unavailable]),
  idempotencyKey: ({ id }) => id,
});

/** Something an activity needs from the process it runs in. */
class Carrier extends Context.Service<Carrier, { readonly book: (id: string) => Effect.Effect<string> }>()(
  'test/Carrier',
) {}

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

/** Makes the delays of `Activity.retry` durable timers, however short. */
const withDurableDelays = Effect.provideService(DurableClock.InMemoryThreshold, Duration.zero);

function makeGate() {
  const deferred = Deferred.makeUnsafe<void>();
  return { wait: Deferred.await(deferred), open: Deferred.succeed(deferred, undefined) };
}

function until(read: () => boolean, timeout: Duration.Input = '5 seconds') {
  return eventually(Effect.sync(read), (isTrue) => isTrue, timeout);
}

function settledCounts(engine: string) {
  return eventually(countsOf(engine), (counts) => counts.active === 0 && counts.waiting === 0);
}

function isInterrupted(result: Workflow.Result<unknown, unknown>): boolean {
  return result._tag === 'Complete' && Exit.isFailure(result.exit) && Cause.hasInterruptsOnly(result.exit.cause);
}

/** The typed error an effect fails with, as its value. */
function caught<A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<E | undefined, never, R> {
  return Effect.match(effect, { onFailure: (error) => error, onSuccess: () => undefined });
}

function defectOf(exit: Exit.Exit<unknown, unknown>): unknown {
  return Exit.isFailure(exit) && Cause.hasDies(exit.cause) ? Cause.squash(exit.cause) : undefined;
}

type AnyActivity = Effect.Effect<unknown, never, WorkflowEngine.WorkflowEngine | WorkflowEngine.WorkflowInstance>;

type Shape = { readonly name: string; readonly value: unknown; readonly activity: AnyActivity };

/** An activity that returns `value` through `schema`, counting its runs in `runs`. */
function shape<S extends Schema.Codec<any, any>>(
  runs: Record<string, number>,
  name: string,
  schema: S,
  value: S['Type'],
): Shape {
  const activity = Activity.make({
    name,
    success: schema,
    execute: Effect.sync(() => {
      runs[name] = (runs[name] ?? 0) + 1;
      return value;
    }),
  });
  return { name, value, activity };
}

const Line = Schema.Struct({ sku: Schema.String, quantity: Schema.Number, note: Schema.optional(Schema.String) });
const Basket = Schema.Struct({
  lines: Schema.Array(Line),
  flags: Schema.Record(Schema.String, Schema.NullOr(Schema.Boolean)),
  pair: Schema.Tuple([Schema.String, Schema.Number]),
  placedAt: Schema.Date,
});

function shapes(runs: Record<string, number>): ReadonlyArray<Shape> {
  return [
    shape(runs, 'void', Schema.Void, undefined),
    shape(runs, 'null', Schema.Null, null),
    shape(runs, 'zero', Schema.Number, 0),
    shape(runs, 'fraction', Schema.Number, -1.5e-7),
    shape(runs, 'largest integer', Schema.Number, Number.MAX_SAFE_INTEGER),
    shape(runs, 'not a number', Schema.Number, Number.NaN),
    shape(runs, 'infinity', Schema.Number, Number.NEGATIVE_INFINITY),
    shape(runs, 'big integer', Schema.BigInt, 2n ** 80n),
    shape(runs, 'false', Schema.Boolean, false),
    shape(runs, 'empty string', Schema.String, ''),
    shape(runs, 'unicode', Schema.String, 'Привіт, 世界 👩‍👩‍👧 "quoted" \\ \n\t  '),
    shape(runs, 'awkward characters', Schema.String, 'nul \u0000, lone surrogate \ud800, bell \u0007'),
    shape(runs, 'big string', Schema.String, 'я'.repeat(500_000)),
    shape(runs, 'date', Schema.Date, new Date('2026-12-03T10:00:00.123Z')),
    shape(runs, 'bytes', Schema.Uint8Array, new Uint8Array([0, 1, 127, 128, 255])),
    shape(runs, 'empty array', Schema.Array(Schema.String), []),
    shape(runs, 'nested', Basket, {
      lines: [
        { sku: 'a-1', quantity: 2, note: 'gift' },
        { sku: 'b-2', quantity: 0 },
      ],
      flags: { isFragile: true, isInsured: null },
      pair: ['left', 2],
      placedAt: new Date(0),
    }),
  ];
}

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`Workflow activities on ${backendName}`, () => {
    function test(
      title: string,
      body: (engine: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
      timeout = 20_000,
    ) {
      it.live(title, () => runTest(backendLayer, body(uniqueQueueName('workflow'))), timeout);
    }

    describe('results', () => {
      test('returns a result of every shape from the store as the value the activity gave', (engine) =>
        Effect.gen(function* () {
          const runs: Record<string, number> = {};
          const table = shapes(runs);
          const seen: Array<ReadonlyArray<unknown>> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Probe.toLayer(() =>
                Effect.gen(function* () {
                  const values: Array<unknown> = [];
                  for (const { activity } of table) {
                    values.push(yield* activity);
                  }
                  seen.push(values);
                  yield* durableSleep('pause', '100 millis');
                  return 'done';
                }),
              ),
            ),
          );
          expect(yield* app.run(Probe.execute({ id: 'a' }))).toBe('done');
          const values = table.map(({ value }) => value);
          // The first run got each value from its activity, the second from the store.
          expect(seen).toHaveLength(2);
          expect(seen[0]).toEqual(values);
          expect(seen[1]).toEqual(values);
          expect(seen[1]?.[table.findIndex(({ name }) => name === 'date')]).toBeInstanceOf(Date);
          expect(seen[1]?.[table.findIndex(({ name }) => name === 'bytes')]).toBeInstanceOf(Uint8Array);
          expect(runs).toEqual(Object.fromEntries(table.map(({ name }) => [name, 1])));

          const executionId = yield* Probe.executionId({ id: 'a' });
          const stored = (name: string) => storedValue(engine, Probe, executionId, `activity/${name}/1`);
          // Nothing and null are stored alike; the activity's schema tells them apart again.
          expect(yield* stored('void')).toBe('{"_tag":"Success","value":null}');
          expect(yield* stored('null')).toBe('{"_tag":"Success","value":null}');
          expect(yield* stored('not a number')).toBe('{"_tag":"Success","value":"NaN"}');
          expect(yield* stored('big integer')).toBe('{"_tag":"Success","value":"1208925819614629174706176"}');
          expect(yield* stored('date')).toBe('{"_tag":"Success","value":"2026-12-03T10:00:00.123Z"}');
          expect(yield* stored('bytes')).toBe('{"_tag":"Success","value":"AAF/gP8="}');
        }));

      test('stores each finished activity once, under its name and attempt, and never rewrites it', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  const first = yield* step(log, 'one', '1');
                  yield* durableSleep('first pause', '100 millis');
                  const second = yield* step(log, 'two', '2');
                  yield* DurableDeferred.await(Approved);
                  const third = yield* step(log, 'three', '3');
                  return first + second + third;
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          const backend = yield* QueueBackend;
          const entries = backend.getState(
            engine,
            `Order/${executionId}`,
            ['one', 'two', 'three'].map((name) => `activity/${name}/1`),
          );
          yield* eventually(entries, ([, second]) => second !== undefined);
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          const [one, two, three] = yield* entries;
          expect([one?.value, two?.value, three]).toEqual([
            '{"_tag":"Success","value":"1"}',
            '{"_tag":"Success","value":"2"}',
            undefined,
          ]);

          yield* app.run(approve(Order, executionId, 'grace'));
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('123');
          const after = yield* entries;
          // Three runs read them, and the versions show nobody wrote them a second time.
          expect(after.slice(0, 2)).toEqual([one, two]);
          expect(after[2]?.value).toBe('{"_tag":"Success","value":"3"}');
          expect(log).toEqual(['one', 'two', 'three']);
          expect(yield* storedValue(engine, Order, executionId, 'activity/one/2')).toBeUndefined();
        }));

      test('runs activities at once, returns their results in call order and replays none of them', (engine) =>
        Effect.gen(function* () {
          const finished: Array<string> = [];
          let inFlight = 0;
          let mostInFlight = 0;
          let mostBounded = 0;
          let bodyRuns = 0;
          const echo = (word: string, delayMs: number, bounded = false) =>
            Activity.make({
              name: `echo ${word}`,
              success: Schema.String,
              execute: Effect.gen(function* () {
                inFlight++;
                mostInFlight = Math.max(mostInFlight, inFlight);
                mostBounded = bounded ? Math.max(mostBounded, inFlight) : mostBounded;
                yield* Effect.sleep(delayMs);
                inFlight--;
                finished.push(word);
                return word;
              }),
            });
          const words = ['hey', 'ho', 'lets', 'go'];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  bodyRuns++;
                  // The first to start is the last to finish.
                  const all = yield* Effect.all(
                    words.map((word, i) => echo(word, (words.length - i) * 100)),
                    { concurrency: 'unbounded' },
                  );
                  const some = yield* Effect.forEach(['a', 'b', 'c', 'd', 'e'], (letter) => echo(letter, 30, true), {
                    concurrency: 2,
                  });
                  yield* durableSleep('pause', '100 millis');
                  return [...all, ...some].join(' ');
                }),
              ),
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('hey ho lets go a b c d e');
          expect(finished.slice(0, 4)).toEqual(['go', 'lets', 'ho', 'hey']);
          expect(finished).toHaveLength(9);
          expect([mostInFlight, mostBounded]).toEqual([4, 2]);
          expect(bodyRuns).toBe(2);
        }));

      test('replays concurrent branches from their stored results in a fresh process', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const process = (label: string) => {
            const act = (name: string, delayMs: number) =>
              Activity.make({
                name,
                success: Schema.String,
                execute: Effect.gen(function* () {
                  yield* Effect.sleep(delayMs);
                  log.push(`${label} ${name}`);
                  return `${name} by ${label}`;
                }),
              });
            return engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  // The branch that starts second finishes first, and each then starts another step.
                  const branches = yield* Effect.all(
                    [
                      Effect.all([act('slow', 300), act('after slow', 0)]),
                      Effect.all([act('fast', 0), act('after fast', 0)]),
                    ],
                    { concurrency: 'unbounded' },
                  );
                  yield* DurableDeferred.await(Approved);
                  return branches.flat().join(', ');
                }),
              ),
            );
          };
          const one = yield* startProcess(process('one'));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(one.run(Order.poll(executionId)), 'Suspended');
          yield* one.stop;

          const two = yield* startProcess(process('two'));
          yield* two.run(approve(Order, executionId, 'grace'));
          expect(yield* two.run(Order.execute({ id: 'a' }))).toBe(
            'slow by one, after slow by one, fast by one, after fast by one',
          );
          expect(log).toEqual(['one fast', 'one after fast', 'one slow', 'one after slow']);
        }));

      test('does not run a finished activity again, even in a process whose code for it would fail', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const process = (isBroken: boolean) =>
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  const charged = yield* Activity.make({
                    name: 'charge',
                    success: Schema.String,
                    error: Schema.String,
                    execute: Effect.suspend(() => {
                      runs++;
                      return isBroken ? Effect.fail('must not run') : Effect.succeed('charged');
                    }),
                  });
                  const by = yield* DurableDeferred.await(Approved);
                  return `${charged}, approved by ${by}`;
                }),
              ),
            );
          const one = yield* startProcess(process(false));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(one.run(Order.poll(executionId)), 'Suspended');
          yield* one.stop;

          const two = yield* startProcess(process(true));
          yield* two.run(approve(Order, executionId, 'grace'));
          expect(yield* two.run(Order.execute({ id: 'a' }))).toBe('charged, approved by grace');
          expect(runs).toBe(1);
        }));

      test('gives a second activity with the same name and attempt the result of the first', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  // An activity is its name and attempt: the same name again is the same activity, already done.
                  const first = yield* step(log, 'pick', 'first');
                  const second = yield* step(log, 'pick', 'second');
                  return `${first}/${second}`;
                }),
              ),
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('first/first');
          expect(log).toEqual(['pick']);
        }));

      test('gives two calls of one activity made at once the result stored first', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const pick = Activity.make({
            name: 'pick',
            success: Schema.String,
            execute: Effect.gen(function* () {
              const run = ++runs;
              yield* Effect.sleep('50 millis');
              return `picked by call ${run}`;
            }),
          });
          const seen: Array<ReadonlyArray<string>> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  const both = yield* Effect.all([pick, pick], { concurrency: 'unbounded' });
                  seen.push(both);
                  yield* durableSleep('pause', '100 millis');
                  return both.join(' / ');
                }),
              ),
            ),
          );
          const result = yield* app.run(Order.execute({ id: 'a' }));
          const stored = yield* storedValue(engine, Order, yield* Order.executionId({ id: 'a' }), 'activity/pick/1');
          const kept: unknown = JSON.parse(stored ?? '{}');
          // Neither call found a result, so both ran; the one that stored second took the first one's result.
          expect(runs).toBe(2);
          expect(kept).toMatchObject({ _tag: 'Success' });
          const value = String(Reflect.get(Object(kept), 'value'));
          expect(result).toBe(`${value} / ${value}`);
          expect(seen).toEqual([
            [value, value],
            [value, value],
          ]);
        }));

      test('gives activities the services their workflow was registered with, in every run', (engine) =>
        Effect.gen(function* () {
          const process = (label: string) =>
            engineLayer(
              engine,
              Order.toLayer(({ id }) =>
                Effect.gen(function* () {
                  const carrier = yield* Carrier;
                  const first = yield* Activity.make({
                    name: 'first',
                    success: Schema.String,
                    execute: carrier.book(id),
                  });
                  yield* DurableDeferred.await(Approved);
                  const second = yield* Activity.make({
                    name: 'second',
                    success: Schema.String,
                    execute: Effect.flatMap(Carrier, (inside) => inside.book(id)),
                  });
                  return `${first}, ${second}`;
                }),
              ).pipe(
                Layer.provide(Layer.succeed(Carrier, { book: (id) => Effect.succeed(`${id} booked by ${label}`) })),
              ),
            );
          const one = yield* startProcess(process('one'));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(one.run(Order.poll(executionId)), 'Suspended');
          yield* one.stop;
          const two = yield* startProcess(process('two'));
          yield* two.run(approve(Order, executionId, 'grace'));
          expect(yield* two.run(Order.execute({ id: 'a' }))).toBe('a booked by one, a booked by two');
        }));

      test('runs one activity at two attempt numbers as two activities, each stored', (engine) =>
        Effect.gen(function* () {
          const Attempts = Workflow.make('Attempts', {
            payload: { id: Schema.String },
            success: Schema.Array(Schema.Int),
            idempotencyKey: ({ id }) => id,
          });
          let runs = 0;
          const attempt = Activity.make({
            name: 'attempt',
            success: Schema.Int,
            execute: Effect.gen(function* () {
              runs++;
              return yield* Activity.CurrentAttempt;
            }),
          });
          const app = yield* startProcess(
            engineLayer(
              engine,
              Attempts.toLayer(() =>
                Effect.gen(function* () {
                  const both = yield* Effect.all(
                    [1, 2].map((number) => Effect.provideService(attempt, Activity.CurrentAttempt, number)),
                    { concurrency: 'unbounded' },
                  );
                  // With no attempt given it is attempt 1, which has run.
                  return [...both, yield* attempt, yield* Effect.provideService(attempt, Activity.CurrentAttempt, 7)];
                }),
              ),
            ),
          );
          expect(yield* app.run(Attempts.execute({ id: 'a' }))).toEqual([1, 2, 1, 7]);
          expect(runs).toBe(3);
          const executionId = yield* Attempts.executionId({ id: 'a' });
          for (const number of [1, 2, 7]) {
            expect(yield* storedValue(engine, Attempts, executionId, `activity/attempt/${number}`)).toBe(
              `{"_tag":"Success","value":${number}}`,
            );
          }
        }));

      test('treats a result that does not fit the activity schema as a defect, and remembers it', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const seen: Array<boolean> = [];
          const wrong = JSON.parse('42') as string;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  const exit = yield* Effect.exit(
                    Activity.make({
                      name: 'wrong',
                      success: Schema.String,
                      execute: Effect.sync(() => {
                        runs++;
                        return wrong;
                      }),
                    }),
                  );
                  seen.push(defectOf(exit) !== undefined);
                  yield* durableSleep('pause', '100 millis');
                  return 'went on';
                }),
              ),
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('went on');
          expect(seen).toEqual([true, true]);
          expect(runs).toBe(1);
          const stored = yield* storedValue(engine, Order, yield* Order.executionId({ id: 'a' }), 'activity/wrong/1');
          expect(JSON.parse(stored ?? '{}')).toMatchObject({ _tag: 'Failure', cause: [{ _tag: 'Die' }] });
        }));

      test('rejects an activity name that cannot be stored, as a defect the workflow can catch, without running it', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Probe.toLayer(() =>
                Effect.gen(function* () {
                  const outcomes: Array<string> = [];
                  for (const name of ['x'.repeat(301), 'nul \u0000 inside', 'lone \ud800 surrogate']) {
                    const exit = yield* Effect.exit(step(log, name));
                    outcomes.push(defectOf(exit) instanceof RangeError ? 'RangeError' : 'other');
                  }
                  outcomes.push(yield* step(log, 'a name that fits'));
                  return outcomes.join(', ');
                }),
              ),
            ),
          );
          expect(yield* app.run(Probe.execute({ id: 'a' }))).toBe(
            'RangeError, RangeError, RangeError, a name that fits',
          );
          expect(log).toEqual(['a name that fits']);
        }));

      test('accepts an activity name of 255 characters, at any attempt', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const name = 'n'.repeat(255);
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* step(log, name);
                  return yield* Effect.provideService(step(log, name), Activity.CurrentAttempt, 10);
                }),
              ),
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe(name);
          expect(log).toEqual([name, name]);
        }));

      test('keeps a parent suspended inside an activity that waits for children, without running it meanwhile', (engine) =>
        Effect.gen(function* () {
          const Fleet = Workflow.make('Fleet', {
            payload: { id: Schema.String },
            success: Schema.Array(Schema.String),
            idempotencyKey: ({ id }) => id,
          });
          const counts = { bodyRuns: 0, activityRuns: 0, releases: 0 };
          const workflows = Layer.mergeAll(
            Fleet.toLayer(({ id }) => {
              counts.bodyRuns++;
              return Activity.make({
                name: 'dispatch',
                success: Schema.Array(Schema.String),
                execute: Effect.suspend(() => {
                  counts.activityRuns++;
                  return Effect.forEach([0, 1], (index) => Shipment.execute({ id: `${id}-${index}`, sleepMs: 1_200 }), {
                    concurrency: 2,
                  });
                }).pipe(Effect.ensuring(Effect.sync(() => counts.releases++))),
              });
            }),
            Shipment.toLayer(({ id, sleepMs }) =>
              Effect.gen(function* () {
                yield* durableSleep('travel', sleepMs);
                return `done ${id}`;
              }),
            ),
          );
          const app = yield* startProcess(engineLayer(engine, workflows));
          const executionId = yield* Fleet.executionId({ id: 'a' });
          const caller = yield* app.run(Fleet.execute({ id: 'a' })).pipe(Effect.forkScoped);
          yield* awaitResult(app.run(Fleet.poll(executionId)), 'Suspended');
          // Many stalled sweeps and idle polls later it is still suspended, and holds no job.
          yield* Effect.sleep('600 millis');
          expect((yield* app.run(Fleet.poll(executionId))).pipe(Option.map((result) => result._tag))).toEqual(
            Option.some('Suspended'),
          );
          expect(counts).toEqual({ bodyRuns: 1, activityRuns: 1, releases: 1 });
          expect(caller.pollUnsafe()).toBeUndefined();
          expect(yield* countsOf(engine)).toEqual({ ...NO_JOBS, delayed: 2 });
          expect(yield* storedValue(engine, Fleet, executionId, 'activity/dispatch/1')).toBeUndefined();

          const result = yield* awaitResult(app.run(Fleet.poll(executionId)), 'Complete');
          expect(result).toEqual(new Workflow.Complete({ exit: Exit.succeed(['done a-0', 'done a-1']) }));
          // The activity never finished before, so each replay ran its body again: once per child that woke it.
          expect(counts.activityRuns).toBeGreaterThanOrEqual(2);
          expect(counts.activityRuns).toBeLessThanOrEqual(3);
          expect(counts.releases).toBe(counts.activityRuns);
        }));
    });

    describe('errors and defects', () => {
      test('fails with the typed error of each kind, the same from the store as from the activity', (engine) =>
        Effect.gen(function* () {
          const runs: Record<string, number> = {};
          const failing = <E extends Schema.Codec<any, any>>(name: string, error: E, value: E['Type']) =>
            Activity.make({
              name,
              error,
              execute: Effect.suspend(() => {
                runs[name] = (runs[name] ?? 0) + 1;
                return Effect.fail(value);
              }),
            }).pipe(caught);
          const declined = new CardDeclined({ reason: 'Fail me', details: ['details', 123, false] });
          const seen: Array<ReadonlyArray<unknown>> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Checkout.toLayer(() =>
                Effect.gen(function* () {
                  seen.push([
                    yield* failing('class', CardDeclined, declined),
                    yield* failing('union', Schema.Union([CardDeclined, Unavailable]), new Unavailable({ attempt: 1 })),
                    yield* failing('tagged struct', Rejected, { _tag: 'Rejected', code: 7 }),
                    yield* failing('string', Schema.String, 'Connection timeout'),
                    yield* failing('number', Schema.Number, 503),
                    yield* failing('date', Schema.Date, new Date(0)),
                  ]);
                  yield* durableSleep('pause', '100 millis');
                  return yield* declined;
                }),
              ),
            ),
          );
          const error = yield* Effect.flip(app.run(Checkout.execute({ id: 'a' })));
          expect(error).toBeInstanceOf(CardDeclined);
          expect(error).toEqual(declined);

          const expected = [
            declined,
            new Unavailable({ attempt: 1 }),
            { _tag: 'Rejected', code: 7 },
            'Connection timeout',
            503,
            new Date(0),
          ];
          expect(seen).toEqual([expected, expected]);
          for (const errors of seen) {
            expect(errors[0]).toBeInstanceOf(CardDeclined);
            expect(errors[1]).toBeInstanceOf(Unavailable);
          }
          expect(new Set(Object.values(runs))).toEqual(new Set([1]));
          expect(
            yield* storedValue(engine, Checkout, yield* Checkout.executionId({ id: 'a' }), 'activity/string/1'),
          ).toBe('{"_tag":"Failure","cause":[{"_tag":"Fail","error":"Connection timeout"}]}');
        }));

      test('fails with a typed error of null or nothing, the same from the store as from the activity', (engine) =>
        Effect.gen(function* () {
          const seen: Array<ReadonlyArray<string>> = [];
          const outcome = (
            activity: Effect.Effect<void, unknown, WorkflowEngine.WorkflowEngine | WorkflowEngine.WorkflowInstance>,
          ) =>
            Effect.map(Effect.exit(activity), (exit) =>
              Exit.isFailure(exit) && Cause.hasFails(exit.cause)
                ? `failed with ${String(Cause.squash(exit.cause))}`
                : String(exit),
            );
          const app = yield* startProcess(
            engineLayer(
              engine,
              Probe.toLayer(() =>
                Effect.gen(function* () {
                  seen.push([
                    yield* outcome(Activity.make({ name: 'null', error: Schema.Null, execute: Effect.fail(null) })),
                    yield* outcome(
                      Activity.make({ name: 'nothing', error: Schema.Void, execute: Effect.fail(undefined) }),
                    ),
                  ]);
                  yield* durableSleep('pause', '100 millis');
                  return 'done';
                }),
              ),
            ),
          );
          expect(yield* app.run(Probe.execute({ id: 'a' }))).toBe('done');
          expect(seen).toEqual([
            ['failed with null', 'failed with undefined'],
            ['failed with null', 'failed with undefined'],
          ]);
        }));

      test("keeps an Error defect's name, message and chain of causes through the store, to the caller", (engine) =>
        Effect.gen(function* () {
          const Fragile = Workflow.make('Fragile', {
            payload: { id: Schema.String },
            idempotencyKey: ({ id }) => id,
          });
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Fragile.toLayer(({ id }) =>
                Effect.gen(function* () {
                  yield* durableSleep('pause', '100 millis');
                  yield* Activity.make({
                    name: 'throw',
                    execute: Effect.suspend(() => {
                      runs++;
                      const error = new TypeError('Fail me', { cause: new Error('Root cause') });
                      // A property JSON cannot carry must not cost the defect its message.
                      Object.defineProperty(error, 'nonJson', { enumerable: true, value: 1n });
                      return Effect.die(id === 'error' ? error : { code: 'E42', path: ['a', 1] });
                    }),
                  });
                }),
              ),
            ),
          );
          const defect = defectOf(yield* Effect.exit(app.run(Fragile.execute({ id: 'error' }))));
          expect(defect).toBeInstanceOf(Error);
          expect(defect).toMatchObject({ name: 'TypeError', message: 'Fail me', cause: { message: 'Root cause' } });
          // Asking again gives the stored defect, without running anything.
          expect(defectOf(yield* Effect.exit(app.run(Fragile.execute({ id: 'error' }))))).toMatchObject({
            name: 'TypeError',
            message: 'Fail me',
          });
          expect(defectOf(yield* Effect.exit(app.run(Fragile.execute({ id: 'object' }))))).toEqual({
            code: 'E42',
            path: ['a', 1],
          });
          expect(runs).toBe(2);
        }));

      test('shows a workflow a defect as what JSON keeps of it, on the run that hit it and on every replay', (engine) =>
        Effect.gen(function* () {
          class Custom extends Error {
            public override readonly name = 'Custom';
            public readonly code = 'E42';
          }
          const defects: ReadonlyArray<readonly [string, unknown]> = [
            ['error', new Error('plain')],
            ['custom error', new Custom('custom')],
            ['tagged error', new Forbidden({ message: 'no entry' })],
            ['string', 'boom'],
            ['number', 42],
            ['null', null],
            ['undefined', undefined],
            ['object', { code: 1, nested: { isFatal: true } }],
          ];
          const describeDefect = (defect: unknown) =>
            defect instanceof Error
              ? { kind: 'Error', name: defect.name, message: defect.message }
              : { kind: typeof defect, value: defect };
          const seen: Array<Record<string, unknown>> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Probe.toLayer(() =>
                Effect.gen(function* () {
                  const run: Record<string, unknown> = {};
                  for (const [name, defect] of defects) {
                    const exit = yield* Effect.exit(Activity.make({ name, execute: Effect.die(defect) }));
                    run[name] = Exit.isFailure(exit) ? describeDefect(Cause.squash(exit.cause)) : 'no defect';
                  }
                  seen.push(run);
                  yield* durableSleep('pause', '100 millis');
                  return 'done';
                }),
              ),
            ),
          );
          expect(yield* app.run(Probe.execute({ id: 'a' }))).toBe('done');
          const kept = {
            error: { kind: 'Error', name: 'Error', message: 'plain' },
            'custom error': { kind: 'Error', name: 'Custom', message: 'custom' },
            'tagged error': { kind: 'Error', name: 'Forbidden', message: 'no entry' },
            string: { kind: 'string', value: 'boom' },
            number: { kind: 'number', value: 42 },
            null: { kind: 'object', value: null },
            undefined: { kind: 'object', value: null },
            object: { kind: 'object', value: { code: 1, nested: { isFatal: true } } },
          };
          expect(seen).toEqual([kept, kept]);
        }));

      test('shows a workflow neither the class nor the fields of a defect, on the run that hit it or on a replay', (engine) =>
        Effect.gen(function* () {
          class Custom extends Error {
            public readonly code = 'E42';
          }
          const seen: Array<{ readonly isCustom: boolean; readonly code: unknown; readonly isMissing: boolean }> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Probe.toLayer(() =>
                Effect.gen(function* () {
                  const custom = yield* Effect.exit(
                    Activity.make({ name: 'custom', execute: Effect.die(new Custom('custom')) }),
                  );
                  const missing = yield* Effect.exit(
                    Activity.make({ name: 'missing', execute: Effect.die(undefined) }),
                  );
                  const defect = Exit.isFailure(custom) ? Cause.squash(custom.cause) : undefined;
                  seen.push({
                    isCustom: defect instanceof Custom,
                    code: Reflect.get(Object(defect), 'code'),
                    isMissing: Exit.isFailure(missing) && Cause.squash(missing.cause) === undefined,
                  });
                  yield* durableSleep('pause', '100 millis');
                  return 'done';
                }),
              ),
            ),
          );
          expect(yield* app.run(Probe.execute({ id: 'a' }))).toBe('done');
          const kept = { isCustom: false, code: undefined, isMissing: false };
          expect(seen).toEqual([kept, kept]);
        }));

      test("lets the workflow catch an activity's defect and carry on with another activity", (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Activity.make({ name: 'fail', success: Schema.String, execute: Effect.die('boom') }).pipe(
                  Effect.catchCause((cause) => step(log, 'log', `caught ${String(Cause.squash(cause))}`)),
                ),
              ),
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('caught boom');
          expect(log).toEqual(['log']);
        }));

      test('retries an activity that interrupts itself by its interrupt policy, then fails it with a defect', (engine) =>
        Effect.gen(function* () {
          let runs = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Activity.make({
                  name: 'cancelled',
                  success: Schema.String,
                  interruptRetryPolicy: Schedule.recurs(2),
                  execute: Effect.suspend(() => {
                    runs++;
                    return Effect.interrupt;
                  }),
                }),
              ),
            ),
          );
          const exit = yield* Effect.exit(app.run(Order.execute({ id: 'a' })));
          expect(String(defectOf(exit))).toContain('Activity "cancelled" interrupted and retry attempts exhausted');
          expect(runs).toBe(3);
          // The activity's own outcome, not an interrupt of the workflow.
          expect(
            JSON.parse(
              (yield* storedValue(engine, Order, yield* Order.executionId({ id: 'a' }), 'activity/cancelled/1')) ??
                '{}',
            ),
          ).toMatchObject({ _tag: 'Failure', cause: [{ _tag: 'Die' }] });
        }));

      test('fails as soon as one of several concurrent activities fails, storing nothing for those cut short', (engine) =>
        Effect.gen(function* () {
          const log: Array<string> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.all(
                  [
                    Activity.make({
                      name: 'slow',
                      execute: Effect.gen(function* () {
                        log.push('slow started');
                        yield* Effect.sleep('5 seconds');
                        log.push('slow finished');
                      }).pipe(Effect.onInterrupt(() => Effect.sync(() => log.push('slow interrupted')))),
                    }),
                    Activity.make({
                      name: 'quick',
                      error: Schema.String,
                      execute: Effect.andThen(Effect.sleep('100 millis'), Effect.fail('quick failed')),
                    }),
                  ],
                  { concurrency: 'unbounded' },
                ).pipe(Effect.as('finished')),
              ),
            ),
          );
          const [waited, error] = yield* timed(Effect.flip(app.run(Order.execute({ id: 'a' }))));
          expect(error).toBe('quick failed');
          expect(waited).toBeLessThan(4_000);
          expect(log).toEqual(['slow started', 'slow interrupted']);
          const executionId = yield* Order.executionId({ id: 'a' });
          expect(yield* storedValue(engine, Order, executionId, 'activity/quick/1')).toBeDefined();
          expect(yield* storedValue(engine, Order, executionId, 'activity/slow/1')).toBeUndefined();
        }));

      test('keeps the results of finished activities when the run dies after them and is tried again', (engine) =>
        Effect.gen(function* () {
          const Fragile = Order.annotate(Workflow.CaptureDefects, false);
          const log: Array<string> = [];
          let bodyRuns = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Fragile.toLayer(() =>
                Effect.gen(function* () {
                  const run = ++bodyRuns;
                  const charged = yield* step(log, 'charge', `charged in run ${run}`);
                  // A bug that the first try hits and the second does not.
                  return run === 1
                    ? yield* Effect.die(new Error('bug after the charge'))
                    : `${charged}, done in run ${run}`;
                }),
              ),
              { defectAttempts: 3 },
            ),
          );
          expect(yield* app.run(Fragile.execute({ id: 'a' }))).toBe('charged in run 1, done in run 2');
          expect(log).toEqual(['charge']);
        }));

      test('runs an activity that dies again on each try of the run, when defects are not captured', (engine) =>
        Effect.gen(function* () {
          const Fragile = Order.annotate(Workflow.CaptureDefects, false);
          const counts = { bodyRuns: 0, activityRuns: 0 };
          const app = yield* startProcess(
            engineLayer(
              engine,
              Fragile.toLayer(() => {
                counts.bodyRuns++;
                return Activity.make({
                  name: 'explode',
                  success: Schema.String,
                  execute: Effect.suspend(() => {
                    counts.activityRuns++;
                    return Effect.die(new Error('bug in the activity'));
                  }),
                });
              }),
              { defectAttempts: 2 },
            ),
          );
          const defect = defectOf(yield* Effect.exit(app.run(Fragile.execute({ id: 'a' }))));
          expect(defect).toMatchObject({ message: 'bug in the activity' });
          // Not captured, the defect is no result: nothing is stored for the activity, and each try runs it.
          expect(counts).toEqual({ bodyRuns: 2, activityRuns: 2 });
          expect(
            yield* storedValue(engine, Order, yield* Order.executionId({ id: 'a' }), 'activity/explode/1'),
          ).toBeUndefined();
          expect(yield* settledCounts(engine)).toEqual(NO_JOBS);
        }));
    });

    describe('retries', () => {
      test('retries a failing activity a number of times, then fails with the last typed error', (engine) =>
        Effect.gen(function* () {
          const Flaky = Workflow.make('Flaky', {
            payload: { id: Schema.String, isFixed: Schema.Boolean },
            success: Schema.Number,
            error: Unavailable,
            idempotencyKey: ({ id }) => id,
          });
          const attempts: Record<string, Array<number>> = {};
          let bodyRuns = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Flaky.toLayer(({ id, isFixed }) => {
                bodyRuns++;
                return Activity.make({
                  name: 'call',
                  success: Schema.Number,
                  error: Unavailable,
                  execute: Effect.gen(function* () {
                    const attempt = yield* Activity.CurrentAttempt;
                    (attempts[id] ??= []).push(attempt);
                    return isFixed && attempt === 3 ? attempt : yield* new Unavailable({ attempt });
                  }),
                }).pipe(Activity.retry({ times: 2 }));
              }),
            ),
          );
          expect(yield* app.run(Flaky.execute({ id: 'fixed', isFixed: true }))).toBe(3);
          const error = yield* Effect.flip(app.run(Flaky.execute({ id: 'broken', isFixed: false })));
          expect(error).toBeInstanceOf(Unavailable);
          expect(error.attempt).toBe(3);
          expect(attempts).toEqual({ fixed: [1, 2, 3], broken: [1, 2, 3] });
          // Retries without a schedule happen inside the run.
          expect(bodyRuns).toBe(2);

          // Every attempt is an activity of its own, failures included.
          const executionId = yield* Flaky.executionId({ id: 'broken', isFixed: false });
          for (const attempt of [1, 2, 3]) {
            expect(yield* storedValue(engine, Flaky, executionId, `activity/call/${attempt}`)).toBe(
              `{"_tag":"Failure","cause":[{"_tag":"Fail","error":{"_tag":"Unavailable","attempt":${attempt}}}]}`,
            );
          }
          expect(yield* storedValue(engine, Flaky, executionId, 'activity/call/4')).toBeUndefined();
        }));

      test('stops at an error the policy does not retry, and shows the workflow which error ended it', (engine) =>
        Effect.gen(function* () {
          const runs: Record<string, number> = {};
          const Failure = Schema.Union([Unavailable, Forbidden, CardDeclined]);
          const call = (name: string, error: (attempt: number) => typeof Failure.Type) =>
            Activity.make({
              name,
              error: Failure,
              execute: Effect.gen(function* () {
                runs[name] = (runs[name] ?? 0) + 1;
                return yield* error(yield* Activity.CurrentAttempt);
              }),
            });
          const seen: Array<ReadonlyArray<unknown>> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Probe.toLayer(() =>
                Effect.gen(function* () {
                  const retryable = (failure: typeof Failure.Type) => failure._tag === 'Unavailable';
                  seen.push([
                    yield* call('exhausted', (attempt) => new Unavailable({ attempt })).pipe(
                      Activity.retry({ times: 2, while: retryable }),
                      caught,
                    ),
                    yield* call('not retryable', () => new Forbidden({ message: 'no entry' })).pipe(
                      Activity.retry({ times: 2, while: retryable }),
                      caught,
                    ),
                    yield* call('turns fatal', (attempt) =>
                      attempt < 2
                        ? new Unavailable({ attempt })
                        : new CardDeclined({ reason: 'stolen', details: ['detail1', 'detail2'] }),
                    ).pipe(Activity.retry({ times: 5, until: (failure) => failure._tag === 'CardDeclined' }), caught),
                    yield* call('not retried at all', (attempt) => new Unavailable({ attempt })).pipe(caught),
                  ]);
                  yield* durableSleep('pause', '100 millis');
                  return 'done';
                }),
              ),
            ),
          );
          expect(yield* app.run(Probe.execute({ id: 'a' }))).toBe('done');
          const expected = [
            new Unavailable({ attempt: 3 }),
            new Forbidden({ message: 'no entry' }),
            new CardDeclined({ reason: 'stolen', details: ['detail1', 'detail2'] }),
            new Unavailable({ attempt: 1 }),
          ];
          expect(seen).toEqual([expected, expected]);
          expect(seen[1]?.[1]).toBeInstanceOf(Forbidden);
          expect(runs).toEqual({ exhausted: 3, 'not retryable': 1, 'turns fatal': 2, 'not retried at all': 1 });
        }));

      test('waits out a retry delay as a durable timer of that exact length, and stores every attempt', (engine) =>
        Effect.gen(function* () {
          const attempts: Array<number> = [];
          let bodyRuns = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => {
                bodyRuns++;
                return Activity.make({
                  name: 'call api',
                  success: Schema.String,
                  error: Schema.String,
                  execute: Effect.gen(function* () {
                    const attempt = yield* Activity.CurrentAttempt;
                    attempts.push(attempt);
                    return attempt < 2 ? yield* Effect.fail('unavailable') : 'ok';
                  }),
                }).pipe(Activity.retry({ schedule: Schedule.spaced('350 millis') }), withDurableDelays);
              }),
            ),
          );
          const backend = yield* QueueBackend;
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          const stored = (key: string) => storedValue(engine, Order, executionId, key);

          // Between the attempts: one failure stored, one timer, no worker held.
          const timerId = yield* clockJobIdOf(engine, Order, executionId, 'Activity.retry/call api/1');
          expect(yield* jobIdsOf(engine, JobState.DELAYED)).toEqual([timerId]);
          const timer = Option.getOrThrow(yield* backend.getJob(engine, timerId));
          expect((timer.processAt ?? 0) - timer.createdAt).toBe(350);
          expect(yield* stored('activity/call api/1')).toBe(
            '{"_tag":"Failure","cause":[{"_tag":"Fail","error":"unavailable"}]}',
          );
          expect(yield* stored('activity/call api/2')).toBeUndefined();
          expect(attempts).toEqual([1]);

          expect(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('ok') }),
          );
          expect(attempts).toEqual([1, 2]);
          expect(bodyRuns).toBe(2);
          expect(yield* stored('activity/call api/2')).toBe('{"_tag":"Success","value":"ok"}');
          expect(yield* stored('deferred/DurableClock/Activity.retry/call api/1')).toBe(
            '{"_tag":"Success","value":null}',
          );
          expect(yield* settledCounts(engine)).toEqual(NO_JOBS);
        }));

      test('waits out a short retry delay inside the run, with no timer', (engine) =>
        Effect.gen(function* () {
          const attempts: Array<number> = [];
          let bodyRuns = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() => {
                bodyRuns++;
                return Activity.make({
                  name: 'call api',
                  success: Schema.String,
                  error: Schema.String,
                  execute: Effect.gen(function* () {
                    const attempt = yield* Activity.CurrentAttempt;
                    attempts.push(attempt);
                    return attempt < 3 ? yield* Effect.fail('unavailable') : 'ok';
                  }),
                  // Under the default threshold of a minute, the wait is an activity that sleeps.
                }).pipe(Activity.retry({ schedule: Schedule.spaced('100 millis') }));
              }),
            ),
          );
          const [waited, result] = yield* timed(app.run(Order.execute({ id: 'a' })));
          expect(result).toBe('ok');
          expect(waited).toBeGreaterThanOrEqual(190);
          expect(attempts).toEqual([1, 2, 3]);
          expect(bodyRuns).toBe(1);
          const executionId = yield* Order.executionId({ id: 'a' });
          expect(
            yield* storedValue(engine, Order, executionId, 'activity/DurableClock/Activity.retry/call api/1/1'),
          ).toBe('{"_tag":"Success","value":null}');
          expect(
            yield* storedValue(engine, Order, executionId, 'deferred/DurableClock/Activity.retry/call api/1'),
          ).toBeUndefined();
        }));

      test('goes on with a durable retry in another process, at the next attempt number', (engine) =>
        Effect.gen(function* () {
          const attempts: Array<string> = [];
          const process = (label: string) =>
            engineLayer(
              engine,
              Order.toLayer(() =>
                Activity.make({
                  name: 'call api',
                  success: Schema.String,
                  error: Schema.String,
                  execute: Effect.gen(function* () {
                    const attempt = yield* Activity.CurrentAttempt;
                    attempts.push(`${label} ${attempt}`);
                    return label === 'one' || attempt < 3 ? yield* Effect.fail('unavailable') : `ok by ${label}`;
                  }),
                }).pipe(Activity.retry({ schedule: Schedule.spaced('400 millis') }), withDurableDelays),
              ),
            );
          const one = yield* startProcess(process('one'));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(one.run(Order.poll(executionId)), 'Suspended');
          yield* one.stop;

          const two = yield* startProcess(process('two'));
          expect(yield* two.run(Order.execute({ id: 'a' }))).toBe('ok by two');
          expect(attempts.map((entry) => entry.split(' ')[1])).toEqual(['1', '2', '3']);
          expect(attempts[0]).toBe('one 1');
          expect(attempts[2]).toBe('two 3');
        }));

      test('stops retrying when the execution is interrupted during a retry delay', (engine) =>
        Effect.gen(function* () {
          const attempts: Array<number> = [];
          const log: Array<string> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  yield* step(log, 'reserve').pipe(
                    Order.withCompensation(() => Effect.sync(() => log.push('release'))),
                  );
                  return yield* Activity.make({
                    name: 'call api',
                    success: Schema.String,
                    error: Schema.String,
                    execute: Effect.gen(function* () {
                      attempts.push(yield* Activity.CurrentAttempt);
                      return yield* Effect.fail('retry me');
                    }),
                  }).pipe(Activity.retry({ schedule: Schedule.spaced('400 millis') }), withDurableDelays);
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          yield* app.run(Order.interrupt(executionId));
          expect(isInterrupted(yield* awaitResult(app.run(Order.poll(executionId)), 'Complete'))).toBe(true);
          const attempted = attempts.length;

          // The delay it was in comes and goes: no attempt follows.
          yield* Effect.sleep('800 millis');
          expect(attempts).toHaveLength(attempted);
          expect(attempted).toBeLessThanOrEqual(2);
          expect(log).toEqual(['reserve', 'release']);
          expect(yield* settledCounts(engine)).toEqual(NO_JOBS);
        }));

      test('retries under SuspendOnFailure instead of suspending at the first failure', (engine) =>
        Effect.gen(function* () {
          const Retried = Checkout.annotate(Workflow.SuspendOnFailure, true);
          const attempts: Array<number> = [];
          const app = yield* startProcess(
            engineLayer(
              engine,
              Retried.toLayer(() =>
                Activity.make({
                  name: 'step',
                  success: Schema.String,
                  error: Unavailable,
                  execute: Effect.gen(function* () {
                    const attempt = yield* Activity.CurrentAttempt;
                    attempts.push(attempt);
                    return attempts.length <= 2 ? yield* new Unavailable({ attempt }) : 'recovered';
                  }),
                }).pipe(Activity.retry({ times: 3 })),
              ),
            ),
          );
          const executionId = yield* app.run(Retried.execute({ id: 'a' }, { discard: true }));
          expect(yield* awaitResult(app.run(Retried.poll(executionId)), 'Complete')).toEqual(
            new Workflow.Complete({ exit: Exit.succeed('recovered') }),
          );
          expect(attempts).toEqual([1, 2, 3]);
        }));

      test('suspends under SuspendOnFailure once retries are used up, and a resume replays the stored failures', (engine) =>
        Effect.gen(function* () {
          const Retried = Checkout.annotate(Workflow.SuspendOnFailure, true);
          const attempts: Array<number> = [];
          let bodyRuns = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Retried.toLayer(() => {
                bodyRuns++;
                return Activity.make({
                  name: 'step',
                  success: Schema.String,
                  error: Unavailable,
                  execute: Effect.gen(function* () {
                    const attempt = yield* Activity.CurrentAttempt;
                    attempts.push(attempt);
                    return yield* new Unavailable({ attempt });
                  }),
                }).pipe(Activity.retry({ times: 2 }));
              }),
            ),
          );
          const executionId = yield* app.run(Retried.execute({ id: 'a' }, { discard: true }));
          const suspended = yield* awaitResult(app.run(Retried.poll(executionId)), 'Suspended');
          expect(suspended._tag === 'Suspended' && suspended.failed).toBe(true);
          expect([bodyRuns, attempts]).toEqual([1, [1, 2, 3]]);

          yield* app.run(Retried.resume(executionId));
          yield* until(() => bodyRuns === 2);
          const replayed = yield* awaitResult(app.run(Retried.poll(executionId)), 'Suspended');
          expect(replayed._tag === 'Suspended' && replayed.failed).toBe(true);
          // All three failures were stored, so the resumed run had nothing left to try.
          expect([bodyRuns, attempts]).toEqual([2, [1, 2, 3]]);
        }));
    });

    describe('attempts and idempotency keys', () => {
      test('gives an activity that runs again after its process stopped the same attempt and idempotency key', (engine) =>
        Effect.gen(function* () {
          type Seen = { readonly label: string; readonly attempt: number; readonly keys: ReadonlyArray<string> };
          const seen: Array<Seen> = [];
          const process = (label: string) =>
            engineLayer(
              engine,
              Order.toLayer(() =>
                Activity.make({
                  name: 'charge',
                  success: Schema.String,
                  execute: Effect.gen(function* () {
                    const key = yield* Activity.idempotencyKey('charge');
                    const keyOfAttempt = yield* Activity.idempotencyKey('charge', { includeAttempt: true });
                    seen.push({ label, attempt: yield* Activity.CurrentAttempt, keys: [key, keyOfAttempt] });
                    // Never finishes in the process that stops.
                    yield* label === 'one' ? Effect.never : Effect.void;
                    return key;
                  }),
                }),
              ),
              QUICK_STOP,
            );
          const one = yield* startProcess(process('one'));
          const executionId = yield* one.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => seen.length === 1);
          yield* one.stop;

          const two = yield* startProcess(process('two'));
          const result = yield* awaitResult(two.run(Order.poll(executionId)), 'Complete');
          expect(seen.map(({ label }) => label)).toEqual(['one', 'two']);
          expect(seen[1]).toEqual({ ...seen[0], label: 'two' });
          expect(seen[0]?.attempt).toBe(1);
          expect(result).toEqual(new Workflow.Complete({ exit: Exit.succeed(seen[0]?.keys[0]) }));
          // One activity, cut short and run again: one stored result.
          expect(yield* storedValue(engine, Order, executionId, 'activity/charge/1')).toBeDefined();
          expect(yield* storedValue(engine, Order, executionId, 'activity/charge/2')).toBeUndefined();
        }));

      test('derives idempotency keys from the execution, the name and, when asked, the attempt', (engine) =>
        Effect.gen(function* () {
          const Keys = Workflow.make('Order', {
            payload: { id: Schema.String },
            success: Schema.Array(Schema.Struct({ attempt: Schema.Number, keys: Schema.Array(Schema.String) })),
            idempotencyKey: ({ id }) => id,
          });
          const seen: Record<string, Array<{ readonly attempt: number; readonly keys: ReadonlyArray<string> }>> = {};
          let bodyRuns = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Keys.toLayer(({ id }) =>
                Effect.gen(function* () {
                  bodyRuns++;
                  // Outside an activity too: the key belongs to the execution, not to a run.
                  const outside = yield* Activity.idempotencyKey('charge');
                  yield* Activity.make({
                    name: 'charge',
                    error: Schema.String,
                    execute: Effect.gen(function* () {
                      const attempt = yield* Activity.CurrentAttempt;
                      (seen[id] ??= []).push({
                        attempt,
                        keys: [
                          outside,
                          yield* Activity.idempotencyKey('charge'),
                          yield* Activity.idempotencyKey('charge', { includeAttempt: true }),
                          yield* Activity.idempotencyKey('refund'),
                        ],
                      });
                      return attempt < 3 ? yield* Effect.fail('again') : undefined;
                    }),
                  }).pipe(
                    Activity.retry({ schedule: Schedule.spaced('100 millis'), name: 'charge' }),
                    withDurableDelays,
                    Effect.orDie,
                  );
                  return seen[id] ?? [];
                }),
              ),
            ),
          );
          const [first, second, third] = yield* app.run(Keys.execute({ id: '42' }));
          expect(bodyRuns).toBe(3);
          expect([first?.attempt, second?.attempt, third?.attempt]).toEqual([1, 2, 3]);
          // The values Effect's own tests pin for workflow `Order` with key `42`.
          expect(third?.keys).toEqual([
            'c250939b26740218d8122b4cf6a3d2e1',
            'c250939b26740218d8122b4cf6a3d2e1',
            '26241ff2cf66bbddd1be618b7ccdf48f',
            expect.not.stringMatching(/^(c250939b26740218d8122b4cf6a3d2e1|26241ff2cf66bbddd1be618b7ccdf48f)$/),
          ]);
          // The same in every run, apart from the one that includes the attempt.
          expect(first?.keys.filter((_, i) => i !== 2)).toEqual(third?.keys.filter((_, i) => i !== 2));
          expect(new Set([first?.keys[2], second?.keys[2], third?.keys[2]]).size).toBe(3);

          const [other] = yield* app.run(Keys.execute({ id: '43' }));
          expect(other?.keys[0]).not.toBe(first?.keys[0]);
        }));
    });

    describe('races between activities', () => {
      test('Activity.raceAll returns the first activity to finish and interrupts the others', (engine) =>
        Effect.gen(function* () {
          const interrupted: Array<string> = [];
          const racer = (name: string, delayMs: number) =>
            Activity.make({
              name,
              success: Schema.String,
              execute: Effect.delay(Effect.succeed(name), delayMs).pipe(
                Effect.onInterrupt(() => Effect.sync(() => interrupted.push(name))),
              ),
            });
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Activity.raceAll('race', [racer('slowest', 3_000), racer('slow', 1_500), racer('fast', 100)]),
              ),
            ),
          );
          const [waited, result] = yield* timed(app.run(Order.execute({ id: 'a' })));
          expect(result).toBe('fast');
          expect(waited).toBeLessThan(1_400);
          expect(interrupted.sort()).toEqual(['slow', 'slowest']);
        }));

      test('Activity.raceAll ignores an activity that fails while another can still succeed', (engine) =>
        Effect.gen(function* () {
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Activity.raceAll('failure race', [
                  Activity.make({
                    name: 'fast failure',
                    success: Schema.String,
                    error: Schema.String,
                    execute: Effect.fail('boom'),
                  }),
                  Activity.make({
                    name: 'slow success',
                    success: Schema.String,
                    error: Schema.String,
                    execute: Effect.sleep('300 millis').pipe(Effect.as('slow')),
                  }),
                ]),
              ),
            ),
          );
          expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('slow');
        }));

      test('Activity.raceAll keeps its winner through a later suspension, without waiting for the losers', (engine) =>
        Effect.gen(function* () {
          const racer = (name: string, duration: Duration.Input) =>
            Activity.make({
              name,
              success: Schema.String,
              execute: Effect.as(durableSleep(name, duration), name),
            });
          let bodyRuns = 0;
          const app = yield* startProcess(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  bodyRuns++;
                  const winner = yield* Activity.raceAll('race', [
                    racer('slowest', '50 seconds'),
                    racer('slow', '10 seconds'),
                    racer('fast', '200 millis'),
                  ]);
                  const by = yield* DurableDeferred.await(Approved);
                  return `${winner}, approved by ${by}`;
                }),
              ),
            ),
          );
          const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
          yield* until(() => bodyRuns >= 2);
          yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
          yield* app.run(approve(Order, executionId, 'grace'));
          // Long before the slower timers are due.
          const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete', '5 seconds');
          expect(result).toEqual(new Workflow.Complete({ exit: Exit.succeed('fast, approved by grace') }));
        }));
    });
  });
}

describe('Workflow activities on memory, with the store held back', () => {
  it.live(
    'adopts the result another run stored first, when two runs finish one activity',
    () => {
      const program = Effect.gen(function* () {
        const engine = uniqueQueueName('workflow');
        const backend = yield* QueueBackend;
        const release = makeGate();
        let isHeld = false;
        let runs = 0;
        // This process is slow to store what its activity returned.
        const slow = yield* hookedBackend({
          beforePutState: (call) =>
            call.writes.some((write) => write.key === 'activity/charge/1')
              ? Effect.suspend(() => {
                  isHeld = true;
                  return release.wait;
                })
              : Effect.void,
        });
        const app = yield* startProcess(
          withBackend(
            engineLayer(
              engine,
              Order.toLayer(() =>
                Effect.gen(function* () {
                  const charged = yield* Activity.make({
                    name: 'charge',
                    success: Schema.String,
                    execute: Effect.sync(() => {
                      runs++;
                      return 'charged here';
                    }),
                  });
                  return `result: ${charged}`;
                }),
              ),
            ),
            slow,
          ),
        );
        const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
        yield* until(() => isHeld);
        // Meanwhile a run that took the execution over stores its own result of the same activity.
        yield* backend.putState(engine, `Order/${executionId}`, {
          writes: [{ key: 'activity/charge/1', value: '{"_tag":"Success","value":"charged elsewhere"}', ifVersion: 0 }],
        });
        yield* release.open;

        const result = yield* awaitResult(app.run(Order.poll(executionId)), 'Complete');
        expect(result).toEqual(new Workflow.Complete({ exit: Exit.succeed('result: charged elsewhere') }));
        expect(yield* storedValue(engine, Order, executionId, 'activity/charge/1')).toBe(
          '{"_tag":"Success","value":"charged elsewhere"}',
        );
        expect(runs).toBe(1);
      });
      return runTest(MemoryBackend.layer, program);
    },
    20_000,
  );
});

describe('Workflow activities on memory, counting the reads of the store', () => {
  /** A process whose first `outages` reads of a whole group fail, and what it reads of its executions' steps. */
  const countedProcess = (engine: string, outages: number, names: ReadonlyArray<string>, log: Array<string>) =>
    Effect.gen(function* () {
      const reads = { groups: 0, steps: new Array<string>() };
      const counted = yield* hookedBackend({
        beforeGetStateGroup: () =>
          Effect.suspend(() => (reads.groups++ < outages ? Effect.fail(storeDown()) : Effect.void)),
        beforeGetState: ({ keys }) =>
          Effect.sync(() => {
            reads.steps.push(...keys.filter((key) => key.startsWith('activity/')));
          }),
      });
      const app = yield* startProcess(
        withBackend(
          engineLayer(
            engine,
            Order.toLayer(() =>
              Effect.gen(function* () {
                const results = yield* Effect.forEach(names, (name) => step(log, name));
                yield* DurableDeferred.await(Approved);
                results.push(yield* step(log, 'last'));
                return results.join();
              }),
            ),
          ),
          counted,
        ),
      );
      return { app, reads };
    });

  for (const outages of [0, 2]) {
    it.live(
      `a replay reads every finished activity in one call (${outages} of which fail)`,
      () =>
        runTest(
          MemoryBackend.layer,
          Effect.gen(function* () {
            const names = Array.from({ length: 50 }, (_, i) => `step ${i}`);
            const log: Array<string> = [];
            const { app, reads } = yield* countedProcess(uniqueQueueName('workflow'), outages, names, log);
            const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
            yield* awaitResult(app.run(Order.poll(executionId)), 'Suspended');
            // The first run has nothing to read back.
            expect(reads.groups).toBe(0);
            // Nor does it look before each step, since storing the one before showed that nothing had changed. Only where
            // this process was held up for a while in between.
            expect(reads.steps.length).toBeLessThan(names.length / 2);
            reads.steps.length = 0;

            yield* app.run(approve(Order, executionId, 'grace'));
            expect(yield* app.run(Order.execute({ id: 'a' }))).toBe([...names, 'last'].join());
            expect(reads).toEqual({ groups: outages + 1, steps: ['activity/last/1'] });
            expect(log).toEqual([...names, 'last']);
          }),
        ),
      20_000,
    );
  }
});
