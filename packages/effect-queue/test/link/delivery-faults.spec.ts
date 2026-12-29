import { describe, expect, it } from '@effect/vitest';
import { Context, Deferred, Effect, Exit, Layer, Option, Queue, Schema, Scope } from 'effect';
import { standInQueue } from '../../src/backend/link.util.ts';
import { QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import type { QueueBackendShape } from '../../src/backend/queue-backend.service.ts';
import { JobFlow, JobQueue, JobState, JobWorker, QueueStore, StoreLink } from '../../src/index.ts';
import type { AnyJobFlow } from '../../src/index.ts';
import { deliverFlows } from '../../src/link/delivery.link.ts';
import { LINK_TIMING } from '../../src/link/internal.link.ts';
import { uniqueQueueName } from '../support/effect-test.util.ts';
import { eventually, FAST } from '../support/job-test.util.ts';
import { awaitJob, ownStore } from '../support/link-test.util.ts';
import type { StoreKind } from '../support/link-test.util.ts';

/** Every number is short, so that what waits for one of them does not take the test long. */
const TIMING = {
  ...LINK_TIMING,
  lockMs: 150,
  sweepMs: 40,
  blockMs: 400,
  answerMs: 2_000,
  sendMs: 300,
  recheckMs: 100,
  maxRecheckMs: 200,
  pauseMs: 5,
  maxPauseMs: 40,
};

/**
 * What goes wrong with one call that the link makes to a store:
 *
 * - `refused`: the store does not get it;
 * - `unanswered`: the store does as asked, and the answer is lost;
 * - `outage`: from this call on, its store refuses everything for a while;
 * - `paused`: the program stops before the call, and goes on once another one has done its work;
 * - `frozen`: the same, but for so long that the stores have forgotten all that tells of that work.
 */
type Fault = 'refused' | 'unanswered' | 'outage' | 'paused' | 'frozen';
const FAULTS: ReadonlyArray<Fault> = ['refused', 'unanswered', 'outage', 'paused', 'frozen'];
const OUTAGE_MS = 60;

/** The stores as a link sees them of which the call with the number `at` goes wrong, counted over both. */
function faulty(stores: ReadonlyMap<string, QueueBackendShape>, fault: Fault | undefined, at: number) {
  return Effect.gen(function* () {
    const struck = yield* Deferred.make<void>();
    const thawed = yield* Deferred.make<void>();
    let calls = 0;
    let isFrozen = false;
    const downUntil = new Map<string, number>();
    const refusal = new QueueBackendError({ message: 'injected' });

    const around = (store: string, call: Effect.Effect<unknown, unknown>): Effect.Effect<unknown, unknown> =>
      Effect.suspend(() => {
        calls += 1;
        if (isFrozen) {
          return Effect.andThen(Deferred.await(thawed), call);
        }
        if ((downUntil.get(store) ?? 0) > Date.now()) {
          return Effect.fail(refusal);
        }
        if (calls !== at || fault === undefined) {
          return call;
        }
        Deferred.doneUnsafe(struck, Effect.void);
        switch (fault) {
          case 'refused':
            return Effect.fail(refusal);
          case 'unanswered':
            return Effect.andThen(call, Effect.fail(refusal));
          case 'outage':
            downUntil.set(store, Date.now() + OUTAGE_MS);
            return Effect.fail(refusal);
          case 'paused':
          case 'frozen':
            isFrozen = true;
            return Effect.andThen(Deferred.await(thawed), call);
        }
      });

    const wrapped = new Map(
      Array.from(stores, ([name, backend]) => {
        const calling = Object.fromEntries(
          Object.entries(backend).map(([method, run]) => [
            method,
            // Waiting changes nothing, and an idle link does nothing else.
            method === 'waiter' || method === 'wake'
              ? run
              : (...args: ReadonlyArray<unknown>) =>
                  around(name, (run as (...given: ReadonlyArray<unknown>) => Effect.Effect<unknown, unknown>)(...args)),
          ]),
        );
        return [name, calling as unknown as QueueBackendShape];
      }),
    );
    return {
      stores: wrapped,
      struck: Deferred.await(struck),
      isStruck: Deferred.isDone(struck),
      thaw: Deferred.succeed(thawed, undefined),
    };
  });
}

const DEFAULTS = { attempts: 1, removeOnComplete: false, removeOnFail: false } as const;

function makeWorld(parents: QueueBackendShape, children: QueueBackendShape) {
  const store = QueueStore.named(`c${crypto.randomUUID()}`);
  const name = QueueStore.nameOf(store);
  const base = { payload: Schema.String, result: Schema.String, defaults: DEFAULTS };
  const orders = JobQueue.define({ ...base, name: uniqueQueueName('order') });
  const parts = JobQueue.define({ ...base, name: uniqueQueueName('part'), store });
  /** How often the handler of each job was called. */
  const runs: Record<string, number> = {};
  const services = Context.make(QueueBackend, parents).pipe(Context.add(store, children));
  return {
    stores: new Map([
      ['default', parents],
      [name, children],
    ]),
    store,
    name,
    orders,
    parts,
    runs,
    services,
  };
}

type World = ReturnType<typeof makeWorld>;
type Services = QueueBackend | StoreLink | World['store']['Identifier'] | Scope.Scope;

type Scenario = {
  /** Does what the test is about, and returns once the parent has ended. */
  readonly play: (world: World) => Effect.Effect<void, unknown, Services>;
  /** Whether what is left is right. It is looked at again after a frozen link went on. */
  readonly check: (world: World) => Effect.Effect<void, unknown, Services>;
};

const idOf = (id: string) => ({ options: { jobId: id } });

/** Runs the jobs of both queues, and counts how often. What `fail` returns is what a job fails with. */
function work({ orders, parts, runs }: World, fail: (id: string) => string | undefined = () => undefined) {
  const handler = (job: { readonly id: string }) =>
    Effect.suspend(() => {
      runs[job.id] = (runs[job.id] ?? 0) + 1;
      const failure = fail(job.id);
      return failure === undefined ? Effect.succeed(`did ${job.id}`) : Effect.fail(new Error(failure));
    });
  return Effect.all([
    Effect.forkScoped(JobWorker.run(orders, handler, FAST)),
    Effect.forkScoped(JobWorker.run(parts, handler, FAST)),
  ]);
}

const dispatchOrder = ({ orders }: World, children: ReadonlyArray<AnyJobFlow>) =>
  JobFlow.dispatch(JobFlow.job(orders, 'order', { ...idOf('o'), children })) as Effect.Effect<
    unknown,
    unknown,
    Services
  >;

const knownOf = ({ orders, parts }: World) =>
  Effect.map(JobFlow.getChildren(orders, 'o', parts), (children) =>
    children.map((child) => `${child.id} ${child.state === 'completed' ? child.result : child.state}`),
  );

const SCENARIOS: Record<string, Scenario> = {
  'children that complete, one with a child back in the first store': {
    play: (world) =>
      Effect.gen(function* () {
        const { orders, parts } = world;
        yield* dispatchOrder(world, [
          JobFlow.job(parts, 'a', { ...idOf('a'), children: [JobFlow.job(orders, 'c', idOf('c'))] }),
          JobFlow.job(parts, 'b', idOf('b')),
        ]);
        yield* work(world);
        yield* awaitJob(orders, 'o', JobState.COMPLETED);
      }),
    check: (world) =>
      Effect.gen(function* () {
        expect(world.runs).toEqual({ a: 1, b: 1, c: 1, o: 1 });
        expect(yield* knownOf(world)).toEqual(['a did a', 'b did b']);
      }),
  },
  'a child that fails, and completes when it is retried': {
    play: (world) =>
      Effect.gen(function* () {
        const { orders, parts, runs } = world;
        yield* dispatchOrder(world, [JobFlow.job(parts, 'a', idOf('a'))]);
        yield* work(world, (id) => (runs[id] === 1 && id === 'a' ? 'broken' : undefined));
        yield* awaitJob(orders, 'o', JobState.FAILED);
        expect(yield* parts.retryJob('a')).toBe('retried');
        yield* awaitJob(orders, 'o', JobState.COMPLETED);
      }),
    check: (world) =>
      Effect.gen(function* () {
        expect(world.runs).toEqual({ a: 2, o: 1 });
        expect(yield* knownOf(world)).toEqual(['a did a']);
      }),
  },
  'a parent that is cancelled with its children': {
    play: (world) =>
      Effect.gen(function* () {
        const { orders, parts } = world;
        // Nobody works on the children, so they are there to cancel, or on their way.
        yield* dispatchOrder(world, [
          JobFlow.job(parts, 'a', { ...idOf('a'), children: [JobFlow.job(orders, 'c', idOf('c'))] }),
          JobFlow.job(parts, 'b', idOf('b')),
        ]);
        yield* Effect.sleep('10 millis');
        expect(yield* orders.cancel('o', { children: true, reason: 'enough' })).toBe('cancelled');
        yield* awaitJob(orders, 'o', JobState.CANCELLED);
        const settled = yield* Effect.service(QueueBackend);
        yield* eventually(settled.getCounts(standInQueue(world.name)), (counts) => total(counts) === 0);
      }),
    check: ({ orders, parts }) =>
      Effect.gen(function* () {
        const places = [
          [parts, 'a'],
          [parts, 'b'],
          [orders, 'c'],
        ] as const;
        for (const [queue, id] of places) {
          // It was cancelled there, or never came.
          const end = Effect.map(
            queue.getJob(id) as Effect.Effect<Option.Option<{ readonly state: JobState }>, unknown, Services>,
            Option.match({ onNone: () => 'absent', onSome: ({ state }) => String(state) }),
          );
          yield* eventually(end, (state) => state === 'absent' || state === 'cancelled');
        }
      }),
  },
  'a child whose id is taken, and one that is detached': {
    play: (world) =>
      Effect.gen(function* () {
        const { orders, parts } = world;
        yield* parts.dispatch('mine', { jobId: 'taken' });
        yield* dispatchOrder(world, [
          JobFlow.job(parts, 'a', { ...idOf('taken'), onFailure: 'ignore' }),
          JobFlow.job(parts, 'b', idOf('b')),
        ]);
        yield* awaitJob(parts, 'b', JobState.WAITING);
        expect(yield* JobFlow.detach(parts, 'b')).toBe('detached');
        yield* awaitJob(orders, 'o', JobState.WAITING);
        yield* work(world);
        yield* awaitJob(orders, 'o', JobState.COMPLETED);
        yield* awaitJob(parts, 'b', JobState.COMPLETED);
        yield* awaitJob(parts, 'taken', JobState.COMPLETED);
      }),
    check: (world) =>
      Effect.gen(function* () {
        expect(world.runs).toEqual({ taken: 1, b: 1, o: 1 });
        expect(yield* knownOf(world)).toEqual(['taken failed']);
      }),
  },
};

const total = (counts: Readonly<Record<JobState, number>>) =>
  Object.values(counts).reduce((sum, count) => sum + count, 0);

/** Plays a scenario with one fault. Returns whether the call that was to go wrong was made at all. */
function playWith(
  scenario: Scenario,
  [parents, children]: readonly [QueueBackendShape, QueueBackendShape],
  fault: Fault | undefined,
  at: number,
) {
  return Effect.gen(function* () {
    const world = makeWorld(parents, children);
    const link = yield* faulty(world.stores, fault, at);
    yield* deliverFlows(link.stores, TIMING);
    yield* Effect.forkScoped(
      Effect.andThen(link.struck, fault === 'paused' || fault === 'frozen' ? deliverFlows(world.stores, TIMING) : Effect.void).pipe(
        Effect.andThen(Effect.never),
      ),
    );
    const played = Effect.gen(function* () {
      yield* scenario.play(world);
      const isStruck = yield* link.isStruck;
      // All that a link was to do is done, and the rest is for nobody to wait for.
      const settled = yield* Effect.service(QueueBackend);
      yield* eventually(
        settled.getCounts(standInQueue(world.name)),
        ({ active, delayed, waiting }) => active + delayed + waiting === 0,
      );
      yield* scenario.check(world);
      if (isStruck && (fault === 'paused' || fault === 'frozen')) {
        // A finished child is gone as soon as its queue wants it to be.
        yield* forgetFinished(children, world.parts.name);
        if (fault === 'frozen') {
          yield* Effect.sleep(TIMING.sendMs);
          for (const reporters of yield* reportersOf(world)) {
            yield* forgetFinished(children, reporters);
          }
        }
        yield* link.thaw;
        yield* Effect.sleep('100 millis');
        yield* scenario.check(world);
      }
      return isStruck;
    });
    const linkNames = Layer.succeed(StoreLink, { stores: new Set(world.stores.keys()), backends: world.stores });
    return yield* played.pipe(
      Effect.provide(linkNames),
      Effect.provideContext(world.services as Context.Context<QueueBackend>),
    ) as Effect.Effect<boolean, unknown, Scope.Scope>;
  }).pipe(Effect.scoped);
}

const forgetFinished = (store: QueueBackendShape, queue: string) =>
  Effect.forEach([JobState.COMPLETED, JobState.FAILED, JobState.CANCELLED] as const, (state) =>
    store.clean(queue, { state, olderThanMs: 0 }),
  );

const reportersOf = (world: World) =>
  Effect.map(
    world.stores.get('default')?.getState('~for/identity', 'identity', ['identity']) ?? Effect.succeed([]),
    (found) => found.flatMap((entry) => (entry === undefined ? [] : [`~for/${entry.value}`])),
  );

const PAIRS: ReadonlyArray<readonly [StoreKind, StoreKind]> = [
  ['memory', 'memory'],
  ['postgres', 'redis'],
  ['redis', 'postgres'],
];
/** Runs at once, each with two stores of its own. */
const LANES = 8;

for (const [parentKind, childKind] of PAIRS) {
  describe(`a link from ${parentKind} to ${childKind}`, () => {
    for (const [title, scenario] of Object.entries(SCENARIOS)) {
      it.live(
        `gets the right end whichever call goes wrong, for ${title}`,
        () =>
          Effect.gen(function* () {
            const lanes = yield* Queue.unbounded<readonly [QueueBackendShape, QueueBackendShape]>();
            yield* Effect.forEach(
              Array.from({ length: LANES }),
              () =>
                Effect.gen(function* () {
                  const parents = Context.get(yield* Layer.build(ownStore(parentKind)), QueueBackend);
                  const children = Context.get(yield* Layer.build(ownStore(childKind)), QueueBackend);
                  yield* Queue.offer(lanes, [parents, children] as const);
                }),
              { concurrency: 4 },
            );
            const failures: Array<string> = [];
            const hits: Partial<Record<Fault, number>> = {};
            const playOnce = (fault: Fault, at: number) =>
              Effect.gen(function* () {
                const lane = yield* Queue.take(lanes);
                const exit = yield* Effect.exit(playWith(scenario, lane, fault, at));
                yield* Queue.offer(lanes, lane);
                if (Exit.isFailure(exit)) {
                  failures.push(`${fault} at call ${at}: ${String(exit.cause)}`);
                  return true;
                }
                hits[fault] = (hits[fault] ?? 0) + (exit.value ? 1 : 0);
                return exit.value;
              });
            for (const fault of FAULTS) {
              // Until a run is over before its call has come up.
              for (let from = 1; ; from += LANES) {
                const numbers = Array.from({ length: LANES }, (_, i) => from + i);
                const areStruck = yield* Effect.forEach(numbers, (at) => playOnce(fault, at), { concurrency: LANES });
                if (!areStruck.some(Boolean)) {
                  break;
                }
              }
            }
            require('node:fs').appendFileSync('/tmp/eqx/ms-hits.txt', JSON.stringify([parentKind, childKind, title, hits]) + '\n');
            expect(failures).toEqual([]);
            for (const fault of FAULTS) {
              expect(hits[fault]).toBeGreaterThan(20);
            }
          }).pipe(Effect.scoped) as Effect.Effect<void, unknown>,
        240_000,
      );
    }
  });
}
