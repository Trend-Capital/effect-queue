import { describe, expect, it } from '@effect/vitest';
import { Deferred, Effect, Fiber, identity, Option } from 'effect';
import type { Scope } from 'effect';
import { reporterQueue, standInQueue } from '../../src/backend/link.util.ts';
import { QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import type { QueueBackendShape } from '../../src/backend/queue-backend.service.ts';
import { JobFlow, JobState, JobWorker } from '../../src/index.ts';
import { deliverFlows } from '../../src/link/delivery.link.ts';
import type { LinkTiming } from '../../src/link/internal.link.ts';
import { toNewFlow } from '../../src/link/stand-in.util.ts';
import { eventually, FAST, NO_JOBS } from '../support/job-test.util.ts';
import { awaitJob } from '../support/link-test.util.ts';
import type { StoreKind } from '../support/link-test.util.ts';
import { buildStores, dispatchOrder, idOf, inWorld, makeWorld, TIMING, work } from '../support/link-world.util.ts';
import type { Services, World } from '../support/link-world.util.ts';

/**
 * Nothing here is to be made good by the second look at a child that was sent. So a slow machine has to have the time to
 * send one: a child that is late waits for that look.
 */
const NO_RECHECK: LinkTiming = { ...TIMING, sendMs: 30_000, recheckMs: 3_600_000, maxRecheckMs: 3_600_000 };

const PAIRS: ReadonlyArray<readonly [StoreKind, StoreKind]> = [
  ['memory', 'memory'],
  ['postgres', 'redis'],
  ['redis', 'postgres'],
];

/** A store whose methods can be replaced while it is used, and which can become another one. */
function changeable(first: QueueBackendShape) {
  let current: QueueBackendShape = first;
  let calls = 0;
  const backend = Object.fromEntries(
    Object.keys(first).map((method) => [
      method,
      (...args: ReadonlyArray<unknown>) => {
        calls += 1;
        return (current as unknown as Record<string, (...given: ReadonlyArray<unknown>) => unknown>)[method]?.(...args);
      },
    ]),
  ) as unknown as QueueBackendShape;
  return {
    backend,
    original: first,
    become: (next: QueueBackendShape) => {
      current = next;
    },
    override: (methods: Partial<QueueBackendShape>) => {
      current = { ...first, ...methods };
    },
    /** Has every call fail, until `restore`. */
    takeDown: () => {
      const down = () => Effect.fail(new QueueBackendError({ message: 'down' }));
      current = Object.fromEntries(Object.keys(first).map((method) => [method, down])) as unknown as QueueBackendShape;
    },
    restore: () => {
      current = first;
    },
    calls: () => calls,
  };
}

for (const pair of PAIRS) {
  describe(`deliverFlows from ${pair.join(' to ')}`, () => {
    /** Runs `body` with an application over two stores that the link sees through `parents` and `children`. */
    function test(
      title: string,
      body: (setup: {
        readonly world: World;
        readonly parents: ReturnType<typeof changeable>;
        readonly children: ReturnType<typeof changeable>;
        readonly standIns: string;
        readonly link: (timing?: LinkTiming) => Effect.Effect<void, never, Scope.Scope>;
      }) => Effect.Effect<void, unknown, Services>,
    ) {
      it.live(
        title,
        () =>
          Effect.gen(function* () {
            const [first, second] = yield* buildStores(pair);
            const parents = changeable(first);
            const children = changeable(second);
            const world = makeWorld(parents.backend, children.backend);
            const link = (timing = NO_RECHECK) => deliverFlows(world.stores, timing);
            yield* inWorld(world, body({ world, parents, children, standIns: standInQueue(world.name), link }));
          }).pipe(Effect.scoped) as Effect.Effect<void, unknown>,
        30_000,
      );
    }

    test('tells the parent soon after someone else has let go of the stand-in', ({
      children,
      link,
      parents,
      standIns,
      world,
    }) =>
      Effect.gen(function* () {
        yield* link();
        yield* dispatchOrder(world, [JobFlow.job(world.parts, 'a', idOf('a'))]);
        const child = yield* awaitJob(world.parts, 'a', JobState.WAITING);
        const { id = '', queue = '' } = child.parent ?? {};
        const held = yield* parents.backend.claimJobs(standIns, [id], { token: 'other', lockMs: 20_000 });
        expect(held).toHaveLength(1);
        yield* work(world);
        yield* awaitJob(world.parts, 'a', JobState.COMPLETED);
        // It has tried, and will again.
        const reporter = Effect.map(children.backend.getJob(queue, id), Option.getOrUndefined);
        yield* eventually(reporter, (job) => (job?.attemptsStarted ?? 0) >= 2);
        expect(world.runs).toEqual({ a: 1 });
        const later = { id, token: 'other', delayMs: 3_600_000, reason: undefined, isAttempt: false };
        yield* parents.backend.retry(standIns, later);
        yield* awaitJob(world.orders, 'o', JobState.COMPLETED);
      }));

    for (const title of ['is retried', 'is retried and completes', 'is retried and completes, with the answer lost,']) {
      test(`hears of a child that ${title} while its failure is being reported`, ({ children, link, world }) =>
        Effect.gen(function* () {
          const { fail, getJob, retryJob } = children.original;
          const secondRun = yield* Deferred.make<void>();
          const retryChild = Effect.gen(function* () {
            yield* retryJob(world.parts.name, 'a');
            if (title !== 'is retried') {
              yield* Deferred.succeed(secondRun, undefined);
              const child = getJob(world.parts.name, 'a');
              yield* eventually(
                child,
                Option.exists(({ state }) => state === JobState.COMPLETED),
              );
            }
          }).pipe(Effect.orDie);
          children.override({
            fail: (queue, options) =>
              queue.startsWith(reporterQueue(''))
                ? retryChild.pipe(
                    Effect.andThen(fail(queue, options)),
                    Effect.ensuring(Deferred.succeed(secondRun, undefined)),
                    title.endsWith('lost,')
                      ? (ended) =>
                          Effect.andThen(Effect.ignore(ended), Effect.fail(new QueueBackendError({ message: 'cut' })))
                      : identity,
                  )
                : fail(queue, options),
          });
          yield* dispatchOrder(world, [JobFlow.job(world.parts, 'a', idOf('a'))]);
          yield* link();
          let runs = 0;
          const handlePart = Effect.suspend(() => {
            runs += 1;
            return runs === 1 ? Effect.fail(new Error('broken')) : Effect.as(Deferred.await(secondRun), 'done');
          });
          yield* Effect.forkScoped(JobWorker.run(world.parts, () => handlePart, FAST));
          yield* Effect.forkScoped(JobWorker.run(world.orders, () => Effect.succeed('done'), FAST));
          yield* awaitJob(world.orders, 'o', JobState.COMPLETED);
          expect(runs).toBe(2);
        }));
    }

    test('leaves the work of a store that is down in line, and does it all once it is back', (setup) =>
      Effect.gen(function* () {
        const { children, link, parents, standIns, world } = setup;
        const { orders, parts, runs } = world;
        yield* link();
        children.takeDown();
        yield* work(world);
        yield* Effect.forEach(
          Array.from({ length: 300 }, (_, i) => `o${i}`),
          (id) =>
            JobFlow.dispatch(
              JobFlow.job(orders, 'order', { ...idOf(id), children: [JobFlow.job(parts, id, idOf(`${id}c`))] }),
            ),
          { concurrency: 20 },
        );
        yield* orders.dispatch('alone', { jobId: 'alone' });
        yield* awaitJob(orders, 'alone', JobState.COMPLETED);
        yield* Effect.sleep('200 millis');
        expect(yield* parents.backend.getCounts(standIns)).toEqual({ ...NO_JOBS, waiting: 300 });
        children.restore();
        yield* eventually(orders.getCounts(), (counts) => counts.completed === 301, '25 seconds');
        expect(Object.values(runs)).toEqual(Array.from({ length: 601 }, () => 1));
      }));

    test('tells of children that ended while the store of their parents was down', (setup) =>
      Effect.gen(function* () {
        const { children, link, parents, world } = setup;
        yield* link();
        yield* dispatchOrder(world, [
          JobFlow.job(world.parts, 'a', idOf('a')),
          JobFlow.job(world.parts, 'b', idOf('b')),
        ]);
        const { parent } = yield* awaitJob(world.parts, 'b', JobState.WAITING);
        parents.takeDown();
        yield* work(world);
        yield* awaitJob(world.parts, 'a', JobState.COMPLETED);
        yield* awaitJob(world.parts, 'b', JobState.COMPLETED);
        yield* Effect.sleep('100 millis');
        // Nobody has claimed what cannot be told, so nothing has to come round again.
        const reporters = yield* children.backend.getJobs(parent?.queue ?? '', JobState.WAITING, {
          offset: 0,
          limit: 5,
        });
        expect(reporters.map((job) => job.attemptsStarted)).toEqual([0, 0]);
        parents.restore();
        yield* awaitJob(world.orders, 'o', JobState.COMPLETED);
        expect(world.runs).toEqual({ a: 1, b: 1, o: 1 });
      }));

    test('adds the children again that had not ended when their store loses its data', (setup) =>
      Effect.gen(function* () {
        const { children, link, parents, standIns, world } = setup;
        yield* link();
        yield* dispatchOrder(world, [
          JobFlow.job(world.parts, 'a', idOf('a')),
          JobFlow.job(world.parts, 'b', idOf('b')),
        ]);
        yield* awaitJob(world.parts, 'a', JobState.WAITING);
        yield* awaitJob(world.parts, 'b', JobState.WAITING);
        // It has seen which store that is, and is done with sending: only then can it tell that the store is another one.
        yield* eventually(parents.backend.getState(standIns, 'peer', ['identity']), ([peer]) => peer !== undefined);
        yield* eventually(parents.backend.getCounts(standIns), ({ delayed }) => delayed === 2);
        const [, empty] = yield* buildStores(['memory', 'memory']);
        children.become(empty);
        expect(yield* world.parts.getCounts()).toEqual(NO_JOBS);
        yield* eventually(world.parts.getCounts(), (counts) => counts.waiting === 2);
        yield* work(world);
        yield* awaitJob(world.orders, 'o', JobState.COMPLETED);
        expect(world.runs).toEqual({ a: 1, b: 1, o: 1 });
      }));

    test('goes on for new flows when the store of the parents loses its data', (setup) =>
      Effect.gen(function* () {
        const { link, parents, world } = setup;
        yield* link({ ...NO_RECHECK, sweepMs: 60_000 });
        yield* dispatchOrder(world, [JobFlow.job(world.parts, 'a', idOf('a'))]);
        yield* awaitJob(world.parts, 'a', JobState.WAITING);
        const [empty] = yield* buildStores(['memory', 'memory']);
        parents.become(empty);
        yield* dispatchOrder(world, [JobFlow.job(world.parts, 'b', idOf('b'))]);
        const { parent } = yield* awaitJob(world.parts, 'b', JobState.WAITING);
        // Where a link that is started now will look for it.
        const [identity] = yield* empty.getState(reporterQueue('identity'), 'identity', ['identity']);
        expect(parent?.queue).toBe(reporterQueue(identity?.value ?? ''));
        yield* work(world);
        yield* awaitJob(world.orders, 'o', JobState.COMPLETED);
        expect(yield* world.parts.getCounts()).toEqual({ ...NO_JOBS, completed: 2 });
      }));

    test('reports again to a store of parents that went back in time', (setup) =>
      Effect.gen(function* () {
        const { link, parents, world } = setup;
        yield* link({ ...TIMING, recheckMs: 50, maxRecheckMs: 50 });
        const { orders, parts } = world;
        const prepared = yield* JobFlow.job(orders, 'order', {
          ...idOf('o'),
          children: [JobFlow.job(parts, 'a', idOf('a'))],
        }).prepare;
        const stored = toNewFlow('default', prepared);
        yield* parents.backend.addFlow(stored);
        yield* work(world);
        yield* awaitJob(orders, 'o', JobState.COMPLETED);
        // As it was before anything was sent, in a store that was restored.
        yield* orders.remove('o');
        yield* parents.backend.addFlow(stored);
        yield* awaitJob(orders, 'o', JobState.COMPLETED);
        expect(world.runs).toEqual({ a: 1, o: 2 });
      }));

    test('keeps a child that cannot be added from none of the others, and adds it once it can be', (setup) =>
      Effect.gen(function* () {
        const { children, link, world } = setup;
        const { addFlows } = children.original;
        children.override({
          addFlows: (flows, options) =>
            flows.some((flow) => flow.children.some(({ job }) => job.id === 'bad'))
              ? Effect.fail(new QueueBackendError({ message: 'too much for it' }))
              : addFlows(flows, options),
        });
        yield* dispatchOrder(
          world,
          ['a', 'bad', 'c'].map((id) => JobFlow.job(world.parts, id, idOf(id))),
        );
        yield* link(TIMING);
        yield* awaitJob(world.parts, 'a', JobState.WAITING);
        yield* awaitJob(world.parts, 'c', JobState.WAITING);
        children.restore();
        yield* awaitJob(world.parts, 'bad', JobState.WAITING);
      }));

    test('adds one of two children with one id that come at once, and refuses the other', (setup) =>
      Effect.gen(function* () {
        const { link, world } = setup;
        const { orders, parts } = world;
        const dispatch = (id: string) =>
          JobFlow.dispatch(
            JobFlow.job(orders, 'order', { ...idOf(id), children: [JobFlow.job(parts, id, idOf('same'))] }),
          );
        yield* dispatch('first');
        yield* dispatch('second');
        yield* link();
        yield* work(world);
        yield* eventually(orders.getCounts(), (counts) => counts.completed + counts.failed === 2, '10 seconds');
        const [added] = (yield* orders.getJobs(JobState.COMPLETED)).jobs;
        const [refused] = (yield* orders.getJobs(JobState.FAILED)).jobs;
        // It is the first, unless its delivery had to be tried again.
        expect([added?.id, refused?.id].toSorted()).toEqual(['first', 'second']);
        expect(refused?.failedReason).toContain(`a job with the id same on ${parts.name} exists already`);
        expect(world.runs).toEqual({ same: 1, [added?.id ?? '']: 1 });
      }));

    test('delivers each child and each outcome once with several links at it', (setup) =>
      Effect.gen(function* () {
        const { link, standIns, parents, world } = setup;
        const { orders, parts } = world;
        yield* Effect.all([link(TIMING), link(TIMING), link(TIMING)]);
        yield* work(world, (id) => (id.endsWith('7') ? 'broken' : undefined));
        yield* JobFlow.dispatchMany(
          Array.from({ length: 40 }, (_, i) =>
            JobFlow.job(orders, 'order', {
              ...idOf(`o${i}-`),
              children: [0, 1, 2].map((n) => JobFlow.job(parts, 'part', { ...idOf(`${n}-${i}`), onFailure: 'ignore' })),
            }),
          ),
        );
        yield* eventually(orders.getCounts(), (counts) => counts.completed === 40, '25 seconds');
        expect(Object.values(world.runs)).toEqual(Array.from({ length: 160 }, () => 1));
        const counts = yield* parents.backend.getCounts(standIns);
        // Those that failed are kept, for a retry.
        expect(counts).toEqual({ ...NO_JOBS, failed: 12 });
      }));

    test('asks little of the stores while there is nothing to do', ({ children, link, parents }) =>
      Effect.gen(function* () {
        yield* link({ ...NO_RECHECK, sweepMs: 60_000, blockMs: 500 });
        yield* Effect.sleep('300 millis');
        const before = parents.calls() + children.calls();
        yield* Effect.sleep('1 second');
        // Each of the four loops looks at the clock of the one store, and then for work in the other, every 500 ms.
        expect(parents.calls() + children.calls() - before).toBeLessThanOrEqual(4 * 2 * 3);
      }));

    test('ends in time though a store does not answer', ({ children, link, world }) =>
      Effect.gen(function* () {
        children.override({ addFlows: () => Effect.never });
        yield* dispatchOrder(world, [JobFlow.job(world.parts, 'a', idOf('a'))]);
        const running = yield* Effect.forkScoped(
          Effect.scoped(Effect.andThen(link({ ...NO_RECHECK, answerMs: 60_000 }), Effect.sleep('300 millis'))),
        );
        yield* Fiber.join(running).pipe(Effect.timeout('8 seconds'));
      }));
  });
}
