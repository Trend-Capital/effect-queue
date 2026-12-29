import { describe, expect, it } from '@effect/vitest';
import { Context, Effect, Layer, Random } from 'effect';
import { standInQueue } from '../../src/backend/link.util.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { JobFlow } from '../../src/index.ts';
import { deliverFlows } from '../../src/link/delivery.link.ts';
import { startProcess } from '../support/child-process.util.ts';
import { cutProxy } from '../support/cut-proxy.util.ts';
import { eventually, NO_JOBS } from '../support/job-test.util.ts';
import { newPrefix, ownStore } from '../support/link-test.util.ts';
import type { StoreKind } from '../support/link-test.util.ts';
import { idOf, inWorld, makeWorld, TIMING, work } from '../support/link-world.util.ts';
import type { World } from '../support/link-world.util.ts';
import { POSTGRES_URL } from '../support/postgres.util.ts';
import { REDIS_URL } from '../support/redis.util.ts';

const PAIRS: ReadonlyArray<readonly [Exclude<StoreKind, 'memory'>, Exclude<StoreKind, 'memory'>]> = [
  ['postgres', 'redis'],
  ['redis', 'postgres'],
];
const URLS = { postgres: POSTGRES_URL, redis: REDIS_URL };

const FLOWS = 200;
const TROUBLE = '6 seconds';

/** Dispatches flows all through the trouble, each with a child that completes and one that fails. */
const dispatchAll = ({ orders, parts }: World) =>
  Effect.forEach(
    Array.from({ length: FLOWS }, (_, i) => i),
    (i) =>
      JobFlow.dispatch(
        JobFlow.job(orders, 'order', {
          ...idOf(`order-${i}`),
          children: [
            JobFlow.job(parts, 'good', idOf(`good-${i}`)),
            JobFlow.job(parts, 'bad', { ...idOf(`bad-${i}`), onFailure: 'ignore' }),
          ],
        }),
      ).pipe(Effect.andThen(Effect.sleep('20 millis'))),
    { discard: true },
  );

/** Everything ran once, and there is nothing left to do between the stores. */
const checkAll = (world: World) =>
  Effect.gen(function* () {
    yield* eventually(world.orders.getCounts(), (counts) => counts.completed === FLOWS, '30 seconds');
    expect(Object.values(world.runs)).toEqual(Array.from({ length: 3 * FLOWS }, () => 1));
    const parents = yield* QueueBackend;
    expect(yield* parents.getCounts(standInQueue(world.name))).toEqual({ ...NO_JOBS, failed: FLOWS });
  });

for (const [parentKind, childKind] of PAIRS) {
  describe(`flows from ${parentKind} to ${childKind}`, () => {
    const setUp = Effect.gen(function* () {
      const prefixes = [newPrefix(), newPrefix()] as const;
      const parents = Context.get(yield* Layer.build(ownStore(parentKind, { prefix: prefixes[0] })), QueueBackend);
      const children = Context.get(yield* Layer.build(ownStore(childKind, { prefix: prefixes[1] })), QueueBackend);
      return { prefixes, world: makeWorld(parents, children) };
    });
    const failBad = (id: string) => (id.startsWith('bad') ? 'broken' : undefined);

    it.live(
      'reach their end once while the processes that link the stores are killed and stopped all the time',
      () =>
        Effect.gen(function* () {
          const { prefixes, world } = yield* setUp;
          const args = [parentKind, prefixes[0], childKind, prefixes[1], world.name];
          let kills = 0;
          /** A place for a process, in which one follows the other. Some are only stopped, for longer than a lock lasts. */
          const place = Effect.scoped(
            Effect.gen(function* () {
              const link = yield* startProcess('link-process.entry.ts', args);
              yield* link.awaitLines(1);
              yield* Effect.sleep(yield* Random.nextIntBetween(20, 400));
              yield* link.signal('SIGSTOP');
              yield* Effect.sleep(yield* Random.nextIntBetween(0, 500));
              yield* link.signal('SIGCONT');
              yield* Effect.sleep(yield* Random.nextIntBetween(0, 200));
              kills += 1;
            }),
          ).pipe(Effect.forever);
          yield* inWorld(
            world,
            Effect.gen(function* () {
              yield* work(world, failBad);
              yield* Effect.all(
                [
                  dispatchAll(world),
                  Effect.timeoutOption(Effect.all([place, place, place], { concurrency: 3 }), TROUBLE),
                ],
                {
                  concurrency: 2,
                },
              );
              expect(kills).toBeGreaterThan(10);
              yield* startProcess('link-process.entry.ts', args);
              yield* checkAll(world);
            }),
          );
        }).pipe(Effect.scoped) as Effect.Effect<void, unknown>,
      60_000,
    );

    it.live(
      'reach their end once while the connections of the link are cut all the time',
      () =>
        Effect.gen(function* () {
          const { prefixes, world } = yield* setUp;
          const proxies = yield* Effect.all([cutProxy(URLS[parentKind]), cutProxy(URLS[childKind])]);
          const reached = yield* Effect.forEach([parentKind, childKind] as const, (kind, i) =>
            Effect.map(
              Layer.build(ownStore(kind, { prefix: prefixes[i], url: proxies[i]?.url, isShared: true })),
              (context) => [i === 0 ? 'default' : world.name, Context.get(context, QueueBackend)] as const,
            ),
          );
          yield* deliverFlows(new Map(reached), TIMING);
          const trouble = Effect.gen(function* () {
            const proxy = proxies[yield* Random.nextIntBetween(0, 1)];
            yield* Effect.sleep(yield* Random.nextIntBetween(20, 300));
            proxy?.cut();
            yield* Effect.sleep(yield* Random.nextIntBetween(0, 100));
            proxy?.restore();
          }).pipe(
            Effect.forever,
            Effect.timeoutOption(TROUBLE),
            // It may have ended in the middle of a cut.
            Effect.andThen(Effect.sync(() => proxies.forEach(({ restore }) => restore()))),
          );
          yield* inWorld(
            world,
            Effect.gen(function* () {
              yield* work(world, failBad);
              yield* Effect.all([dispatchAll(world), trouble], { concurrency: 2 });
              yield* checkAll(world);
            }),
          );
        }).pipe(Effect.scoped) as Effect.Effect<void, unknown>,
      60_000,
    );
  });
}
