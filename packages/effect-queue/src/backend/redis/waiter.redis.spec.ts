import { describe, expect, it } from '@effect/vitest';
import { Effect, Exit, Fiber, Scope } from 'effect';
import type { Redis } from 'effect/persistence';
import { TestClock } from 'effect/testing';
import type { RedisInternals } from './internal.redis.ts';
import { makeWaiter } from './waiter.redis.ts';

/** A client whose reserved connections open after 100 ms, and whose `BLPOP` has no answer but to its timeout. */
function makeClient(isCluster: boolean) {
  const state = { reserved: 0, calls: [] as Array<ReadonlyArray<string>>, tokens: new Set<string>() };
  const send = (command: string, ...args: ReadonlyArray<string>) =>
    Effect.suspend((): Effect.Effect<unknown> => {
      if (command !== 'BLPOP') {
        return Effect.sleep('100 millis');
      }
      state.calls.push(args);
      const key = args.find((arg) => state.tokens.delete(arg));
      return key === undefined
        ? Effect.as(Effect.sleep(Number(args.at(-1)) * 1_000), null)
        : Effect.succeed([key, '1']);
    });
  const redis = {
    eval: () => (key: string) => Effect.sync(() => void state.tokens.add(key)),
    reserve: Effect.acquireRelease(
      Effect.sync(() => {
        state.reserved++;
        return { send };
      }),
      () => Effect.sync(() => state.reserved--),
    ),
  } as unknown as Redis.Redis['Service'];
  const internals = { isCluster, redis, prefixOf: (queue: string) => `{${queue}}:` } as unknown as RedisInternals;
  return { state, waiter: makeWaiter(internals, () => Effect.void) };
}

describe('the connections of idle workers', () => {
  it.effect('wait for a queue too that joins them while they open', () => {
    const { state, waiter } = makeClient(false);
    return Effect.gen(function* () {
      state.tokens.add('{e}:marker');
      const wait = (queue: string) => Effect.flatMap(waiter(queue), (own) => Effect.forkChild(own.await(10_000)));
      const others = yield* Effect.forEach(['a', 'b', 'c', 'd'], wait);
      yield* TestClock.adjust('50 millis');
      const last = yield* wait('e');
      yield* TestClock.adjust('200 millis');
      expect(state.reserved).toBe(4);
      expect(last.pollUnsafe()).toEqual(Exit.void);
      yield* Effect.forEach(others, Fiber.interrupt);
    }).pipe(Effect.scoped);
  });

  it.effect('are given back on a cluster once no worker of their slot is left', () => {
    const { state, waiter } = makeClient(true);
    return Effect.gen(function* () {
      const lasting = yield* waiter('lasting');
      yield* Effect.forkChild(Effect.forever(lasting.await(1_000)));
      for (let i = 0; i < 12; i++) {
        const scope = yield* Scope.make();
        const passing = yield* Scope.provide(waiter(`passing-${i}`), scope);
        const wait = yield* Effect.forkChild(passing.await(1_000));
        yield* TestClock.adjust('2 seconds');
        yield* Fiber.join(wait);
        yield* Scope.close(scope, Exit.void);
      }
      expect(state.reserved).toBe(1);
    }).pipe(Effect.scoped);
  });
});
