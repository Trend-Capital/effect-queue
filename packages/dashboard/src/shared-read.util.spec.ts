import { describe, expect, it } from '@effect/vitest';
import { Deferred, Effect, Exit, Fiber } from 'effect';
import { makeSharedReads } from './shared-read.util.ts';

describe('shared reads', () => {
  it.live('read a thing once for everyone who asks while it is read and shortly after', () =>
    Effect.gen(function* () {
      const reads = yield* makeSharedReads(60_000);
      const gate = yield* Deferred.make<void>();
      let count = 0;
      const effect = Effect.andThen(
        Deferred.await(gate),
        Effect.sync(() => ++count),
      );
      const asking = yield* Effect.forkChild(
        Effect.all(
          Array.from({ length: 50 }, () => reads.read('a', effect)),
          { concurrency: 'unbounded' },
        ),
      );
      yield* Effect.yieldNow;
      yield* Deferred.succeed(gate, undefined);
      expect(new Set(yield* Fiber.join(asking))).toEqual(new Set([1]));
      expect(yield* reads.read('a', effect)).toBe(1);
      expect(yield* reads.read('b', effect)).toBe(2);
      yield* reads.clear;
      expect(yield* reads.read('a', effect)).toBe(3);
    }).pipe(Effect.scoped),
  );

  it.live('share a failure too, so that a store in trouble is not asked by each', () =>
    Effect.gen(function* () {
      const reads = yield* makeSharedReads(60_000);
      let count = 0;
      const effect = Effect.failSync(() => ++count);
      expect(yield* Effect.flip(reads.read('a', effect))).toBe(1);
      expect(yield* Effect.flip(reads.read('a', effect))).toBe(1);
    }).pipe(Effect.scoped),
  );

  it.live('go on for the others when the first to ask hangs up', () =>
    Effect.gen(function* () {
      const reads = yield* makeSharedReads(60_000);
      const gate = yield* Deferred.make<void>();
      const effect = Effect.as(Deferred.await(gate), 'read');
      const first = yield* Effect.forkChild(reads.read('a', effect), { startImmediately: true });
      const second = yield* Effect.forkChild(reads.read('a', effect), { startImmediately: true });
      yield* Fiber.interrupt(first);
      yield* Deferred.succeed(gate, undefined);
      expect(yield* Fiber.join(second)).toBe('read');
    }).pipe(Effect.scoped),
  );

  it.live('go a few at a time', () =>
    Effect.gen(function* () {
      const reads = yield* makeSharedReads(60_000);
      let going = 0;
      let most = 0;
      const effect = Effect.gen(function* () {
        most = Math.max(most, ++going);
        yield* Effect.sleep('5 millis');
        going -= 1;
      });
      yield* Effect.forEach(
        Array.from({ length: 40 }, (_, i) => `${i}`),
        (key) => reads.read(key, effect),
        { concurrency: 'unbounded' },
      );
      expect(most).toBe(6);
    }).pipe(Effect.scoped),
  );

  it.live('end with the dashboard', () =>
    Effect.gen(function* () {
      const asking = yield* Effect.scoped(
        Effect.gen(function* () {
          const reads = yield* makeSharedReads(60_000);
          return yield* Effect.forkDetach(reads.read('a', Effect.never), { startImmediately: true });
        }),
      );
      expect(Exit.isFailure(yield* Fiber.await(asking))).toBe(true);
    }),
  );
});
