import { describe, expect, it } from '@effect/vitest';
import { Cause, Deferred, Effect, Exit, Fiber, Option } from 'effect';
import { TestClock } from 'effect/testing';
import { makeGather } from './gather.util.ts';

/** A store that notes what is sent together, and answers when it is told to. */
function makeStore(isStuck: (items: ReadonlyArray<string>) => boolean = () => false) {
  const sent: Array<ReadonlyArray<string>> = [];
  const gate = Deferred.makeUnsafe<void>();
  const undone: Array<ReadonlyArray<string>> = [];
  const gather = makeGather<string, string, string>({
    send: (_, items) =>
      Effect.gen(function* () {
        sent.push(items);
        if (isStuck(items)) {
          yield* Effect.onInterrupt(Deferred.await(gate), () => Effect.sync(() => undone.push(items)));
        }
        if (items.includes('bad')) {
          return yield* Effect.fail('refused');
        }
        if (items.includes('lost')) {
          return yield* Effect.fail('no answer');
        }
        return items.map((item) => `${item}!`);
      }),
    isRefused: (cause) => Option.getOrUndefined(Cause.findErrorOption(cause)) === 'refused',
    sizeOf: (item) => item.length,
  });
  const all = (items: ReadonlyArray<string>, key = 'q') =>
    Effect.forEach(items, (item) => Effect.exit(gather(key, item)), { concurrency: 'unbounded' });
  return { all, gate, gather, sent, undone };
}

const turns = Effect.forEach(Array.from({ length: 10 }), () => Effect.yieldNow, { discard: true });

describe('makeGather', () => {
  it.effect('sends calls of the same time together, and gives each its own answer', () =>
    Effect.gen(function* () {
      const { all, sent } = makeStore();
      expect(yield* all(['a', 'b', 'c'])).toEqual([Exit.succeed('a!'), Exit.succeed('b!'), Exit.succeed('c!')]);
      expect(sent).toEqual([['a', 'b', 'c']]);
    }),
  );

  it.effect('keeps keys apart', () =>
    Effect.gen(function* () {
      const { all, sent } = makeStore();
      yield* Effect.all([all(['a'], 'one'), all(['b'], 'two')], { concurrency: 'unbounded' });
      expect(sent).toEqual([['a'], ['b']]);
    }),
  );

  it.effect('splits what is too much for one statement', () =>
    Effect.gen(function* () {
      const { all, sent } = makeStore();
      yield* all(Array.from({ length: 1_100 }, String));
      expect(sent.map((items) => items.length)).toEqual([500, 500, 100]);
      sent.length = 0;
      yield* all(['a'.repeat(700_000), 'b'.repeat(700_000), 'c'.repeat(2_000_000), 'd']);
      expect(sent.map((items) => items.map((item) => item[0]))).toEqual([['a'], ['b'], ['c'], ['d']]);
    }),
  );

  it.effect('sends one by one what is refused together', () =>
    Effect.gen(function* () {
      const { all, sent } = makeStore();
      expect(yield* all(['a', 'bad', 'c'])).toEqual([Exit.succeed('a!'), Exit.fail('refused'), Exit.succeed('c!')]);
      expect(sent).toEqual([['a', 'bad', 'c'], ['a'], ['bad'], ['c']]);
    }),
  );

  it.effect('sends nothing twice that may have been stored', () =>
    Effect.gen(function* () {
      const { all, sent } = makeStore();
      expect(yield* all(['a', 'lost'])).toEqual([Exit.fail('no answer'), Exit.fail('no answer')]);
      expect(sent).toEqual([['a', 'lost']]);
    }),
  );

  it.effect('gathers behind two statements, and goes past them when they are stuck', () =>
    Effect.gen(function* () {
      const { all, gate, gather, sent } = makeStore((items) => items.some((item) => item.startsWith('stuck')));
      const first = yield* Effect.forkChild(gather('q', 'stuck-1'), { startImmediately: true });
      yield* turns;
      const second = yield* Effect.forkChild(gather('q', 'stuck-2'), { startImmediately: true });
      yield* turns;
      const others = yield* Effect.forkChild(all(['a', 'b']), { startImmediately: true });
      yield* turns;
      expect(sent).toEqual([['stuck-1'], ['stuck-2']]);
      yield* TestClock.adjust(20);
      expect(yield* Fiber.join(others)).toEqual([Exit.succeed('a!'), Exit.succeed('b!')]);
      expect(sent).toEqual([['stuck-1'], ['stuck-2'], ['a', 'b']]);
      yield* Deferred.succeed(gate, undefined);
      expect([yield* Fiber.join(first), yield* Fiber.join(second)]).toEqual(['stuck-1!', 'stuck-2!']);
      expect(yield* all(['c'])).toEqual([Exit.succeed('c!')]);
    }),
  );

  it.effect('stops a statement once nobody waits for it any more', () =>
    Effect.gen(function* () {
      const { gather, undone } = makeStore(() => true);
      const fibers = yield* Effect.forEach(['a', 'b'], (item) =>
        Effect.forkChild(gather('q', item), { startImmediately: true }),
      );
      yield* turns;
      const [a, b] = fibers;
      yield* a === undefined ? Effect.void : Fiber.interrupt(a);
      yield* turns;
      expect(undone).toEqual([]);
      yield* b === undefined ? Effect.void : Fiber.interrupt(b);
      yield* turns;
      expect(undone).toEqual([['a', 'b']]);
    }),
  );

  it.effect('does not send a call that was interrupted before', () =>
    Effect.gen(function* () {
      const { gather, sent } = makeStore();
      const fiber = yield* Effect.forkChild(gather('q', 'a'), { startImmediately: true });
      const other = yield* Effect.forkChild(gather('q', 'b'), { startImmediately: true });
      fiber.interruptUnsafe();
      yield* Fiber.join(other);
      expect(sent).toEqual([['b']]);
    }),
  );
});
