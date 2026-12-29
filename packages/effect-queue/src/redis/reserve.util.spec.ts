import { describe, expect, it } from '@effect/vitest';
import { Deferred, Effect, Fiber, Logger } from 'effect';
import type { Redis } from 'effect/persistence';
import { TestClock } from 'effect/testing';
import { reserveConnection } from './reserve.util.ts';

const CONNECTION = {} as Redis.Connection;

describe('reserveConnection', () => {
  it.effect('warns once when no connection is left, and goes on waiting for one', () =>
    Effect.gen(function* () {
      const lines: Array<unknown> = [];
      const isFree = yield* Deferred.make<Redis.Connection>();
      const redis = { reserve: Deferred.await(isFree) } as unknown as Redis.Redis['Service'];
      const logger = Logger.make(({ message }) => lines.push(message));
      const fiber = yield* Effect.forkChild(
        Effect.scoped(reserveConnection(redis)).pipe(Effect.provide(Logger.layer([logger]))),
      );
      yield* TestClock.adjust('4 seconds');
      expect(lines).toEqual([]);
      yield* TestClock.adjust('1 minute');
      expect(lines).toEqual([[expect.stringContaining('maxConnections')]]);
      yield* Deferred.succeed(isFree, CONNECTION);
      expect(yield* Fiber.join(fiber)).toBe(CONNECTION);
    }),
  );
});
