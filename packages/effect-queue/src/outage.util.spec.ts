import { describe, expect, it } from '@effect/vitest';
import { Effect, Logger, References } from 'effect';
import { TestClock } from 'effect/testing';
import { storeCaller } from './outage.util.ts';

/** Runs `body` and gives what it logs above `Debug`. */
const linesOf = (body: Effect.Effect<void>) =>
  Effect.gen(function* () {
    const lines: Array<string> = [];
    const logger = Logger.make(({ logLevel, message }) => {
      if (logLevel !== 'Debug') {
        lines.push(`${logLevel} ${String(Array.isArray(message) ? message[0] : message)}`);
      }
    });
    yield* body.pipe(
      Effect.provide(Logger.layer([logger])),
      Effect.provideService(References.MinimumLogLevel, 'Debug'),
    );
    return lines;
  });

describe('storeCaller', () => {
  it.effect('logs one error for an outage that callers notice first who only call now and then', () =>
    Effect.gen(function* () {
      const store = {};
      const sometimes = Array.from({ length: 5 }, () => storeCaller(store, { isSteady: false }));
      const always = storeCaller(store, { isSteady: true });
      const lines = yield* linesOf(
        Effect.gen(function* () {
          for (const outage of [1, 2]) {
            for (const [index, caller] of sometimes.entries()) {
              yield* caller.failed(`call ${index} of outage ${outage}`, 'down');
            }
            yield* always.failed('steady call', 'down');
            yield* always.worked;
          }
        }),
      );
      expect(lines).toEqual([
        'Error call 0 of outage 1',
        'Info The store answers again',
        'Error call 0 of outage 2',
        'Info The store answers again',
      ]);
    }),
  );

  it.effect('logs the first error after warnings', () =>
    Effect.gen(function* () {
      const store = {};
      const beats = Array.from({ length: 3 }, () => storeCaller(store, { isSteady: false, level: 'Warn' }));
      const always = storeCaller(store, { isSteady: true });
      const lines = yield* linesOf(
        Effect.gen(function* () {
          for (const beat of beats) {
            yield* beat.failed('beat', 'down');
          }
          yield* always.failed('steady call', 'down');
          yield* always.worked;
        }),
      );
      expect(lines).toEqual(['Warn beat', 'Error steady call', 'Info The store answers again']);
    }),
  );

  it.effect('logs an outage although one who made a single call once saw another', () =>
    Effect.gen(function* () {
      const store = {};
      const once = storeCaller(store, { isSteady: false });
      const always = storeCaller(store, { isSteady: true });
      const lines = yield* linesOf(
        Effect.gen(function* () {
          yield* once.failed('single call', 'down');
          yield* TestClock.adjust('30 seconds');
          yield* always.failed('steady call', 'down');
        }),
      );
      expect(lines).toEqual(['Error single call', 'Error steady call']);
    }),
  );
});
