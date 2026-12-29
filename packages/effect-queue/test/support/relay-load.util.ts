import { expect } from '@effect/vitest';
import { Effect, Fiber, Schema, Stream } from 'effect';
import type { RelayShape } from '../../src/relay/relay.service.ts';
import * as Topic from '../../src/relay/topic.definition.ts';

/**
 * Publishes from `a` while subscribers with small buffers come and go on `b`, and checks what each of them is promised: no
 * message twice or late, none missing without a gap, and in the end the current value of every retained topic.
 */
export function slowSubscribers(a: RelayShape, b: RelayShape) {
  return Effect.gen(function* () {
    const Any = Topic.make('{kind}.{id}', { payload: Schema.Number });
    const Kept = Topic.make('kept.{id}', { payload: Schema.Number, retain: '1 minute' });
    const Plain = Topic.make('plain.{id}', { payload: Schema.Number });
    const total = 4_000;
    const isKept = (n: number) => n % 3 === 0;
    const topicOf = (n: number) => (isKept(n) ? `kept.${n % 7}` : `plain.${n % 7}`);
    /** The last message of each retained topic up to `n`. */
    const currentAt = (n: number) => {
      const found = new Map<string, number>();
      for (let i = 1; i <= n; i++) {
        if (isKept(i)) {
          found.set(topicOf(i), i);
        }
      }
      return found;
    };
    const publishing = yield* Effect.forkScoped(
      Effect.forEach(
        Array.from({ length: total }, (_, i) => i + 1),
        (n) => a.publish((isKept(n) ? Kept : Plain).with({ id: n % 7 }), n),
        { concurrency: 40, discard: true },
      ),
    );

    const subscriber = (seed: number) =>
      Effect.gen(function* () {
        const stream = yield* b.subscribe(Any, { bufferSize: 5 + seed * 20 });
        const seen = new Map<string, number>();
        let last: number | undefined;
        let hasGap = false;
        let gaps = 0;
        yield* stream.pipe(
          Stream.tap(() => (Math.random() < 0.02 ? Effect.sleep('2 millis') : Effect.void)),
          Stream.runForEachWhile((event) =>
            Effect.sync(() => {
              if (event._tag !== 'Message') {
                expect(event._tag).toBe('Gap');
                hasGap = true;
                gaps++;
                return true;
              }
              const { isRetained, payload, topic } = event;
              expect(topic).toBe(topicOf(payload));
              expect(payload).toBeGreaterThan(seen.get(topic) ?? 0);
              seen.set(topic, payload);
              if (!isRetained) {
                if (last === undefined && !hasGap) {
                  // The first live message comes right after the values that were current before it.
                  const before = currentAt(payload - 1);
                  seen.delete(topic);
                  for (const [name, value] of before) {
                    expect(name === topic ? value < payload : seen.get(name) === value).toBe(true);
                  }
                  seen.set(topic, payload);
                } else if (!hasGap) {
                  expect(payload).toBe((last ?? 0) + 1);
                }
                expect(payload).toBeGreaterThan(last ?? 0);
                last = payload;
                hasGap = false;
              }
              return [...currentAt(total)].some(([name, value]) => seen.get(name) !== value);
            }),
          ),
          Effect.timeout('20 seconds'),
        );
        return gaps;
      }).pipe(Effect.scoped);

    const gaps = yield* Effect.forEach(
      Array.from({ length: 24 }, (_, i) => i),
      (i) => Effect.andThen(Effect.sleep(i * 5), subscriber(i % 6)),
      { concurrency: 'unbounded' },
    );
    yield* Fiber.join(publishing);
    expect(Math.max(...gaps)).toBeGreaterThan(0);
  });
}
