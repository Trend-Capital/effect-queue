import { describe, expect, it } from '@effect/vitest';
import { Effect, Exit, Fiber, Result, Schema, Scope, Stream } from 'effect';
import { Relay } from '../../src/relay/relay.service.ts';
import * as Topic from '../../src/relay/topic.definition.ts';
import { runTest } from '../support/effect-test.util.ts';
import { eventually } from '../support/job-test.util.ts';
import {
  ALL_RELAY_STORES,
  Anything,
  collect,
  makeRelay,
  Progress,
  Status,
  stored,
  uniqueNamespace,
} from '../support/relay-test.util.ts';

function until(events: ReadonlyArray<unknown>, count: number) {
  return eventually(
    Effect.sync(() => events.length),
    (length) => length >= count,
    '10 seconds',
  );
}

/** The disk of a loaded machine sets the pace on Postgres. */
const TIMEOUT = 30_000;

for (const [store, layer] of Object.entries(ALL_RELAY_STORES)) {
  describe(`Relay (${store})`, () => {
    /** Two processes of one namespace. */
    const fleet = Effect.gen(function* () {
      const namespace = uniqueNamespace();
      const a = yield* makeRelay({ namespace, name: 'a' });
      const b = yield* makeRelay({ namespace, name: 'b' });
      return { a, b, namespace };
    });

    it.live(
      'delivers a message to every subscriber in every process, typed',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const { a, b } = yield* fleet;
            const topic = Progress.with({ id: 'x.y/ä*' });
            const streams = [yield* a.subscribe(topic), yield* b.subscribe(topic), yield* b.subscribe(topic)];
            const other = yield* collect(yield* b.subscribe(Progress.with({ id: 'other' })));
            const before = Date.now();
            const id = yield* a.publish(topic, 42);
            for (const stream of streams) {
              const [message] = yield* stream.pipe(Stream.take(1), Stream.runCollect);
              expect(message).toMatchObject({
                _tag: 'Message',
                id,
                params: { id: 'x.y/ä*' },
                payload: 42,
                isRetained: false,
              });
              if (message?._tag === 'Message') {
                expect(Math.abs(message.publishedAt - before)).toBeLessThan(5_000);
              }
            }
            expect(other).toEqual([]);
          }),
        ),
      TIMEOUT,
    );

    it.live(
      'keeps namespaces apart',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const { a } = yield* fleet;
            const { b } = yield* fleet;
            const events = yield* collect(yield* b.subscribe(Anything));
            yield* a.publish(Progress.with({ id: 1 }), 1);
            yield* b.publish(Progress.with({ id: 1 }), 2);
            yield* until(events, 1);
            expect(events).toEqual([2]);
          }),
        ),
      TIMEOUT,
    );

    it.live(
      'matches open parameters to one segment and lists to one or more',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const { a, b } = yield* fleet;
            const Deep = Topic.make('jobs.{rest+}', { payload: Schema.Unknown });
            const Pair = Topic.make('{kind}.{id}', { payload: Schema.Unknown });
            const all = yield* collect(yield* b.subscribe(Anything));
            const deep = yield* b.subscribe(Deep);
            const pair = yield* collect(yield* b.subscribe(Pair));
            const progress = yield* collect(yield* b.subscribe(Progress));
            yield* a.publish(Pair.with({ kind: 'jobs', id: 7 }), 'two');
            yield* a.publish(Progress.with({ id: 7 }), 3);
            yield* a.publish(Deep.with({ rest: ['a', 'b', 'c'] }), 'four');
            yield* a.publish(Topic.make('jobs', { payload: Schema.String }), 'one');
            yield* until(all, 4);
            expect(all).toEqual(['two', 3, 'four', 'one']);
            expect(pair).toEqual(['two']);
            expect(progress).toEqual([3]);
            const found = yield* deep.pipe(Stream.take(3), Stream.runCollect);
            expect(found.map((event) => event._tag === 'Message' && event.params.rest)).toEqual([
              ['7'],
              ['7', 'progress'],
              ['a', 'b', 'c'],
            ]);
          }),
        ),
      TIMEOUT,
    );

    it.live(
      'delivers each topic in the order of publishing, whatever the size of the messages',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const { a, b } = yield* fleet;
            const Text = Topic.make('text', { payload: Schema.Struct({ n: Schema.Number, text: Schema.String }) });
            const stream = yield* b.subscribe(Text, { bufferSize: 10_000 });
            // Around and far above the 8,000 bytes that Postgres takes in a notification, also with characters of several bytes.
            const sizes = [0, 10, 3_000, 7_700, 7_860, 7_900, 8_000, 8_100, 300_000];
            const messages = Array.from({ length: 600 }, (_, n) => ({
              n,
              text: (n % 2 === 0 ? 'x' : '"ü\n😀\u0000').repeat(1).padEnd(sizes[n % (n < 30 ? 9 : 2)] ?? 0, 'yü'),
            }));
            yield* Effect.forkScoped(
              Effect.forEach(messages, (message) => a.publish(Text, message), { concurrency: 'unbounded' }),
            );
            const received = yield* stream.pipe(Stream.take(messages.length), Stream.runCollect);
            expect(received.map((event) => (event._tag === 'Message' ? event.payload : event))).toEqual(messages);
            const ids = received.map((event) => (event._tag === 'Message' ? event.id : 0));
            expect(ids).toEqual(ids.toSorted((x, y) => x - y));
            expect(new Set(ids).size).toBe(messages.length);
          }),
        ),
      TIMEOUT,
    );

    it.live(
      'gives a new subscriber the retained values and then what comes after them, without a gap or a duplicate',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const { a, b } = yield* fleet;
            const Count = Topic.make('count.{id}', { payload: Schema.Number, retain: '1 minute' });
            const topic = Count.with({ id: 'one' });
            let last = 0;
            yield* a.publish(topic, 1);
            const publisher = yield* Effect.forkScoped(
              Effect.forever(Effect.suspend(() => a.publish(topic, ++last + 1))),
            );
            for (let round = 0; round < 30; round++) {
              const open = round % 2 === 0 ? topic : Count;
              const events = yield* b.stream(open).pipe(Stream.take(20), Stream.runCollect);
              const numbers = events.map((event) => (event._tag === 'Message' ? event.payload : -1));
              const [first = 0] = numbers;
              expect(numbers).toEqual(Array.from({ length: 20 }, (_, i) => first + i));
              expect(events.map((event) => event._tag === 'Message' && event.isRetained)).toEqual([
                true,
                ...Array.from({ length: 19 }, () => false),
              ]);
            }
            yield* Fiber.interrupt(publisher);
          }),
        ),
      TIMEOUT,
    );

    it.live(
      'keeps retained values until they expire or are deleted',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const { a, b } = yield* fleet;
            const Short = Topic.make('short.{id}', { payload: Schema.String, retain: '300 millis' });
            yield* a.publish(Status.with({ id: 'w2' }), 'old');
            yield* a.publish(Status.with({ id: 'w2' }), 'busy');
            yield* a.publish(Status.with({ id: 'w1' }), 'idle');
            yield* a.publish(Short.with({ id: 1 }), 'gone soon');
            yield* a.publish(Progress.with({ id: 1 }), 1);
            const values = yield* b.getRetained(Status);
            expect(values.map(({ params, payload }) => [params.id, payload])).toEqual([
              ['w1', 'idle'],
              ['w2', 'busy'],
            ]);
            expect(yield* b.getRetained(Progress)).toEqual([]);
            yield* eventually(b.getRetained(Short), (found) => found.length === 0);
            expect(yield* collect(b.stream(Short))).toEqual([]);

            expect(yield* b.deleteRetained(Status.with({ id: 'w2' }))).toBe(true);
            expect(yield* b.deleteRetained(Status.with({ id: 'w2' }))).toBe(false);
            expect(yield* b.deleteRetained(Short.with({ id: 1 }))).toBe(false);
            const events = yield* collect(yield* b.subscribe(Status));
            yield* until(events, 1);
            expect(events).toEqual(['idle']);
          }),
        ),
      TIMEOUT,
    );

    it.live(
      'tells a slow subscriber how much it missed, and brings it up to date',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const { a, b } = yield* fleet;
            const slow = yield* b.subscribe(Status, { bufferSize: 3 });
            const fast = yield* collect(yield* b.subscribe(Status));
            for (let i = 0; i < 10; i++) {
              yield* a.publish(Status.with({ id: i % 5 }), `${i}`);
            }
            yield* until(fast, 10);
            expect(fast).toEqual(Array.from({ length: 10 }, (_, i) => `${i}`));
            const events = yield* slow.pipe(Stream.take(6), Stream.runCollect);
            expect(events[0]).toEqual({ _tag: 'Gap', reason: 'overflow', dropped: 7 });
            expect(
              events.slice(1).map((event) => event._tag === 'Message' && [event.payload, event.isRetained]),
            ).toEqual([
              ['7', false],
              ['8', false],
              ['9', false],
              ['5', true],
              ['6', true],
            ]);
          }),
        ),
      TIMEOUT,
    );

    it.live(
      'keeps its promises to slow subscribers that come and go under load',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const { a, b } = yield* fleet;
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
          }),
        ),
      TIMEOUT,
    );

    it.live(
      'reports a message that the schema does not take, and goes on',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const { a, b } = yield* fleet;
            const events = yield* collect(yield* b.subscribe(Progress));
            const Old = Topic.make('jobs.{id}.progress', { payload: Schema.String });
            yield* a.publish(Old.with({ id: 1 }), 'half');
            yield* a.publish(Progress.with({ id: 1 }), 50);
            yield* until(events, 2);
            expect(events).toEqual(['Unreadable', 50]);
          }),
        ),
      TIMEOUT,
    );

    it.live(
      'refuses what the store could not take',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const relay = yield* makeRelay({ namespace: uniqueNamespace(), maxMessageBytes: 10 });
            const Text = Topic.make('text.{id}', { payload: Schema.String });
            expect(yield* relay.publish(Text.with({ id: 1 }), 'üüüü')).toBeGreaterThan(0);
            expect((yield* Effect.flip(relay.publish(Text.with({ id: 1 }), 'üüüüü'))).message).toContain('12 bytes');
            const long = Text.with({ id: 'x'.repeat(600) });
            expect((yield* Effect.flip(relay.publish(long, ''))).message).toContain('Invalid topic');
            expect((yield* Effect.flip(relay.subscribe(long))).message).toContain('Invalid topic');
            const error = yield* Effect.flip(relay.publish(Progress.with({ id: 1 }), 'no' as never));
            expect(error._tag).toBe('SchemaError');
          }),
        ),
      TIMEOUT,
    );

    it.live(
      'leaves nothing behind after 1,000 subscriptions, and lists what each process listens to',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const { a, b } = yield* fleet;
            expect(yield* b.nodes).toEqual([]);
            const scope = yield* Scope.make();
            const held = yield* Scope.provide(b.subscribe(Status), scope);
            yield* Effect.forEach(
              Array.from({ length: 1_000 }, (_, i) => i),
              (i) =>
                Effect.scoped(
                  Effect.gen(function* () {
                    const topic = Progress.with({ id: i % 200 });
                    const stream = yield* b.subscribe(i % 3 === 0 ? Progress : topic);
                    yield* a.publish(topic, i);
                    yield* stream.pipe(
                      Stream.filter((event) => event._tag === 'Message' && event.payload === i),
                      Stream.runHead,
                    );
                  }),
                ),
              { concurrency: 50 },
            );
            const nodes = yield* eventually(b.nodes, ([node]) => node?.patterns.length === 1);
            expect(nodes).toMatchObject([{ name: 'b', patterns: ['workers.*.status'] }]);
            yield* Scope.close(scope, Exit.void);
            expect(yield* Stream.runCollect(held)).toEqual([]);
            yield* eventually(b.nodes, ([node]) => (node?.patterns.length ?? 0) === 0);
          }),
        ),
      TIMEOUT,
    );

    it.live(
      'ends its streams and refuses to publish once it is closed',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const namespace = uniqueNamespace();
            const scope = yield* Scope.make();
            const relay = yield* Scope.provide(makeRelay({ namespace }), scope);
            const watcher = yield* makeRelay({ namespace });
            const stream = yield* relay.subscribe(Progress);
            const fiber = yield* Effect.forkScoped(Stream.runCollect(stream));
            expect(yield* watcher.nodes).toHaveLength(1);
            yield* Scope.close(scope, Exit.void);
            expect(yield* Fiber.join(fiber)).toEqual([]);
            expect(yield* watcher.nodes).toEqual([]);
            const result = yield* Effect.result(relay.publish(Progress.with({ id: 1 }), 1));
            expect(Result.isFailure(result) && result.failure.message).toBe('The relay is closed');
          }),
        ),
      TIMEOUT,
    );

    if (store === 'memory') {
      return;
    }

    it.live(
      'takes away everything of a process and of its topics, but for a counter and what may still be asked for',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const namespace = uniqueNamespace();
            const Short = Topic.make('short.{id}', { payload: Schema.String, retain: '100 millis' });
            yield* Effect.scoped(
              Effect.gen(function* () {
                const relay = yield* makeRelay({ namespace });
                yield* Effect.asVoid(relay.subscribe(Anything));
                yield* Effect.asVoid(relay.subscribe(Progress.with({ id: 1 })));
                yield* relay.lease('one');
                for (let i = 0; i < 20; i++) {
                  yield* relay.publish(Short.with({ id: i }), 'x');
                }
              }),
            );
            const kept = store === 'postgres' ? ['counter', 'message', 'retained'] : ['id'];
            expect(yield* eventually(stored(store, namespace), (found) => found.length <= kept.length)).toEqual(kept);
          }),
        ),
    );
  });
}

describe('Relay.layer', () => {
  it('refuses options that make no sense', () => {
    for (const [options, reason] of [
      [{ namespace: 'a.b' }, 'namespace'],
      [{ namespace: '' }, 'namespace'],
      [{ resumeWindow: '10 millis' }, 'resumeWindow'],
      [{ resumeWindow: 'Infinity' }, 'resumeWindow'],
      [{ maxBacklog: 0 }, 'maxBacklog'],
      [{ maxMessageBytes: 1.5 }, 'maxMessageBytes'],
    ] as const) {
      expect(() => Relay.layer(options)).toThrow(`Relay: ${reason} must be`);
    }
  });
});
