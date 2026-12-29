import { describe, expect, it } from '@effect/vitest';
import { Deferred, Effect, Exit, Fiber, Layer, Scope, Stream } from 'effect';
import type { Context } from 'effect';
import { LeaseLostError } from '../../src/relay/lease.relay.ts';
import type { RelayStore } from '../../src/relay/relay-store.service.ts';
import type { RelayEvent } from '../../src/relay/relay.type.ts';
import { cutProxy } from '../support/cut-proxy.util.ts';
import { runTest } from '../support/effect-test.util.ts';
import { eventually } from '../support/job-test.util.ts';
import { hasOneRedis } from '../support/redis.util.ts';
import {
  ALL_RELAY_STORES,
  collect,
  crash,
  makeRelay,
  Progress,
  REMOTE_RELAY_STORES,
  Status,
  STORE_URLS,
  uniqueNamespace,
} from '../support/relay-test.util.ts';

/** What was given, `r` in front of a retained value and the reason for a gap. */
function describeEvent(event: RelayEvent<unknown, unknown>): string {
  switch (event._tag) {
    case 'Message':
      return `${event.isRetained ? 'r:' : ''}${String(event.payload)}`;
    case 'Gap':
      return event.reason;
    case 'Unreadable':
      return 'unreadable';
  }
}

type PairOptions = {
  readonly resumeWindow: `${number} seconds`;
  readonly maxBacklog?: number;
  /** Of the subscriber's pool, if it is a Postgres client. */
  readonly maxConnections?: number;
};

for (const [store, remote] of Object.entries(REMOTE_RELAY_STORES)) {
  const local = ALL_RELAY_STORES[store]!;
  const url = STORE_URLS[store]!;

  /** A publisher, and a subscriber that reaches the store through `through`. */
  function pair(through: string, { maxConnections, ...options }: PairOptions) {
    return Effect.gen(function* () {
      const namespace = uniqueNamespace();
      const publisher = yield* makeRelay({ namespace, ...options });
      const context = yield* Layer.build(remote(through, maxConnections));
      const subscriber = yield* Effect.provideContext(
        makeRelay({ namespace, ...options }),
        context as Context.Context<RelayStore>,
      );
      return { namespace, publisher, subscriber };
    });
  }

  // They go through a proxy to one server.
  (!hasOneRedis && store !== 'postgres' ? describe.skip : describe.concurrent)(`Relay connection (${store})`, () => {
    it.live(
      'gets every message once, in order, over a connection that drops and comes back',
      () =>
        runTest(
          local,
          Effect.gen(function* () {
            const proxy = yield* cutProxy(url);
            const { publisher, subscriber } = yield* pair(proxy.url, { resumeWindow: '20 seconds' });
            const topic = Progress.with({ id: 1 });
            const stream = yield* subscriber.subscribe(topic, { bufferSize: 100_000 });
            const events = yield* collect(stream);
            let sent = 0;
            const publishing = Effect.gen(function* () {
              sent++;
              yield* publisher.publish(topic, sent);
              yield* Effect.sleep('1 millis');
            });
            for (let round = 0; round < 3; round++) {
              yield* Effect.repeat(publishing, { times: 50 });
              proxy.cut();
              yield* Effect.repeat(publishing, { times: 50 });
              proxy.restore();
              yield* Effect.repeat(publishing, { times: 50 });
            }
            yield* eventually(
              Effect.sync(() => events.length),
              (length) => length >= sent,
              '15 seconds',
            );
            expect(events).toEqual(Array.from({ length: sent }, (_, i) => i + 1));
          }),
        ),
      30_000,
    );

    it.live(
      'announces a gap after being away for too long, and then gives the current values that it missed',
      () =>
        runTest(
          local,
          Effect.gen(function* () {
            const proxy = yield* cutProxy(url);
            const { publisher, subscriber } = yield* pair(proxy.url, { resumeWindow: '1 seconds', maxBacklog: 100 });
            const events: Array<string> = [];
            const topicOf = (id: number) => Status.with({ id });
            yield* publisher.publish(topicOf(1), 'one');
            yield* publisher.publish(topicOf(2), 'two');
            const stream = yield* subscriber.subscribe(Status, { bufferSize: 100_000 });
            yield* Effect.forkScoped(
              Stream.runForEach(stream, (event) => Effect.sync(() => events.push(describeEvent(event)))),
            );
            yield* publisher.publish(topicOf(1), 'one again');
            yield* eventually(
              Effect.sync(() => events.length),
              (length) => length === 3,
            );
            proxy.cut();
            // More than the store keeps, on another topic, for longer than it keeps a process.
            yield* publisher.publish(topicOf(2), 'missed');
            for (let i = 0; i < 25; i++) {
              yield* Effect.forEach(
                Array.from({ length: 200 }, (_, n) => n),
                (n) => publisher.publish(Progress.with({ id: n }), n),
                { concurrency: 'unbounded' },
              );
              yield* Effect.sleep('60 millis');
            }
            proxy.restore();
            yield* eventually(
              Effect.sync(() => events.length),
              (length) => length >= 5,
              '15 seconds',
            );
            yield* publisher.publish(topicOf(1), 'live');
            yield* eventually(
              Effect.sync(() => events.at(-1)),
              (last) => last === 'live',
            );
            expect(events).toEqual(['r:one', 'r:two', 'one again', 'interrupted', 'r:missed', 'live']);
          }),
        ),
      30_000,
    );

    it.live(
      'replaces a connection that has gone silent, and misses nothing',
      () =>
        runTest(
          local,
          Effect.gen(function* () {
            const proxy = yield* cutProxy(url);
            const { publisher, subscriber } = yield* pair(proxy.url, { resumeWindow: '6 seconds' });
            const topic = Progress.with({ id: 1 });
            const events = yield* collect(yield* subscriber.subscribe(topic));
            yield* publisher.publish(topic, 1);
            yield* eventually(
              Effect.sync(() => events.length),
              (length) => length === 1,
            );
            // On Redis the last one is the one that reads. On Postgres it can be either.
            proxy.freeze(store === 'postgres' ? 'all' : 'last');
            yield* publisher.publish(topic, 2);
            yield* publisher.publish(topic, 3);
            yield* eventually(
              Effect.sync(() => events.length),
              (length) => length >= 3,
              '15 seconds',
            );
            expect(events).toEqual([1, 2, 3]);
          }),
        ),
      30_000,
    );

    it.live(
      'announces a gap when more was missed than the store keeps, and gives what it kept',
      () =>
        runTest(
          local,
          Effect.gen(function* () {
            const proxy = yield* cutProxy(url);
            const { publisher, subscriber } = yield* pair(proxy.url, { resumeWindow: '20 seconds', maxBacklog: 100 });
            const topic = Progress.with({ id: 1 });
            const events = yield* collect(yield* subscriber.subscribe(topic, { bufferSize: 100_000 }));
            yield* publisher.publish(topic, 0);
            yield* eventually(
              Effect.sync(() => events.length),
              (length) => length === 1,
            );
            proxy.cut();
            const last = 8_000;
            yield* Effect.forEach(
              Array.from({ length: last }, (_, i) => i + 1),
              (i) => publisher.publish(topic, i),
              { concurrency: 'unbounded', discard: true },
            );
            proxy.restore();
            yield* eventually(
              Effect.sync(() => events.at(-1)),
              (event) => event === last,
              '15 seconds',
            );
            const [first, gap, ...kept] = events;
            expect([first, gap]).toEqual([0, 'Gap']);
            expect(kept.length).toBeGreaterThanOrEqual(100);
            expect(kept.length).toBeLessThan(last);
            expect(kept).toEqual(Array.from(kept, (_, i) => last - kept.length + 1 + i));
          }),
        ),
      30_000,
    );

    for (const [how, fail] of [
      ['cut off', 'cut'],
      ['left without an answer', 'freeze'],
    ] as const) {
      it.live(
        `stops a holder that is ${how} before its lease goes to another`,
        () =>
          runTest(
            local,
            Effect.gen(function* () {
              const proxy = yield* cutProxy(url);
              // One is the publisher of the pair in name only: it waits for the lease on a connection that works.
              const { publisher: other, subscriber: holder } = yield* pair(proxy.url, { resumeWindow: '20 seconds' });
              // The store has the lease before the holder has its answer, which must not be lost.
              const isHeld = yield* Deferred.make<void>();
              let stoppedAt = Infinity;
              const work = yield* Effect.forkScoped(
                holder.withLease('one', { ttl: '2 seconds' }, () =>
                  Effect.onInterrupt(Effect.andThen(Deferred.succeed(isHeld, undefined), Effect.never), () =>
                    Effect.sync(() => {
                      stoppedAt = performance.now();
                    }),
                  ),
                ),
              );
              yield* Deferred.await(isHeld);
              const takeover = yield* Effect.forkScoped(
                Effect.map(other.lease('one', { wait: '15 seconds' }), () => performance.now()),
              );
              const failedAt = performance.now();
              if (fail === 'cut') {
                proxy.cut();
              } else {
                proxy.freeze('all');
              }
              const takenAt = yield* Fiber.join(takeover);
              expect(stoppedAt).toBeLessThan(takenAt);
              // It holds on for as long as it safely can, and no longer.
              expect(stoppedAt - failedAt).toBeGreaterThan(1_000);
              expect(stoppedAt - failedAt).toBeLessThan(2_000);
              proxy.cut();
              expect(yield* Effect.flip(Fiber.join(work))).toBeInstanceOf(LeaseLostError);
            }),
          ),
        30_000,
      );
    }

    it.live(
      'announces a gap when the store lost its data, and goes on',
      () =>
        runTest(
          local,
          Effect.gen(function* () {
            const { namespace, publisher, subscriber } = yield* pair(url, { resumeWindow: '1 seconds' });
            const topic = Progress.with({ id: 1 });
            const events = yield* collect(yield* subscriber.subscribe(topic));
            yield* publisher.publish(topic, 1);
            yield* eventually(
              Effect.sync(() => events.length),
              (length) => length === 1,
            );
            yield* crash(store, namespace);
            // What is published before the process noticed is gone, as the gap says.
            yield* eventually(
              Effect.sync(() => events.length),
              (length) => length === 2,
            );
            yield* publisher.publish(topic, 2);
            yield* eventually(
              Effect.sync(() => events.length),
              (length) => length === 3,
            );
            expect(events).toEqual([1, 'Gap', 2]);
          }),
        ),
      30_000,
    );

    it.live('uses one connection for any number of subscriptions, and gives it back', () =>
      runTest(
        local,
        Effect.gen(function* () {
          const proxy = yield* cutProxy(url);
          const { publisher, subscriber } = yield* pair(proxy.url, { resumeWindow: '20 seconds', maxConnections: 2 });
          yield* subscriber.publish(Progress.with({ id: 0 }), 0);
          const before = proxy.count();
          const scope = yield* Scope.make();
          const all = yield* Effect.forEach(
            Array.from({ length: 300 }, (_, i) => i),
            (i) => Scope.provide(subscriber.subscribe(Progress.with({ id: i })), scope),
            { concurrency: 100 },
          );
          yield* publisher.publish(Progress.with({ id: 299 }), 299);
          expect(yield* Stream.runHead(all[299]!)).toMatchObject({ value: { payload: 299 } });
          // The pool of the Postgres client is at its size, two, with one of them for everything else.
          expect(proxy.count()).toBeLessThanOrEqual(store === 'postgres' ? 2 : before + 1);
          yield* Scope.close(scope, Exit.void);
        }),
      ),
    );
  });
}
