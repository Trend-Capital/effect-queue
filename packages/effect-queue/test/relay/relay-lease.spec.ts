import { describe, expect, it } from '@effect/vitest';
import { Duration, Effect, Exit, Fiber, Scope } from 'effect';
import { LeaseHeldError, LeaseLostError } from '../../src/relay/lease.relay.ts';
import { RelayStore } from '../../src/relay/relay-store.service.ts';
import { startProcess } from '../support/child-process.util.ts';
import { runTest } from '../support/effect-test.util.ts';
import { eventually } from '../support/job-test.util.ts';
import {
  ALL_RELAY_STORES,
  loseLeases,
  makeRelay,
  Progress,
  Status,
  uniqueNamespace,
} from '../support/relay-test.util.ts';

/** The disk of a loaded machine sets the pace on Postgres. */
const TIMEOUT = 30_000;

for (const [store, layer] of Object.entries(ALL_RELAY_STORES)) {
  describe.concurrent(`Relay leases (${store})`, () => {
    const fleet = Effect.gen(function* () {
      const namespace = uniqueNamespace();
      const a = yield* makeRelay({ namespace, name: 'a' });
      const b = yield* makeRelay({ namespace, name: 'b' });
      return { a, b, namespace };
    });

    it.live(
      'gives a lease to one holder at a time, with a higher token each time',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const { a, b } = yield* fleet;
            const scope = yield* Scope.make();
            const first = yield* Scope.provide(a.lease('leader.of/all', { ttl: '10 seconds' }), scope);
            const error = yield* Effect.flip(Effect.scoped(b.lease('leader.of/all')));
            expect(error).toBeInstanceOf(LeaseHeldError);
            expect(error).toMatchObject({ lease: 'leader.of/all', holder: 'a' });
            if (error._tag === 'LeaseHeldError') {
              expect(error.expiresInMs).toBeGreaterThan(5_000);
              expect(error.expiresInMs).toBeLessThanOrEqual(10_000);
            }
            expect(yield* b.leases).toMatchObject([{ name: 'leader.of/all', holder: 'a', token: first.token }]);
            yield* first.check;
            yield* Effect.scoped(b.lease('another'));
            yield* Scope.close(scope, Exit.void);
            expect(yield* b.leases).toEqual([]);
            const second = yield* b.lease('leader.of/all');
            expect(second.token).toBeGreaterThan(first.token);
          }),
        ),
      TIMEOUT,
    );

    it.live(
      'never lets two in, and lets everybody in who waits',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const { a, b } = yield* fleet;
            let inside = 0;
            const tokens: Array<number> = [];
            yield* Effect.forEach(
              Array.from({ length: 30 }, (_, i) => (i % 2 === 0 ? a : b)),
              (relay) =>
                relay.withLease('one', { wait: Duration.infinity }, (lease) =>
                  Effect.gen(function* () {
                    inside++;
                    expect(inside).toBe(1);
                    tokens.push(lease.token);
                    yield* Effect.sleep('2 millis');
                    inside--;
                  }),
                ),
              { concurrency: 'unbounded', discard: true },
            ).pipe(Effect.timeout('10 seconds'));
            expect(tokens).toEqual(tokens.toSorted((x, y) => x - y));
            expect(new Set(tokens).size).toBe(30);
          }),
        ),
      TIMEOUT,
    );

    it.live(
      'releases when it is interrupted, and tells who waits at once',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const { a, b } = yield* fleet;
            const holder = yield* Effect.forkScoped(a.withLease('one', { ttl: '30 seconds' }, () => Effect.never));
            yield* Effect.repeat(b.leases, { until: (leases) => leases.length === 1 });
            const waiter = yield* Effect.forkScoped(b.lease('one', { wait: '20 seconds' }));
            yield* Effect.sleep('200 millis');
            yield* Fiber.interrupt(holder);
            const started = Date.now();
            yield* Fiber.join(waiter);
            expect(Date.now() - started).toBeLessThan(1_000);
          }),
        ),
      TIMEOUT,
    );

    it.live(
      'stops waiting in time, and leaves nothing behind when the wait is interrupted',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const { a, b } = yield* fleet;
            const scope = yield* Scope.make();
            yield* Scope.provide(a.lease('one'), scope);
            const started = Date.now();
            expect(yield* Effect.flip(Effect.scoped(b.lease('one', { wait: '300 millis' })))).toBeInstanceOf(
              LeaseHeldError,
            );
            expect(Date.now() - started).toBeGreaterThanOrEqual(295);
            const waiter = yield* Effect.forkScoped(Effect.scoped(b.lease('one', { wait: '1 minute' })));
            yield* Effect.sleep('100 millis');
            yield* Fiber.interrupt(waiter);
            yield* Scope.close(scope, Exit.void);
            yield* Effect.sleep('100 millis');
            expect(yield* a.leases).toEqual([]);
          }),
        ),
      TIMEOUT,
    );

    it.live(
      'takes back a lease that was granted to an attempt which was interrupted',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const { a } = yield* fleet;
            // Interrupted at 60 points of the way there, from before the question to after the answer.
            const attempts = yield* Effect.forEach(
              Array.from({ length: 60 }, (_, i) => i),
              (i) =>
                Effect.gen(function* () {
                  const attempt = yield* Effect.forkChild(
                    Effect.scoped(Effect.andThen(a.lease(`l${i}`), Effect.never)),
                  );
                  for (let step = 0; step < i; step++) {
                    yield* Effect.callback<void>((resume) => void setImmediate(() => resume(Effect.void)));
                  }
                  yield* Fiber.interrupt(attempt);
                }),
            );
            expect(attempts).toHaveLength(60);
            yield* eventually(a.leases, (leases) => leases.length === 0);
          }),
        ),
      TIMEOUT,
    );

    it.live(
      'keeps a lease for far longer than its time to live',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const { a, b } = yield* fleet;
            const lease = yield* a.lease('one', { ttl: '600 millis' });
            yield* Effect.sleep('2 seconds');
            expect(yield* Effect.flip(Effect.scoped(b.lease('one')))).toBeInstanceOf(LeaseHeldError);
            yield* lease.check;
          }),
        ),
      TIMEOUT,
    );

    it.live(
      'gives every new holder a higher token, however many ask while it changes hands',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const namespace = uniqueNamespace();
            const { acquireLease, releaseLease } = yield* RelayStore;
            const tokens: Array<number> = [];
            const contend = Effect.gen(function* () {
              const owner = crypto.randomUUID();
              const answer = yield* acquireLease(namespace, 'one', { owner, holder: undefined, ttlMs: 60_000 });
              if (answer._tag === 'Granted') {
                tokens.push(answer.token);
                yield* releaseLease(namespace, 'one', owner);
              }
            });
            yield* Effect.replicateEffect(Effect.repeat(contend, { until: () => tokens.length >= 300 }), 10, {
              concurrency: 'unbounded',
              discard: true,
            });
            expect(tokens).toEqual([...new Set(tokens)].toSorted((x, y) => x - y));
          }),
        ),
      TIMEOUT,
    );

    it.live(
      'is granted again to the same owner, whose answer may have been lost',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const relayStore = yield* RelayStore;
            const namespace = uniqueNamespace();
            const ask = (owner: string, ttlMs = 5_000) =>
              relayStore.acquireLease(namespace, 'one', { owner, holder: undefined, ttlMs });
            const first = yield* ask('x');
            expect(first._tag).toBe('Granted');
            expect(yield* ask('x', 200)).toEqual(first);
            expect(yield* ask('y')).toMatchObject({ _tag: 'Held', holder: undefined });
            yield* Effect.sleep('250 millis');
            expect(yield* relayStore.renewLease(namespace, 'one', 'x', 5_000)).toBe(false);
            const second = yield* ask('y');
            expect(second._tag === 'Granted' && first._tag === 'Granted' && second.token > first.token).toBe(true);
            expect(yield* relayStore.releaseLease(namespace, 'one', 'x')).toBe(false);
            expect(yield* relayStore.renewLease(namespace, 'one', 'y', 5_000)).toBe(true);
          }),
        ),
      TIMEOUT,
    );

    if (store === 'memory') {
      return;
    }

    it.live(
      'interrupts the work when the lease is lost to another',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const { a, b, namespace } = yield* fleet;
            const { releaseLease } = yield* RelayStore;
            let isInterrupted = false;
            const work = yield* Effect.forkScoped(
              a.withLease('one', { ttl: '900 millis' }, () =>
                Effect.onInterrupt(Effect.never, () =>
                  Effect.sync(() => {
                    isInterrupted = true;
                  }),
                ),
              ),
            );
            yield* Effect.repeat(b.leases, { until: (leases) => leases.length === 1 });
            // Nobody can release it without its owner's id, so it is taken away with everything else.
            expect(yield* releaseLease(namespace, 'one', 'somebody')).toBe(false);
            yield* loseLeases(store, namespace);
            expect(yield* Effect.flip(Fiber.join(work)).pipe(Effect.timeout('5 seconds'))).toBeInstanceOf(
              LeaseLostError,
            );
            expect(isInterrupted).toBe(true);
          }),
        ),
      TIMEOUT,
    );

    it.live(
      'passes to another process once the holder was killed and its time is over',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const { b, namespace } = yield* fleet;
            const holder = yield* startProcess('relay-process.entry.ts', [store, namespace, 'holder', '1500']);
            yield* holder.awaitLines(1);
            const waiter = yield* Effect.forkScoped(b.lease('leader', { wait: '10 seconds' }));
            yield* Effect.sleep('2 seconds');
            expect(waiter.pollUnsafe()).toBeUndefined();
            yield* holder.signal('SIGKILL');
            const started = Date.now();
            const { token } = yield* Fiber.join(waiter);
            const waited = Date.now() - started;
            // The last renewal was up to a third of the time to live before.
            expect(waited).toBeGreaterThan(900);
            expect(waited).toBeLessThan(2_500);
            expect(token).toBeGreaterThan((holder.lines[0] as [string, number])[1]);
          }),
        ),
      TIMEOUT,
    );

    it.live(
      'is lost to a process that was stopped for too long, which learns it as soon as it runs again',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const { b, namespace } = yield* fleet;
            const holder = yield* startProcess('relay-process.entry.ts', [store, namespace, 'holder', '1000']);
            yield* holder.awaitLines(1);
            yield* holder.signal('SIGSTOP');
            const { token } = yield* b.lease('leader', { wait: '10 seconds' });
            yield* Effect.sleep('300 millis');
            expect(holder.lines).toHaveLength(1);
            yield* holder.signal('SIGCONT');
            const started = Date.now();
            yield* holder.awaitLines(2);
            expect(Date.now() - started).toBeLessThan(1_000);
            expect(holder.lines.slice(1)).toEqual([['error', 'LeaseLostError']]);
            // It did not take the lease of its successor with it.
            expect(yield* b.leases).toMatchObject([{ holder: 'b', token }]);
          }),
        ),
      TIMEOUT,
    );

    it.live(
      'tells a subscriber that was stopped for too long, and gives it the current values',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const namespace = uniqueNamespace();
            const relay = yield* makeRelay({ namespace, maxBacklog: 100, resumeWindow: '1 second' });
            const child = yield* startProcess('relay-process.entry.ts', [store, namespace, 'subscriber']);
            yield* child.awaitLines(1);
            yield* relay.publish(Status.with({ id: 1 }), 'one');
            yield* child.awaitLines(2);
            yield* child.signal('SIGSTOP');
            yield* relay.publish(Status.with({ id: 1 }), 'two');
            yield* Effect.sleep('1500 millis');
            yield* Effect.forEach(
              Array.from({ length: 6_000 }, (_, i) => i),
              (i) => relay.publish(Progress.with({ id: i }), i),
              { concurrency: 'unbounded', discard: true },
            );
            yield* relay.publish(Status.with({ id: 2 }), 'three');
            yield* child.signal('SIGCONT');
            yield* child.awaitLines(store === 'postgres' ? 4 : 5);
            // Redis answered the read that was waiting with "two", and forgot the process after that. Postgres had sent all
            // of it to the socket, which kept it.
            expect(child.lines).toEqual([
              ['subscribed'],
              ['live', 'one'],
              ['live', 'two'],
              ...(store === 'postgres' ? [['live', 'three']] : [['Gap'], ['retained', 'three']]),
            ]);
          }),
        ),
      TIMEOUT,
    );
  });
}
