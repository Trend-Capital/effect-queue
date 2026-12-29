import { describe, expect, it } from '@effect/vitest';
import { Effect, Exit, Fiber, Layer, Logger, Scope } from 'effect';
import { Redis } from 'effect/persistence';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { Waiter } from '../../src/backend/queue-backend.service.ts';
import { claim, newJob } from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { eventually } from '../support/job-test.util.ts';
import { keyPrefix, REDIS_CLIENTS, redisBackend } from '../support/redis.util.ts';
import { timed } from '../support/worker-test.util.ts';

/** What a client's connections are doing. */
type Connections = {
  reserved: number;
  /** The arguments of the blocking calls under way. */
  readonly blocked: Set<ReadonlyArray<string>>;
};

/** Queues that can share a connection. On a cluster those are the ones of a hash slot, which these names give them. */
function queuesTogether(count: number): ReadonlyArray<string> {
  const first = uniqueQueueName('waiter');
  return Array.from({ length: count }, (_, i) => `${first}-${i}`);
}

/** The client with the connections that are reserved from it counted, and none of them given out while `isEmpty`. */
function watched(client: Layer.Layer<Redis.Redis, unknown>, connections: Connections, isEmpty = () => false) {
  return Layer.effect(
    Redis.Redis,
    Effect.map(Effect.service(Redis.Redis), (redis) => ({
      ...redis,
      reserve: Effect.gen(function* () {
        if (isEmpty()) {
          return yield* Effect.never;
        }
        const connection = yield* redis.reserve;
        connections.reserved++;
        yield* Effect.addFinalizer(() => Effect.sync(() => connections.reserved--));
        return {
          ...connection,
          send: <A>(command: string, ...args: ReadonlyArray<string>) =>
            Effect.acquireUseRelease(
              Effect.sync(() => connections.blocked.add(args)),
              () => connection.send<A>(command, ...args),
              () => Effect.sync(() => connections.blocked.delete(args)),
            ),
        };
      }),
    })),
  ).pipe(Layer.provide(client));
}

for (const [clientName, clientOf] of Object.entries(REDIS_CLIENTS)) {
  describe(`waiting for work over ${clientName}`, () => {
    const add = (queue: string, id: string) =>
      Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.add(queue, [newJob(id)]));

    function test(
      title: string,
      body: (connections: Connections) => Effect.Effect<void, unknown, QueueBackend | Redis.Redis | Scope.Scope>,
    ) {
      const connections: Connections = { reserved: 0, blocked: new Set() };
      const client = watched(clientOf(), connections);
      it.live(title, () => runTest(redisBackend().pipe(Layer.provideMerge(client)), body(connections)), 20_000);
    }

    const waitersOf = (queues: ReadonlyArray<string>) =>
      Effect.flatMap(Effect.service(QueueBackend), (backend) => Effect.forEach(queues, backend.waiter));

    const awaitBlocked = ({ blocked }: Connections, keys: ReadonlyArray<string>) =>
      eventually(
        Effect.sync(() => new Set([...blocked].flat())),
        (waited) => keys.every((key) => waited.has(`${keyPrefix(key)}marker`)),
      );

    test('takes four connections for any number of queues, and none once nobody waits', (connections) =>
      Effect.gen(function* () {
        const queues = queuesTogether(30);
        const scope = yield* Scope.make();
        const waiters = yield* Scope.provide(waitersOf(queues), scope);
        const waits = yield* Effect.forEach(waiters, (waiter) => Effect.forkChild(timed(waiter.await(30_000))));
        yield* awaitBlocked(connections, queues);
        expect(connections.reserved).toBe(4);
        for (const [i, queue] of queues.entries()) {
          yield* add(queue, 'a');
          const [elapsed] = yield* Fiber.join(waits[i]!);
          expect(elapsed).toBeLessThan(10_000);
        }
        yield* Scope.close(scope, Exit.void);
        expect(connections.reserved).toBe(0);
        expect(connections.blocked.size).toBe(0);
        const redis = yield* Redis.Redis;
        expect(yield* redis.send('KEYS', '*:nudge:*')).toEqual([]);
      }));

    test('ends each wait by its own time', (connections) =>
      Effect.gen(function* () {
        const queues = queuesTogether(12);
        const waiters = yield* waitersOf(queues);
        const times = yield* Effect.forEach(
          waiters,
          (waiter, i) => Effect.map(timed(waiter.await(300 + i * 100)), ([ms]) => ms),
          {
            concurrency: 'unbounded',
          },
        );
        for (const [i, elapsed] of times.entries()) {
          expect(elapsed).toBeGreaterThanOrEqual(295 + i * 100);
          expect(elapsed).toBeLessThan(900 + i * 100);
        }
        expect(connections.reserved).toBeLessThanOrEqual(4);
      }));

    test('one of two that wait for a queue is woken by a job, and the other goes on waiting', () =>
      Effect.gen(function* () {
        const queue = uniqueQueueName('waiter');
        const [first, second] = (yield* waitersOf([queue, queue])) as [Waiter, Waiter];
        const waits = [
          yield* Effect.forkChild(timed(first.await(2_000))),
          yield* Effect.forkChild(timed(second.await(2_000))),
        ];
        yield* Effect.sleep('200 millis');
        yield* add(queue, 'a');
        const times = (yield* Effect.forEach(waits, Fiber.join)).map(([elapsed]) => elapsed).toSorted((a, b) => a - b);
        expect(times[0]).toBeLessThan(1_000);
        expect(times[1]).toBeGreaterThanOrEqual(1_995);
      }));

    test('a wake-up that comes when its waiter has gone is passed on to others', (connections) =>
      Effect.gen(function* () {
        const [queue, ...others] = queuesTogether(5) as [string, ...ReadonlyArray<string>];
        const [waiter, ...rest] = (yield* waitersOf([queue, ...others])) as [Waiter, ...ReadonlyArray<Waiter>];
        yield* Effect.forEach(rest, (other) => Effect.forkChild(other.await(5_000)));
        yield* awaitBlocked(connections, others);
        // The fifth queue shares a connection, which goes on waiting for it when this one stops.
        const wait = yield* Effect.forkChild(waiter.await(5_000));
        yield* awaitBlocked(connections, [queue]);
        yield* Fiber.interrupt(wait);
        yield* awaitBlocked(connections, [queue]);
        const elsewhere = yield* Effect.forkChild(
          Effect.gen(function* () {
            const [other] = (yield* waitersOf([queue])) as [Waiter];
            return yield* timed(other.await(5_000));
          }).pipe(Effect.scoped, Effect.provide(redisBackend().pipe(Layer.provide(clientOf())))),
        );
        yield* Effect.sleep('300 millis');
        yield* add(queue, 'a');
        const [elapsed] = yield* Fiber.join(elsewhere);
        expect(elapsed).toBeLessThan(2_000);
        expect((yield* claim(queue, 'token'))._tag).toBe('Claimed');
      }));

    it.live(
      'has the workers poll, with one warning, while the client has no connection left',
      () => {
        const connections: Connections = { reserved: 0, blocked: new Set() };
        let isEmpty = true;
        const warnings: Array<string> = [];
        const logger = Logger.make(({ message }) => {
          warnings.push(String(message));
        });
        const client = watched(clientOf(), connections, () => isEmpty);
        return runTest(
          Layer.merge(redisBackend().pipe(Layer.provide(client)), Logger.layer([logger])),
          Effect.gen(function* () {
            const queue = uniqueQueueName('waiter');
            const [waiter] = (yield* waitersOf([queue])) as [Waiter];
            for (let i = 0; i < 2; i++) {
              const [elapsed] = yield* timed(waiter.await(10_000));
              expect(elapsed).toBeLessThan(2_500);
            }
            expect(warnings).toEqual([expect.stringContaining('raise its maxConnections')]);
            isEmpty = false;
            const wait = yield* Effect.forkChild(timed(waiter.await(5_000)));
            yield* awaitBlocked(connections, [queue]);
            yield* add(queue, 'a');
            expect((yield* Fiber.join(wait))[0]).toBeLessThan(2_000);
          }),
        );
      },
      20_000,
    );
  });
}
