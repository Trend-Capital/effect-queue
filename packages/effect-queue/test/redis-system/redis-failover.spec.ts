import { describe, expect, it } from '@effect/vitest';
import { Deferred, Duration, Effect, Fiber, Layer, Option, Schedule, Schema, Stream } from 'effect';
import type { Scope } from 'effect';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { QueueEvent } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as RedisEndpoint from '../../src/redis/redis-endpoint.service.ts';
import * as RedisRelay from '../../src/relay/relay-store.redis.ts';
import type { RelayStore } from '../../src/relay/relay-store.service.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { eventually } from '../support/job-test.util.ts';
import {
  cli,
  failOver,
  freeze,
  healthy,
  kill,
  managedPair,
  moveSlot,
  primaryOf,
  primaryOfQueue,
  promoted,
  replicasOf,
  replicated,
  restart,
  thaw,
} from '../support/redis-system.util.ts';
import { isCluster, keyPrefix, REDIS_CLIENTS, redisBackend } from '../support/redis.util.ts';
import { collect, makeRelay, Progress, Status, uniqueNamespace } from '../support/relay-test.util.ts';

const SYSTEM = process.env['REDIS_SYSTEM'] ?? '';

const makeQueue = () =>
  JobQueue.define({
    name: uniqueQueueName('failover'),
    payload: Schema.Struct({ n: Schema.Number }),
    result: Schema.Number,
    // Every job runs to its end, whatever happens to the servers meanwhile.
    defaults: { attempts: 1_000, backoff: { type: 'fixed', delay: 20 }, removeOnComplete: true },
  });

type TestQueue = ReturnType<typeof makeQueue>;

/** Short enough to see a job of a lost worker come back during a test. */
const WORKER = {
  concurrency: 20,
  lockDuration: '3 seconds',
  stalledInterval: '500 millis',
  maxStalledCount: 1_000,
} as const;

/**
 * Adds and processes jobs until it is told to stop. `confirmed` counts the first jobs in `added` that a replica certainly has:
 * a failover may not lose one of them.
 */
const makeLoad = (queue: TestQueue) =>
  Effect.gen(function* () {
    const added: Array<string> = [];
    const processed = new Map<string, number>();
    const status = { confirmed: 0, failedAdds: 0, isAdding: true, lastEnd: Date.now(), longestPause: 0 };
    const worker = yield* JobWorker.run(
      queue,
      ({ id, payload }) =>
        Effect.gen(function* () {
          yield* Effect.sleep('10 millis');
          processed.set(id, (processed.get(id) ?? 0) + 1);
          status.longestPause = Math.max(status.longestPause, Date.now() - status.lastEnd);
          status.lastEnd = Date.now();
          return payload.n;
        }),
      WORKER,
    ).pipe(Effect.forkScoped);
    let next = 0;
    const add = Effect.suspend(() => {
      const n = next++;
      return queue.dispatch({ n }, { jobId: `job-${n}` }).pipe(
        Effect.timeout('5 seconds'),
        Effect.map(({ id }) => void added.push(id)),
        // Nobody knows whether such a job was added.
        Effect.catch(() => {
          status.failedAdds++;
          return Effect.sleep('20 millis');
        }),
      );
    });
    const producer = yield* Effect.forEach(
      Array.from({ length: 20 }),
      () => Effect.andThen(add, Effect.sleep('8 millis')).pipe(Effect.repeat({ while: () => status.isAdding })),
      { concurrency: 'unbounded', discard: true },
    ).pipe(Effect.forkScoped);

    return {
      status,
      added,
      processed,
      /** Asks the primary at `port` to confirm what has been added so far. */
      confirm: (port: number) =>
        Effect.suspend(() => {
          const count = added.length;
          return Effect.map(replicated(port, `${keyPrefix(queue.name)}probe`), (isReplicated) => {
            if (isReplicated) {
              status.confirmed = count;
            }
          });
        }),
      /** Waits for jobs that are added from now on to be processed, `count` of them. */
      progress: (count: number) =>
        Effect.suspend(() => {
          const from = added.length;
          return eventually(
            Effect.sync(() => added.slice(from).filter((id) => processed.has(id)).length),
            (done) => done >= count,
            '30 seconds',
          );
        }),
      /** Stops adding, waits for the queue to be empty, and answers which jobs were never processed. */
      settle: (title: string) =>
        Effect.gen(function* () {
          status.isAdding = false;
          yield* Fiber.join(producer);
          const counts = yield* eventually(
            queue.getCounts(),
            ({ active, delayed, waiting }) => active + delayed + waiting === 0,
            '40 seconds',
          );
          expect(worker.pollUnsafe()).toBeUndefined();
          const lost = added.flatMap((id, i) => (processed.has(id) ? [] : [i]));
          const again = [...processed.values()].filter((times) => times > 1).length;
          process.stdout.write(
            `${SYSTEM}, ${title}: ${added.length} jobs added, ${status.failedAdds} adds failed, ` +
              `${lost.length} jobs lost, ${again} processed again, no job for ${status.longestPause} ms\n`,
          );
          expect(counts.failed).toBe(0);
          return lost;
        }),
    };
  });

for (const [client, clientLayer] of Object.entries(REDIS_CLIENTS)) {
  describe(`${SYSTEM} with ${client}`, () => {
    function test(
      title: string,
      body: Effect.Effect<void, unknown, QueueBackend | RelayStore | Scope.Scope>,
      only = true,
    ) {
      const layer = Layer.merge(redisBackend(), RedisRelay.layer()).pipe(Layer.provide(clientLayer()));
      it.live.runIf(only)(
        title,
        () => Effect.andThen(healthy, runTest(layer, body)).pipe(Effect.andThen(healthy)),
        150_000,
      );
    }

    test(
      'loses only jobs that no replica had when the primary is killed under load',
      Effect.gen(function* () {
        const queue = makeQueue();
        const prefix = keyPrefix(queue.name);
        const load = yield* makeLoad(queue);
        yield* load.progress(300);
        const port = yield* primaryOfQueue(queue.name);
        yield* load.confirm(port);
        expect(load.status.confirmed).toBeGreaterThan(300);
        yield* kill(port);
        const after = yield* promoted(prefix, port);
        yield* load.progress(300);
        yield* restart(port);
        yield* load.progress(100);
        const lost = yield* load.settle(`${client}, primary killed, another after ${Math.round(after.ms)} ms`);
        expect(lost.filter((i) => i < load.status.confirmed)).toEqual([]);
      }),
    );

    test(
      'loses jobs that only the killed primary had: the limit of asynchronous replication',
      Effect.gen(function* () {
        const queue = makeQueue();
        const port = yield* primaryOfQueue(queue.name);
        yield* queue.dispatch({ n: 1 }, { jobId: 'replicated' });
        yield* eventually(replicated(port, `${keyPrefix(queue.name)}probe`), (isReplicated) => isReplicated);
        const replicas = yield* replicasOf(port);
        yield* Effect.forEach(replicas, freeze);
        // Or else the next job waits for them in the buffers of the connection.
        yield* cli(port, 'CLIENT KILL TYPE replica');
        yield* queue.dispatch({ n: 2 }, { jobId: 'too-late' });
        yield* kill(port);
        yield* Effect.forEach(replicas, thaw);
        yield* promoted(keyPrefix(queue.name), port);
        const counts = yield* queue.getCounts().pipe(Effect.retry({ schedule: Schedule.spaced('50 millis') }));
        expect(counts.waiting).toBe(1);
        expect(Option.isSome(yield* queue.getJob('replicated'))).toBe(true);
        yield* restart(port);
      }),
    );

    test(
      'goes over to the new primary when the old one falls silent, and stays there when it comes back',
      Effect.gen(function* () {
        const queue = makeQueue();
        const load = yield* makeLoad(queue);
        yield* load.progress(300);
        const port = yield* primaryOfQueue(queue.name);
        yield* load.confirm(port);
        yield* freeze(port);
        const after = yield* promoted(keyPrefix(queue.name), port);
        yield* load.progress(300);
        yield* thaw(port);
        yield* load.progress(300);
        const lost = yield* load.settle(`${client}, primary silent, another after ${Math.round(after.ms)} ms`);
        expect(lost.filter((i) => i < load.status.confirmed)).toEqual([]);
      }),
    );

    test(
      'keeps working through a planned failover, on a cluster without losing a job',
      Effect.gen(function* () {
        const queue = makeQueue();
        const load = yield* makeLoad(queue);
        yield* load.progress(300);
        const port = yield* primaryOfQueue(queue.name);
        yield* load.confirm(port);
        yield* failOver(port);
        yield* promoted(keyPrefix(queue.name), port);
        yield* load.progress(300);
        const lost = yield* load.settle(`${client}, planned failover`);
        expect(lost.filter((i) => isCluster || i < load.status.confirmed)).toEqual([]);
      }),
    );

    test(
      'wakes idle workers, waits for results and streams events after a failover',
      Effect.gen(function* () {
        const queue = makeQueue();
        const release = yield* Deferred.make<void>();
        yield* JobWorker.run(
          queue,
          ({ payload }) => (payload.n === 0 ? Effect.as(Deferred.await(release), 0) : Effect.succeed(payload.n)),
          // An idle worker that missed the wake-up would only look again after this.
          { ...WORKER, blockTimeout: '1 minute' },
        ).pipe(Effect.forkScoped);
        const events: Array<QueueEvent> = [];
        yield* queue.events().pipe(
          Stream.runForEach((event) => Effect.sync(() => events.push(event))),
          Effect.forkScoped,
        );
        const slow = yield* queue.execute({ n: 0 }, { jobId: 'slow' }).pipe(Effect.forkScoped);
        yield* eventually(queue.getCounts(), ({ active }) => active === 1);
        const port = yield* primaryOfQueue(queue.name);
        yield* eventually(replicated(port, `${keyPrefix(queue.name)}probe`), (isReplicated) => isReplicated);

        yield* kill(port);
        yield* promoted(keyPrefix(queue.name), port);
        // The first commands may still find the old primary.
        const [took, result] = yield* queue
          .execute({ n: 7 }, { jobId: 'after' })
          .pipe(Effect.retry({ schedule: Schedule.spaced('50 millis') }), Effect.timed, Effect.timeout('30 seconds'));
        expect(result).toBe(7);
        expect(Duration.toMillis(took)).toBeLessThan(15_000);
        yield* Deferred.succeed(release, undefined);
        expect(yield* Fiber.join(slow).pipe(Effect.timeout('30 seconds'))).toBe(0);
        yield* eventually(
          Effect.sync(() => events.some((event) => event.type === 'completed' && event.jobId === 'slow')),
          (isSeen) => isSeen,
          '30 seconds',
        );
        yield* restart(port);
      }),
    );

    test(
      'keeps relay subscriptions, retained values and leases through a failover',
      Effect.gen(function* () {
        const namespace = uniqueNamespace();
        const prefix = `eq:relay:{${namespace}}:`;
        const a = yield* makeRelay({ namespace, name: 'a' });
        const b = yield* makeRelay({ namespace, name: 'b' });
        const received = yield* collect(b.stream(Progress));
        const lease = yield* a.lease('leader', { ttl: '30 seconds' });
        yield* a.publish(Status.with({ id: 'w1' }), 'busy');
        yield* eventually(
          Effect.andThen(
            a.publish(Progress.with({ id: 'warm-up' }), 0),
            Effect.sync(() => received.length),
          ),
          (count) => count > 0,
        );
        const port = yield* primaryOf(prefix);
        yield* eventually(replicated(port, `${prefix}probe`), (isReplicated) => isReplicated);

        yield* kill(port);
        yield* promoted(prefix, port);
        yield* eventually(
          Effect.andThen(
            Effect.ignore(a.publish(Progress.with({ id: 'x' }), 42)),
            Effect.sync(() => received.includes(42)),
          ),
          (isReceived) => isReceived,
          '30 seconds',
        );
        expect((yield* b.getRetained(Status)).map(({ payload }) => payload)).toEqual(['busy']);
        expect(yield* b.leases).toMatchObject([{ name: 'leader', holder: 'a', token: lease.token }]);
        yield* restart(port);
      }),
    );

    test(
      'refuses jobs while too few replicas are there to have them, and goes on when they are back',
      Effect.gen(function* () {
        const queue = makeQueue();
        const port = yield* primaryOfQueue(queue.name);
        yield* cli(port, 'CONFIG SET min-replicas-to-write 5');
        const refused = yield* Effect.flip(queue.dispatch({ n: 1 })).pipe(
          Effect.ensuring(cli(port, 'CONFIG SET min-replicas-to-write 0')),
        );
        expect(String((refused.cause as Error).cause ?? refused.cause)).toContain('NOREPLICAS');
        expect((yield* queue.getCounts()).waiting).toBe(0);
        yield* queue.dispatch({ n: 1 });
        expect((yield* queue.getCounts()).waiting).toBe(1);
      }),
    );

    test(
      'loses no job while its hash slot moves key by key to another server',
      Effect.gen(function* () {
        const queue = makeQueue();
        const load = yield* makeLoad(queue);
        yield* load.progress(300);
        const { to } = yield* moveSlot(keyPrefix(queue.name), '1 second');
        expect(yield* primaryOfQueue(queue.name)).toBe(to);
        yield* load.progress(300);
        const lost = yield* load.settle(`${client}, slot moved`);
        expect(lost).toEqual([]);
        expect(load.status.failedAdds).toBe(0);
        expect([...load.processed.values()].filter((times) => times > 1)).toEqual([]);
      }),
      isCluster,
    );

    it.live.skipIf(isCluster)(
      'leaves a primary behind one address when that one refuses writes, and is still connected',
      () =>
        Effect.gen(function* () {
          const pair = yield* managedPair;
          const connect = RedisEndpoint.layer({ connect: clientLayer(pair.url) });
          yield* Effect.gen(function* () {
            const queue = makeQueue();
            const load = yield* makeLoad(queue);
            yield* load.progress(300);
            yield* load.confirm(pair.primary);
            yield* pair.failOver;
            yield* load.progress(300);
            const lost = yield* load.settle(`${client}, primary behind one address demoted`);
            expect(lost.filter((i) => i < load.status.confirmed)).toEqual([]);
          }).pipe(Effect.scoped, Effect.provide(redisBackend().pipe(Layer.provide(connect))));
        }).pipe(Effect.scoped),
      150_000,
    );
  });
}
