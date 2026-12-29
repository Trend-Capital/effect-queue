import { describe, expect, it } from '@effect/vitest';
import { Effect, Layer } from 'effect';
import { Redis } from 'effect/persistence';
import { SqlClient } from 'effect/sql';
import type { WorkerReport } from '../../src/backend/contract/workers.type.ts';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import * as RedisBackend from '../../src/backend/redis.backend.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS } from '../support/job-test.util.ts';
import { POSTGRES_CLIENT } from '../support/postgres.util.ts';
import { REDIS_CLIENTS } from '../support/redis.util.ts';

const TTL = 30_000;

function report(id: string, overrides: Partial<WorkerReport> = {}): WorkerReport {
  return {
    id,
    name: undefined,
    host: 'host-1',
    processId: 42,
    version: '1.2.3',
    status: 'running',
    concurrency: 5,
    active: 0,
    ...overrides,
  };
}

const idsOf = (queue: string) =>
  Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.getWorkers([queue])).pipe(
    Effect.map((workers) => workers.map(({ id }) => id)),
  );

for (const [name, layer] of Object.entries(ALL_BACKENDS)) {
  describe(`live workers on ${name}`, () => {
    function test<E>(title: string, body: (queue: string) => Effect.Effect<void, E, QueueBackend>): void {
      it.live(title, () =>
        runTest(
          layer,
          Effect.suspend(() => body(uniqueQueueName())),
        ),
      );
    }

    test('are listed with what they last said, in the order in which they started', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        expect(yield* backend.getWorkers([queue])).toEqual([]);
        const unnamed = report('b', { host: undefined, processId: undefined });
        yield* backend.reportWorker(queue, unnamed, TTL);
        yield* Effect.sleep('5 millis');
        yield* backend.reportWorker(queue, report('a', { name: 'näme; "quoted"' }), TTL);
        const [first] = yield* backend.getWorkers([queue]);
        yield* Effect.sleep('5 millis');
        yield* backend.reportWorker(queue, { ...unnamed, status: 'paused', active: 3 }, TTL);

        const workers = yield* backend.getWorkers([queue]);
        expect(workers).toEqual([
          {
            ...unnamed,
            queue,
            status: 'paused',
            active: 3,
            startedAt: first?.startedAt,
            lastSeenAt: expect.any(Number) as number,
          },
          {
            ...report('a', { name: 'näme; "quoted"' }),
            queue,
            startedAt: expect.any(Number) as number,
            lastSeenAt: expect.any(Number) as number,
          },
        ]);
        expect(first?.startedAt).toBe(first?.lastSeenAt);
        expect(workers[0]?.lastSeenAt).toBeGreaterThan(first?.lastSeenAt ?? Infinity);
        expect(yield* idsOf(uniqueQueueName())).toEqual([]);
      }));

    test('are read for several queues at once, queue by queue', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const other = uniqueQueueName();
        yield* backend.reportWorker(queue, report('a'), TTL);
        yield* backend.reportWorker(other, report('a'), TTL);
        yield* backend.reportWorker(other, report('b'), TTL);
        const workers = yield* backend.getWorkers([other, uniqueQueueName(), queue]);
        expect(workers.map((worker) => worker.queue)).toEqual([other, other, queue]);
        expect(yield* backend.getWorkers([])).toEqual([]);
      }));

    test('are gone once they say so, or have said nothing for too long', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.reportWorker(queue, report('alive'), TTL);
        yield* backend.reportWorker(queue, report('stopped'), TTL);
        yield* backend.reportWorker(queue, report('crashed'), 100);
        expect((yield* idsOf(queue)).toSorted()).toEqual(['alive', 'crashed', 'stopped']);
        yield* backend.forgetWorker(queue, 'stopped');
        yield* backend.forgetWorker(queue, 'unknown');
        yield* Effect.sleep('120 millis');
        expect(yield* idsOf(queue)).toEqual(['alive']);
        // It was only slow. It starts again as far as anyone can tell.
        yield* backend.reportWorker(queue, report('crashed'), TTL);
        expect(yield* idsOf(queue)).toEqual(['alive', 'crashed']);
      }));

    test('are gone with the queue, until they report again', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.reportWorker(queue, report('a'), TTL);
        yield* backend.obliterate(queue);
        expect(yield* idsOf(queue)).toEqual([]);
        yield* backend.reportWorker(queue, report('a'), TTL);
        expect(yield* idsOf(queue)).toEqual(['a']);
      }));
  });
}

for (const [name, makeClient] of Object.entries(REDIS_CLIENTS)) {
  it.live(`nothing is left of dead workers in Redis with ${name}`, () =>
    runTest(
      RedisBackend.layer().pipe(Layer.provideMerge(makeClient())),
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const redis = yield* Redis.Redis;
        const queue = uniqueQueueName();
        yield* backend.reportWorker(queue, report('dead'), 50);
        yield* backend.reportWorker(queue, report('dying'), 400);
        yield* Effect.sleep('70 millis');
        yield* backend.reportWorker(queue, report('dying'), 400);
        expect(yield* redis.send('HLEN', `eq:{${queue}}:workers`)).toBe(1);
        yield* Effect.sleep('450 millis');
        expect(yield* redis.send('KEYS', `eq:{${queue}}:worker*`)).toEqual([]);
      }),
    ),
  );
}

it.live('nothing is left of dead workers in Postgres once another one starts, on any queue', () =>
  runTest(
    PostgresBackend.layer().pipe(Layer.provideMerge(POSTGRES_CLIENT)),
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const sql = yield* SqlClient.SqlClient;
      const queue = uniqueQueueName();
      yield* backend.reportWorker(queue, report('dead'), 20);
      yield* Effect.sleep('40 millis');
      yield* backend.reportWorker(uniqueQueueName(), report('new'), TTL);
      expect(yield* sql`SELECT id FROM eq_worker WHERE queue = ${queue}`).toEqual([]);
    }),
  ),
);
