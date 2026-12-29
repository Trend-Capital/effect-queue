import { expect, it } from '@effect/vitest';
import { Effect, Layer } from 'effect';
import { Redis } from 'effect/persistence';
import { SqlClient } from 'effect/sql';
import type { WorkerReport } from '../../src/backend/contract/workers.type.ts';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import * as RedisBackend from '../../src/backend/redis.backend.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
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
