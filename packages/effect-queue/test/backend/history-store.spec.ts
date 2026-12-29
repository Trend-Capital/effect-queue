import { BunRedis } from '@effect/platform-bun';
import { describe, expect, it } from '@effect/vitest';
import { Deferred, Effect, Layer } from 'effect';
import { Redis } from 'effect/persistence';
import { SqlClient } from 'effect/sql';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { NewJob } from '../../src/backend/queue-backend.service.ts';
import * as RedisBackend from '../../src/backend/redis.backend.ts';
import type { StoredJobOptions } from '../../src/job/job.type.ts';
import { claim, complete, fail, LOCK_MS, newJob, OPTIONS } from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { eventually } from '../support/job-test.util.ts';
import { POSTGRES_CLIENT } from '../support/postgres.util.ts';
import { REDIS_URL } from '../support/redis.util.ts';

function withOptions(id: string, options: Partial<StoredJobOptions>): NewJob {
  return newJob(id, { options: { ...OPTIONS, ...options } });
}

function appendLogs(queue: string, id: string, token: string, lines: ReadonlyArray<string>, keep = 1_000, skipped = 0) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) =>
    backend.appendLogs(queue, { id, token, lines, keep, skipped }),
  );
}

const numbers = (from: number, to: number) => Array.from({ length: to - from + 1 }, (_, i) => String(from + i));

describe('the keys of a history on Redis', () => {
  const layer = RedisBackend.layer().pipe(Layer.provideMerge(BunRedis.layer({ url: REDIS_URL })));
  function test(title: string, body: (queue: string) => Effect.Effect<void, unknown, QueueBackend | Redis.Redis>) {
    it.live(title, () => runTest(layer, body(uniqueQueueName('history'))));
  }
  const keysOf = (queue: string) =>
    Effect.flatMap(Effect.service(Redis.Redis), (redis) =>
      redis.send<ReadonlyArray<string>>('KEYS', `eq:{${queue}}:*`),
    ).pipe(Effect.map((keys) => keys.map((key) => key.slice(`eq:{${queue}}:`.length)).sort()));
  const fieldsOf = (queue: string, key: string) =>
    Effect.flatMap(Effect.service(Redis.Redis), (redis) =>
      redis.send<ReadonlyArray<string>>('HKEYS', `eq:{${queue}}:${key}`),
    ).pipe(Effect.map((fields) => [...fields].sort()));

  test('are not there for jobs that complete the first time', (queue) =>
    Effect.gen(function* () {
      yield* (yield* QueueBackend).add(queue, [newJob('a')]);
      yield* claim(queue, 't');
      yield* complete(queue, 'a', 't');
      expect(yield* keysOf(queue)).toEqual(['completed', 'events', 'job:a', 'marker', 'meta']);
      expect(yield* fieldsOf(queue, 'job:a')).toEqual([
        'data',
        'finishedAt',
        'made',
        'meta',
        'processedAt',
        'result',
        'started',
        'state',
      ]);
      expect(yield* fieldsOf(queue, 'meta')).toEqual(['finishScore', 'sequence']);
    }));

  test('are all deleted, also those of a job on another queue that this one’s end deletes', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const other = `${queue}-other`;
      const parent = { queue: other, job: withOptions('parent', { removeOnFail: true }), children: [] };
      yield* backend.addFlow({ ...parent, children: [{ queue, job: newJob('a'), children: [], onFailure: 'ignore' }] });
      yield* claim(queue, 't1');
      yield* complete(queue, 'a', 't1');
      yield* claim(other, 't2');
      yield* appendLogs(other, 'parent', 't2', ['x']);
      yield* fail(other, 'parent', 't2');
      yield* backend.retryJob(other, 'parent');
      expect(yield* keysOf(other)).toContain('logs:parent');
      yield* backend.remove(other, 'parent');
      const left = yield* keysOf(other);
      expect(left.filter((key) => key.endsWith(':parent'))).toEqual([]);

      yield* backend.addFlow({
        queue: other,
        job: withOptions('grandparent', { removeOnFail: true }),
        children: [{ queue, job: withOptions('b', { removeOnFail: true }), children: [], onFailure: 'fail' }],
      });
      yield* claim(queue, 't3');
      yield* appendLogs(queue, 'b', 't3', ['x']);
      yield* fail(queue, 'b', 't3', true);
      expect((yield* keysOf(other)).filter((key) => key.endsWith(':grandparent'))).toEqual([]);
      expect((yield* keysOf(queue)).filter((key) => key.endsWith(':b'))).toEqual([]);
      yield* backend.obliterate(queue);
      yield* backend.obliterate(other);
      expect([...(yield* keysOf(queue)), ...(yield* keysOf(other))]).toEqual([]);
    }));
});

describe('the rows of a log on Postgres', () => {
  const layer = PostgresBackend.layer().pipe(Layer.provideMerge(POSTGRES_CLIENT));
  function test(
    title: string,
    body: (queue: string) => Effect.Effect<void, unknown, QueueBackend | SqlClient.SqlClient>,
  ) {
    it.live(title, () => runTest(layer, body(uniqueQueueName('history'))));
  }
  const logOf = (queue: string) =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const [row] = yield* sql<{ readonly log_id: bigint | null }>`SELECT log_id FROM eq_job WHERE queue = ${queue}`;
      return String(row?.log_id);
    });
  const rowsOf = (log: string) =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      return (yield* sql`SELECT 1 FROM eq_log WHERE log_id = ${log}::bigint`).length;
    });

  test('are deleted with the job, by remove, retention, clearLogs and obliterate', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const ends: ReadonlyArray<Effect.Effect<unknown, unknown, QueueBackend>> = [
        complete(queue, 'a', 't', true),
        fail(queue, 'a', 't', { count: 0 }),
        Effect.andThen(fail(queue, 'a', 't'), backend.remove(queue, 'a')),
        backend.clearLogs(queue, 'a'),
        backend.obliterate(queue),
      ];
      for (const end of ends) {
        yield* backend.obliterate(queue);
        yield* backend.add(queue, [newJob('a')]);
        yield* claim(queue, 't');
        yield* appendLogs(queue, 'a', 't', numbers(1, 5), 3);
        const log = yield* logOf(queue);
        expect(yield* rowsOf(log)).toBe(3);
        yield* end;
        expect(yield* rowsOf(log)).toBe(0);
      }
    }));

  // Regression: deleting the lines in the statement that deleted the jobs missed those written while it waited for a job.
  test('are deleted by an obliterate that waits for a job that logs', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const sql = yield* SqlClient.SqlClient;
      yield* backend.add(queue, [newJob('a')]);
      yield* claim(queue, 't');
      yield* appendLogs(queue, 'a', 't', ['1']);
      const log = yield* logOf(queue);
      const hasWritten = yield* Deferred.make<void>();
      const writing = sql.withTransaction(
        appendLogs(queue, 'a', 't', ['2']).pipe(
          Effect.andThen(Deferred.succeed(hasWritten, undefined)),
          Effect.andThen(
            eventually(
              sql`SELECT 1 FROM pg_locks WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid))`,
              (blocked) => blocked.length > 0,
            ),
          ),
        ),
      );
      const obliterating = Effect.andThen(Deferred.await(hasWritten), backend.obliterate(queue));
      yield* Effect.all([writing, obliterating], { concurrency: 'unbounded' });
      expect(yield* rowsOf(log)).toBe(0);
    }));

  test('are not there for a job that does not log, and neither are attempts for one that completes', (queue) =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* (yield* QueueBackend).add(queue, [newJob('a')]);
      yield* claim(queue, 't', LOCK_MS);
      yield* complete(queue, 'a', 't');
      const [row] = yield* sql`SELECT attempts, log_id, log_count FROM eq_job WHERE queue = ${queue}`;
      expect(row).toEqual({ attempts: null, log_id: null, log_count: null });
    }));
});
