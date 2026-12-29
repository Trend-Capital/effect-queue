import { describe, expect, it } from '@effect/vitest';
import { Effect, Layer, Schema } from 'effect';
import { Redis } from 'effect/persistence';
import { SqlClient } from 'effect/sql';
import type { EndedCounts } from '../../src/backend/contract/counts.type.ts';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import * as RedisBackend from '../../src/backend/redis.backend.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import {
  claim,
  claimMany,
  complete,
  expectClaimed,
  expectClaimedMany,
  expectLockLost,
  fail,
  finish,
  newJob,
  release,
} from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS } from '../support/job-test.util.ts';
import { POSTGRES_CLIENT } from '../support/postgres.util.ts';
import { REDIS_CLIENTS } from '../support/redis.util.ts';

const HOUR = 3_600_000;
const NONE: EndedCounts = { completed: 0, failed: 0, cancelled: 0 };

function read(queue: string, lastMs = HOUR) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.getMinuteCounts(queue, lastMs));
}

/** The total, which the minutes have to add up to, as long as none of them is deleted. */
function total(queue: string) {
  return Effect.map(read(queue), (counts) => {
    if (counts === undefined) {
      return undefined;
    }
    const sum = (key: keyof EndedCounts) => counts.minutes.reduce((all, minute) => all + minute[key], 0);
    expect({ completed: sum('completed'), failed: sum('failed'), cancelled: sum('cancelled') }).toEqual(counts.total);
    return counts.total;
  });
}

function add(queue: string, ...ids: ReadonlyArray<string>) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) =>
    backend.add(
      queue,
      ids.map((id) => newJob(id)),
    ),
  );
}

for (const [name, layer] of Object.entries(ALL_BACKENDS)) {
  describe(`counts per minute on ${name}`, () => {
    function test<E>(title: string, body: (queue: string) => Effect.Effect<void, E, QueueBackend>): void {
      it.live(title, () =>
        runTest(
          layer,
          Effect.suspend(() => body(uniqueQueueName())),
        ),
      );
    }

    test('are not kept until they are asked for', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* add(queue, 'before', 'after');
        yield* finish(queue, 'before', {});
        expect(yield* read(queue)).toBeUndefined();
        yield* backend.keepMinuteCounts(queue, HOUR);
        expect(yield* total(queue)).toEqual(NONE);
        yield* finish(queue, 'after', {});
        expect(yield* total(queue)).toEqual({ ...NONE, completed: 1 });
      }));

    test('have every job that ends, by how it ended, also if nothing is kept of it', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.keepMinuteCounts(queue, HOUR);
        yield* add(queue, 'ok', 'gone', 'bad', 'bad-gone', 'unwanted', 'running');
        yield* finish(queue, 'ok', {});
        yield* finish(queue, 'gone', { retention: true });
        yield* finish(queue, 'bad', { isFailure: true });
        yield* finish(queue, 'bad-gone', { isFailure: true, retention: true });
        yield* backend.cancel(queue, 'unwanted', {});
        expectClaimed(yield* claim(queue, 'token'));
        yield* backend.cancel(queue, 'running', { reason: 'why' });
        yield* complete(queue, 'running', 'token');
        expect(yield* total(queue)).toEqual({ completed: 2, failed: 2, cancelled: 2 });
      }));

    test('leave out a retry, a release and a settlement without the lock', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.keepMinuteCounts(queue, HOUR);
        yield* add(queue, 'a');
        yield* claim(queue, 'first');
        yield* backend.retry(queue, { id: 'a', token: 'first', delayMs: 0, reason: 'again', isAttempt: true });
        yield* claim(queue, 'second');
        yield* release(queue, 'a', 'second');
        yield* claim(queue, 'third');
        yield* expectLockLost(complete(queue, 'a', 'second'));
        yield* complete(queue, 'a', 'third');
        yield* expectLockLost(complete(queue, 'a', 'third'));
        expect(yield* total(queue)).toEqual({ ...NONE, completed: 1 });
      }));

    test('are exact when many jobs end at once', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.keepMinuteCounts(queue, HOUR);
        const ids = Array.from({ length: 300 }, (_, i) => `job-${i}`);
        yield* add(queue, ...ids);
        expect(expectClaimedMany(yield* claimMany(queue, 'token', ids.length))).toHaveLength(300);
        yield* Effect.forEach(
          ids,
          (id, i) => (i % 3 === 0 ? fail(queue, id, 'token', { count: 5 }) : complete(queue, id, 'token', true)),
          { concurrency: 'unbounded', discard: true },
        );
        expect(yield* total(queue)).toEqual({ completed: 200, failed: 100, cancelled: 0 });
      }));

    test('have the jobs that the stalled sweep ends', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.keepMinuteCounts(queue, HOUR);
        yield* add(queue, 'lost', 'unwanted');
        expect(expectClaimedMany(yield* claimMany(queue, 'crashed', 2, 1))).toHaveLength(2);
        yield* backend.cancel(queue, 'unwanted', {});
        yield* Effect.sleep('20 millis');
        const swept = yield* backend.recoverStalled(queue, { maxStalledCount: 0, intervalMs: 1 });
        expect(swept).toMatchObject({ failed: ['lost'], cancelled: ['unwanted'] });
        expect(yield* total(queue)).toEqual({ completed: 0, failed: 1, cancelled: 1 });
      }));

    test('have a parent that its child fails, on the queue of the parent', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const parents = `${queue}-parents`;
        yield* backend.keepMinuteCounts(parents, HOUR);
        const children = [{ queue, job: newJob('child'), children: [], onFailure: 'fail' as const }];
        yield* backend.addFlow({ queue: parents, job: newJob('parent'), children });
        yield* finish(queue, 'child', { isFailure: true });
        expect(yield* total(parents)).toEqual({ ...NONE, failed: 1 });
        expect(yield* read(queue)).toBeUndefined();
      }));

    test('stay when the time to keep them changes, and go when they are not kept any more', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.keepMinuteCounts(queue, HOUR);
        yield* add(queue, 'a', 'b', 'c');
        yield* finish(queue, 'a', {});
        const before = yield* read(queue);
        yield* backend.keepMinuteCounts(queue, 2 * HOUR);
        const after = yield* read(queue);
        expect(after).toMatchObject({ keepMs: 2 * HOUR, since: before?.since, total: { ...NONE, completed: 1 } });
        expect(after?.minutes).toEqual(before?.minutes);

        yield* backend.keepMinuteCounts(queue, undefined);
        yield* finish(queue, 'b', {});
        expect(yield* read(queue)).toBeUndefined();
        yield* backend.keepMinuteCounts(queue, HOUR);
        expect(yield* total(queue)).toEqual(NONE);
        yield* finish(queue, 'c', {});
        expect(yield* total(queue)).toEqual({ ...NONE, completed: 1 });
      }));

    test('are gone with the queue', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.keepMinuteCounts(queue, HOUR);
        yield* add(queue, 'a');
        yield* finish(queue, 'a', {});
        yield* backend.obliterate(queue);
        expect(yield* read(queue)).toBeUndefined();
        yield* backend.keepMinuteCounts(queue, HOUR);
        expect(yield* total(queue)).toEqual(NONE);
      }));

    test('come without gaps, and say which minutes are not whole', (queue) =>
      Effect.gen(function* () {
        const jobs = JobQueue.define({ name: queue, payload: Schema.Unknown });
        expect(yield* jobs.getMinuteCounts()).toBeUndefined();
        yield* jobs.keepMinuteCounts('1 day');
        yield* add(queue, 'a');
        yield* finish(queue, 'a', {});
        const counts = yield* jobs.getMinuteCounts({ last: '1 hour' });
        expect(counts?.keepFor).toBe(24 * HOUR);
        expect(counts?.total).toEqual({ ...NONE, completed: 1 });
        // Counting began just now, so there is this minute, and the one before if a minute has just begun.
        expect(counts?.minutes.length).toBeGreaterThanOrEqual(1);
        expect(counts?.minutes.length).toBeLessThanOrEqual(2);
        expect(counts?.minutes.every((minute) => minute.isPartial)).toBe(true);
        expect(counts?.minutes[0]?.startsAt).toBe(Math.floor((counts?.since ?? 0) / 60_000) * 60_000);
      }));

    test('cannot be kept for a time that is none', (queue) =>
      Effect.gen(function* () {
        const jobs = JobQueue.define({ name: queue, payload: Schema.Unknown });
        for (const keepFor of ['30 seconds', Infinity, Number.NaN, '400 days', -1] as const) {
          const error = yield* Effect.flip(jobs.keepMinuteCounts(keepFor));
          expect(error._tag).toBe('InvalidMinuteCountsError');
        }
        expect((yield* Effect.flip(jobs.getMinuteCounts({ last: Number.NaN })))._tag).toBe('InvalidMinuteCountsError');
        expect(yield* jobs.getMinuteCounts()).toBeUndefined();
      }));
  });
}

for (const [name, makeClient] of Object.entries(REDIS_CLIENTS)) {
  describe(`counts per minute stored in Redis with ${name}`, () => {
    const layer = RedisBackend.layer().pipe(Layer.provideMerge(makeClient()));

    it.live('leaves no trace of them where they are not kept', () =>
      runTest(
        layer,
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const redis = yield* Redis.Redis;
          const queue = uniqueQueueName();
          const countKeys = redis.send<ReadonlyArray<string>>('KEYS', `eq:{${queue}}:count*`);
          yield* add(queue, 'a', 'b');
          yield* finish(queue, 'a', {});
          expect(yield* countKeys).toEqual([]);
          yield* backend.keepMinuteCounts(queue, HOUR);
          yield* finish(queue, 'b', {});
          expect((yield* countKeys).length).toBe(2);
          yield* backend.keepMinuteCounts(queue, undefined);
          expect(yield* countKeys).toEqual([]);
          expect(yield* redis.send('HGET', `eq:{${queue}}:meta`, 'keepCounts')).toBeNull();
        }),
      ),
    );

    it.live('lets an hour of them expire once none of its minutes is kept', () =>
      runTest(
        layer,
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const redis = yield* Redis.Redis;
          const queue = uniqueQueueName();
          yield* backend.keepMinuteCounts(queue, 10 * HOUR);
          yield* add(queue, 'a');
          yield* finish(queue, 'a', {});
          const now = (yield* read(queue))?.now ?? 0;
          const hour = `eq:{${queue}}:counts:${Math.floor(now / HOUR)}`;
          const endsIn = HOUR - (now % HOUR);
          const ttl = yield* redis.send<number>('PTTL', hour);
          expect(Math.abs(ttl - endsIn - 10 * HOUR)).toBeLessThan(5_000);
          yield* backend.keepMinuteCounts(queue, HOUR);
          expect(Math.abs((yield* redis.send<number>('PTTL', hour)) - endsIn - HOUR)).toBeLessThan(5_000);
        }),
      ),
    );

    it.live('reads the minutes asked for, and deletes the ones that are not kept any more', () =>
      runTest(
        layer,
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const redis = yield* Redis.Redis;
          const queue = uniqueQueueName();
          const prefix = `eq:{${queue}}:`;
          yield* backend.keepMinuteCounts(queue, 48 * HOUR);
          const now = (yield* read(queue))?.now ?? 0;
          const minute = Math.floor(now / 60_000);
          yield* redis.send('HSET', `${prefix}counts`, 'since', String(now - 30 * HOUR), 'completeFrom', '0');
          for (const ago of [0, 59, 90, 24 * 60]) {
            const hour = Math.floor((minute - ago) / 60);
            yield* redis.send('HSET', `${prefix}counts:${hour}`, `${(minute - ago) % 60}c`, '7');
          }
          const minutesOf = (lastMs: number) =>
            Effect.map(read(queue, lastMs), (counts) =>
              counts?.minutes.map((entry) => minute - entry.minute).toSorted((a, b) => a - b),
            );
          expect(yield* minutesOf(HOUR)).toEqual([0, 59]);
          expect(yield* minutesOf(48 * HOUR)).toEqual([0, 59, 90, 24 * 60]);
          yield* backend.keepMinuteCounts(queue, 5 * HOUR);
          expect(yield* minutesOf(48 * HOUR)).toEqual([0, 59, 90]);
          expect(yield* redis.send('EXISTS', `${prefix}counts:${Math.floor((minute - 24 * 60) / 60)}`)).toBe(0);
          // The minutes that were deleted do not come back as zeros when more is kept again.
          yield* backend.keepMinuteCounts(queue, 48 * HOUR);
          const counts = yield* read(queue, 48 * HOUR);
          expect(Math.abs((counts?.completeFrom ?? 0) - (now - 5 * HOUR))).toBeLessThan(5_000);
          expect(Math.abs((counts?.since ?? 0) - (now - 30 * HOUR))).toBeLessThan(5_000);
        }),
      ),
    );
  });
}

describe('counts per minute stored in Postgres', () => {
  const layer = PostgresBackend.layer().pipe(Layer.provideMerge(POSTGRES_CLIENT));
  type Row = { readonly minute: bigint; readonly is_closed: boolean; readonly completed: bigint };

  const rowsOf = (queue: string) =>
    Effect.flatMap(
      Effect.service(SqlClient.SqlClient),
      (sql) => sql<Row>`SELECT minute, is_closed, completed FROM eq_count WHERE queue = ${queue} ORDER BY minute, id`,
    );

  it.live('have no row where they are not kept', () =>
    runTest(
      layer,
      Effect.gen(function* () {
        const queue = uniqueQueueName();
        yield* add(queue, 'a');
        yield* finish(queue, 'a', {});
        expect(yield* rowsOf(queue)).toEqual([]);
      }),
    ),
  );

  it.live('do not make settlements wait for each other', () =>
    runTest(
      layer,
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const sql = yield* SqlClient.SqlClient;
        const queue = uniqueQueueName();
        yield* backend.keepMinuteCounts(queue, HOUR);
        yield* add(queue, 'a', 'b', 'c');
        yield* finish(queue, 'a', {});
        yield* sql.withTransaction(
          Effect.gen(function* () {
            // Another settlement has the only row there is.
            yield* sql`SELECT 1 FROM eq_count WHERE queue = ${queue} FOR UPDATE`;
            yield* finish(queue, 'b', {}).pipe(Effect.provide(layer), Effect.timeout('5 seconds'));
          }),
        );
        yield* finish(queue, 'c', {});
        expect(yield* total(queue)).toEqual({ ...NONE, completed: 3 });
      }),
    ),
  );

  it.live('merges the minutes that are over, keeps the total and deletes what is too old', () =>
    runTest(
      layer,
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const sql = yield* SqlClient.SqlClient;
        const queue = uniqueQueueName();
        yield* backend.keepMinuteCounts(queue, HOUR);
        const now = (yield* read(queue))?.now ?? 0;
        const minute = Math.floor(now / 60_000);
        yield* sql`UPDATE eq_queue SET counts_since = ${now - 3 * HOUR}, counts_complete_from = 0 WHERE name = ${queue}`;
        for (const [ago, completed] of [
          [90, 1],
          [30, 10],
          [30, 20],
          [2, 100],
        ] as const) {
          yield* sql`INSERT INTO eq_count (queue, minute, completed) VALUES (${queue}, ${minute - ago}, ${completed})`;
        }
        yield* add(queue, 'a', 'b');
        yield* finish(queue, 'a', {}); // the first of its minute tidies up
        const counts = yield* read(queue);
        expect(counts?.total.completed).toBe(132);
        const rows = yield* rowsOf(queue);
        expect(
          rows.map((row) => [Number(row.minute) === 0 ? 0 : minute - Number(row.minute), Number(row.completed)]),
        ).toEqual(
          expect.arrayContaining([
            [0, 131],
            [30, 30],
            [2, 100],
          ]),
        );
        expect(rows).toHaveLength(4);
        yield* finish(queue, 'b', {});
        expect((yield* read(queue))?.total.completed).toBe(133);
      }),
    ),
  );
});
