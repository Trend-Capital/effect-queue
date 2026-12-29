import { describe, expect, it } from '@effect/vitest';
import { Effect, Layer } from 'effect';
import { Redis } from 'effect/persistence';
import { SqlClient } from 'effect/sql';
import type { EndedCounts } from '../../src/backend/contract/counts.type.ts';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import * as RedisBackend from '../../src/backend/redis.backend.ts';
import { finish, newJob } from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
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
