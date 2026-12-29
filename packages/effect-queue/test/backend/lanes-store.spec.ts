import { describe, expect, it } from '@effect/vitest';
import { Effect, Layer } from 'effect';
import { Redis } from 'effect/persistence';
import { SqlClient } from 'effect/sql';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { claim, claimMany, complete, expectClaimedMany, LOCK_MS, newJob } from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { eventually } from '../support/job-test.util.ts';
import { POSTGRES_CLIENT } from '../support/postgres.util.ts';
import { keyPrefix, REDIS_CLIENTS, redisBackend } from '../support/redis.util.ts';

const laned = (id: string, lane: string, more: Parameters<typeof newJob>[1] = {}) =>
  newJob(id, { ...more, options: { ...newJob(id).options, lane } });

/** Puts lanes through everything that stores something of them, and leaves them without jobs. */
function useLanes(queue: string) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    yield* backend.setLimits(queue, { perLane: { concurrency: 2, rate: { max: 2, durationMs: 50 } } });
    yield* backend.setLaneLimits(queue, 'b', { concurrency: 1 });
    yield* backend.pauseLane(queue, 'c');
    yield* backend.add(queue, [
      ...['a', 'b', 'c', 'd'].flatMap((lane) => [0, 1, 2].map((n) => laned(`${lane}${n}`, lane))),
      laned('late', 'e', { delayMs: 20 }),
      newJob('free'),
    ]);
    yield* backend.cancel(queue, 'c0', {});
    yield* backend.remove(queue, 'd2');
    yield* backend.resumeLane(queue, 'c');
    yield* backend.rateLimitLane(queue, 'd', 30);
    const [stalled] = expectClaimedMany(yield* backend.claim(queue, { token: 'gone', lockMs: 1 }));
    yield* eventually(
      backend.recoverStalled(queue, { maxStalledCount: 5, intervalMs: 1 }),
      ({ requeued }) => requeued.length === 1,
    );
    expect(stalled).toBeDefined();
    yield* eventually(
      Effect.gen(function* () {
        const result = yield* claimMany(queue, 't', 3);
        const jobs = result._tag === 'Claimed' ? result.jobs : [];
        yield* Effect.forEach(jobs, ({ id }) => complete(queue, id, 't', true), { concurrency: 'unbounded' });
        return yield* backend.getCounts(queue);
      }),
      ({ active, delayed, waiting }) => active + delayed + waiting === 0,
    );
    yield* backend.setLimits(queue, {});
    yield* backend.setLaneLimits(queue, 'b', undefined);
    // The last window is over, and a worker asks for more.
    yield* Effect.sleep('60 millis');
    yield* claim(queue, 't');
  });
}

for (const [name, client] of Object.entries(REDIS_CLIENTS)) {
  describe(`lanes in Redis with ${name}`, () => {
    const layer = Layer.merge(redisBackend().pipe(Layer.provide(client())), client());

    const keysOf = (queue: string) =>
      Effect.gen(function* () {
        const redis = yield* Redis.Redis;
        const keys = yield* redis.send<ReadonlyArray<string>>('KEYS', `${keyPrefix(queue)}*`);
        return keys.map((key) => key.slice(keyPrefix(queue).length)).sort();
      });

    it.live('leave nothing behind once they have no jobs, limits or pause', () =>
      runTest(
        layer,
        Effect.gen(function* () {
          const queue = uniqueQueueName('lanes');
          const redis = yield* Redis.Redis;
          yield* useLanes(queue);
          const left = yield* keysOf(queue);
          expect(left.filter((key) => key.startsWith('lane'))).toEqual([]);
          const [turn, freeTurn, limits, walk] = yield* redis.send<ReadonlyArray<string | null>>(
            'HMGET',
            `${keyPrefix(queue)}meta`,
            'laneTurn',
            'freeTurn',
            'laneLimits',
            'laneWalk',
          );
          expect([turn, freeTurn, limits, walk].map((field) => field ?? undefined)).toEqual(
            Array.from({ length: 4 }, () => undefined),
          );
        }),
      ),
    );

    it.live('forget their windows and stops without another claim', () =>
      runTest(
        layer,
        Effect.gen(function* () {
          const queue = uniqueQueueName('lanes');
          const backend = yield* QueueBackend;
          yield* backend.rateLimitLane(queue, 'a', 20);
          yield* backend.rateLimitLane(queue, 'b', 60);
          expect(yield* keysOf(queue)).toContain('lane-rates');
          const left = yield* eventually(keysOf(queue), (keys) => !keys.includes('lane-rates'));
          expect(left).not.toContain('lane-ends');
        }),
      ),
    );

    it.live('go on with a change of their limits that its caller did not finish', () =>
      runTest(
        layer,
        Effect.gen(function* () {
          const queue = uniqueQueueName('lanes');
          const redis = yield* Redis.Redis;
          const backend = yield* QueueBackend;
          yield* backend.setLimits(queue, { perLane: { concurrency: 1 } });
          const lanes = Array.from({ length: 1_200 }, (_, i) => `lane-${i}`);
          yield* backend.add(
            queue,
            lanes.flatMap((lane) => [laned(`${lane}/0`, lane), laned(`${lane}/1`, lane)]),
          );
          expect(expectClaimedMany(yield* claimMany(queue, 't', 1_200))).toHaveLength(1_200);
          expect(yield* claim(queue, 't')).toMatchObject({ _tag: 'Empty' });
          // What the first of its scripts would leave, if the process ended there.
          yield* redis.send('HSET', `${keyPrefix(queue)}meta`, 'laneLimits', '2;;', 'laneWalk', '');
          let claimed = 0;
          while (claimed < 1_200) {
            const result = yield* backend.claim(queue, { token: 't', lockMs: LOCK_MS, count: 200 });
            const more = result._tag === 'Claimed' ? result.jobs.length : 0;
            // As long as there are lanes to look at, an idle worker is to ask again at once.
            expect(more > 0 || (result._tag === 'Empty' && result.nextDelayedInMs === 0)).toBe(true);
            claimed += more;
          }
          expect(yield* claim(queue, 't')).toEqual({ _tag: 'Empty', nextDelayedInMs: undefined });
        }),
      ),
    );
  });
}

describe('lanes in Postgres', () => {
  const layer = Layer.merge(PostgresBackend.layer().pipe(Layer.provide(POSTGRES_CLIENT)), POSTGRES_CLIENT);

  it.live('leave nothing behind once they have no jobs, limits or pause', () =>
    runTest(
      layer,
      Effect.gen(function* () {
        const queue = uniqueQueueName('lanes');
        const sql = yield* SqlClient.SqlClient;
        yield* useLanes(queue);
        expect(yield* sql`SELECT * FROM eq_lane WHERE queue = ${queue}`).toEqual([]);
        expect(yield* sql`SELECT * FROM eq_lane_change WHERE queue = ${queue}`).toEqual([]);
      }),
    ),
  );

  it.live('are served to the jobs that are added while the queue is obliterated', () =>
    runTest(
      layer,
      Effect.gen(function* () {
        const queue = uniqueQueueName('lanes');
        const backend = yield* QueueBackend;
        let left = 0;
        for (let round = 0; round < 15; round++) {
          let isOver = false;
          let added = 0;
          const add = Effect.suspend(() => backend.add(queue, [laned(`${round}/${added++}`, `lane-${added % 7}`)]));
          yield* Effect.all(
            [
              ...[1, 2, 3].map(() => Effect.repeat(add, { until: () => isOver })),
              Effect.repeat(claimMany(queue, 't', 2), { until: () => isOver }),
              Effect.repeat(backend.obliterate(queue), { times: 3 }).pipe(
                Effect.andThen(
                  Effect.sync(() => {
                    isOver = true;
                  }),
                ),
              ),
            ],
            { concurrency: 'unbounded' },
          );
          const { waiting } = yield* backend.getCounts(queue);
          left += waiting;
          // The first claim may only find out that there are lanes.
          const counts = yield* eventually(
            Effect.andThen(claimMany(queue, 't', 100), backend.getCounts(queue)),
            (now) => now.waiting === 0,
          );
          expect(counts.active).toBeGreaterThanOrEqual(waiting);
        }
        expect(left).toBeGreaterThan(0);
      }),
    ),
  );
});
