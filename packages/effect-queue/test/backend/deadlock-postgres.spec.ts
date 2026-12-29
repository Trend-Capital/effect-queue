import { describe, expect, it } from '@effect/vitest';
import { Deferred, Effect, Fiber } from 'effect';
import type { Scope } from 'effect';
import { SqlClient } from 'effect/sql';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { QueueBackendShape } from '../../src/backend/queue-backend.service.ts';
import { claimMany, expectClaimedMany, LOCK_MS, newJob } from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { eventually } from '../support/job-test.util.ts';
import { outside, TRANSACTIONAL } from '../support/postgres-lock.util.ts';

const laned = (id: string, more: Parameters<typeof newJob>[1] = {}) =>
  newJob(id, { ...more, options: { ...newJob(id).options, lane: 'x' } });

function test(
  title: string,
  body: (queue: string) => Effect.Effect<void, unknown, QueueBackend | SqlClient.SqlClient | Scope.Scope>,
) {
  it.live(title, () => runTest(TRANSACTIONAL, body(uniqueQueueName('lanes'))));
}

/** Starts one operation after the other while a job with the id that they add is added by a transaction, which is undone then. */
function startWhileTaken<A, B>(
  queue: string,
  id: string,
  first: Effect.Effect<A, unknown, QueueBackend>,
  second: Effect.Effect<B, unknown, QueueBackend>,
) {
  return Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const backend = yield* QueueBackend;
    const running = yield* Deferred.make<ReadonlyArray<Fiber.Fiber<A | B, unknown>>>();
    /** Waits until so many sessions wait for this one, or for another that does. */
    const awaitWaiting = (count: number) =>
      eventually(
        sql`
          WITH waiting AS MATERIALIZED (SELECT DISTINCT pid, pg_blocking_pids(pid) AS by FROM pg_locks WHERE NOT granted),
          own AS (SELECT pid FROM waiting WHERE pg_backend_pid() = ANY(by))
          SELECT pid FROM waiting WHERE pid IN (SELECT pid FROM own) OR by && ARRAY(SELECT pid FROM own)
        `,
        (rows) => rows.length >= count,
      );
    yield* Effect.flip(
      sql.withTransaction(
        Effect.gen(function* () {
          yield* backend.add(queue, [newJob(id)]);
          const one = yield* Effect.forkScoped(outside(sql, first));
          yield* awaitWaiting(1);
          const other = yield* Effect.forkScoped(outside(sql, second));
          yield* awaitWaiting(2);
          yield* Deferred.succeed(running, [one, other]);
          return yield* Effect.fail('undo');
        }),
      ),
    );
    return yield* Effect.forEach(yield* Deferred.await(running), (fiber) => Fiber.join(fiber));
  });
}

describe('dispatches on Postgres that share ids', () => {
  test('lock the row of the queue first for the first jobs with a lane', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const results = yield* startWhileTaken(
        queue,
        'same',
        backend.add(queue, [laned('same')]),
        backend.addFlow({ queue, job: laned('same'), children: [] }),
      );
      expect(results).toEqual([[{ id: 'same', isDuplicate: false }], { _tag: 'Duplicate' }]);
      expect(expectClaimedMany(yield* claimMany(queue, 't', 5)).map(({ id }) => id)).toEqual(['same']);
    }));

  for (const [kind, add] of Object.entries<
    (backend: QueueBackendShape, queue: string) => Effect.Effect<unknown, unknown>
  >({
    'a plain one': (backend, queue) => backend.add(queue, [newJob('a'), newJob('z')]),
    'one of flows': (backend, queue) =>
      backend.addFlows([
        { queue, job: newJob('a'), children: [] },
        { queue, job: newJob('z'), children: [] },
      ]),
  })) {
    test(`all come through: ${kind}, and one with a key that has them the other way round`, (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const deduplication = { id: 'key', mode: 'until-finished' } as const;
        yield* startWhileTaken(
          queue,
          'a',
          add(backend, queue),
          backend.add(queue, [newJob('z', { deduplication }), newJob('a')]),
        );
        expect((yield* backend.getCounts(queue)).waiting).toBe(2);
      }));
  }
});

describe('a lane on Postgres', () => {
  test('passes a turn on when it has more active jobs than it may', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* backend.setLimits(queue, { perLane: { concurrency: 1 } });
      yield* backend.add(queue, [laned('a'), laned('b'), laned('c'), newJob('free')]);
      // The lane has its turn.
      yield* backend.pauseLane(queue, 'other');
      yield* backend.claimJobs(queue, ['a', 'b'], { token: 't', lockMs: LOCK_MS });
      expect(expectClaimedMany(yield* claimMany(queue, 't', 5)).map(({ id }) => id)).toEqual(['free']);
      yield* backend.complete(queue, { id: 'a', token: 't', result: '1', retention: true });
      expect((yield* claimMany(queue, 't', 5))._tag).toBe('Empty');
      yield* backend.complete(queue, { id: 'b', token: 't', result: '1', retention: true });
      expect(expectClaimedMany(yield* claimMany(queue, 't', 5)).map(({ id }) => id)).toEqual(['c']);
    }));
});
