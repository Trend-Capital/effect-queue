import { describe, expect, it } from '@effect/vitest';
import { Effect, Fiber } from 'effect';
import type { Scope } from 'effect';
import { SqlClient } from 'effect/sql';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { newJob, OPTIONS } from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { NO_JOBS } from '../support/job-test.util.ts';
import { awaitBlocked, lockedBefore, outside, TRANSACTIONAL } from '../support/postgres-lock.util.ts';

describe('obliterate in Postgres while the queue is still used', () => {
  function test(
    title: string,
    body: (queue: string) => Effect.Effect<void, unknown, QueueBackend | SqlClient.SqlClient | Scope.Scope>,
  ) {
    it.live(title, () => runTest(TRANSACTIONAL, body(uniqueQueueName('pg-obliterate'))), 40_000);
  }

  /** The first rows of a table are the ones that a delete without an order takes first. */
  const addOneByOne = (queue: string, ids: ReadonlyArray<string>) =>
    Effect.flatMap(Effect.service(QueueBackend), (backend) =>
      Effect.forEach(ids, (id) => backend.add(queue, [newJob(id)]), { discard: true }),
    );

  test('locks the jobs in the order that everything else does', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* addOneByOne(queue, ['a', 'b', 'c']);
      expect(yield* lockedBefore(queue, 'b', backend.obliterate(queue))).toEqual(['c']);
      expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
    }));

  test('leaves no part of a flow that is added while it waits', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const sql = yield* SqlClient.SqlClient;
      yield* backend.add(queue, [newJob('held')]);
      const obliterating = yield* sql.withTransaction(
        Effect.gen(function* () {
          const [session] = yield* sql<{ readonly pid: number }>`
            SELECT pg_backend_pid() AS pid FROM eq_job WHERE queue = ${queue} FOR UPDATE
          `;
          const fiber = yield* Effect.forkScoped(outside(sql, backend.obliterate(queue)));
          yield* awaitBlocked(sql, session?.pid ?? 0);
          yield* outside(
            sql,
            backend.addFlow({
              queue,
              job: newJob('parent', { metadata: { tenant: 'a' }, index: ['tenant'] }),
              children: [{ queue, job: newJob('child'), children: [], onFailure: 'fail' }],
            }),
          );
          return fiber;
        }),
      );
      yield* Fiber.join(obliterating);
      const { jobs } = yield* backend.search(queue, { metadata: { tenant: 'a' }, order: 'asc', limit: 10 });
      const children = yield* backend.getChildren(queue, 'parent');
      const { waiting, ...counts } = yield* backend.getCounts(queue);
      // Either all of it is there or nothing is.
      expect({ found: jobs.length, children: children.length, waiting, parents: counts['waiting-children'] }).toEqual(
        waiting === 0
          ? { found: 0, children: 0, waiting: 0, parents: 0 }
          : { found: 1, children: 1, waiting: 1, parents: 1 },
      );
      yield* backend.obliterate(queue);
    }));

  test('goes through next to workers and bulk operations on the same jobs', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      for (let round = 0; round < 15; round++) {
        yield* backend.add(
          queue,
          Array.from({ length: 60 }, (_, i) =>
            newJob(`${round}-${i}`, {
              options: { ...OPTIONS, removeOnComplete: i % 2 === 0 },
              deduplication: i % 3 === 0 ? { id: `k${i}`, mode: 'until-finished' } : undefined,
            }),
          ),
        );
        const work = Effect.gen(function* () {
          const claimed = yield* backend.claim(queue, {
            token: 't',
            lockMs: 5_000,
            count: 20,
            limiter: { max: 1_000, durationMs: 1_000 },
          });
          const jobs = claimed._tag === 'Claimed' ? claimed.jobs : [];
          yield* Effect.forEach(
            jobs,
            ({ id }) =>
              Effect.catchTag(
                backend.complete(queue, { id, token: 't', result: '1', retention: false }),
                'LockLostError',
                () => Effect.void,
              ),
            { concurrency: 4 },
          );
        });
        yield* Effect.all(
          [work, work, backend.drain(queue, {}), backend.obliterate(queue), backend.obliterate(queue)],
          { concurrency: 'unbounded' },
        );
      }
      yield* backend.obliterate(queue);
      expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
    }));
});
