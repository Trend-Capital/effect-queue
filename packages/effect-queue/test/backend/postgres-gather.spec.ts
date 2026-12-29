import { describe, expect, it } from '@effect/vitest';
import { Deferred, Effect, Exit, Fiber, Schema, Tracer } from 'effect';
import type { Scope } from 'effect';
import { SqlClient } from 'effect/sql';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { NewJob } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { outside, TRANSACTIONAL } from '../support/postgres-lock.util.ts';

const OPTIONS = {
  attempts: 1,
  backoff: { type: 'fixed', delay: 0 },
  removeOnComplete: false,
  removeOnFail: false,
} as const;

/** Runs `effect` and counts the round trips to the database. */
function countRequests<A, E, R>(effect: Effect.Effect<A, E, R>) {
  return Effect.suspend(() => {
    let requests = 0;
    const counting = Tracer.make({
      span: (options) => {
        requests += options.kind === 'client' ? 1 : 0;
        return new Tracer.NativeSpan(options);
      },
    });
    return Effect.map(Effect.withTracer(effect, counting), (result) => ({ requests, result }));
  });
}

describe('dispatches to Postgres at the same time', () => {
  function test(
    title: string,
    body: (
      queue: JobQueue.JobQueue<typeof Schema.Number, typeof Schema.Number>,
    ) => Effect.Effect<void, unknown, QueueBackend | SqlClient.SqlClient | Scope.Scope>,
  ) {
    it.live(
      title,
      () => {
        const queue = JobQueue.define({
          name: uniqueQueueName('pg-gather'),
          payload: Schema.Number,
          result: Schema.Number,
        });
        return runTest(TRANSACTIONAL, Effect.andThen(body(queue), Effect.ignore(queue.obliterate())));
      },
      30_000,
    );
  }

  test('share a statement, and wait in the order of the calls', (queue) =>
    Effect.gen(function* () {
      const payloads = Array.from({ length: 100 }, (_, i) => i);
      const { requests, result } = yield* countRequests(
        Effect.forEach(payloads, (payload) => queue.dispatch(payload), { concurrency: 'unbounded' }),
      );
      expect(requests).toBe(1);
      expect(new Set(result.map((added) => added.id)).size).toBe(100);
      const { jobs } = yield* queue.getJobs(JobState.WAITING, { limit: 100 });
      expect(jobs.map((job) => job.payload)).toEqual(payloads);
    }));

  test('are not held up by one whose id another transaction is adding', (queue) =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const blocked = yield* sql.withTransaction(
        Effect.gen(function* () {
          yield* queue.dispatch(0, { jobId: 'taken' });
          const waiting = yield* Effect.forkScoped(outside(sql, queue.dispatch(1, { jobId: 'taken' })), {
            startImmediately: true,
          });
          yield* outside(
            sql,
            Effect.forEach([2, 3, 4], (payload) => queue.dispatch(payload), { concurrency: 'unbounded' }),
          );
          return waiting;
        }),
      );
      expect((yield* Fiber.join(blocked)).isDuplicate).toBe(true);
      expect((yield* queue.getCounts()).waiting).toBe(4);
    }));

  test('are not held up by one with a lane, which waits for the row of the queue', (queue) =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const laned = yield* sql.withTransaction(
        Effect.gen(function* () {
          // The first job of a queue that has a lane needs it.
          yield* sql`INSERT INTO eq_queue (name) VALUES (${queue.name})`;
          const waiting = yield* Deferred.make<Fiber.Fiber<unknown, unknown>>();
          yield* outside(
            sql,
            Effect.gen(function* () {
              yield* Deferred.succeed(waiting, yield* Effect.forkScoped(queue.dispatch(1, { lane: 'x' })));
              yield* Effect.forEach([2, 3, 4], (payload) => queue.dispatch(payload), { concurrency: 'unbounded' });
            }),
          );
          return yield* Deferred.await(waiting);
        }),
      );
      yield* Fiber.join(laned);
      expect((yield* queue.getCounts()).waiting).toBe(4);
    }));

  test('do not end up in the transaction of one of them', (queue) =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const rolledBack = sql.withTransaction(Effect.andThen(queue.dispatch(0), Effect.fail('undone')));
      const exits = yield* Effect.forEach(
        [rolledBack, queue.dispatch(1), queue.dispatch(2)],
        (dispatch) => Effect.exit(dispatch),
        { concurrency: 'unbounded' },
      );
      expect(exits.map(Exit.isSuccess)).toEqual([false, true, true]);
      const { jobs } = yield* queue.getJobs(JobState.WAITING, { limit: 10 });
      expect(jobs.map((job) => job.payload).toSorted()).toEqual([1, 2]);
    }));

  test('do not fail because of one that the server refuses', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const add = (id: string, data: string) =>
        Effect.exit(
          backend.add(queue.name, [
            { id, hasOwnId: true, data, options: OPTIONS, priority: 0, delayMs: 0 },
          ] satisfies ReadonlyArray<NewJob>),
        );
      const exits = yield* Effect.all([add('a', '1'), add('b', '\u0000'), add('c', '3')], { concurrency: 'unbounded' });
      expect(exits.map(Exit.isSuccess)).toEqual([true, false, true]);
      expect((yield* queue.getCounts()).waiting).toBe(2);
    }));

  test('take a few statements when they wait for their jobs, the first ones of a process too', (queue) =>
    Effect.gen(function* () {
      const payloads = Array.from({ length: 300 }, (_, i) => i);
      yield* Effect.forkScoped(JobWorker.run(queue, (job) => Effect.succeed(job.payload), { concurrency: 100 }));
      const { requests, result } = yield* countRequests(
        Effect.forEach(payloads, (payload) => queue.execute(payload), { concurrency: 'unbounded' }),
      );
      expect(result).toEqual(payloads);
      // It was over a thousand when each renewed the mailbox and stored its wait and its job by itself.
      expect(requests).toBeLessThan(60);
    }));
});
