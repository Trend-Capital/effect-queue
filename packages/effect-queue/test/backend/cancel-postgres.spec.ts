import { describe, expect, it } from '@effect/vitest';
import { Context, Data, Deferred, Effect, Fiber, Layer } from 'effect';
import type { Scope } from 'effect';
import { SqlClient } from 'effect/sql';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import {
  claim,
  claimMany,
  complete,
  expectClaimed,
  expectClaimedMany,
  fail,
  getJobOrFail,
  LOCK_MS,
  newJob,
  release,
} from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { eventually, NO_JOBS } from '../support/job-test.util.ts';
import { POSTGRES_CLIENT } from '../support/postgres.util.ts';

const TRANSACTIONAL = PostgresBackend.layer().pipe(Layer.provideMerge(POSTGRES_CLIENT));

class RollbackError extends Data.TaggedError('RollbackError') {}

/** Runs `first` in a transaction that is only ended once `second` waits for one of its locks. Returns both results. */
function overlap<A, B, E1, E2>(
  first: Effect.Effect<A, E1, QueueBackend>,
  second: Effect.Effect<B, E2, QueueBackend>,
  end: 'commit' | 'rollback' = 'commit',
) {
  return Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const isDone = yield* Deferred.make<{ readonly pid: number; readonly result: A }>();
    const mayEnd = yield* Deferred.make<void>();
    const holder = yield* sql
      .withTransaction(
        Effect.gen(function* () {
          const result = yield* first;
          const [session] = yield* sql<{ readonly pid: number }>`SELECT pg_backend_pid() AS pid`;
          yield* Deferred.succeed(isDone, { pid: session?.pid ?? 0, result });
          yield* Deferred.await(mayEnd);
          return end === 'commit' ? undefined : yield* new RollbackError();
        }),
      )
      .pipe(
        Effect.catchTag('RollbackError', () => Effect.void),
        Effect.tapCause((cause) => Deferred.failCause(isDone, cause as never)),
        Effect.forkScoped,
      );
    const { pid, result } = yield* Deferred.await(isDone);
    const waiting = yield* Effect.forkScoped(second);
    yield* eventually(
      sql`SELECT pid FROM pg_stat_activity WHERE ${pid} = ANY(pg_blocking_pids(pid))`,
      (blocked) => blocked.length > 0,
    );
    yield* Deferred.succeed(mayEnd, undefined);
    yield* Fiber.join(holder);
    return [result, yield* Fiber.join(waiting)] as const;
  });
}

/** The jobs that `operation` has locked by the time it gets to `id`, which another transaction holds. */
function lockedBefore<A, E>(queue: string, id: string, operation: Effect.Effect<A, E, QueueBackend>) {
  return Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const outside = Effect.updateContext(operation, (context: Context.Context<QueueBackend>) =>
      Context.omit(sql.transactionService)(context),
    );
    const { locked, running } = yield* sql.withTransaction(
      Effect.gen(function* () {
        const [session] = yield* sql<{ readonly pid: number }>`
          SELECT pg_backend_pid() AS pid FROM eq_job WHERE queue = ${queue} AND id = ${id} FOR UPDATE
        `;
        const fiber = yield* Effect.forkScoped(outside);
        yield* eventually(
          // Not pg_stat_activity, which a transaction reads only once.
          sql`SELECT pid FROM pg_locks WHERE NOT granted AND ${session?.pid ?? 0} = ANY(pg_blocking_pids(pid))`,
          (blocked) => blocked.length > 0,
        );
        const jobs = yield* sql<{ readonly id: string }>`SELECT id FROM eq_job WHERE queue = ${queue}`;
        const free = yield* sql<{ readonly id: string }>`
          SELECT id FROM eq_job WHERE queue = ${queue} FOR UPDATE SKIP LOCKED
        `;
        const isFree = new Set(free.map((job) => job.id));
        return { running: fiber, locked: jobs.map((job) => job.id).filter((other) => !isFree.has(other)) };
      }),
    );
    yield* Fiber.join(running);
    return locked;
  });
}

const cancel = (queue: string, id: string, children = false) =>
  Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.cancel(queue, id, { children }));

const sweep = (queue: string, maxStalledCount: number) =>
  Effect.flatMap(Effect.service(QueueBackend), (backend) =>
    backend.recoverStalled(queue, { maxStalledCount, intervalMs: 1 }),
  );

describe('cancelling in Postgres while another transaction has the job', () => {
  function test(
    title: string,
    body: (queue: string) => Effect.Effect<void, unknown, QueueBackend | SqlClient.SqlClient | Scope.Scope>,
  ) {
    it.live(title, () => runTest(TRANSACTIONAL, body(uniqueQueueName('pg-cancel'))), 30_000);
  }

  const settlements = {
    completion: { run: complete, state: JobState.COMPLETED, late: 'finished' },
    failure: { run: fail, state: JobState.FAILED, late: 'finished' },
    release: { run: release, state: JobState.WAITING, late: 'cancelled' },
  } as const;

  for (const [kind, { late, run, state }] of Object.entries(settlements)) {
    test(`a ${kind} that waits for a cancellation ends the job as cancelled`, (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.add(queue, [newJob('a')]);
        expectClaimed(yield* claim(queue, 't'));
        expect(yield* overlap(cancel(queue, 'a'), run(queue, 'a', 't'))).toEqual(['requested', JobState.CANCELLED]);
        expect((yield* getJobOrFail(queue, 'a')).state).toBe(JobState.CANCELLED);
      }));

    test(`a ${kind} that waits for a cancellation that is rolled back stands`, (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.add(queue, [newJob('a')]);
        expectClaimed(yield* claim(queue, 't'));
        const results = yield* overlap(cancel(queue, 'a'), run(queue, 'a', 't'), 'rollback');
        expect(results).toEqual(['requested', state]);
        expect((yield* getJobOrFail(queue, 'a')).state).toBe(state);
        expect(yield* backend.getCancelRequests(queue)).toEqual([]);
      }));

    test(`a cancellation that waits for a ${kind} sees what came of it`, (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.add(queue, [newJob('a')]);
        expectClaimed(yield* claim(queue, 't'));
        expect(yield* overlap(run(queue, 'a', 't'), cancel(queue, 'a'))).toEqual([state, late]);
      }));
  }

  test('a cancellation that waits for a claim asks the new run to stop', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* backend.add(queue, [newJob('a')]);
      const [, result] = yield* overlap(claim(queue, 't'), cancel(queue, 'a'));
      expect(result).toBe('requested');
      expect(yield* complete(queue, 'a', 't')).toBe(JobState.CANCELLED);
    }));

  test('a cancellation that waits for a sweep cancels what the sweep put back, or finds it failed', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      for (const [maxStalledCount, late] of [
        [1, 'cancelled'],
        [0, 'finished'],
      ] as const) {
        const id = `job-${maxStalledCount}`;
        yield* backend.add(queue, [newJob(id)]);
        expectClaimed(yield* claim(queue, 't', 1));
        yield* Effect.sleep('10 millis');
        const [swept, result] = yield* overlap(sweep(queue, maxStalledCount), cancel(queue, id));
        expect([...swept.requeued, ...swept.failed]).toEqual([id]);
        expect(result).toBe(late);
      }
    }));

  test('a sweep that waits for a cancellation leaves the job to the next one, which cancels it', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* backend.addFlow({
        queue,
        job: newJob('parent'),
        children: [{ queue, job: newJob('a'), children: [], onFailure: 'ignore' }],
      });
      expectClaimed(yield* claim(queue, 't', 1));
      yield* Effect.sleep('10 millis');
      // Over the limit, and with a parent, so that the sweep fails it in a transaction of its own.
      const [result, swept] = yield* overlap(cancel(queue, 'a'), sweep(queue, 0));
      expect(result).toBe('requested');
      const ended = [swept, yield* Effect.andThen(Effect.sleep('5 millis'), sweep(queue, 0))];
      expect(ended.flatMap((sweeps) => sweeps.cancelled)).toEqual(['a']);
      expect(ended.flatMap((sweeps) => [...sweeps.failed, ...sweeps.requeued])).toEqual([]);
    }));

  test('what locks several jobs of a flow does so from the last one added to the first', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const leaf = (id: string) => ({ queue, job: newJob(id), children: [], onFailure: 'fail' }) as const;
      const flow = { queue, job: newJob('root'), children: ['a', 'b', 'c'].map(leaf) };
      yield* backend.addFlow(flow);
      expectClaimedMany(yield* claimMany(queue, 't', 3));
      const locks = ['a', 'b', 'c'].map((id) => ({ id, token: 't' }));
      // Settling a child locks it and then its parent, so everything else has to go the same way round.
      expect(yield* lockedBefore(queue, 'b', cancel(queue, 'root', true))).toEqual(['c']);
      expect(yield* lockedBefore(queue, 'b', backend.extendLocks(queue, locks, LOCK_MS))).toEqual(['c']);
    }));

  test('a cancellation of a flow, its settlements, renewals and a sweep do not deadlock', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      for (let round = 0; round < 6; round++) {
        const flows = Array.from({ length: 4 }, (_, i) => `flow-${round}-${i}`);
        yield* Effect.forEach(flows, (flow) =>
          backend.addFlow({
            queue,
            job: newJob(flow),
            children: Array.from({ length: 8 }, (_, i) => ({
              queue,
              job: newJob(`${flow}/${i}`),
              onFailure: 'fail',
              children: ['x', 'y'].map((leaf) => ({
                queue,
                job: newJob(`${flow}/${i}/${leaf}`),
                onFailure: 'fail',
                children: [],
              })),
            })),
          }),
        );
        const ids = expectClaimedMany(yield* claimMany(queue, 't', 1_000)).map((job) => job.id);
        const [settled, stalled, renewed] = [0, 1, 2].map((part) => ids.filter((_, i) => i % 3 === part));
        const locks = (some: ReadonlyArray<string> = []) => some.map((id) => ({ id, token: 't' }));
        yield* backend.extendLocks(queue, locks(stalled), 1);
        yield* Effect.sleep('5 millis');
        const all = { concurrency: 'unbounded', discard: true } as const;
        yield* Effect.all(
          [
            Effect.forEach(flows, (flow) => backend.cancel(queue, flow, { children: true }), all),
            Effect.forEach(settled ?? [], (id) => complete(queue, id, 't'), all),
            sweep(queue, 0),
            backend.extendLocks(queue, locks(renewed), LOCK_MS).pipe(Effect.repeat({ times: 4 })),
            backend.extendLocks(queue, locks(renewed?.toReversed()), LOCK_MS).pipe(Effect.repeat({ times: 4 })),
          ],
          all,
        );
        yield* Effect.forEach(renewed ?? [], (id) => release(queue, id, 't'), all);
        yield* Effect.sleep('5 millis');
        yield* sweep(queue, 0);
      }
      const { cancelled, completed, failed, ...rest } = yield* backend.getCounts(queue);
      expect({ ...rest, cancelled: 0, completed: 0, failed: 0 }).toEqual(NO_JOBS);
      expect(cancelled + completed + failed).toBe(6 * 4 * 25);
      yield* backend.obliterate(queue);
    }));
});
