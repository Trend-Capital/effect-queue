import { describe, expect, it } from '@effect/vitest';
import { Effect, Fiber, Random } from 'effect';
import type { Scope } from 'effect';
import { SqlClient } from 'effect/sql';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { NewFlowChild } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import {
  claim,
  claimMany,
  complete,
  expectClaimed,
  expectClaimedMany,
  fail,
  getJobOrFail,
  newJob,
} from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { eventually, NO_JOBS } from '../support/job-test.util.ts';
import { awaitBlocked, lockedBefore, outside, overlap, TRANSACTIONAL } from '../support/postgres-lock.util.ts';

function child(queue: string, id: string, overrides: Partial<NewFlowChild> = {}): NewFlowChild {
  return { queue, job: newJob(id), children: [], onFailure: 'ignore', ...overrides };
}

const suspend = (queue: string, id: string, token: string, key: string, children: ReadonlyArray<NewFlowChild>) =>
  Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.suspend(queue, { id, token, key, children }));

const stateOf = (queue: string, id: string) => Effect.map(getJobOrFail(queue, id), (job) => job.state);

describe('flows in Postgres while another transaction has their jobs', () => {
  function test(
    title: string,
    body: (queue: string) => Effect.Effect<void, unknown, QueueBackend | SqlClient.SqlClient | Scope.Scope>,
  ) {
    it.live(title, () => runTest(TRANSACTIONAL, body(uniqueQueueName('pg-flow'))), 30_000);
  }

  /** A job that is being handled, with the token 'parent'. */
  const startParent = (queue: string) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* backend.add(queue, [newJob('parent')]);
      expectClaimed(yield* claim(queue, 'parent'));
    });

  test('a flow that waits for another one past its last moment is not added', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const sql = yield* SqlClient.SqlClient;
      const notAfter = (yield* backend.time(queue)) + 500;
      const flow = { queue, job: newJob('same'), children: [] };
      const { adding } = yield* sql.withTransaction(
        Effect.gen(function* () {
          yield* backend.addFlow(flow);
          const [session] = yield* sql<{ readonly pid: number }>`SELECT pg_backend_pid() AS pid`;
          const fiber = yield* Effect.forkScoped(Effect.flip(outside(sql, backend.addFlows([flow], { notAfter }))));
          yield* awaitBlocked(sql, session?.pid ?? 0);
          yield* outside(
            sql,
            eventually(backend.time(queue), (now) => now > notAfter),
          );
          yield* backend.remove(queue, 'same', {});
          return { adding: fiber };
        }),
      );
      expect(String((yield* Fiber.join(adding)).cause)).toContain('too late');
      expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
    }));

  test('a cancellation with the children that waits for the parent to add them reaches them', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* startParent(queue);
      const [, result] = yield* overlap(
        suspend(queue, 'parent', 'parent', 'k', [
          child(queue, 'a', { children: [child(queue, 'leaf')] }),
          child(queue, 'b'),
        ]),
        backend.cancel(queue, 'parent', { children: true }),
      );
      expect(result).toBe('cancelled');
      expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, cancelled: 4 });
    }));

  test('a removal with the children that waits for the parent to add them removes them', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* startParent(queue);
      const [, result] = yield* overlap(
        suspend(queue, 'parent', 'parent', 'k', [child(queue, 'a'), child(queue, 'b')]),
        backend.remove(queue, 'parent', { children: true }),
      );
      expect(result).toBe('removed');
      expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
    }));

  test('a parent that waits for its cancellation adds no children', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* startParent(queue);
      const [, result] = yield* overlap(
        backend.cancel(queue, 'parent', { children: true }),
        suspend(queue, 'parent', 'parent', 'k', [child(queue, 'a')]),
      );
      expect(result).toEqual({ _tag: 'Settled', state: JobState.CANCELLED });
      expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, cancelled: 1 });
    }));

  test('the last two children to end at once put the parent in line once', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* startParent(queue);
      yield* suspend(queue, 'parent', 'parent', 'k', [child(queue, 'a'), child(queue, 'b')]);
      expectClaimedMany(yield* claimMany(queue, 't', 2));
      yield* overlap(complete(queue, 'a', 't'), fail(queue, 'b', 't'));
      expect(yield* stateOf(queue, 'parent')).toBe(JobState.WAITING);
      expect((yield* backend.getChildPage(queue, 'parent', { from: 0, limit: 1 })).counts).toEqual({
        pending: 0,
        completed: 1,
        failed: 1,
      });
    }));

  test('a child that is detached while it ends is counted once', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* startParent(queue);
      yield* suspend(
        queue,
        'parent',
        'parent',
        'k',
        ['a', 'b', 'c'].map((id) => child(queue, id)),
      );
      expectClaimedMany(yield* claimMany(queue, 't', 3));
      yield* overlap(complete(queue, 'a', 't'), backend.detachChild(queue, 'a'));
      yield* overlap(backend.detachChild(queue, 'b'), complete(queue, 'b', 't'));
      expect(yield* stateOf(queue, 'parent')).toBe(JobState.WAITING_CHILDREN);
      expect((yield* backend.getChildPage(queue, 'parent', { from: 0, limit: 1 })).counts).toEqual({
        pending: 1,
        completed: 0,
        failed: 0,
      });
      yield* complete(queue, 'c', 't');
      expect(yield* stateOf(queue, 'parent')).toBe(JobState.WAITING);
    }));

  test('removing the children leaves alone a job that is detached from one of them meanwhile', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* startParent(queue);
      const grown = (id: string) => child(queue, id, { children: [child(queue, `${id}-leaf`)] });
      yield* suspend(queue, 'parent', 'parent', 'k', [grown('a'), grown('b')]);
      expect(expectClaimed(yield* claim(queue, 'leaf')).id).toBe('a-leaf');
      const [, count] = yield* overlap(
        backend.detachChild(queue, 'a-leaf'),
        backend.removePendingChildren(queue, 'parent'),
      );
      expect(count).toBe(2);
      expect(yield* stateOf(queue, 'a-leaf')).toBe(JobState.ACTIVE);
      expect(yield* stateOf(queue, 'parent')).toBe(JobState.WAITING);
    }));

  test('removing or cancelling a parent with its children leaves alone one that is detached meanwhile', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      for (const id of ['one', 'two']) {
        yield* backend.addFlow({
          queue,
          job: newJob(id),
          children: [child(queue, `${id}-a`), child(queue, `${id}-b`)],
        });
      }
      yield* overlap(backend.detachChild(queue, 'one-a'), backend.remove(queue, 'one', { children: true }));
      yield* overlap(backend.detachChild(queue, 'two-a'), backend.cancel(queue, 'two', { children: true }));
      expect(yield* stateOf(queue, 'one-a')).toBe(JobState.WAITING);
      expect(yield* stateOf(queue, 'two-a')).toBe(JobState.WAITING);
      expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, waiting: 2, cancelled: 2 });
    }));

  test('obliterating a queue fails the parent on another one of a child that is retried meanwhile', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const children = `${queue}-children`;
      yield* backend.addFlow({
        queue,
        job: newJob('parent'),
        children: [child(children, 'a', { onFailure: 'fail' })],
      });
      yield* backend.cancel(children, 'a', {});
      expect(yield* stateOf(queue, 'parent')).toBe(JobState.FAILED);
      yield* overlap(backend.retryJob(children, 'a'), backend.obliterate(children));
      expect(yield* stateOf(queue, 'parent')).toBe(JobState.FAILED);
      expect(yield* backend.getCounts(children)).toEqual(NO_JOBS);
    }));

  test('two parents that add a child with the same id at once: one of them gets it', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* backend.add(queue, [newJob('one'), newJob('two')]);
      expectClaimedMany(yield* claimMany(queue, 't', 2));
      const results = yield* overlap(
        suspend(queue, 'one', 't', 'k', [child(queue, 'same')]),
        suspend(queue, 'two', 't', 'k', [child(queue, 'same')]),
      );
      expect(results).toEqual([
        { _tag: 'Settled', state: JobState.WAITING_CHILDREN },
        { _tag: 'Conflict', queue, id: 'same' },
      ]);
      expect(yield* complete(queue, 'two', 't')).toBe(JobState.COMPLETED);
    }));

  test('removing children locks them from the last one added to the first', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* startParent(queue);
      yield* suspend(
        queue,
        'parent',
        'parent',
        'k',
        ['a', 'b', 'c'].map((id) => child(queue, id)),
      );
      expect(yield* lockedBefore(queue, 'b', backend.removePendingChildren(queue, 'parent'))).toEqual(['c']);
    }));

  test('waiting for the results of a flow locks its jobs from the last one added to the first, last in first out too', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const jobs = ['a', 'b', 'c'].map((id) => newJob(id, { isLifo: true }));
      yield* backend.add(queue, jobs);
      const waiting = Effect.forEach(jobs, ({ id }) => backend.awaitResult(queue, id), { concurrency: 3 });
      const sql = yield* SqlClient.SqlClient;
      const isLocked = eventually(
        sql`SELECT id FROM eq_job WHERE queue = ${queue} AND is_awaited`,
        (awaited) => awaited.length === jobs.length,
      );
      const locking = Effect.race(waiting, isLocked);
      expect(yield* lockedBefore(queue, 'b', locking)).toEqual(['c']);
    }));

  test('children that end while their parents wait again, are cancelled or lose them do not deadlock', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const all = { concurrency: 'unbounded', discard: true } as const;
      const parents = Array.from({ length: 6 }, (_, i) => `parent-${i}`);
      yield* backend.add(
        queue,
        parents.map((id) => newJob(id, { priority: 1 })),
      );
      for (let round = 0; round < 12; round++) {
        const jobs = expectClaimedMany(yield* claimMany(queue, 't', 60, 30_000)).map((job) => job.id);
        yield* Effect.forEach(
          jobs,
          (id) =>
            Effect.gen(function* () {
              if (!id.startsWith('parent')) {
                yield* (yield* Random.nextInt) % 3 === 0 ? fail(queue, id, 't') : complete(queue, id, 't');
                return;
              }
              const children = Array.from({ length: 8 }, (_, i) =>
                child(queue, `${id}/${round}/${i}`, {
                  onFailure: (['ignore', 'continue', 'remove'] as const)[i % 3] ?? 'ignore',
                  children: i === 0 ? [child(queue, `${id}/${round}/leaf`)] : [],
                }),
              );
              yield* suspend(queue, id, 't', `round-${round}`, children);
              yield* Effect.all(
                [
                  backend.detachChild(queue, `${id}/${round}/7`),
                  round % 3 === 0 ? backend.removePendingChildren(queue, id) : Effect.void,
                  round > 8 ? backend.cancel(queue, id, { children: true }) : Effect.void,
                ],
                all,
              );
            }),
          all,
        );
      }
      const counts = yield* Effect.forEach(parents, (id) =>
        Effect.map(backend.getChildPage(queue, id, { from: 0, limit: 1 }), (page) => page.counts),
      );
      // The counters agree with the records, whatever happened.
      const sql = yield* SqlClient.SqlClient;
      const rows = yield* sql<{ readonly id: string; readonly pending: number }>`
        SELECT id, pending_children::integer AS pending FROM eq_job WHERE queue = ${queue} AND id LIKE 'parent-_'
        ORDER BY id
      `;
      expect(rows.map((row) => row.pending)).toEqual(counts.map((each) => each.pending));
      yield* backend.obliterate(queue);
    }));
});
