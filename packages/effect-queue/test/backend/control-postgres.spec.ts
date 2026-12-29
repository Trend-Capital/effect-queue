import { describe, expect, it } from '@effect/vitest';
import { Deferred, Effect, Fiber } from 'effect';
import type { Scope } from 'effect';
import { SqlClient } from 'effect/sql';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { NewFlowChild } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import {
  claim,
  claimMany,
  complete,
  drain,
  expectClaimed,
  expectClaimedMany,
  fail,
  finish,
  getJobOrFail,
  LOCK_MS,
  newJob,
} from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { NO_JOBS } from '../support/job-test.util.ts';
import { awaitBlocked, lockedBefore, outside, overlap, TRANSACTIONAL } from '../support/postgres-lock.util.ts';

const HOUR = 3_600_000;

type Backend = QueueBackend['Service'];

const use = <A, E>(f: (backend: Backend) => Effect.Effect<A, E>) => Effect.flatMap(Effect.service(QueueBackend), f);

describe('control in Postgres while another transaction has the job', () => {
  function test(
    title: string,
    body: (queue: string) => Effect.Effect<void, unknown, QueueBackend | SqlClient.SqlClient | Scope.Scope>,
  ) {
    it.live(title, () => runTest(TRANSACTIONAL, body(uniqueQueueName('pg-control'))), 40_000);
  }

  const edits = {
    updatePayload: (queue) => use((backend) => backend.updatePayload(queue, 'a', '"new"')),
    changePriority: (queue) => use((backend) => backend.changePriority(queue, 'a', 4)),
    changeDelay: (queue) => use((backend) => backend.changeDelay(queue, 'a', HOUR)),
    remove: (queue) => use((backend) => backend.remove(queue, 'a')),
  } satisfies Record<string, (queue: string) => Effect.Effect<string, unknown, QueueBackend>>;

  for (const [operation, run] of Object.entries(edits)) {
    test(`${operation} that waits for a claim leaves the job to its run`, (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.add(queue, [newJob('a')]);
        const [claimed, answer] = yield* overlap(claim(queue, 't'), run(queue));
        expect(answer).toBe('active');
        const { data, priority } = expectClaimed(claimed);
        expect(yield* getJobOrFail(queue, 'a')).toMatchObject({ data, priority, state: JobState.ACTIVE });
        expect(yield* complete(queue, 'a', 't')).toBe(JobState.COMPLETED);
      }));
  }

  const passedOver = {
    updatePayload: [edits.updatePayload, 'changed'],
    changePriority: [edits.changePriority, 'changed'],
    // These change nothing, but have the job locked all the same.
    promote: [(queue) => use((backend) => backend.promote(queue, 'a')), 'not-delayed'],
    retryJob: [(queue) => use((backend) => backend.retryJob(queue, 'a')), 'unfinished'],
  } satisfies Record<string, readonly [(queue: string) => Effect.Effect<string, unknown, QueueBackend>, string]>;

  for (const [operation, [run, expected]] of Object.entries(passedOver)) {
    test(`a job that a claim passed over because of ${operation} wakes the worker`, (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const sql = yield* SqlClient.SqlClient;
        yield* backend.add(queue, [newJob('a')]);
        const waiter = yield* backend.waiter(queue);
        yield* drain(waiter);
        const isEdited = yield* Deferred.make<void>();
        const mayEnd = yield* Deferred.make<void>();
        const editing = yield* sql
          .withTransaction(
            Effect.gen(function* () {
              expect(yield* run(queue)).toBe(expected);
              yield* Deferred.succeed(isEdited, undefined);
              yield* Deferred.await(mayEnd);
            }),
          )
          .pipe(Effect.forkScoped);
        yield* Deferred.await(isEdited);
        expect((yield* claim(queue, 't'))._tag).toBe('Empty');
        const started = Date.now();
        const waiting = yield* Effect.forkScoped(waiter.await(10_000));
        yield* Deferred.succeed(mayEnd, undefined);
        yield* Fiber.join(waiting);
        yield* Fiber.join(editing);
        expect(Date.now() - started).toBeLessThan(5_000);
        expect(expectClaimed(yield* claim(queue, 't')).id).toBe('a');
      }));
  }

  test('retryJobs leaves a job that was retried and failed again before its turn', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const sql = yield* SqlClient.SqlClient;
      const parent = `${queue}-parents`;
      yield* backend.addFlow({
        queue: parent,
        job: newJob('p'),
        children: [{ queue, job: newJob('a'), children: [], onFailure: 'ignore' }],
      });
      yield* finish(queue, 'a', { isFailure: true });
      const retrying = yield* sql.withTransaction(
        Effect.gen(function* () {
          const [session] = yield* sql<{ readonly pid: number }>`
            SELECT pg_backend_pid() AS pid FROM eq_job WHERE queue = ${queue} AND id = 'a' FOR UPDATE
          `;
          const fiber = yield* Effect.forkScoped(outside(sql, backend.retryJobs(queue, { state: JobState.FAILED })));
          yield* awaitBlocked(sql, session?.pid ?? 0);
          yield* backend.retryJob(queue, 'a');
          yield* finish(queue, 'a', { isFailure: true });
          return fiber;
        }),
      );
      expect(yield* Fiber.join(retrying)).toBe(0);
      expect((yield* getJobOrFail(queue, 'a')).state).toBe(JobState.FAILED);
    }));

  test('a job whose parent is gone does not wait for the job that has its id now', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const sql = yield* SqlClient.SqlClient;
      const endings: ReadonlyArray<Effect.Effect<unknown, unknown, QueueBackend>> = [
        Effect.andThen(claim(queue, 't'), complete(queue, 'a', 't')),
        backend.remove(queue, 'a'),
      ];
      for (const end of endings) {
        yield* backend.addFlow({
          queue: `${queue}-parents`,
          job: newJob('p'),
          children: [{ queue, job: newJob('a'), children: [], onFailure: 'fail' }],
        });
        yield* backend.remove(`${queue}-parents`, 'p');
        yield* backend.add(`${queue}-parents`, [newJob('p')]);
        yield* sql.withTransaction(
          Effect.gen(function* () {
            yield* sql`SELECT id FROM eq_job WHERE queue = ${`${queue}-parents`} AND id = 'p' FOR UPDATE`;
            yield* Effect.timeout(outside(sql, end), '5 seconds');
          }),
        );
        yield* backend.remove(`${queue}-parents`, 'p');
        yield* backend.remove(queue, 'a');
      }
    }));

  test('a settlement has deleted no other job yet when it gets to its parent', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* backend.add(queue, [newJob('old')]);
      yield* finish(queue, 'old', { isFailure: true });
      for (const settle of [complete, fail]) {
        const id = settle === fail ? 'fails' : 'completes';
        yield* backend.addFlow({
          queue,
          job: newJob(`${id}-parent`),
          children: [{ queue, job: newJob(id), children: [], onFailure: 'ignore' }],
        });
        expectClaimed(yield* claim(queue, 't'));
        const settling = settle(queue, id, 't', { count: 0 });
        // Whoever has the parent may be about to lock the other one.
        expect(yield* lockedBefore(queue, `${id}-parent`, settling)).toEqual([id]);
        yield* backend.drain(queue, {});
      }
    }));

  test('a dispatch waits for the jobs that hold its keys from the last dispatched to the first', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const sql = yield* SqlClient.SqlClient;
      const dispatch = (label: string) =>
        backend.add(
          queue,
          ['a', 'b'].map((key) => newJob(`${key}${label}`, { deduplication: { id: key, mode: 'debounce' } })),
        );
      yield* dispatch('1');
      const isHeld = yield* Deferred.make<number>();
      // Has the first one until the dispatch waits for it, which then goes on to the second.
      yield* sql
        .withTransaction(
          Effect.gen(function* () {
            const [session] = yield* sql<{ readonly pid: number }>`
              SELECT pg_backend_pid() AS pid FROM eq_job WHERE queue = ${queue} AND id = 'a1' FOR UPDATE
            `;
            yield* Deferred.succeed(isHeld, session?.pid ?? 0);
            yield* awaitBlocked(sql, session?.pid ?? 0);
          }),
        )
        .pipe(Effect.forkScoped);
      yield* Deferred.await(isHeld);
      expect(yield* lockedBefore(queue, 'b1', dispatch('2'))).toEqual([]);
    }));

  test('what locks several jobs does so from the last dispatched to the first, LIFO or not', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const arrange = (own: string, delayMs = 0) =>
        backend.add(
          own,
          ['a', 'b', 'c', 'd'].map((id, i) => newJob(id, { delayMs, isLifo: i % 2 === 1 })),
        );
      const operations: Record<string, readonly [JobState, (own: string) => Effect.Effect<unknown, unknown>]> = {
        drain: [JobState.WAITING, (own) => backend.drain(own, {})],
        clean: [JobState.WAITING, (own) => backend.clean(own, { state: JobState.WAITING, olderThanMs: 0 })],
        promoteAll: [JobState.DELAYED, (own) => backend.promoteAll(own)],
        retryJobs: [JobState.FAILED, (own) => backend.retryJobs(own, { state: JobState.FAILED })],
        removeMany: [JobState.WAITING, (own) => backend.removeMany(own, ['c', 'a', 'd', 'b'])],
        extendLocks: [
          JobState.ACTIVE,
          (own) =>
            backend.extendLocks(
              own,
              ['b', 'd', 'a', 'c'].map((id) => ({ id, token: 't' })),
              LOCK_MS,
            ),
        ],
      };
      for (const [operation, [state, run]] of Object.entries(operations)) {
        const own = `${queue}-${operation}`;
        yield* arrange(own, state === JobState.DELAYED ? HOUR : 0);
        if (state === JobState.ACTIVE || state === JobState.FAILED) {
          for (const { id } of expectClaimedMany(yield* claimMany(own, 't', 4))) {
            yield* state === JobState.FAILED ? fail(own, id, 't') : Effect.void;
          }
        }
        const locked = yield* lockedBefore(own, 'b', run(own));
        expect([operation, locked.toSorted()]).toEqual([operation, ['c', 'd']]);
      }
      const leaf = (id: string, isLifo: boolean): NewFlowChild => ({
        queue,
        job: newJob(id, { isLifo }),
        children: [],
        onFailure: 'fail',
      });
      yield* backend.addFlow({
        queue,
        job: newJob('root'),
        children: [leaf('x', true), leaf('y', false), leaf('z', true)],
      });
      expect(yield* lockedBefore(queue, 'y', backend.remove(queue, 'root', { children: true }))).toEqual(['z']);
    }));

  test('bulk operations, edits and settlements of the same flows do not deadlock', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const ids = Array.from({ length: 6 }, (_, i) => `flow-${i}`);
      const pick = <A>(items: ReadonlyArray<A>) => items[Math.floor(Math.random() * items.length)] as A;
      for (const round of [0, 1, 2]) {
        const roots = ids.map((id) => `${round}-${id}`);
        const every = roots.flatMap((root) => [root, ...Array.from({ length: 8 }, (_, i) => `${root}/${i}`)]);
        yield* Effect.forEach(roots, (root) =>
          backend.addFlow({
            queue,
            job: newJob(root),
            children: Array.from({ length: 8 }, (_, i) => ({
              queue,
              job: newJob(`${root}/${i}`, { isLifo: i % 3 === 0, delayMs: i % 4 === 0 ? HOUR : 0 }),
              onFailure: i % 2 === 0 ? 'fail' : 'ignore',
              children: [],
            })),
          }),
        );
        const work = Effect.gen(function* () {
          const token = crypto.randomUUID();
          const result = yield* claimMany(queue, token, 6);
          for (const { id } of result._tag === 'Claimed' ? result.jobs : []) {
            yield* Math.random() < 0.5 ? complete(queue, id, token) : fail(queue, id, token);
          }
        });
        const all = { concurrency: 'unbounded', discard: true } as const;
        yield* Effect.all(
          [
            Effect.replicateEffect(work, 20, all),
            Effect.repeat(backend.promoteAll(queue), { times: 3 }),
            Effect.repeat(backend.retryJobs(queue, { state: JobState.FAILED }), { times: 6 }),
            Effect.repeat(backend.retryJobs(queue, { state: JobState.COMPLETED, limit: 10 }), { times: 6 }),
            Effect.forEach(
              every.toSorted(() => Math.random() - 0.5),
              (id) => backend.retryJob(queue, id),
              all,
            ),
            Effect.forEach(every, (id) => backend.changePriority(queue, id, pick([0, 1, 2])), all),
            backend.removeMany(
              queue,
              every.filter((_, i) => i % 7 === 3),
            ),
            backend.remove(queue, pick(roots), { children: true }),
            backend.clean(queue, { state: JobState.COMPLETED, olderThanMs: 0, limit: 10 }),
            Effect.andThen(Effect.sleep('30 millis'), backend.drain(queue, {})),
          ],
          all,
        );
      }
      yield* backend.drain(queue, { delayed: true });
      const { active, delayed, waiting } = yield* backend.getCounts(queue);
      expect({ active, delayed, waiting }).toEqual({ active: 0, delayed: 0, waiting: 0 });
      yield* backend.obliterate(queue);
      expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
    }));

  test('a settlement that waits for the removal of its parent, or the other way round, goes through', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const parents = `${queue}-parents`;
      for (const [id, isRemovalFirst] of [
        ['p1', true],
        ['p2', false],
      ] as const) {
        yield* backend.addFlow({
          queue: parents,
          job: newJob(id),
          children: [{ queue, job: newJob(`${id}-child`), children: [], onFailure: 'fail' }],
        });
        expectClaimed(yield* claim(queue, id));
        const settle = complete(queue, `${id}-child`, id);
        const remove = use((it) => it.remove(parents, id));
        const results: ReadonlyArray<string> = yield* isRemovalFirst
          ? overlap(remove, settle)
          : overlap(settle, remove);
        expect(results.toSorted()).toEqual([JobState.COMPLETED, 'removed']);
        expect(yield* backend.getCounts(parents)).toEqual(NO_JOBS);
      }
    }));
});
