import { PgClient } from '@effect/sql-pg';
import { describe, expect, it } from '@effect/vitest';
import { Cause, Context, Deferred, Effect, Exit, Fiber, Layer, Option, Queue, Schema } from 'effect';
import type { Scope } from 'effect';
import { SqlClient, SqlError } from 'effect/sql';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';
import { channelOf } from '../../src/backend/postgres/internal.postgres.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { NewJob, QueueBackendShape } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { Retention } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { eventually, FAST } from '../support/job-test.util.ts';
import { outside } from '../support/postgres-lock.util.ts';
import {
  dropTablesAfterwards,
  POSTGRES_CLIENT,
  probedPostgres,
  SINGLE_CONNECTION_CLIENT,
  uniquePrefix,
} from '../support/postgres.util.ts';
import type { Probe } from '../support/postgres.util.ts';

const LOCK_MS = 30_000;

function newJob(id: string, more: Partial<NewJob> = {}): NewJob {
  return {
    id,
    data: JSON.stringify({ id }),
    options: { attempts: 3, backoff: { type: 'fixed', delay: 0 }, removeOnComplete: false, removeOnFail: false },
    priority: 0,
    delayMs: 0,
    ...more,
  };
}

describe('postgres backend batches', () => {
  function test(
    title: string,
    body: (
      queue: string,
      probe: Probe,
    ) => Effect.Effect<void, unknown, QueueBackend | SqlClient.SqlClient | PgClient.PgClient | Scope.Scope>,
  ) {
    it.live(
      title,
      () => {
        const probe: Probe = { statements: 0, before: Effect.void };
        const queue = uniqueQueueName('pg-batch');
        const cleanUp = Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.obliterate(queue));
        return runTest(probedPostgres(probe), Effect.andThen(body(queue, probe), Effect.ignore(cleanUp)));
      },
      30_000,
    );
  }

  const add = (queue: string, count: number, more?: Partial<NewJob>) =>
    Effect.flatMap(Effect.service(QueueBackend), (backend) =>
      backend.add(
        queue,
        Array.from({ length: count }, (_, i) => newJob(`job-${i}`, more)),
      ),
    );

  /** Claims with one token, and returns the ids. */
  const claim = (queue: string, count = 1, token = 'worker') =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const result = yield* backend.claim(queue, { token, lockMs: LOCK_MS, count });
      return result._tag === 'Claimed' ? result.jobs.map((job) => job.id) : [];
    });

  const complete = (queue: string, id: string, token = 'worker', retention: Retention = false) =>
    Effect.flatMap(Effect.service(QueueBackend), (backend) =>
      backend.complete(queue, { id, token, result: '"ok"', retention }),
    );

  /** Runs `effect` while another transaction holds the lock of a row. */
  const whileLocked = <A, E, R>(table: 'eq_job' | 'eq_queue', where: string, effect: Effect.Effect<A, E, R>) =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      return yield* sql.withTransaction(
        Effect.andThen(
          sql`SELECT 1 FROM ${sql(table)} WHERE ${sql.literal(where)} FOR UPDATE`.unprepared,
          outside(sql, effect),
        ),
      );
    });

  test('completes jobs that finish together in one statement', (queue, probe) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* add(queue, 10);
      const ids = yield* claim(queue, 10);
      probe.statements = 0;
      yield* Effect.forEach(ids, (id) => complete(queue, id), { concurrency: 'unbounded' });
      expect(probe.statements).toBe(1);
      // In the order they were settled.
      const finished = yield* backend.getJobs(queue, JobState.COMPLETED, { offset: 0, limit: 10 });
      expect(finished.map((job) => job.id)).toEqual(ids.toReversed());
    }));

  test('splits a batch whose results are large, so that no store has to take them all in one call', (queue, probe) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* add(queue, 5);
      const ids = yield* claim(queue, 5);
      const result = JSON.stringify('x'.repeat(400_000));
      probe.statements = 0;
      yield* Effect.forEach(ids, (id) => backend.complete(queue, { id, token: 'worker', result, retention: false }), {
        concurrency: 'unbounded',
      });
      expect(probe.statements).toBe(3);
      expect((yield* backend.getCounts(queue)).completed).toBe(5);
    }));

  test('splits a batch over several statements when it is big', (queue, probe) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* add(queue, 250);
      const ids = yield* claim(queue, 250);
      probe.statements = 0;
      yield* Effect.forEach(ids, (id) => complete(queue, id), { concurrency: 'unbounded' });
      expect(probe.statements).toBe(3);
      expect((yield* backend.getCounts(queue)).completed).toBe(250);
    }));

  test('takes the completions that wait along with a claim', (queue, probe) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* add(queue, 3);
      const [id = ''] = yield* claim(queue);
      probe.statements = 0;
      const settling = yield* complete(queue, id).pipe(Effect.forkScoped({ startImmediately: true }));
      expect(yield* claim(queue, 5, 'next')).toEqual(['job-1', 'job-2']);
      yield* Fiber.join(settling);
      expect(probe.statements).toBe(1);
      expect(Option.getOrThrow(yield* backend.getJob(queue, id)).state).toBe(JobState.COMPLETED);
    }));

  test('finds what has come in front of where it looks while looks are slow, once there is nothing behind', (queue, probe) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* backend.add(queue, [newJob('a', { priority: 5 }), newJob('b', { priority: 5 })]);
      probe.tookMs = 60_000;
      expect(yield* claim(queue)).toEqual(['a']);
      yield* backend.add(queue, [newJob('urgent', { priority: 1 })]);
      // It goes on from where it was, which is why this test is about something.
      expect(yield* claim(queue)).toEqual(['b']);
      expect(yield* claim(queue)).toEqual(['urgent']);
      expect(yield* backend.claim(queue, { token: 'worker', lockMs: LOCK_MS })).toEqual({ _tag: 'Empty' });
    }));

  test('refuses only the completions whose lock was lost', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* add(queue, 3);
      const ids = yield* claim(queue, 3);
      const exits = yield* Effect.forEach(
        ids,
        (id, i) => Effect.exit(complete(queue, id, i === 1 ? 'somebody-else' : 'worker')),
        { concurrency: 'unbounded' },
      );
      expect(exits.map(Exit.isSuccess)).toEqual([true, false, true]);
      expect(yield* Effect.flip(complete(queue, 'job-1', 'somebody-else'))).toMatchObject({
        _tag: 'LockLostError',
        jobId: 'job-1',
      });
      expect(Option.getOrThrow(yield* backend.getJob(queue, 'job-1')).state).toBe(JobState.ACTIVE);
    }));

  test('completes a job once, however often it is asked to in one batch', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* add(queue, 1);
      const [id = ''] = yield* claim(queue);
      const exits = yield* Effect.forEach([1, 2, 3], () => Effect.exit(complete(queue, id)), {
        concurrency: 'unbounded',
      });
      expect(exits.filter(Exit.isSuccess)).toHaveLength(1);
      expect(Option.getOrThrow(yield* backend.getJob(queue, id)).attemptsMade).toBe(1);
    }));

  test('keeps the same finished jobs as completing them one by one', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const policies: ReadonlyArray<Retention> = [
        false,
        false,
        true,
        { count: 0 },
        { count: 1 },
        { count: 2 },
        { age: 60_000 },
        { age: 60_000, count: 1 },
      ];
      const pick = () => policies[Math.floor(Math.random() * policies.length)] ?? false;
      const cases: ReadonlyArray<ReadonlyArray<Retention>> = [
        // The second job says nothing of a limit, so it must not fall under the first one's.
        [{ count: 1 }, false],
        [{ count: 1 }, { count: 2 }, false],
        [{ count: 2 }, { count: 1 }, false],
        ...Array.from({ length: 25 }, () => Array.from({ length: 6 }, pick)),
      ];
      for (const [index, retentions] of cases.entries()) {
        const settleIn = (name: string, concurrency: 1 | 'unbounded') =>
          Effect.gen(function* () {
            yield* add(name, retentions.length + 1);
            const ids = yield* claim(name, retentions.length + 1);
            yield* complete(name, ids.at(-1) ?? '');
            yield* Effect.forEach(retentions, (retention, i) => complete(name, `job-${i}`, 'worker', retention), {
              concurrency,
            });
            const jobs = yield* backend.getJobs(name, JobState.COMPLETED, { offset: 0, limit: 100 });
            yield* backend.obliterate(name);
            return jobs.map((job) => job.id);
          });
        const oneByOne = yield* settleIn(`${queue}-${index}-one`, 1);
        const atOnce = yield* settleIn(`${queue}-${index}-all`, 'unbounded');
        expect({ retentions, left: atOnce }).toEqual({ retentions, left: oneByOne });
      }
    }));

  test('goes by the shortest of the ages that jobs which finish together are kept for', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* add(queue, 3);
      const [old = '', short = '', long = ''] = yield* claim(queue, 3);
      yield* complete(queue, old);
      yield* Effect.sleep('20 millis');
      yield* Effect.all(
        [complete(queue, short, 'worker', { age: 10 }), complete(queue, long, 'worker', { age: 60_000 })],
        { concurrency: 'unbounded' },
      );
      const jobs = yield* backend.getJobs(queue, JobState.COMPLETED, { offset: 0, limit: 10 });
      expect(jobs.map((job) => job.id)).toEqual([long, short]);
    }));

  test('does what comes with the end of a job that is more than its row', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const child = (id: string) => ({ queue, job: newJob(id), children: [], onFailure: 'fail' }) as const;
      const deduplication = { id: 'key', mode: 'until-finished' } as const;
      yield* backend.add(queue, [newJob('plain'), newJob('keyed', { deduplication })]);
      yield* backend.addFlow({ queue, job: newJob('parent'), children: [child('a'), child('b')] });
      const ids = yield* claim(queue, 10);
      expect(ids).toEqual(['plain', 'keyed', 'a', 'b']);
      yield* Effect.forEach(ids, (id) => complete(queue, id), { concurrency: 'unbounded' });
      expect(yield* backend.getDeduplicationJob(queue, 'key')).toBeUndefined();
      expect(yield* claim(queue, 10)).toEqual(['parent']);
    }));

  test('counts the jobs of a batch for a queue that keeps counts, from the first one on', (queue, probe) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* add(queue, 30);
      const completeSome = Effect.gen(function* () {
        const ids = yield* claim(queue, 10);
        yield* Effect.forEach(ids, (id) => complete(queue, id), { concurrency: 'unbounded' });
      });
      const total = Effect.map(backend.getMinuteCounts(queue, 600_000), (counts) => counts?.total.completed);
      yield* completeSome;
      yield* backend.keepMinuteCounts(queue, 3_600_000);
      yield* completeSome;
      expect(yield* total).toBe(10);
      probe.statements = 0;
      yield* completeSome;
      expect(yield* total).toBe(20);
      // A claim and the completions.
      expect(probe.statements).toBe(2);
      yield* backend.keepMinuteCounts(queue, undefined);
      expect((yield* backend.getCounts(queue)).completed).toBe(30);
    }));

  test('neither the claim nor the other completions wait for a job that is locked', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* add(queue, 3);
      yield* claim(queue, 2);
      const locked = yield* whileLocked(
        'eq_job',
        `queue = '${queue}' AND id = 'job-0'`,
        Effect.gen(function* () {
          const waiting = yield* complete(queue, 'job-0').pipe(Effect.forkDetach({ startImmediately: true }));
          const other = yield* complete(queue, 'job-1').pipe(Effect.forkScoped({ startImmediately: true }));
          expect(yield* claim(queue)).toEqual(['job-2']);
          yield* Fiber.join(other);
          expect(waiting.pollUnsafe()).toBeUndefined();
          return waiting;
        }).pipe(Effect.timeout('5 seconds')),
      );
      yield* Fiber.join(locked);
      expect((yield* backend.getCounts(queue)).completed).toBe(2);
    }));

  test('hands the slot of a job on without the row of a queue with a concurrency', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* backend.setLimits(queue, { concurrency: 2 });
      yield* add(queue, 10);
      const [id = ''] = yield* claim(queue, 5);
      const handOver = Effect.gen(function* () {
        const settling = yield* complete(queue, id).pipe(Effect.forkScoped({ startImmediately: true }));
        const next = yield* claim(queue, 5);
        yield* Fiber.join(settling);
        return next;
      }).pipe(Effect.timeout('5 seconds'));
      expect(yield* whileLocked('eq_queue', `name = '${queue}'`, handOver)).toEqual(['job-2']);
      expect((yield* backend.getCounts(queue)).active).toBe(2);
      // With fewer slots than before, those of the jobs that end are not handed on.
      yield* backend.setLimits(queue, { concurrency: 1 });
      const ending = yield* complete(queue, 'job-1').pipe(Effect.forkScoped({ startImmediately: true }));
      expect(yield* claim(queue, 5)).toEqual([]);
      yield* Fiber.join(ending);
      expect((yield* backend.getCounts(queue)).active).toBe(1);
    }));

  test('notifies nobody of a claim that leaves nothing locked, and somebody of due jobs that it leaves', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const pg = yield* PgClient.PgClient;
      const channel = channelOf('eq_', queue);
      const seen = yield* pg.listen(channel);
      /** How many notifications came before one of its own, which comes last. */
      const drain = Effect.gen(function* () {
        yield* pg.notify(channel, 'last');
        const payloads: Array<string> = [];
        while (payloads.at(-1) !== 'last') {
          payloads.push((yield* Queue.take(seen)).payload);
        }
        return payloads.length - 1;
      });
      yield* add(queue, 10);
      yield* backend.add(
        queue,
        Array.from({ length: 5 }, (_, i) => newJob(`late-${i}`, { delayMs: 100 })),
      );
      yield* Effect.sleep('50 millis');
      yield* drain;
      const settling = yield* Effect.forEach(yield* claim(queue, 3), (id) => complete(queue, id), {
        concurrency: 'unbounded',
      }).pipe(Effect.forkScoped({ startImmediately: true }));
      yield* claim(queue, 3);
      yield* Fiber.join(settling);
      expect(yield* drain).toBe(0);
      yield* Effect.sleep('100 millis');
      yield* claim(queue, 1);
      expect(yield* drain).toBe(1);
    }));

  test('fails every completion and the claim when the connection is lost', (queue, probe) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* add(queue, 3);
      const ids = yield* claim(queue, 2);
      probe.before = failWith(new SqlError.ConnectionError({ cause: new Error('connection lost') }));
      const settling = yield* Effect.forEach(ids, (id) => Effect.flip(complete(queue, id)), {
        concurrency: 'unbounded',
      }).pipe(Effect.forkScoped({ startImmediately: true }));
      const refused = yield* Effect.flip(backend.claim(queue, { token: 'next', lockMs: LOCK_MS }));
      expect(refused.message).toBe('Postgres backend failed to claim jobs');
      expect((yield* Fiber.join(settling)).map((error) => error._tag === 'QueueBackendError' && error.message)).toEqual(
        ['Postgres backend failed to complete a job', 'Postgres backend failed to complete a job'],
      );
      // The batch is gone, so they can be tried again.
      probe.before = Effect.void;
      yield* Effect.forEach(ids, (id) => complete(queue, id), { concurrency: 'unbounded' });
      expect((yield* backend.getCounts(queue)).completed).toBe(2);
    }));

  test('completes each job by itself when the server refuses them together', (queue, probe) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* add(queue, 3);
      const ids = yield* claim(queue, 2);
      probe.before = failWith(new SqlError.StatementTimeoutError({ cause: new Error('statement timeout') }));
      const settling = yield* Effect.forEach(ids, (id) => complete(queue, id), { concurrency: 'unbounded' }).pipe(
        Effect.forkScoped({ startImmediately: true }),
      );
      expect(yield* claim(queue)).toEqual(['job-2']);
      yield* Fiber.join(settling);
      expect((yield* backend.getCounts(queue)).completed).toBe(2);
    }));

  test('answers every completion when their statement dies', (queue, probe) =>
    Effect.gen(function* () {
      yield* add(queue, 2);
      const ids = yield* claim(queue, 2);
      probe.before = Effect.die(new Error('a bug in the client'));
      const exits = yield* Effect.forEach(ids, (id) => Effect.exit(complete(queue, id)), {
        concurrency: 'unbounded',
      }).pipe(Effect.timeout('2 seconds'));
      expect(exits.map((exit) => Exit.isFailure(exit) && Cause.hasDies(exit.cause))).toEqual([true, true]);
    }));

  test('completes what a claim took along even when that claim is given up', (queue, probe) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* add(queue, 1);
      const [id = ''] = yield* claim(queue);
      let isSending = false;
      probe.before = Effect.suspend(() => {
        isSending = true;
        return Effect.sleep('200 millis');
      });
      const settling = yield* complete(queue, id).pipe(Effect.forkScoped({ startImmediately: true }));
      const claiming = yield* claim(queue).pipe(Effect.forkScoped({ startImmediately: true }));
      yield* eventually(
        Effect.sync(() => isSending),
        (sending) => sending,
      );
      claiming.interruptUnsafe();
      yield* Fiber.join(settling);
      expect(Option.getOrThrow(yield* backend.getJob(queue, id)).state).toBe(JobState.COMPLETED);
    }));

  test('runs one statement per job for a worker with one slot', (name, probe) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const queue = JobQueue.define({ name, payload: Schema.Number });
      yield* queue.dispatchMany(Array.from({ length: 50 }, (_, payload) => ({ payload })));
      probe.statements = 0;
      yield* JobWorker.run(queue, () => Effect.void, { ...FAST, stalledInterval: '30 seconds' }).pipe(
        Effect.forkScoped,
      );
      const isDone = Effect.map(backend.getCounts(name), (counts) => counts.completed === 50);
      yield* eventually(isDone, (done) => done);
      // Besides one per job: the first claim and a few that find nothing.
      expect(probe.statements).toBeLessThan(75);
    }));
});

function failWith(reason: SqlError.SqlErrorReason) {
  return Effect.fail(new SqlError.SqlError({ reason }));
}

describe('postgres backend batch cost', () => {
  /** How many entries of the job table and its indexes `effect` reads, with those of jobs that are gone. */
  function entriesRead<A, E, R>(sql: SqlClient.SqlClient, prefix: string, effect: Effect.Effect<A, E, R>) {
    const total = Effect.gen(function* () {
      yield* sql`SELECT pg_stat_force_next_flush()`;
      const [reads] = yield* sql<{ readonly count: number }>`
        SELECT (t.seq_tup_read + (SELECT sum(idx_tup_read) FROM pg_stat_user_indexes WHERE relid = t.relid))::integer AS count
        FROM pg_stat_user_tables AS t WHERE t.relname = ${`${prefix}job`}
      `;
      return reads?.count ?? Number.NaN;
    });
    return Effect.gen(function* () {
      const before = yield* total;
      const value = yield* effect;
      return { value, count: (yield* total) - before };
    });
  }

  /** A backend with tables of its own, and one connection. */
  function test(
    title: string,
    body: (
      sql: SqlClient.SqlClient,
      prefix: string,
      backend: QueueBackendShape,
    ) => Effect.Effect<void, unknown, Scope.Scope>,
  ) {
    it.live(
      title,
      () =>
        runTest(
          SINGLE_CONNECTION_CLIENT,
          Effect.gen(function* () {
            const sql = yield* SqlClient.SqlClient;
            const prefix = uniquePrefix('batch');
            yield* dropTablesAfterwards(sql, prefix);
            const layer = PostgresBackend.layer({ prefix });
            yield* body(sql, prefix, yield* Effect.service(QueueBackend).pipe(Effect.provide(layer)));
          }),
        ),
      60_000,
    );
  }

  const jobs = (count: number, label = 'job') => Array.from({ length: count }, (_, i) => newJob(`${label}-${i}`));

  /** Claims jobs and completes them, `rounds` times. */
  const work = (backend: QueueBackendShape, rounds: number, count = 1) =>
    Effect.gen(function* () {
      for (let round = 0; round < rounds; round++) {
        const result = yield* backend.claim('q', { token: 't', lockMs: LOCK_MS, count });
        yield* Effect.forEach(
          result._tag === 'Claimed' ? result.jobs : [],
          ({ id }) => backend.complete('q', { id, token: 't', result: 'null', retention: false }),
          { concurrency: 'unbounded', discard: true },
        );
      }
    });

  test('neither reads the jobs that wait behind those it takes, nor the finished ones', (sql, prefix, backend) =>
    Effect.gen(function* () {
      yield* backend.add('q', jobs(1_000));
      yield* sql`ANALYZE ${sql(`${prefix}job`)}`.unprepared;
      expect((yield* entriesRead(sql, prefix, work(backend, 1, 10))).count).toBeLessThan(200);
      yield* work(backend, 10, 110);
      expect((yield* backend.getCounts('q')).completed).toBe(1_000);
      // A claim that passes over what the index still has of those marks it as gone, once no transaction that other specs
      // have open in this database could still see it.
      const claimOfOne = Effect.gen(function* () {
        yield* backend.add('q', [newJob(crypto.randomUUID())]);
        return yield* entriesRead(sql, prefix, work(backend, 1));
      });
      yield* eventually(claimOfOne, ({ count }) => count < 200, '15 seconds');
    }));

  test('goes to the jobs by their index when a small table has grown', (sql, prefix, backend) =>
    Effect.gen(function* () {
      yield* sql`ALTER TABLE ${sql(`${prefix}job`)} SET (autovacuum_enabled = false)`.unprepared;
      yield* backend.add('q', jobs(20, 'first'));
      yield* sql`ANALYZE ${sql(`${prefix}job`)}`.unprepared;
      // Often enough for the server to keep the plans.
      yield* work(backend, 20);
      for (let part = 0; part < 6; part++) {
        yield* backend.add('q', jobs(10_000, `later-${part}`));
      }
      yield* work(backend, 5);
      expect((yield* entriesRead(sql, prefix, work(backend, 1))).count).toBeLessThan(1_000);
    }));

  test('completes a job without reading those that are gone while a transaction stays open', (sql, prefix, backend) =>
    Effect.gen(function* () {
      const other = yield* Layer.build(POSTGRES_CLIENT).pipe(
        Effect.map((context) => Context.get(context, SqlClient.SqlClient)),
      );
      const isOpen = yield* Deferred.make<void>();
      yield* other
        .withTransaction(
          Effect.gen(function* () {
            yield* other`SET TRANSACTION ISOLATION LEVEL REPEATABLE READ`.unprepared;
            yield* other`SELECT count(*) FROM ${other(`${prefix}job`)}`;
            yield* Deferred.succeed(isOpen, undefined);
            return yield* Effect.never;
          }),
        )
        .pipe(Effect.forkScoped);
      yield* Deferred.await(isOpen);
      yield* backend.add('q', jobs(2_001));
      yield* work(backend, 20, 100);
      yield* backend.claim('q', { token: 't', lockMs: LOCK_MS });
      const finish = (id: string) => backend.complete('q', { id, token: 't', result: 'null', retention: false });
      expect((yield* entriesRead(sql, prefix, finish('job-2000'))).count).toBeLessThan(100);
    }));
});
