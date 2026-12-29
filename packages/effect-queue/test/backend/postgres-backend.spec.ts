import { describe, expect, it } from '@effect/vitest';
import {
  Context,
  Data,
  Deferred,
  Duration,
  Effect,
  Exit,
  Fiber,
  Layer,
  Logger,
  Option,
  Ref,
  References,
  Schedule,
  Schema,
  Stream,
  Tracer,
} from 'effect';
import type { Scope } from 'effect';
import { SqlClient } from 'effect/sql';
import { TestClock } from 'effect/testing';
import type { RecordSearch } from '../../src/backend/contract/search.type.ts';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';
import { QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import type { NewJob } from '../../src/backend/queue-backend.service.ts';
import { JobState, QueueEventType } from '../../src/job/job.type.ts';
import type { QueueEvent, Retention, StoredJobOptions } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import { testQueueBackend } from '../../src/testing/conformance.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { awaitState, eventually, FAST, NO_JOBS } from '../support/job-test.util.ts';
import { awaitBlocked, outside } from '../support/postgres-lock.util.ts';
import {
  dropTablesAfterwards,
  freezingProxy,
  namedPostgresClient,
  POSTGRES_BACKENDS,
  POSTGRES_CLIENT,
  uniquePrefix,
} from '../support/postgres.util.ts';

for (const [client, layer] of Object.entries(POSTGRES_BACKENDS)) {
  testQueueBackend({ name: client, layer, runner: { describe, expect, it }, parts: ['core'] });
}

/** A client with `listen` hidden, like a `SqlClient` from a driver that cannot LISTEN. */
function withoutListen<E>(client: Layer.Layer<SqlClient.SqlClient, E>): Layer.Layer<SqlClient.SqlClient, E> {
  return Layer.effect(
    SqlClient.SqlClient,
    Effect.map(
      SqlClient.SqlClient,
      (sql) =>
        new Proxy(sql, {
          get: (target, property, receiver) =>
            property === 'listen' ? undefined : (Reflect.get(target, property, receiver) as unknown),
        }),
    ),
  ).pipe(Layer.provide(client));
}

const CLIENT_WITHOUT_LISTEN = withoutListen(POSTGRES_CLIENT);

const POLLING_BACKEND = PostgresBackend.layer({ pollInterval: '100 millis' }).pipe(
  Layer.provide(CLIENT_WITHOUT_LISTEN),
);

testQueueBackend({
  name: 'postgres without LISTEN',
  layer: POLLING_BACKEND,
  runner: { describe, expect, it },
  parts: ['core'],
});

/** The backend and the `SqlClient` it runs on, so a test can open the transactions it dispatches in. */
const TRANSACTIONAL = PostgresBackend.layer().pipe(Layer.provideMerge(POSTGRES_CLIENT));

class RollbackError extends Data.TaggedError('RollbackError') {}

const Email = Schema.Struct({ to: Schema.String });

function makeQueue() {
  return JobQueue.define({ name: uniqueQueueName('email-send'), payload: Email });
}

function startCountingWorker(queue: ReturnType<typeof makeQueue>, blockTimeout: '10 seconds' | '100 millis') {
  return Effect.gen(function* () {
    const runs = yield* Ref.make(0);
    yield* JobWorker.run(queue, () => Ref.update(runs, (n) => n + 1), { blockTimeout }).pipe(Effect.forkScoped);
    // Lets the worker claim once and start waiting.
    yield* Effect.sleep('200 millis');
    return runs;
  });
}

function awaitCompleted(queue: ReturnType<typeof makeQueue>, id: string) {
  return queue
    .getJob(id)
    .pipe(
      Effect.map(Option.getOrUndefined),
      Effect.repeat({ schedule: Schedule.spaced('20 millis'), until: (job) => job?.state === JobState.COMPLETED }),
      Effect.timeout('5 seconds'),
    );
}

/** Runs `effect` outside the caller's transaction, on a connection of its own. */
function outsideTransaction<A, E>(sql: SqlClient.SqlClient, effect: Effect.Effect<A, E, QueueBackend | Scope.Scope>) {
  return Effect.updateContext(effect, (context: Context.Context<QueueBackend | Scope.Scope>) =>
    Context.omit(sql.transactionService)(context),
  );
}

describe('postgres backend transactional dispatch', () => {
  function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | SqlClient.SqlClient | Scope.Scope>) {
    it.live(title, () => runTest(TRANSACTIONAL, body), 15_000);
  }

  test(
    'never stores or runs a job dispatched in a transaction that rolls back',
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const queue = makeQueue();
      const runs = yield* startCountingWorker(queue, '100 millis');
      let id = '';
      const error = yield* sql
        .withTransaction(
          Effect.gen(function* () {
            ({ id } = yield* queue.dispatch({ to: 'a@example.com' }));
            // Inside the transaction the job exists; the worker polls meanwhile and must not see it.
            expect(Option.isSome(yield* queue.getJob(id))).toBe(true);
            yield* Effect.sleep('300 millis');
            return yield* new RollbackError();
          }),
        )
        .pipe(Effect.flip);
      expect(error).toBeInstanceOf(RollbackError);
      yield* Effect.sleep('300 millis');
      expect(yield* queue.getJob(id)).toEqual(Option.none());
      expect(yield* queue.getCounts()).toEqual(NO_JOBS);
      expect(yield* Ref.get(runs)).toBe(0);
    }),
  );

  test(
    'hides a dispatched job until its transaction commits, then wakes an idle worker for it',
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const queue = makeQueue();
      // A long block timeout: only the commit's NOTIFY can wake the worker in time.
      const runs = yield* startCountingWorker(queue, '10 seconds');
      const { id } = yield* sql.withTransaction(
        Effect.gen(function* () {
          const result = yield* queue.dispatch({ to: 'a@example.com' });
          expect(yield* outsideTransaction(sql, queue.getJob(result.id))).toEqual(Option.none());
          yield* Effect.sleep('300 millis');
          expect(yield* Ref.get(runs)).toBe(0);
          return result;
        }),
      );
      const committedAt = Date.now();
      const job = yield* awaitCompleted(queue, id);
      expect(job?.state).toBe(JobState.COMPLETED);
      expect(Date.now() - committedAt).toBeLessThan(1_000);
      expect(yield* Ref.get(runs)).toBe(1);
    }),
  );

  test(
    'rolls back every job of a dispatchMany with its transaction',
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const queue = makeQueue();
      yield* sql
        .withTransaction(
          Effect.gen(function* () {
            yield* queue.dispatchMany([{ payload: { to: 'a@example.com' } }, { payload: { to: 'b@example.com' } }]);
            yield* queue.dispatch({ to: 'c@example.com' }, { delay: '1 minute' });
            return yield* new RollbackError();
          }),
        )
        .pipe(Effect.flip);
      expect(yield* queue.getCounts()).toEqual(NO_JOBS);
    }),
  );
});

describe('postgres backend transactional state', () => {
  function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | SqlClient.SqlClient | Scope.Scope>) {
    it.live(title, () => runTest(TRANSACTIONAL, body), 15_000);
  }

  test(
    "rolls back a state write and its jobs with the caller's transaction",
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const backend = yield* QueueBackend;
      const queue = uniqueQueueName('pg-state');
      yield* backend.putState(queue, 'g', { writes: [{ key: 'kept', value: 'before' }] });
      yield* sql
        .withTransaction(
          Effect.gen(function* () {
            const isWritten = yield* backend.putState(queue, 'g', {
              writes: [
                { key: 'kept', value: 'changed', ifVersion: 1 },
                { key: 'new', value: 'value', ifVersion: 0 },
              ],
              jobs: [newJob('a')],
            });
            expect(isWritten).toBe(true);
            // Inside the transaction both are there.
            expect(yield* backend.getState(queue, 'g', ['kept', 'new'])).toEqual([
              { value: 'changed', version: 2 },
              { value: 'value', version: 1 },
            ]);
            expect(Option.isSome(yield* backend.getJob(queue, 'a'))).toBe(true);
            return yield* new RollbackError();
          }),
        )
        .pipe(Effect.flip);
      expect(yield* backend.getState(queue, 'g', ['kept', 'new'])).toEqual([
        { value: 'before', version: 1 },
        undefined,
      ]);
      expect(yield* backend.getJob(queue, 'a')).toEqual(Option.none());
    }),
  );

  test(
    "hides a state write and its jobs until the caller's transaction commits",
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const backend = yield* QueueBackend;
      const queue = uniqueQueueName('pg-state');
      yield* sql.withTransaction(
        Effect.gen(function* () {
          yield* backend.putState(queue, 'g', {
            writes: [{ key: 'a', value: '1', ifVersion: 0 }],
            jobs: [newJob('a')],
          });
          expect(yield* outsideTransaction(sql, backend.getState(queue, 'g', ['a']))).toEqual([undefined]);
          expect(yield* outsideTransaction(sql, backend.getJob(queue, 'a'))).toEqual(Option.none());
        }),
      );
      expect(yield* backend.getState(queue, 'g', ['a'])).toEqual([{ value: '1', version: 1 }]);
      expect((yield* backend.getCounts(queue)).waiting).toBe(1);
    }),
  );

  test(
    'makes a writer wait for another writer of the same group, then decide on what that one committed',
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const backend = yield* QueueBackend;
      const queue = uniqueQueueName('pg-state');
      const create = (value: string) => backend.putState(queue, 'g', { writes: [{ key: 'a', value, ifVersion: 0 }] });
      // The first writer holds its transaction open after writing.
      const first = yield* sql
        .withTransaction(Effect.andThen(create('first'), Effect.sleep('400 millis')))
        .pipe(Effect.forkChild);
      yield* Effect.sleep('100 millis');
      const started = Date.now();
      expect(yield* outsideTransaction(sql, create('second'))).toBe(false);
      expect(Date.now() - started).toBeGreaterThan(200);
      yield* Fiber.join(first);
      expect(yield* backend.getState(queue, 'g', ['a'])).toEqual([{ value: 'first', version: 1 }]);
    }),
  );
});

describe('postgres backend without LISTEN', () => {
  it.live(
    'processes a dispatched job by polling',
    () => {
      return runTest(
        POLLING_BACKEND,
        Effect.gen(function* () {
          const queue = makeQueue();
          const runs = yield* startCountingWorker(queue, '10 seconds');
          const started = Date.now();
          const { id } = yield* queue.dispatch({ to: 'a@example.com' });
          const job = yield* awaitCompleted(queue, id);
          expect(job?.state).toBe(JobState.COMPLETED);
          // The waiter polls every 100 ms, so it finds the job long before the 10 second block timeout.
          expect(Date.now() - started).toBeLessThan(1_000);
          expect(yield* Ref.get(runs)).toBe(1);
        }),
      );
    },
    15_000,
  );

  it.live(
    'does not return again and again for jobs that the limits hold back, and finds them once they may run',
    () =>
      runTest(
        POLLING_BACKEND,
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const queue = uniqueQueueName('pg-poll-limits');
          yield* backend.setLimits(queue, { concurrency: 1 });
          yield* backend.add(queue, [newJob('a'), newJob('b')]);
          yield* backend.claim(queue, { token: 't', lockMs: 60_000 });
          const waiter = yield* backend.waiter(queue);
          const timeOf = (effect: Effect.Effect<void, unknown>) =>
            Effect.map(Effect.timed(effect), ([duration]) => Duration.toMillis(duration));
          expect(yield* timeOf(waiter.await(400))).toBeGreaterThanOrEqual(390);
          yield* backend.rateLimit(queue, 60_000);
          yield* backend.setLimits(queue, {});
          expect(yield* timeOf(waiter.await(400))).toBeGreaterThanOrEqual(390);
          yield* backend.clearRateLimit(queue);
          expect(yield* timeOf(waiter.await(10_000))).toBeLessThan(2_000);
        }),
      ),
    15_000,
  );
});

describe('postgres backend LISTEN connection', () => {
  // Its own prefix, so the query below can only match this test's listener.
  const prefix = 'eq_listen_test_';
  const layer = PostgresBackend.layer({ prefix }).pipe(Layer.provideMerge(POSTGRES_CLIENT));

  it.live(
    'fails a waiter with QueueBackendError when its connection drops',
    () => {
      return runTest(
        layer,
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const sql = yield* SqlClient.SqlClient;
          const waiter = yield* backend.waiter(uniqueQueueName('listen-drop'));
          // The first wait probes the table; the second only waits on the notification queue.
          yield* waiter.await(10);
          const fiber = yield* Effect.forkChild(waiter.await(5_000));
          yield* Effect.sleep('100 millis');
          const terminated = yield* sql<{ readonly terminated: boolean }>`
          SELECT pg_terminate_backend(pid) AS terminated FROM pg_stat_activity
          WHERE query LIKE ${`LISTEN "${prefix}wake_%`} AND pid <> pg_backend_pid()
        `;
          expect(terminated.map((row) => row.terminated)).toEqual([true]);
          const exit = yield* Fiber.await(fiber).pipe(Effect.timeout('2 seconds'));
          expect(Exit.isFailure(exit)).toBe(true);
          expect(Exit.findErrorOption(exit).pipe(Option.getOrUndefined)).toBeInstanceOf(QueueBackendError);
        }).pipe(Effect.scoped),
      );
    },
    15_000,
  );
});

const OPTIONS: StoredJobOptions = {
  attempts: 3,
  backoff: { type: 'fixed', delay: 10 },
  removeOnComplete: false,
  removeOnFail: false,
};

function newJob(id: string, overrides: Partial<NewJob> = {}): NewJob {
  return { id, data: JSON.stringify({ id }), options: OPTIONS, priority: 0, delayMs: 0, ...overrides };
}

/** A table prefix no other test uses, so the tables under it can be created and dropped freely. */
function tablesUnder(sql: SqlClient.SqlClient, prefix: string) {
  return Effect.map(
    sql<{ readonly name: string }>`
      SELECT relname AS name FROM pg_class
      WHERE relname LIKE ${`${prefix.replaceAll('_', '\\_')}%`} AND relkind IN ('r', 'S')
      ORDER BY relname
    `,
    (rows) => rows.map((row) => row.name.slice(prefix.length)),
  );
}

function backendUnder(prefix: string) {
  return Effect.service(QueueBackend).pipe(Effect.provide(PostgresBackend.layer({ prefix })));
}

describe('postgres backend events', () => {
  const layer = PostgresBackend.layer({ pollInterval: '50 millis' }).pipe(Layer.provideMerge(POSTGRES_CLIENT));

  function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | SqlClient.SqlClient | Scope.Scope>) {
    it.live(title, () => runTest(layer, body), 30_000);
  }

  test(
    'holds back an event until every older transaction has ended, then delivers both in transaction order',
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const sql = yield* SqlClient.SqlClient;
      const queue = uniqueQueueName('pg-event');
      const seen: Array<QueueEvent> = [];
      yield* (yield* backend.subscribe(queue)).pipe(
        Stream.runForEach((event) => Effect.sync(() => seen.push(event))),
        Effect.forkScoped,
      );

      // The first transaction writes its event and stays open while a later one commits.
      const isWritten = yield* Deferred.make<void>();
      const canCommit = yield* Deferred.make<void>();
      const first = yield* sql
        .withTransaction(
          Effect.gen(function* () {
            yield* backend.add(queue, [newJob('first')]);
            yield* Deferred.succeed(isWritten, undefined);
            yield* Deferred.await(canCommit);
          }),
        )
        .pipe(Effect.forkChild);
      yield* Deferred.await(isWritten);
      yield* backend.add(queue, [newJob('second')]);
      expect(Option.isSome(yield* backend.getJob(queue, 'second'))).toBe(true);

      // A reader that moved past `second` now could never go back for `first`, so it must wait.
      yield* Effect.sleep('400 millis');
      expect(seen).toEqual([]);

      yield* Deferred.succeed(canCommit, undefined);
      yield* Fiber.join(first);
      yield* eventually(
        Effect.sync(() => seen.length),
        (count) => count >= 2,
      );
      expect(seen.map((event) => [event.type, event.jobId])).toEqual([
        [QueueEventType.ADDED, 'first'],
        [QueueEventType.ADDED, 'second'],
      ]);

      // Resuming after `first` replays `second`, although `second` was committed earlier.
      const replayed = yield* Stream.unwrap(backend.subscribe(queue, { after: seen[0]?.id })).pipe(
        Stream.take(1),
        Stream.runCollect,
        Effect.timeout('5 seconds'),
      );
      expect(replayed.map((event) => event.jobId)).toEqual(['second']);
      yield* backend.obliterate(queue);
    }),
  );

  test(
    'delivers the events of a job in the order they happened, also from a transaction that is older than the job',
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const sql = yield* SqlClient.SqlClient;
      const queue = uniqueQueueName('pg-event');
      const live = yield* (yield* backend.subscribe(queue)).pipe(Stream.take(4), Stream.runCollect, Effect.forkChild);
      yield* sql.withTransaction(
        Effect.gen(function* () {
          // As a claim under a limit does, which locks the queue first.
          yield* backend.add(queue, [newJob('other')]);
          yield* outsideTransaction(sql, backend.add(queue, [newJob('job')]));
          yield* backend.cancel(queue, 'job', {});
          yield* backend.cancel(queue, 'other', {});
        }),
      );
      const expected = ['added other', 'added job', 'cancelled job', 'cancelled other'];
      const inOrder = (events: ReadonlyArray<QueueEvent>) => events.map(({ jobId, type }) => `${type} ${jobId}`);
      // With nothing else going on: the last one must not wait for another transaction.
      const events = yield* Fiber.join(live).pipe(Effect.timeout('5 seconds'));
      expect(inOrder(events)).toEqual(expected);
      for (const [place, { id }] of events.slice(0, -1).entries()) {
        const rest = yield* Stream.unwrap(backend.subscribe(queue, { after: id })).pipe(
          Stream.take(3 - place),
          Stream.runCollect,
          Effect.timeout('5 seconds'),
        );
        expect(inOrder(rest)).toEqual(expected.slice(place + 1));
      }
      yield* backend.obliterate(queue);
    }),
  );

  test(
    'delivers events while a transaction that has only read stays open',
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const sql = yield* SqlClient.SqlClient;
      const queue = uniqueQueueName('pg-event');
      yield* sql.withTransaction(
        Effect.gen(function* () {
          yield* backend.getCounts(queue);
          yield* outsideTransaction(sql, backend.add(queue, [newJob('a')]));
          const events = yield* outsideTransaction(
            sql,
            Stream.unwrap(backend.subscribe(queue, { after: '0-0' })).pipe(Stream.take(1), Stream.runCollect),
          ).pipe(Effect.timeout('5 seconds'));
          expect(events.map((event) => event.jobId)).toEqual(['a']);
        }),
      );
      yield* backend.obliterate(queue);
    }),
  );

  test(
    'starts with what happens after it subscribed, also while a transaction from before stays open',
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const sql = yield* SqlClient.SqlClient;
      const queue = uniqueQueueName('pg-event');
      yield* backend.add(queue, [newJob('earliest')]);
      const live = yield* sql.withTransaction(
        Effect.gen(function* () {
          yield* backend.add(queue, [newJob('under-way')]);
          yield* outsideTransaction(sql, backend.add(queue, [newJob('before')]));
          const events = yield* outsideTransaction(sql, backend.subscribe(queue));
          yield* outsideTransaction(sql, backend.add(queue, [newJob('after')]));
          return events;
        }),
      );
      const events = yield* live.pipe(Stream.take(2), Stream.runCollect, Effect.timeout('5 seconds'));
      expect(events.map((event) => event.jobId)).toEqual(['under-way', 'after']);
      yield* backend.obliterate(queue);
    }),
  );

  test(
    'never delivers the event of a transaction that rolls back',
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const sql = yield* SqlClient.SqlClient;
      const queue = uniqueQueueName('pg-event');
      const events = yield* backend.subscribe(queue);
      yield* sql
        .withTransaction(
          Effect.gen(function* () {
            yield* backend.add(queue, [newJob('rolled-back')]);
            return yield* new RollbackError();
          }),
        )
        .pipe(Effect.flip);
      yield* backend.add(queue, [newJob('committed')]);
      const [event, ...rest] = yield* events.pipe(Stream.take(1), Stream.runCollect, Effect.timeout('5 seconds'));
      expect([event?.type, event?.jobId]).toEqual([QueueEventType.ADDED, 'committed']);
      expect(rest).toEqual([]);
      yield* backend.obliterate(queue);
    }),
  );

  test(
    'reads events in the numeric order of their transactions, also where the ids gain a digit',
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const sql = yield* SqlClient.SqlClient;
      const queue = uniqueQueueName('pg-event');
      yield* sql`
        INSERT INTO eq_event (queue, xid, type, job_id, at)
        SELECT ${queue}, xid::text::xid8, 'added', xid::text, 0 FROM generate_series(901, 1050) AS xid
      `;
      // More than one batch, so a cursor that has moved past an event never comes back for it.
      const replayed = yield* Stream.unwrap(backend.subscribe(queue, { after: '0-0' })).pipe(
        Stream.take(150),
        Stream.runCollect,
        Effect.timeout('5 seconds'),
      );
      expect(replayed.map((event) => event.jobId)).toEqual(Array.from({ length: 150 }, (_, i) => String(901 + i)));

      const live = yield* backend.subscribe(queue);
      yield* backend.add(queue, [newJob('new')]);
      expect(
        (yield* live.pipe(Stream.take(1), Stream.runCollect, Effect.timeout('5 seconds'))).map((event) => event.jobId),
      ).toEqual(['new']);
      yield* backend.obliterate(queue);
    }),
  );

  test(
    'rejects an event id that is not one of its own',
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const error = yield* Stream.unwrap(backend.subscribe(uniqueQueueName('pg-event'), { after: 'not-an-id' })).pipe(
        Stream.runCollect,
        Effect.flip,
      );
      expect(error).toBeInstanceOf(QueueBackendError);
    }),
  );

  test(
    'trims the event table to about 10,000 rows per queue',
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const sql = yield* SqlClient.SqlClient;
      const queue = uniqueQueueName('pg-event');
      const other = uniqueQueueName('pg-event');
      yield* backend.add(other, [newJob('untouched')]);
      for (let batch = 0; batch < 4; batch++) {
        yield* backend.add(
          queue,
          Array.from({ length: 2_650 }, (_, i) => newJob(`job-${batch}-${i}`, { data: '0' })),
        );
      }
      // Trimming rides on the events of other transitions; a claim this size is sure to cross a trim point.
      const claimed = yield* backend.claim(queue, { token: 't1', lockMs: 5_000, count: 600 });
      expect(claimed._tag === 'Claimed' ? claimed.jobs.length : 0).toBe(600);
      const countOf = (name: string) =>
        Effect.map(
          sql<{ readonly count: number }>`SELECT count(*)::int AS count FROM eq_event WHERE queue = ${name}`,
          ([row]) => row?.count ?? 0,
        );
      expect(yield* countOf(queue)).toBeLessThanOrEqual(10_500);
      expect(yield* countOf(queue)).toBeGreaterThanOrEqual(10_000);
      expect(yield* countOf(other)).toBe(1);
      yield* backend.obliterate(queue);
      yield* backend.obliterate(other);
      expect(yield* countOf(queue)).toBe(0);
    }),
  );
});

describe('postgres backend deduplication locks', () => {
  function test(
    title: string,
    body: (queue: string) => Effect.Effect<void, unknown, QueueBackend | SqlClient.SqlClient | Scope.Scope>,
  ) {
    it.live(title, () => runTest(TRANSACTIONAL, body(uniqueQueueName('pg-dedup-lock'))), 30_000);
  }

  test('a bulk dispatch and a stalled sweep over the same keys do not deadlock', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const keys = Array.from({ length: 40 }, (_, i) => `key-${i}`);
      const dispatches = Effect.forEach(
        Array.from({ length: 60 }),
        () =>
          backend.add(
            queue,
            keys.map((id) =>
              // Claimed, and so swept, in another order than the keys are locked in.
              newJob(crypto.randomUUID(), {
                priority: Math.floor(Math.random() * 50),
                deduplication: { id, mode: 'keep-last' },
              }),
            ),
          ),
        { discard: true },
      );
      const sweeps = Effect.gen(function* () {
        yield* backend.claim(queue, { token: crypto.randomUUID(), lockMs: 1, count: keys.length });
        yield* Effect.sleep('3 millis');
        yield* backend.recoverStalled(queue, { maxStalledCount: 0, intervalMs: 0 });
      }).pipe(Effect.repeat({ times: 40 }));
      yield* Effect.all([dispatches, dispatches, sweeps], { concurrency: 'unbounded', discard: true });
      yield* backend.obliterate(queue);
    }));

  test('bulk dispatches do not deadlock over keys that have expired', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const pairs = Array.from({ length: 8 }, (_, i) => [`key-${i}`, `key-${(i + 1) % 8}`]);
      yield* Effect.forEach(
        pairs,
        (ids) =>
          Effect.forEach(
            Array.from({ length: 100 }),
            () =>
              backend.add(
                queue,
                ids.map((id) => newJob(crypto.randomUUID(), { deduplication: { id, mode: 'throttle', ttlMs: 1 } })),
              ),
            { discard: true },
          ),
        { concurrency: 'unbounded', discard: true },
      );
      yield* backend.obliterate(queue);
    }));

  test('a stalled sweep leaves a key alone that got a new holder while it ran', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const sql = yield* SqlClient.SqlClient;
      const add = (id: string, key: string) =>
        backend.add(queue, [newJob(id, { deduplication: { id: key, mode: 'keep-last' } })]);
      const claim = Effect.andThen(backend.claim(queue, { token: 't', lockMs: 1 }), Effect.sleep('5 millis'));
      yield* Effect.forEach(['1', '2', '3'], (n) => Effect.andThen(add(`job-${n}`, `key-${n}`), claim));
      yield* add('kept', 'key-1');
      yield* backend.releaseDeduplication(queue, 'key-2');

      // The sweep holds the first and the third key, and is held up where it adds the job kept behind the first.
      const isWritten = yield* Deferred.make<void>();
      const canEnd = yield* Deferred.make<void>();
      const blocker = yield* sql
        .withTransaction(
          Effect.gen(function* () {
            yield* backend.add(queue, [newJob('kept')]);
            yield* Deferred.succeed(isWritten, undefined);
            yield* Deferred.await(canEnd);
          }),
        )
        .pipe(Effect.forkChild);
      yield* Deferred.await(isWritten);
      const sweep = yield* Effect.forkChild(backend.recoverStalled(queue, { maxStalledCount: 0, intervalMs: 1 }));
      yield* Effect.sleep('200 millis');

      // The second key gets a new holder, and a bulk dispatch then holds it while it waits for the third.
      yield* add('job-4', 'key-2');
      const bulk = yield* Effect.forkChild(
        backend.add(
          queue,
          ['2', '3'].map((n) => newJob(`bulk-${n}`, { deduplication: { id: `key-${n}`, mode: 'keep-last' } })),
        ),
      );
      yield* Effect.sleep('200 millis');
      yield* Deferred.succeed(canEnd, undefined);

      yield* Fiber.join(blocker);
      expect([...(yield* Fiber.join(sweep)).failed].sort()).toEqual(['job-1', 'job-2', 'job-3']);
      expect(yield* Fiber.join(bulk)).toEqual([
        { id: 'job-4', isDuplicate: true },
        { id: 'bulk-3', isDuplicate: false },
      ]);
      yield* backend.obliterate(queue);
    }));

  for (const mode of ['debounce', 'keep-last'] as const) {
    test(`${mode} replaces a job that a rate-limited claim has locked but does not start`, (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const sql = yield* SqlClient.SqlClient;
        const limiter = { max: 1, durationMs: 60_000 };
        yield* backend.add(queue, [newJob('uses-up-the-limit')]);
        yield* backend.claim(queue, { token: 't', lockMs: 60_000, limiter });
        const add = (id: string, data: string) =>
          backend.add(queue, [newJob(id, { data, deduplication: { id: 'key', mode } })]);
        yield* add('job', '"old"');

        const isClaimed = yield* Deferred.make<string>();
        const canEnd = yield* Deferred.make<void>();
        const claiming = yield* sql
          .withTransaction(
            Effect.gen(function* () {
              const claim = yield* backend.claim(queue, { token: 't', lockMs: 60_000, limiter });
              yield* Deferred.succeed(isClaimed, claim._tag);
              yield* Deferred.await(canEnd);
            }),
          )
          .pipe(Effect.forkChild);
        expect(yield* Deferred.await(isClaimed)).toBe('RateLimited');
        const dispatch = yield* Effect.forkChild(add('other', '"new"'));
        yield* Effect.sleep('200 millis');
        yield* Deferred.succeed(canEnd, undefined);
        yield* Fiber.join(claiming);

        expect(yield* Fiber.join(dispatch)).toEqual([{ id: 'job', isDuplicate: true }]);
        const claim = yield* backend.claim(queue, { token: 't', lockMs: 60_000, count: 10 });
        expect(claim._tag === 'Claimed' ? claim.jobs.map((job) => [job.id, job.data]) : []).toEqual([['job', '"new"']]);
        yield* backend.obliterate(queue);
      }));
  }

  test('two dispatches in one transaction do not deadlock with a claim of both their jobs', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const sql = yield* SqlClient.SqlClient;
      const add = (id: string, key: string, mode: 'debounce' | 'keep-last') =>
        backend.add(queue, [newJob(id, { deduplication: { id: key, mode } })]);
      // One job is between its attempts, the other has not started.
      yield* add('retried', 'key-1', 'keep-last');
      yield* backend.claim(queue, { token: 't', lockMs: 60_000 });
      yield* backend.retry(queue, { id: 'retried', token: 't', delayMs: 0, reason: 'again', isAttempt: true });
      yield* add('new', 'key-2', 'debounce');

      const isDispatched = yield* Deferred.make<void>();
      const canGoOn = yield* Deferred.make<void>();
      const dispatches = yield* sql
        .withTransaction(
          Effect.gen(function* () {
            yield* add('after-retried', 'key-1', 'keep-last');
            yield* Deferred.succeed(isDispatched, undefined);
            yield* Deferred.await(canGoOn);
            return yield* add('after-new', 'key-2', 'debounce');
          }),
        )
        .pipe(Effect.forkChild);
      yield* Deferred.await(isDispatched);
      const claim = yield* Effect.forkChild(backend.claim(queue, { token: 't', lockMs: 60_000, count: 2 }));
      yield* Effect.sleep('200 millis');
      yield* Deferred.succeed(canGoOn, undefined);
      expect(yield* Fiber.join(dispatches)).toEqual([{ id: 'after-new', isDuplicate: false }]);
      expect(yield* Fiber.join(claim)).toMatchObject({ jobs: [{ id: 'retried' }, { id: 'new' }] });
      yield* backend.obliterate(queue);
    }));

  test('a dispatch with the id of a job that is being completed does not deadlock over their expired key', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* Effect.forEach(
        Array.from({ length: 300 }, (_, i) => `job-${i}`),
        (token) =>
          Effect.gen(function* () {
            const jobWithKey = (id: string) => newJob(id, { deduplication: { id, mode: 'throttle', ttlMs: 1 } });
            yield* backend.add(queue, [jobWithKey(token)]);
            // Another claim may take this job, and that one's own may be too new for this claim to see.
            const claim = yield* eventually(
              backend.claim(queue, { token, lockMs: 60_000, count: 1 }),
              (result) => result._tag === 'Claimed',
            );
            const id = claim._tag === 'Claimed' ? claim.jobs[0].id : 'none';
            yield* Effect.sleep('3 millis');
            yield* Effect.all(
              [
                backend.add(queue, [jobWithKey(id)]),
                backend.complete(queue, { id, token, result: 'null', retention: true }),
              ],
              { concurrency: 'unbounded' },
            );
          }),
        { concurrency: 8, discard: true },
      );
      yield* backend.obliterate(queue);
    }));
});

describe('postgres backend id locks', () => {
  it.live(
    'dispatches that share custom ids in a different order add each job once, and keep their own order',
    () => {
      const queue = uniqueQueueName('pg-id-lock');
      return runTest(
        TRANSACTIONAL,
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const idsOf = (round: string) => Array.from({ length: 300 }, (_, i) => `${round}-${i}`);
          const results = yield* Effect.forEach(['a', 'b', 'c'], (round) => {
            const ids = idsOf(round);
            return Effect.all(
              [ids, ids.toReversed()].map((order) =>
                backend.add(
                  queue,
                  order.map((id) => newJob(id)),
                ),
              ),
              { concurrency: 'unbounded' },
            );
          });
          expect(results.flat(2).filter((result) => !result.isDuplicate)).toHaveLength(900);

          const leaf = (id: string) => ({ queue, job: newJob(id), children: [], onFailure: 'fail' }) as const;
          const flows = yield* Effect.forEach(['d', 'e', 'f'], (round) => {
            const children = idsOf(round).map(leaf);
            return Effect.all(
              [
                backend.addFlow({ queue, job: newJob(`${round}-one`), children }),
                backend.addFlow({ queue, job: newJob(`${round}-two`), children: children.toReversed() }),
              ],
              { concurrency: 'unbounded' },
            );
          });
          expect(flows.map((round) => round.map((result) => result._tag).sort())).toEqual(
            Array.from({ length: 3 }, () => ['Added', 'Conflict']),
          );
          yield* backend.obliterate(queue);

          const ordered = idsOf('g').toReversed();
          yield* backend.add(
            queue,
            ordered.map((id) => newJob(id)),
          );
          const page = { offset: 0, limit: 1_000 };
          expect((yield* backend.getJobs(queue, JobState.WAITING, page)).map((job) => job.id)).toEqual(ordered);
          yield* backend.obliterate(queue);
        }),
      );
    },
    30_000,
  );
});

describe('postgres backend flow locks', () => {
  it.live(
    'a stalled sweep and failures in the same flow do not deadlock on the parents they share',
    () => {
      const queue = uniqueQueueName('pg-flow-lock');
      const roots = Array.from({ length: 8 }, (_, i) => `root-${i}`);
      const middles = Array.from({ length: 12 }, (_, i) => `middle-${i}`);
      // Each root waits for the middle jobs, and each of those for a job that stalls and one that fails.
      const leaf = (id: string) => ({ queue, job: newJob(id), children: [], onFailure: 'fail' }) as const;
      return runTest(
        TRANSACTIONAL,
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* Effect.forEach(roots, (root) =>
            backend.addFlow({
              queue,
              job: newJob(root),
              children: middles.map((middle) => ({
                queue,
                job: newJob(`${root}/${middle}`),
                onFailure: 'ignore',
                children: [leaf(`${root}/${middle}/stalls`), leaf(`${root}/${middle}/fails`)],
              })),
            }),
          );
          const claim = yield* backend.claim(queue, { token: 't', lockMs: 60_000, count: 1_000 });
          const ids = claim._tag === 'Claimed' ? claim.jobs.map((job) => job.id) : [];
          const failing = ids.filter((id) => id.endsWith('/fails'));
          const stalling = ids.filter((id) => id.endsWith('/stalls'));
          yield* backend.extendLocks(
            queue,
            stalling.map((id) => ({ id, token: 't' })),
            1,
          );
          yield* Effect.sleep('10 millis');
          const [swept] = yield* Effect.all(
            [
              backend.recoverStalled(queue, { maxStalledCount: 0, intervalMs: 1 }),
              Effect.forEach(
                failing.toReversed(),
                (id) => backend.fail(queue, { id, token: 't', reason: 'boom', retention: false }),
                { concurrency: 'unbounded', discard: true },
              ),
            ],
            { concurrency: 'unbounded' },
          );
          expect(swept.failed).toHaveLength(stalling.length);
          expect(yield* backend.getCounts(queue)).toEqual({
            ...NO_JOBS,
            waiting: roots.length,
            failed: roots.length * middles.length * 3,
          });
          yield* backend.obliterate(queue);
        }),
      );
    },
    30_000,
  );

  it.live(
    'obliterating a queue does not deadlock with the children of its jobs that are being completed',
    () =>
      runTest(
        TRANSACTIONAL,
        Effect.forEach(
          Array.from({ length: 6 }, (_, round) => round),
          (round) =>
            Effect.gen(function* () {
              const backend = yield* QueueBackend;
              const parents = uniqueQueueName('pg-flow-lock');
              // On a queue of their own, and on the one that goes.
              const children = round % 2 === 0 ? uniqueQueueName('pg-flow-lock') : parents;
              yield* Effect.forEach(
                Array.from({ length: 40 }, (_, i) => `parent-${i}`),
                (parent) =>
                  backend.addFlow({
                    queue: parents,
                    job: newJob(parent),
                    children: [0, 1, 2, 3, 4].map((n) => ({
                      queue: children,
                      job: newJob(`${parent}/${n}`),
                      children: [],
                      onFailure: 'ignore',
                    })),
                  }),
                { concurrency: 8, discard: true },
              );
              const claim = yield* backend.claim(children, { token: 't', lockMs: 60_000, count: 200 });
              const ids = claim._tag === 'Claimed' ? claim.jobs.map((job) => job.id) : [];
              expect(ids).toHaveLength(200);
              yield* Effect.all(
                [
                  Effect.delay(backend.obliterate(parents), '5 millis'),
                  Effect.forEach(
                    ids,
                    (id) =>
                      // The job may be gone already.
                      backend
                        .complete(children, { id, token: 't', result: 'null', retention: false })
                        .pipe(Effect.catchTag('LockLostError', () => Effect.void)),
                    { concurrency: 'unbounded', discard: true },
                  ),
                ],
                { concurrency: 'unbounded', discard: true },
              );
              expect(yield* backend.getCounts(parents)).toEqual(NO_JOBS);
              yield* backend.obliterate(children);
            }),
          { discard: true },
        ),
      ),
    30_000,
  );
});

describe('postgres backend cost', () => {
  /** How many job rows `effect` reads. It runs in a transaction, where its reads are its session's own counts. */
  function rowsRead<A, E, R>(sql: SqlClient.SqlClient, prefix: string, effect: Effect.Effect<A, E, R>) {
    const total = Effect.map(
      sql<{ readonly count: number }>`
        SELECT (seq_tup_read + idx_tup_fetch)::integer AS count FROM pg_stat_xact_user_tables
        WHERE relname = ${`${prefix}job`}
      `,
      ([reads]) => reads?.count ?? Number.NaN,
    );
    return sql.withTransaction(
      Effect.gen(function* () {
        const before = yield* total;
        const value = yield* effect;
        return { value, count: (yield* total) - before };
      }),
    );
  }

  /** Backends on tables whose statistics know another queue only, as when a queue is new or was empty until now. */
  function test(
    title: string,
    body: (
      sql: SqlClient.SqlClient,
      prefix: string,
      queue: string,
    ) => Effect.Effect<void, unknown, QueueBackend | SqlClient.SqlClient | Scope.Scope>,
  ) {
    it.live(
      title,
      () =>
        runTest(
          POSTGRES_CLIENT,
          Effect.gen(function* () {
            const sql = yield* SqlClient.SqlClient;
            const prefix = uniquePrefix('cost');
            yield* dropTablesAfterwards(sql, prefix);
            const backend = yield* backendUnder(prefix);
            yield* backend.add(
              'known',
              Array.from({ length: 1_000 }, (_, i) => newJob(`known-${i}`)),
            );
            yield* sql`ANALYZE ${sql(`${prefix}job`)}`.unprepared;
            yield* body(sql, prefix, uniqueQueueName('pg-cost')).pipe(Effect.provideService(QueueBackend, backend));
          }),
        ),
      30_000,
    );
  }

  test('a claim does not read the jobs that wait behind the ones it takes', (sql, prefix, queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* backend.add(
        queue,
        Array.from({ length: 2_000 }, (_, i) => newJob(`job-${i}`)),
      );
      const claim = yield* rowsRead(sql, prefix, backend.claim(queue, { token: 't', lockMs: 60_000, count: 5 }));
      expect(claim.value._tag === 'Claimed' && claim.value.jobs.map((job) => job.id)).toEqual(
        Array.from({ length: 5 }, (_, i) => `job-${i}`),
      );
      expect(claim.count).toBeLessThan(100);
    }));

  test('a claim under limits reads the active jobs, not the waiting and the finished ones', (sql, prefix, queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const claim = backend.claim(queue, { token: 't', lockMs: 60_000, count: 5 });
      yield* backend.setLimits(queue, { concurrency: 10, rate: { max: 1_000, durationMs: 60_000 } });
      yield* backend.add(
        queue,
        Array.from({ length: 3_000 }, (_, i) => newJob(`job-${i}`)),
      );
      yield* sql`
        UPDATE ${sql(`${prefix}job`)} SET state = 'completed', finished_at = 1
        WHERE queue = ${queue} AND id IN ${sql.in(Array.from({ length: 1_000 }, (_, i) => `job-${i}`))}
      `;
      yield* claim;
      const second = yield* rowsRead(sql, prefix, claim);
      expect(second.value._tag === 'Claimed' && second.value.jobs).toHaveLength(5);
      expect(second.count).toBeLessThan(150);
      const refused = yield* rowsRead(sql, prefix, claim);
      expect(refused.value._tag).toBe('AtCapacity');
      expect(refused.count).toBeLessThan(100);
    }));

  test('only the claims of a queue with limits wait for its row', (sql, prefix, queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const claim = backend.claim(queue, { token: 't', lockMs: 60_000 });
      const whileLocked = <A, E>(effect: Effect.Effect<A, E>) =>
        Effect.scoped(
          Effect.gen(function* () {
            const isLocked = yield* Deferred.make<void>();
            yield* Effect.forkScoped(
              sql.withTransaction(
                Effect.gen(function* () {
                  yield* sql`SELECT 1 FROM ${sql(`${prefix}queue`)} WHERE name = ${queue} FOR UPDATE`;
                  yield* Deferred.succeed(isLocked, undefined);
                  return yield* Effect.never;
                }),
              ),
            );
            yield* Deferred.await(isLocked);
            return yield* effect.pipe(Effect.timeoutOption('1 second'));
          }),
        );
      yield* backend.add(queue, [newJob('a'), newJob('b')]);
      yield* backend.setLimits(queue, {});
      const free = yield* whileLocked(
        Effect.gen(function* () {
          yield* claim;
          yield* backend.complete(queue, { id: 'a', token: 't', result: 'null', retention: false });
        }),
      );
      expect(Option.isSome(free)).toBe(true);
      yield* backend.setLimits(queue, { concurrency: 5 });
      expect(Option.isNone(yield* whileLocked(claim))).toBe(true);
      expect((yield* claim)._tag).toBe('Claimed');
    }));

  test('a claim that takes the last waiting job does not read the finished ones', (sql, prefix) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const claimAll = (count: number) => backend.claim('known', { token: 't', lockMs: 60_000, count });
      yield* claimAll(1_000);
      yield* backend.add('known', [newJob('last')]);
      const claim = yield* rowsRead(sql, prefix, claimAll(1));
      expect(claim.value._tag).toBe('Claimed');
      expect(claim.count).toBeLessThan(100);
    }));

  test('a stalled sweep does not read the waiting jobs once for each stalled one', (sql, prefix, queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* backend.add(
        queue,
        Array.from({ length: 2_000 }, (_, i) => newJob(`job-${i}`)),
      );
      yield* backend.claim(queue, { token: 't', lockMs: 1, count: 20 });
      yield* Effect.sleep('10 millis');
      const sweep = yield* rowsRead(sql, prefix, backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 1 }));
      expect(sweep.value.requeued).toHaveLength(20);
      expect(sweep.count).toBeLessThan(10_000);
    }));

  test('cancelling, and asking what is to be cancelled, reads only the jobs in question', (sql, prefix, queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* backend.add(
        queue,
        Array.from({ length: 2_000 }, (_, i) => newJob(`job-${i}`)),
      );
      yield* backend.claim(queue, { token: 't', lockMs: 60_000, count: 500 });
      const ask = backend.getCancelRequests(queue);
      expect((yield* rowsRead(sql, prefix, ask)).count).toBeLessThan(20);
      expect((yield* rowsRead(sql, prefix, backend.cancel(queue, 'job-7', {}))).value).toBe('requested');
      const asked = yield* rowsRead(sql, prefix, ask);
      expect(asked.value).toEqual(['job-7']);
      expect(asked.count).toBeLessThan(20);
      const child = (id: string) => ({ queue, job: newJob(id), children: [], onFailure: 'fail' }) as const;
      yield* backend.addFlow({ queue, job: newJob('parent'), children: [child('a'), child('b')] });
      const flow = yield* rowsRead(sql, prefix, backend.cancel(queue, 'parent', { children: true }));
      expect(flow.value).toBe('cancelled');
      expect(flow.count).toBeLessThan(100);
    }));

  test('a search reads the jobs it looks at, and none of the others', (sql, prefix, queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* backend.add(
        queue,
        Array.from({ length: 3_000 }, (_, i) =>
          newJob(`job-${i}`, { metadata: { tenant: i % 100 === 0 ? 'rare' : 'usual' }, index: ['tenant'] }),
        ),
      );
      const searches: ReadonlyArray<readonly [number, Partial<RecordSearch>]> = [
        [30, { metadata: { tenant: 'rare' } }],
        [30, { metadata: { tenant: 'rare' }, state: JobState.WAITING }],
        [0, { metadata: { tenant: 'usual' }, state: JobState.DELAYED }],
        [100, { state: JobState.WAITING }],
      ];
      for (const [found, options] of searches) {
        const page = yield* rowsRead(sql, prefix, backend.search(queue, { order: 'desc', limit: 100, ...options }));
        expect(page.value.jobs).toHaveLength(found);
        // Choosing what to go through may count 1,000 jobs of the state.
        expect(page.count).toBeLessThan(1_500);
      }
    }));

  test('a retention age does not read the jobs it keeps', (sql, prefix) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const finish = (id: string) =>
        backend.complete('known', { id, token: 't', result: 'null', retention: { age: 3_600_000 } });
      yield* backend.claim('known', { token: 't', lockMs: 60_000, count: 301 });
      yield* Effect.forEach(
        Array.from({ length: 300 }, (_, i) => `known-${i}`),
        finish,
        { concurrency: 10, discard: true },
      );
      const last = yield* rowsRead(sql, prefix, finish('known-300'));
      expect((yield* backend.getCounts('known')).completed).toBe(301);
      expect(last.count).toBeLessThan(100);
    }));

  test('completing a job takes one statement', (_sql, _prefix) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      let requests = 0;
      const counting = Tracer.make({
        span: (options) => {
          requests += options.kind === 'client' ? 1 : 0;
          return new Tracer.NativeSpan(options);
        },
      });
      yield* backend.claim('known', { token: 't', lockMs: 60_000 });
      yield* backend
        .complete('known', { id: 'known-0', token: 't', result: 'null', retention: false })
        .pipe(Effect.withTracer(counting));
      expect((yield* backend.getCounts('known')).completed).toBe(1);
      expect(requests).toBe(1);
    }));

  for (const settle of ['complete', 'fail'] as const) {
    test(`${settle} trims to a large count now and then, reading the kept jobs once`, (sql, prefix, queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const limit = 200;
        const finish = (retention: Retention) =>
          Effect.gen(function* () {
            const claim = yield* backend.claim(queue, { token: 't', lockMs: 60_000, count: 1 });
            const id = claim._tag === 'Claimed' ? claim.jobs[0].id : 'none';
            yield* settle === 'complete'
              ? backend.complete(queue, { id, token: 't', result: 'null', retention })
              : backend.fail(queue, { id, token: 't', reason: 'boom', retention });
            return id;
          });
        const finished = Effect.map(backend.getCounts(queue), (counts) => counts.completed + counts.failed);
        yield* backend.add(
          queue,
          Array.from({ length: 300 }, (_, i) => newJob(`job-${i}`)),
        );
        yield* Effect.repeat(finish(false), { times: 209 });

        // The first finish trims what an earlier process left.
        const first = yield* rowsRead(sql, prefix, finish({ count: limit }));
        expect(yield* finished).toBe(limit);
        expect(first.count).toBeLessThan(1_000);
        // The next ones leave it to every tenth of the limit.
        const counts: Array<number> = [];
        for (let i = 0; i < 40; i++) {
          yield* finish({ count: limit });
          counts.push(yield* finished);
        }
        expect(Math.max(...counts)).toBe(limit + 19);
        expect(counts.filter((count) => count === limit)).toHaveLength(2);
        // A small limit is exact at once.
        const last = [yield* finish({ count: 3 }), yield* finish({ count: 3 }), yield* finish({ count: 3 })];
        const state = settle === 'complete' ? JobState.COMPLETED : JobState.FAILED;
        const kept = yield* backend.getJobs(queue, state, { offset: 0, limit: 10 });
        expect(kept.map((job) => job.id)).toEqual(last.toReversed());
      }));
  }
});

describe('postgres backend retention', () => {
  for (const [name, retention] of Object.entries({ count: { count: 1 }, age: { age: 0 } })) {
    it.live(
      `trimming by ${name} does not wait for a finished job that another transaction has locked`,
      () =>
        runTest(
          TRANSACTIONAL,
          Effect.gen(function* () {
            const sql = yield* SqlClient.SqlClient;
            const backend = yield* QueueBackend;
            const queue = uniqueQueueName('pg-trim');
            const ids = ['a', 'b', 'c', 'd'];
            const finish = (id: string, kept: Retention) =>
              backend.complete(queue, { id, token: 't', result: 'null', retention: kept });
            const completed = Effect.map(backend.getJobs(queue, JobState.COMPLETED, { offset: 0, limit: 10 }), (jobs) =>
              jobs.map((job) => job.id),
            );
            yield* backend.add(
              queue,
              ids.map((id) => newJob(id)),
            );
            yield* backend.claim(queue, { token: 't', lockMs: 60_000, count: ids.length });
            yield* finish('a', false);
            yield* finish('b', false);
            yield* Effect.sleep('5 millis');
            // Whoever holds a finished job may go on to wait for the one being settled, as retrying a child does.
            yield* sql.withTransaction(
              Effect.gen(function* () {
                yield* sql`SELECT 1 FROM eq_job WHERE queue = ${queue} AND id = 'a' FOR UPDATE`;
                yield* outsideTransaction(sql, finish('c', retention)).pipe(Effect.timeout('5 seconds'));
              }),
            );
            expect(yield* completed).toEqual(['c', 'a']);
            // The next one to finish trims what was left.
            yield* Effect.sleep('5 millis');
            yield* finish('d', retention);
            expect(yield* completed).toEqual(['d']);
            yield* backend.obliterate(queue);
          }),
        ),
      15_000,
    );
  }
});

describe('postgres backend on a host that freezes', () => {
  function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | SqlClient.SqlClient | Scope.Scope>) {
    it.live(title, () => runTest(TRANSACTIONAL, body), 30_000);
  }

  test(
    'gives up the jobs of a claim it froze in, and claims again once it is back',
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const queue = uniqueQueueName('pg-freeze');
      const proxy = yield* freezingProxy("SET state = 'active'");
      const frozen = Context.get(
        yield* Layer.build(PostgresBackend.layer().pipe(Layer.provide(proxy.client))),
        QueueBackend,
      );
      const claim = (on: typeof backend) => on.claim(queue, { token: 't', lockMs: 1_000 });
      yield* backend.add(queue, [newJob('a')]);
      // With a limiter, a claim is a transaction of several statements.
      const limiter = { max: 100, durationMs: 1_000 };
      const fiber = yield* Effect.forkChild(Effect.exit(frozen.claim(queue, { token: 't', lockMs: 1_000, limiter })));
      yield* proxy.frozen;
      expect(yield* claim(backend)).toEqual({ _tag: 'Empty', nextDelayedInMs: undefined });

      const taken = yield* eventually(claim(backend), (result) => result._tag === 'Claimed', '10 seconds');
      expect(taken._tag === 'Claimed' && taken.jobs.map((job) => [job.id, job.attemptsStarted])).toEqual([['a', 1]]);

      yield* proxy.thaw;
      const exit = yield* Fiber.join(fiber);
      expect(Exit.isSuccess(exit) ? exit.value : Exit.findErrorOption(exit)).toEqual(
        Option.some(expect.any(QueueBackendError)),
      );
      yield* backend.add(queue, [newJob('b')]);
      const next = yield* claim(frozen);
      expect(next._tag === 'Claimed' && next.jobs.map((job) => job.id)).toEqual(['b']);
      yield* frozen.complete(queue, { id: 'b', token: 't', result: 'null', retention: true });
      yield* backend.obliterate(queue);
    }),
  );

  test(
    "leaves the idle timeout of the caller's transaction and of the connection as it is",
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const sql = yield* SqlClient.SqlClient;
      const queue = uniqueQueueName('pg-idle');
      const timeout = Effect.map(
        sql<{ readonly value: string }>`SELECT current_setting('idle_in_transaction_session_timeout') AS value`,
        ([row]) => row?.value,
      );
      yield* sql.withTransaction(
        Effect.gen(function* () {
          yield* backend.add(queue, [newJob('a', { deduplication: { id: 'k', mode: 'until-finished' } })]);
          yield* backend.putState(queue, 'g', { writes: [{ key: 'k', value: 'v' }] });
          yield* backend.claim(queue, { token: 't', lockMs: 60_000 });
          yield* backend.complete(queue, { id: 'a', token: 't', result: 'null', retention: true });
          expect(yield* timeout).toBe('0');
        }),
      );
      // Nor is anything left on a pooled connection.
      yield* backend.putState(queue, 'g', { writes: [{ key: 'k', value: 'w' }] });
      const timeouts = yield* Effect.forEach(Array.from({ length: 10 }), () => timeout, { concurrency: 10 });
      expect(new Set(timeouts)).toEqual(new Set(['0']));
      yield* backend.obliterate(queue);
    }),
  );
});

describe('postgres backend schema', () => {
  const TABLES = [
    'child',
    'count',
    'count_id_seq',
    'deduplication',
    'event',
    'event_id_seq',
    'index',
    'job',
    'lane',
    'lane_change',
    'lane_change_id_seq',
    'log',
    'mailbox',
    'queue',
    'schedule',
    'schedule_group',
    'sequence',
    'state',
    'wait',
    'worker',
  ];

  function test(title: string, body: Effect.Effect<void, unknown, SqlClient.SqlClient | Scope.Scope>) {
    it.live(title, () => runTest(POSTGRES_CLIENT, body), 30_000);
  }

  test(
    'creates its tables once, however many layers start together, and again finds them in place',
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const prefix = uniquePrefix('build');
      yield* dropTablesAfterwards(sql, prefix);
      expect(yield* tablesUnder(sql, prefix)).toEqual([]);

      const backends = yield* Effect.forEach([1, 2, 3, 4], () => backendUnder(prefix), { concurrency: 'unbounded' });
      expect(yield* tablesUnder(sql, prefix)).toEqual(TABLES);
      const queue = uniqueQueueName('pg-build');
      yield* Effect.forEach(backends, (backend, i) => backend.add(queue, [newJob(`job-${i}`)]), {
        concurrency: 'unbounded',
      });

      // A later start finds everything in place and keeps the data.
      const later = yield* backendUnder(prefix);
      expect(yield* later.getCounts(queue)).toEqual({ ...NO_JOBS, waiting: 4 });
      expect(yield* tablesUnder(sql, prefix)).toEqual(TABLES);
    }),
  );

  test(
    'locks no table when another start has created what was missing',
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const prefix = uniquePrefix('race');
      yield* dropTablesAfterwards(sql, prefix);
      yield* backendUnder(prefix);
      const [table, index] = [sql(`${prefix}job`), sql(`${prefix}job_waiting`)];
      yield* sql`DROP INDEX ${index}`.unprepared;

      const second = yield* sql.withTransaction(
        Effect.gen(function* () {
          // This stands for the first start, which goes on to use the tables while the second is still waiting for it.
          const [session] = yield* sql<{ readonly pid: number }>`
            SELECT pg_backend_pid() AS pid
            FROM (SELECT pg_advisory_xact_lock(hashtext('effect-queue'), hashtext(${prefix}))) AS lock
          `;
          const starting = yield* Effect.forkScoped(outside(sql, backendUnder(prefix)));
          yield* awaitBlocked(sql, session?.pid ?? 0);
          yield* sql`CREATE INDEX ${index} ON ${table} (queue, priority, sequence) WHERE state = 'waiting'`.unprepared;
          return starting;
        }),
      );
      yield* sql.withTransaction(
        Effect.gen(function* () {
          yield* sql`SELECT count(*) FROM ${table}`;
          yield* Fiber.join(second).pipe(Effect.timeout('5 seconds'));
        }),
      );
    }),
  );

  test(
    'upgrades the schema of a running queue without a deadlock',
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const prefix = uniquePrefix('live');
      yield* dropTablesAfterwards(sql, prefix);
      const queue = uniqueQueueName('pg-live');
      const backend = yield* backendUnder(prefix);
      const handled = yield* Ref.make(0);
      // Each uses the tables in its own order: a dispatch, and a claim.
      const work = Effect.gen(function* () {
        yield* backend.add(queue, [newJob(crypto.randomUUID())]);
        yield* backend.claim(queue, { token: 't', lockMs: 60_000, count: 2 });
        yield* Ref.update(handled, (count) => count + 1);
      }).pipe(Effect.forever);
      const workers = yield* Effect.forkScoped(Effect.all([work, work, work, work], { concurrency: 'unbounded' }));

      for (const missing of ['job_waiting', 'schedule_list', 'event_read', 'schedule_due', 'state_list']) {
        yield* sql`DROP INDEX ${sql(`${prefix}${missing}`)}`.unprepared;
        const before = yield* Ref.get(handled);
        yield* eventually(Ref.get(handled), (count) => count > before + 8);
        yield* backendUnder(prefix);
      }
      // Any failure of theirs would have ended them.
      expect(workers.pollUnsafe()).toBeUndefined();
      yield* Fiber.interrupt(workers);
    }),
  );

  test(
    'adds the state table to a schema created before it existed, and keeps the jobs',
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const prefix = uniquePrefix('upgrade');
      yield* dropTablesAfterwards(sql, prefix);
      const queue = uniqueQueueName('pg-upgrade');
      yield* (yield* backendUnder(prefix)).add(queue, [newJob('a')]);
      yield* sql`DROP TABLE ${sql(`${prefix}state`)}`.unprepared;

      const upgraded = yield* backendUnder(prefix);
      expect(yield* tablesUnder(sql, prefix)).toEqual(TABLES);
      expect(yield* upgraded.putState(queue, 'g', { writes: [{ key: 'a', value: '1', ifVersion: 0 }] })).toBe(true);
      expect((yield* upgraded.getCounts(queue)).waiting).toBe(1);
    }),
  );

  test(
    'adds deduplication to a schema created before it existed, and keeps the jobs',
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const prefix = uniquePrefix('dedup');
      yield* dropTablesAfterwards(sql, prefix);
      const queue = uniqueQueueName('pg-dedup');
      yield* (yield* backendUnder(prefix)).add(queue, [newJob('old')]);
      yield* sql`DROP TABLE ${sql(`${prefix}deduplication`)}`.unprepared;
      yield* sql`ALTER TABLE ${sql(`${prefix}job`)} DROP COLUMN deduplication_id`.unprepared;

      const upgrades = Effect.all([backendUnder(prefix), backendUnder(prefix)], { concurrency: 'unbounded' });
      const [upgraded] = yield* upgrades;
      expect(yield* tablesUnder(sql, prefix)).toEqual(TABLES);
      const deduplication = { id: 'key', mode: 'until-finished' } as const;
      yield* upgraded.add(queue, [newJob('a', { deduplication })]);
      expect(yield* upgraded.add(queue, [newJob('b', { deduplication })])).toEqual([{ id: 'a', isDuplicate: true }]);
      expect(Option.getOrThrow(yield* upgraded.getJob(queue, 'old')).deduplicationId).toBeUndefined();
      expect(yield* upgraded.getDeduplicationJob(queue, 'key')).toBe('a');
      expect((yield* upgraded.getCounts(queue)).waiting).toBe(2);
    }),
  );

  test(
    'adds flows and state listing to a schema made before them, and keeps the jobs and state',
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const prefix = uniquePrefix('flow');
      yield* dropTablesAfterwards(sql, prefix);
      const queue = uniqueQueueName('pg-flow');
      yield* (yield* backendUnder(prefix)).add(queue, [newJob('old')]);
      const table = sql(`${prefix}job`);
      yield* (yield* backendUnder(prefix)).putState(queue, 'before', { writes: [{ key: 'a', value: '1' }] });
      yield* sql`ALTER TABLE ${sql(`${prefix}state`)} DROP COLUMN sequence`.unprepared;
      yield* sql`DROP TABLE ${sql(`${prefix}child`)}`.unprepared;
      for (const column of ['parent_queue', 'parent_id', 'child_position', 'child_count', 'release_delay']) {
        yield* sql`ALTER TABLE ${table} DROP COLUMN ${sql(column)}`.unprepared;
      }
      // As the first version created it.
      yield* sql`
        ALTER TABLE ${table} ADD CHECK (state IN ('waiting', 'delayed', 'active', 'completed', 'failed'))
      `.unprepared;

      const upgrades = Effect.all([backendUnder(prefix), backendUnder(prefix)], { concurrency: 'unbounded' });
      const [upgraded] = yield* upgrades;
      expect(yield* tablesUnder(sql, prefix)).toEqual(TABLES);
      const child = { queue, job: newJob('child'), children: [], onFailure: 'fail' } as const;
      expect(yield* upgraded.addFlow({ queue, job: newJob('parent'), children: [child] })).toEqual({ _tag: 'Added' });
      expect(yield* upgraded.getCounts(queue)).toEqual({ ...NO_JOBS, waiting: 2, 'waiting-children': 1 });
      yield* upgraded.putState(queue, 'after', { writes: [{ key: 'a', value: '2' }] });
      const first = yield* upgraded.listState(queue, { key: 'a', limit: 1 });
      const second = yield* upgraded.listState(queue, { key: 'a', limit: 1, after: first.next });
      expect([...first.groups, ...second.groups].map((entry) => entry.group)).toEqual(['after', 'before']);
    }),
  );

  test(
    'isolates backends with different prefixes in one database',
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const [left, right] = [uniquePrefix('left'), uniquePrefix('right')];
      yield* dropTablesAfterwards(sql, left);
      yield* dropTablesAfterwards(sql, right);
      const first = yield* backendUnder(left);
      const second = yield* backendUnder(right);
      const unprefixed = yield* Effect.service(QueueBackend).pipe(Effect.provide(PostgresBackend.layer()));
      const queue = uniqueQueueName('pg-prefix');

      yield* first.add(queue, [newJob('a', { data: '"left"' }), newJob('b')]);
      yield* second.add(queue, [newJob('a', { data: '"right"' })]);
      yield* first.putState(queue, 'g', { writes: [{ key: 'k', value: 'left' }] });
      expect(yield* second.getState(queue, 'g', ['k'])).toEqual([undefined]);
      expect(yield* second.putState(queue, 'g', { writes: [{ key: 'k', value: 'right', ifVersion: 0 }] })).toBe(true);
      expect(yield* first.getState(queue, 'g', ['k'])).toEqual([{ value: 'left', version: 1 }]);
      yield* first.pause(queue);
      expect(Option.getOrThrow(yield* first.getJob(queue, 'a')).data).toBe('"left"');
      expect(Option.getOrThrow(yield* second.getJob(queue, 'a')).data).toBe('"right"');
      expect(yield* second.isPaused(queue)).toBe(false);
      expect((yield* second.getCounts(queue)).waiting).toBe(1);
      expect((yield* unprefixed.getCounts(queue)).waiting).toBe(0);

      // A wake-up on one prefix's channel does not reach a waiter on the other.
      const waiter = yield* second.waiter(queue);
      yield* waiter.await(10);
      yield* waiter.await(10);
      const started = Date.now();
      const waiting = yield* Effect.forkChild(waiter.await(400));
      yield* Effect.sleep('50 millis');
      yield* first.resume(queue);
      yield* first.add(queue, [newJob('c')]);
      yield* Fiber.join(waiting);
      expect(Date.now() - started).toBeGreaterThanOrEqual(350);

      yield* first.obliterate(queue);
      expect((yield* first.getCounts(queue)).waiting).toBe(0);
      expect((yield* second.claim(queue, { token: 't1', lockMs: 5_000 }))._tag).toBe('Claimed');
    }),
  );

  it('rejects a poll interval that is not a positive duration', () => {
    expect(() => PostgresBackend.layer({ pollInterval: 0 })).toThrow(RangeError);
    expect(() => PostgresBackend.layer({ pollInterval: 'soon' as never })).toThrow(RangeError);
  });
});

describe('postgres backend clock', () => {
  it.live(
    'measures delays, locks and timestamps by the server clock while the client clock stands still',
    () => {
      return runTest(
        POSTGRES_BACKENDS.postgres,
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const queue = uniqueQueueName('pg-clock');
          const realSleep = (millis: number) => TestClock.withLive(Effect.sleep(`${millis} millis`));
          // Under the test clock the client believes it is 1970 and no time passes.
          expect(yield* Effect.clockWith((clock) => clock.currentTimeMillis)).toBe(0);
          const now = yield* backend.time(queue);
          expect(Math.abs(now - Date.now())).toBeLessThan(60_000);

          yield* backend.add(queue, [newJob('a', { delayMs: 150 })]);
          const added = Option.getOrThrow(yield* backend.getJob(queue, 'a'));
          expect(added.createdAt).toBeGreaterThanOrEqual(now);
          expect(added.processAt).toBe(added.createdAt + 150);
          expect((yield* backend.claim(queue, { token: 't1', lockMs: 100 }))._tag).toBe('Empty');
          yield* realSleep(200);
          const claimed = yield* backend.claim(queue, { token: 't1', lockMs: 100 });
          expect(claimed._tag).toBe('Claimed');
          expect(claimed._tag === 'Claimed' ? claimed.jobs[0].processedAt : 0).toBeGreaterThanOrEqual(
            added.createdAt + 150,
          );
          yield* realSleep(150);
          expect(yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 1 })).toEqual({
            requeued: ['a'],
            failed: [],
            cancelled: [],
          });
          yield* backend.obliterate(queue);
        }).pipe(Effect.provide(TestClock.layer())),
      );
    },
    15_000,
  );
});

/** Terminates every server connection opened under `applicationName`, from a client of its own. */
function terminateConnections(applicationName: string) {
  return Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const rows = yield* sql<{ readonly terminated: boolean }>`
      SELECT pg_terminate_backend(pid) AS terminated FROM pg_stat_activity
      WHERE application_name = ${applicationName} AND pid <> pg_backend_pid()
    `;
    return rows.filter((row) => row.terminated).length;
  }).pipe(Effect.provide(POSTGRES_CLIENT));
}

describe('postgres backend when its connections drop', () => {
  const modes = {
    'with LISTEN': (client: Layer.Layer<SqlClient.SqlClient, unknown>) => client,
    'by polling': (client: Layer.Layer<SqlClient.SqlClient, unknown>) => withoutListen(client),
  };
  const Payload = Schema.Struct({ n: Schema.Number });

  for (const [mode, clientFor] of Object.entries(modes)) {
    it.live(
      `keeps a worker waiting ${mode} processing jobs dispatched after its connections were terminated`,
      () => {
        // Its own application name, so only this test's connections are terminated.
        const applicationName = `eq-drop-${crypto.randomUUID().slice(0, 8)}`;
        const layer = PostgresBackend.layer({ pollInterval: '100 millis' }).pipe(
          Layer.provide(clientFor(namedPostgresClient(applicationName))),
        );
        return runTest(
          layer,
          Effect.gen(function* () {
            const queue = JobQueue.define({
              name: uniqueQueueName('pg-drop'),
              payload: Payload,
              result: Schema.Number,
            });
            yield* JobWorker.run(queue, ({ payload }) => Effect.succeed(payload.n * 2), FAST).pipe(Effect.forkScoped);
            const { id: before } = yield* queue.dispatch({ n: 1 });
            expect((yield* awaitState(queue, before, JobState.COMPLETED)).result).toBe(2);
            // The worker is idle: listening on a connection of its own, or between polls.
            yield* Effect.sleep('300 millis');

            expect(yield* terminateConnections(applicationName)).toBeGreaterThanOrEqual(1);
            // A dispatch may fail while the pool replaces its connections; the custom id makes retrying it safe.
            const { id: after } = yield* queue
              .dispatch({ n: 21 }, { jobId: 'after-the-drop' })
              .pipe(Effect.retry({ schedule: Schedule.spaced('100 millis'), times: 50 }));
            expect((yield* awaitState(queue, after, JobState.COMPLETED, '15 seconds')).result).toBe(42);
            yield* queue.obliterate();
          }),
        );
      },
      30_000,
    );
  }
  // Regression: a read that failed on a terminated connection used to fail the stream.
  it.live(
    'keeps an event stream going after its connections were terminated, without losing or repeating an event',
    () => {
      const applicationName = `eq-drop-${crypto.randomUUID().slice(0, 8)}`;
      const layer = PostgresBackend.layer({ pollInterval: '50 millis' }).pipe(
        Layer.provide(namedPostgresClient(applicationName)),
      );
      return runTest(
        layer,
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const queue = uniqueQueueName('pg-drop');
          const seen: Array<QueueEvent> = [];
          const loggedQueues: Array<unknown> = [];
          const logger = Logger.make(({ fiber }) => {
            loggedQueues.push(fiber.getRef(References.CurrentLogAnnotations)['queue']);
          });
          const fiber = yield* Stream.unwrap(backend.subscribe(queue)).pipe(
            Stream.runForEach((event) => Effect.sync(() => seen.push(event))),
            Effect.provide(Logger.layer([logger])),
            Effect.forkChild,
          );
          yield* Effect.sleep('200 millis');
          const retried = { schedule: Schedule.spaced('100 millis'), times: 50 };
          for (const id of ['a', 'b', 'c']) {
            yield* backend.add(queue, [newJob(id)]).pipe(Effect.retry(retried));
            yield* eventually(
              Effect.sync(() => seen.map((event) => event.jobId)),
              (ids) => ids.includes(id),
              '10 seconds',
            );
            // Several rounds, so that at least one termination lands while a read is in flight or about to start.
            for (let round = 0; round < 5; round++) {
              yield* terminateConnections(applicationName);
              yield* Effect.sleep('30 millis');
            }
          }
          // A termination between two reads goes unnoticed, so go on until one has failed a read.
          yield* eventually(terminateConnections(applicationName), () => loggedQueues.length > 0, '10 seconds');
          yield* backend.add(queue, [newJob('d')]).pipe(Effect.retry(retried));
          yield* eventually(
            Effect.sync(() => seen.length),
            (count) => count >= 4,
            '10 seconds',
          );
          expect(seen.map((event) => [event.type, event.jobId])).toEqual(
            ['a', 'b', 'c', 'd'].map((id) => [QueueEventType.ADDED, id]),
          );
          expect(new Set(loggedQueues)).toEqual(new Set([queue]));
          expect(fiber.pollUnsafe()).toBeUndefined();
          yield* Fiber.interrupt(fiber);
          yield* backend.obliterate(queue).pipe(Effect.retry(retried));
        }),
      );
    },
    60_000,
  );
});
