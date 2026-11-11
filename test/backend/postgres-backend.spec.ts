import { describe, expect, it } from 'bun:test';
import { Context, Data, Effect, Exit, Fiber, Layer, Option, Ref, Schedule, Schema } from 'effect';
import type { Scope } from 'effect';
import { SqlClient } from 'effect/sql';
import { backendConformance } from './backend.conformance.ts';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';
import { QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { POSTGRES_BACKENDS, POSTGRES_CLIENT } from '../support/postgres.util.ts';

for (const [client, layer] of Object.entries(POSTGRES_BACKENDS)) {
  backendConformance(client, layer);
}

/** The pooled client with `listen` hidden, like a `SqlClient` from a driver that cannot LISTEN. */
const CLIENT_WITHOUT_LISTEN = Layer.effect(
  SqlClient.SqlClient,
  Effect.map(
    SqlClient.SqlClient,
    (sql) =>
      new Proxy(sql, {
        get: (target, property, receiver) =>
          property === 'listen' ? undefined : (Reflect.get(target, property, receiver) as unknown),
      }),
  ),
).pipe(Layer.provide(POSTGRES_CLIENT));

const POLLING_BACKEND = PostgresBackend.layer({ pollInterval: '100 millis' }).pipe(
  Layer.provide(CLIENT_WITHOUT_LISTEN),
);

backendConformance('postgres without LISTEN', POLLING_BACKEND);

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
function outsideTransaction<A, E>(sql: SqlClient.SqlClient, effect: Effect.Effect<A, E, QueueBackend>) {
  return Effect.updateContext(effect, (context: Context.Context<QueueBackend>) =>
    Context.omit(sql.transactionService)(context),
  );
}

describe('postgres backend transactional dispatch', () => {
  function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | SqlClient.SqlClient | Scope.Scope>) {
    it(title, async () => await runTest(TRANSACTIONAL, body), 15_000);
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
      expect(yield* queue.getCounts()).toEqual({ waiting: 0, delayed: 0, active: 0, completed: 0, failed: 0 });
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
      expect(yield* queue.getCounts()).toEqual({ waiting: 0, delayed: 0, active: 0, completed: 0, failed: 0 });
    }),
  );
});

describe('postgres backend without LISTEN', () => {
  it('processes a dispatched job by polling', async () => {
    await runTest(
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
  }, 15_000);
});

describe('postgres backend LISTEN connection', () => {
  // Its own prefix, so the query below can only match this test's listener.
  const prefix = 'eq_listen_test_';
  const layer = PostgresBackend.layer({ prefix }).pipe(Layer.provideMerge(POSTGRES_CLIENT));

  it('fails a waiter with QueueBackendError when its connection drops', async () => {
    await runTest(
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
  }, 15_000);
});
