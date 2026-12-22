import { BunRedis } from '@effect/platform-bun';
import { NodeRedis } from '@effect/platform-node';
import { describe, expect, it } from '@effect/vitest';
import { Cause, Effect, Exit, Latch, Layer, Schema } from 'effect';
import type { Scope } from 'effect';
import { PersistedQueue, Redis } from 'effect/persistence';
import { SqlClient } from 'effect/sql';
import { DurableQueue, Workflow } from 'effect/workflow';
import type { WorkflowEngine } from 'effect/workflow';
import { awaitResult, countsOf, engineLayer, startProcess } from './workflow-test.util.ts';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually } from '../support/job-test.util.ts';
import { POSTGRES_BACKENDS, POSTGRES_CLIENT } from '../support/postgres.util.ts';
import { REDIS_BACKENDS, REDIS_URL } from '../support/redis.util.ts';

const NO_JOBS = { waiting: 0, delayed: 0, active: 0, completed: 0, failed: 0 };

const Thumbnail = Workflow.make('Thumbnail', {
  payload: { id: Schema.String, width: Schema.Number },
  success: Schema.Number,
  error: Schema.String,
  idempotencyKey: ({ id }) => id,
});

/** Where the queue's items are kept: a layer that every process of a test builds for itself. */
type ItemStore = Layer.Layer<PersistedQueue.PersistedQueueStore, unknown>;

/** Short waits, so a worker finds an item, and a lock left by a stopped worker lapses, within a test. */
const STORE_TIMING = {
  pollInterval: '100 millis',
  lockRefreshInterval: '500 millis',
  lockExpiration: '1750 millis',
} as const;

type Setup = {
  readonly backend: Layer.Layer<QueueBackend, unknown>;
  readonly items: Effect.Effect<ItemStore, never, Scope.Scope>;
};

/** One store in memory, shared by the processes of a test: it stands in for a durable one. */
const memoryItems: Effect.Effect<ItemStore, never, Scope.Scope> = Effect.map(
  Layer.build(PersistedQueue.layerStoreMemory),
  (context) => Layer.succeedContext(context),
);

/**
 * Items in Redis under a prefix of the test's own, removed when the test ends. Every process of the test builds its
 * store on those keys.
 */
function redisItems(client: Layer.Layer<Redis.Redis, unknown>): Effect.Effect<ItemStore, never, Scope.Scope> {
  return Effect.gen(function* () {
    const prefix = `${uniqueQueueName('eq-test-items')}:`;
    // Added before any process starts, so it runs once they have all stopped.
    yield* Effect.addFinalizer(() =>
      Effect.gen(function* () {
        const redis = yield* Redis.Redis;
        const keys = yield* redis.send<ReadonlyArray<string>>('KEYS', `${prefix}*`);
        if (keys.length > 0) {
          yield* redis.send('DEL', ...keys);
        }
      }).pipe(Effect.provide(client), Effect.orDie),
    );
    return PersistedQueue.layerStoreRedis({ ...STORE_TIMING, prefix }).pipe(Layer.provide(client));
  });
}

/**
 * Items in Postgres in a table of the test's own, dropped with its migration history when the test ends. Every
 * process of the test builds its store on that table.
 */
const postgresItems: Effect.Effect<ItemStore, never, Scope.Scope> = Effect.gen(function* () {
  const tableName = `eq_test_items_${crypto.randomUUID().slice(0, 8)}`;
  yield* Effect.addFinalizer(() =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* sql.unsafe(`DROP TABLE IF EXISTS ${tableName}, ${tableName}_migrations`);
    }).pipe(Effect.provide(POSTGRES_CLIENT), Effect.orDie),
  );
  return PersistedQueue.layerStoreSql({ ...STORE_TIMING, tableName }).pipe(Layer.provide(POSTGRES_CLIENT));
});

/**
 * Each engine backend with the queue's items in memory, as Effect's own DurableQueue tests keep them, and Redis and
 * Postgres once more with the items in the same store as the engine.
 */
const SETUPS: Record<string, Setup> = {
  ...Object.fromEntries(
    Object.entries(ALL_BACKENDS).map(([name, backend]) => [
      `${name}, items in memory`,
      { backend, items: memoryItems },
    ]),
  ),
  'BunRedis, items in Redis': {
    backend: REDIS_BACKENDS.BunRedis,
    items: redisItems(BunRedis.layer({ url: REDIS_URL })),
  },
  'NodeRedis, items in Redis': {
    backend: REDIS_BACKENDS.NodeRedis,
    items: redisItems(NodeRedis.layer({ url: REDIS_URL })),
  },
  'postgres, items in Postgres': { backend: POSTGRES_BACKENDS.postgres, items: postgresItems },
};

for (const [setupName, setup] of Object.entries(SETUPS)) {
  describe(`DurableQueue on QueueWorkflowEngine (${setupName})`, () => {
    type Test = {
      readonly engine: string;
      /** A queue of this test's own: item stores outlive a test, and queues are found by name. */
      readonly Resize: ReturnType<typeof makeQueue>;
      /** A process with `workflows` (workflow layers, queue workers) on the test's engine and item store. */
      readonly start: (
        workflows?: Layer.Layer<never, never, WorkflowEngine.WorkflowEngine | PersistedQueue.PersistedQueueFactory>,
      ) => ReturnType<typeof startProcess<unknown>>;
    };

    function makeQueue() {
      return DurableQueue.make({
        name: uniqueQueueName('image-resize'),
        payload: { id: Schema.String, width: Schema.Number },
        success: Schema.Number,
        error: Schema.String,
        idempotencyKey: ({ id }) => id,
      });
    }

    function test(
      title: string,
      body: (context: Test) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
      timeout = 30_000,
    ) {
      it.live(
        title,
        () =>
          runTest(
            setup.backend,
            Effect.gen(function* () {
              const engine = uniqueQueueName('workflow');
              const items = yield* setup.items;
              yield* body({
                engine,
                Resize: makeQueue(),
                start: (workflows = Layer.empty) =>
                  startProcess(
                    engineLayer(engine, workflows).pipe(
                      Layer.provide(PersistedQueue.layer),
                      Layer.provide(items),
                      Layer.orDie,
                    ),
                  ),
              });
            }),
          ),
        timeout,
      );
    }

    test('suspends the workflow on a queued item and resumes it with the result of the worker', ({
      Resize,
      engine,
      start,
    }) =>
      Effect.gen(function* () {
        const handled: Array<string> = [];
        const app = yield* start(
          Layer.mergeAll(
            Thumbnail.toLayer(({ id, width }) => DurableQueue.process(Resize, { id, width })),
            DurableQueue.worker(Resize, ({ id, width }) =>
              Effect.sync(() => {
                handled.push(id);
                return width + 1;
              }),
            ),
          ),
        );
        const executionId = yield* app.run(Thumbnail.execute({ id: 'success', width: 41 }, { discard: true }));
        expect(yield* awaitResult(app.run(Thumbnail.poll(executionId)), 'Complete')).toEqual(
          new Workflow.Complete({ exit: Exit.succeed(42) }),
        );
        expect(handled).toEqual(['success']);
        expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
      }));

    test('fails the workflow with the typed error of a worker that fails', ({ Resize, start }) =>
      Effect.gen(function* () {
        let attempts = 0;
        const app = yield* start(
          Layer.mergeAll(
            Thumbnail.toLayer(({ id, width }) => DurableQueue.process(Resize, { id, width })),
            DurableQueue.worker(Resize, () =>
              Effect.suspend(() => {
                attempts++;
                return Effect.fail('boom');
              }),
            ),
          ),
        );
        const executionId = yield* app.run(Thumbnail.execute({ id: 'failure', width: 1 }, { discard: true }));
        const result = yield* awaitResult(app.run(Thumbnail.poll(executionId)), 'Complete');
        expect(result).toEqual(new Workflow.Complete({ exit: Exit.fail('boom') }));
        expect(
          result._tag === 'Complete' &&
            Exit.isFailure(result.exit) &&
            result.exit.cause.reasons.find(Cause.isFailReason),
        ).toMatchObject({ error: 'boom' });
        // The failure is the item's result: the queue does not try it again.
        yield* Effect.sleep('300 millis');
        expect(attempts).toBe(1);
      }));

    test('keeps an item queued while no worker runs, across a restart, and has it handled once', ({
      Resize,
      engine,
      start,
    }) =>
      Effect.gen(function* () {
        const handled: Array<string> = [];
        const workflows = Thumbnail.toLayer(({ id, width }) => DurableQueue.process(Resize, { id, width }));
        const worker = DurableQueue.worker(Resize, ({ id, width }) =>
          Effect.sync(() => {
            handled.push(id);
            return width * 2;
          }),
        );
        // Workflows only: nothing takes items from the queue yet.
        const one = yield* start(workflows);
        const executionId = yield* one.run(Thumbnail.execute({ id: 'queued', width: 21 }, { discard: true }));
        yield* awaitResult(one.run(Thumbnail.poll(executionId)), 'Suspended');
        expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);
        yield* one.stop;
        expect(handled).toEqual([]);

        const two = yield* start(Layer.mergeAll(workflows, worker));
        expect(yield* awaitResult(two.run(Thumbnail.poll(executionId)), 'Complete')).toEqual(
          new Workflow.Complete({ exit: Exit.succeed(42) }),
        );
        yield* Effect.sleep('300 millis');
        expect(handled).toEqual(['queued']);
      }));

    test('lets a process that only runs the queue worker complete workflows of another process', ({ Resize, start }) =>
      Effect.gen(function* () {
        const handled: Array<string> = [];
        const app = yield* start(Thumbnail.toLayer(({ id, width }) => DurableQueue.process(Resize, { id, width })));
        // No workflow is registered here: it completes the item's deferred as any client of the engine can.
        yield* start(
          DurableQueue.worker(
            Resize,
            ({ id, width }) =>
              Effect.sync(() => {
                handled.push(id);
                return width + 1;
              }),
            { concurrency: 2 },
          ),
        );
        const ids = ['a', 'b', 'c', 'd'];
        const results = yield* Effect.forEach(ids, (id, index) => app.run(Thumbnail.execute({ id, width: index })), {
          concurrency: 'unbounded',
        });
        expect(results).toEqual([1, 2, 3, 4]);
        expect([...handled].sort()).toEqual(ids);
      }));

    test('offers an item once however often the workflow replays before a worker takes it', ({ Resize, start }) =>
      Effect.gen(function* () {
        const handled: Array<string> = [];
        let runs = 0;
        const gate = Latch.makeUnsafe(false);
        const app = yield* start(
          Layer.mergeAll(
            Thumbnail.toLayer(({ id, width }) => {
              runs++;
              return DurableQueue.process(Resize, { id, width });
            }),
            DurableQueue.worker(Resize, ({ id, width }) =>
              Effect.gen(function* () {
                yield* gate.await;
                handled.push(id);
                return width;
              }),
            ),
          ),
        );
        const executionId = yield* app.run(Thumbnail.execute({ id: 'replayed', width: 7 }, { discard: true }));
        yield* awaitResult(app.run(Thumbnail.poll(executionId)), 'Suspended');
        for (const replay of [2, 3]) {
          yield* app.run(Thumbnail.resume(executionId));
          yield* eventually(
            Effect.sync(() => runs),
            (count) => count === replay,
          );
          yield* awaitResult(app.run(Thumbnail.poll(executionId)), 'Suspended');
        }
        yield* gate.open;
        expect(yield* awaitResult(app.run(Thumbnail.poll(executionId)), 'Complete')).toEqual(
          new Workflow.Complete({ exit: Exit.succeed(7) }),
        );
        yield* Effect.sleep('300 millis');
        expect(handled).toEqual(['replayed']);
      }));
  });
}
