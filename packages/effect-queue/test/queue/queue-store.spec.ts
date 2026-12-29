import { describe, expect, expectTypeOf, it } from '@effect/vitest';
import { Data, Effect, Fiber, Layer, Option, Ref, Schema } from 'effect';
import type { Scope } from 'effect';
import { SqlClient } from 'effect/sql';
import {
  JobFlow,
  JobQueue,
  JobScheduler,
  JobState,
  JobType,
  JobWorker,
  MemoryBackend,
  QueueBackend,
  QueueMonitor,
  QueueStore,
} from '../../src/index.ts';
import type { JobContext } from '../../src/index.ts';
import { PostgresBackend } from '../../src/postgres.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually, FAST } from '../support/job-test.util.ts';
import { MEMORY_BACKENDS } from '../support/memory.util.ts';
import { POSTGRES_BACKENDS, POSTGRES_CLIENT } from '../support/postgres.util.ts';
import { REDIS_BACKENDS } from '../support/redis.util.ts';

const Emails = QueueStore.named('emails');
type Emails = typeof Emails.Identifier;

const Task = Schema.Struct({ n: Schema.Number });
const DEFAULTS = { attempts: 1, removeOnComplete: false, removeOnFail: false } as const;

/** Two queues with the same name, in the default store and in the named one. */
function makeQueues() {
  const name = uniqueQueueName('store');
  const config = { name, payload: Task, result: Schema.String, defaults: DEFAULTS };
  return { main: JobQueue.define(config), emails: JobQueue.define({ ...config, store: Emails }) };
}

/** The default store on one backend, and the named one on another. */
const PAIRS: Record<string, readonly [Layer.Layer<QueueBackend, unknown>, Layer.Layer<QueueBackend, unknown>]> = {
  'postgres and redis': [POSTGRES_BACKENDS.postgres, REDIS_BACKENDS.BunRedis],
  'redis and postgres': [REDIS_BACKENDS.BunRedis, POSTGRES_BACKENDS.postgres],
  'postgres and memory': [POSTGRES_BACKENDS.postgres, MEMORY_BACKENDS.memory],
  'two in memory': [MEMORY_BACKENDS.memory, MEMORY_BACKENDS.memory],
};

class RollbackError extends Data.TaggedError('RollbackError') {}

describe('QueueStore', () => {
  it('refuses a name that could not be told from the default or from other text', () => {
    for (const name of ['', 'default', 'a b', '-a', 'a/b', 'a:b', 'a'.repeat(65)]) {
      expect(() => QueueStore.named(name)).toThrow(RangeError);
    }
    expect(QueueStore.nameOf(QueueStore.named('A.b-c_1'))).toBe('A.b-c_1');
    expect(QueueStore.nameOf(QueueBackend)).toBe('default');
  });

  it('makes a store whose layer is missing a type error', () => {
    const { emails, main } = makeQueues();
    const dispatchBoth = Effect.andThen(main.dispatch({ n: 1 }), emails.dispatch({ n: 1 }));
    expectTypeOf(dispatchBoth).toExtend<Effect.Effect<unknown, unknown, QueueBackend | Emails>>();
    const both = Layer.merge(MemoryBackend.layer, QueueStore.layer(Emails, MemoryBackend.layer));
    expectTypeOf(Effect.provide(dispatchBoth, both)).toExtend<Effect.Effect<unknown, unknown>>();
    const half = Effect.provide(dispatchBoth, MemoryBackend.layer);
    expectTypeOf<Effect.Services<typeof half>>().toEqualTypeOf<Emails>();
    const worker = JobWorker.layer(emails, () => Effect.succeed('done'));
    expectTypeOf(worker).toExtend<Layer.Layer<never, never, Emails>>();
    // The default store is not the one that this worker needs.
    expectTypeOf(Layer.provide(worker, MemoryBackend.layer)).not.toExtend<Layer.Layer<never>>();
  });

  it('tells the stores apart in the types of a queue and of its jobs', () => {
    const { emails, main } = makeQueues();
    const other = QueueStore.named('other');
    expectTypeOf(main).toEqualTypeOf<JobQueue.JobQueue<typeof Task, typeof Schema.String>>();
    expectTypeOf(emails.store).not.toEqualTypeOf(other);
    // A handler reads its children from where its job is, so it has to know which store that is.
    const forMain = (job: JobContext<typeof Task.Type>) => Effect.succeed(job.id);
    const forEmails = (job: JobContext<typeof Task.Type, Emails>) => Effect.succeed(job.id);
    JobWorker.layer(main, forMain);
    JobWorker.layer(emails, forEmails);
    expectTypeOf(forMain).not.toExtend<JobWorker.JobHandler<typeof Task.Type, string, never, never, Emails>>();
    expectTypeOf(forEmails).toExtend<JobWorker.JobHandler<typeof Task.Type, string, never, never, Emails>>();
    expectTypeOf(JobFlow.dispatch(JobFlow.job(emails, { n: 1 }))).toExtend<Effect.Effect<unknown, unknown, Emails>>();
    expectTypeOf(JobFlow.getChildren(emails, 'a', emails)).toExtend<Effect.Effect<unknown, unknown, Emails>>();
  });

  it.live('gives two stores in memory a state of their own', () =>
    Effect.gen(function* () {
      const First = QueueStore.named('first');
      const Second = QueueStore.named('second');
      const layer = Layer.merge(
        QueueStore.layer(First, MemoryBackend.layer),
        QueueStore.layer(Second, MemoryBackend.layer),
      );
      const [first, second] = yield* Effect.provide(Effect.all([Effect.service(First), Effect.service(Second)]), layer);
      expect(first).not.toBe(second);
    }),
  );
});

for (const [pair, [main, emails]] of Object.entries(PAIRS)) {
  describe(`a queue in a named store, with ${pair}`, () => {
    const stores = Layer.merge(main, QueueStore.layer(Emails, emails));

    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Emails | Scope.Scope>) {
      it.live(title, () => runTest(stores, body), 15_000);
    }

    test(
      'keeps its jobs apart from those of a queue with its name in the default store',
      Effect.gen(function* () {
        const queues = makeQueues();
        yield* queues.main.dispatch({ n: 1 }, { jobId: 'a' });
        yield* queues.emails.dispatchMany([
          { payload: { n: 2 }, options: { jobId: 'a' } },
          { payload: { n: 3 }, options: { jobId: 'b' } },
        ]);
        expect(yield* queues.main.getCounts()).toMatchObject({ waiting: 1 });
        expect(yield* queues.emails.getCounts()).toMatchObject({ waiting: 2 });
        expect(Option.getOrThrow(yield* queues.emails.getJob('a')).payload).toEqual({ n: 2 });
        expect(yield* queues.emails.getOverview()).toMatchObject({ counts: { waiting: 2 } });
        const overviews = QueueMonitor.overviews({ queues: [queues.emails.name] });
        expect(yield* overviews).toMatchObject([{ counts: { waiting: 1 } }]);
        const ofEmails = Effect.provideServiceEffect(overviews, QueueBackend, Emails);
        expect(yield* ofEmails).toMatchObject([{ counts: { waiting: 2 } }]);
        yield* queues.emails.pause();
        expect([yield* queues.main.isPaused(), yield* queues.emails.isPaused()]).toEqual([false, true]);
        expect(yield* queues.emails.remove('a')).toBe('removed');
        yield* queues.emails.obliterate();
        expect(yield* queues.main.getCounts()).toMatchObject({ waiting: 1 });
      }),
    );

    test(
      'has a worker whose handler still reaches the default store',
      Effect.gen(function* () {
        const queues = makeQueues();
        const seen = yield* Ref.make<ReadonlyArray<string>>([]);
        yield* JobWorker.make(
          queues.emails,
          (job) =>
            Effect.gen(function* () {
              yield* job.updateProgress(50);
              yield* Ref.update(seen, (all) => [...all, `emails ${QueueStore.nameOf(job.store ?? QueueBackend)}`]);
              yield* queues.main.dispatch({ n: job.payload.n + 1 }, { jobId: 'next' });
              return 'sent';
            }),
          FAST,
        );
        yield* JobWorker.make(
          queues.main,
          (job) =>
            Effect.as(
              Ref.update(seen, (all) => [...all, `main ${job.payload.n}`]),
              'stored',
            ),
          FAST,
        );
        expect(yield* queues.emails.execute({ n: 1 }, { timeout: '10 seconds' })).toBe('sent');
        expect(yield* queues.main.awaitResult('next', { timeout: '10 seconds' })).toBe('stored');
        expect(yield* Ref.get(seen)).toEqual(['emails emails', 'main 2']);
      }),
    );

    test(
      'has leases, schedules and flows',
      Effect.gen(function* () {
        const queue = makeQueues().emails;
        const child = JobQueue.define({
          name: uniqueQueueName('store-child'),
          payload: Task,
          result: Schema.String,
          defaults: DEFAULTS,
          store: Emails,
        });
        yield* JobScheduler.upsert(queue, { id: 'daily', every: '1 day', payload: { n: 9 } });
        expect(Option.getOrThrow(yield* JobScheduler.get(queue, 'daily')).id).toBe('daily');
        yield* JobScheduler.remove(queue, 'daily');
        const { id } = yield* JobFlow.dispatch(
          JobFlow.job(queue, { n: 1 }, { children: [JobFlow.job(child, { n: 2 }, { options: { jobId: 'c' } })] }),
        );
        yield* Effect.scoped(
          Effect.gen(function* () {
            const lease = Option.getOrThrow(yield* JobWorker.take(child, { waitFor: '5 seconds' }));
            expect(lease.id).toBe('c');
            yield* lease.complete('ready');
          }),
        );
        expect(yield* JobFlow.getChildren(queue, id, child)).toMatchObject([{ state: 'completed', result: 'ready' }]);
        expect(Option.getOrThrow(yield* JobFlow.getFlow(queue, id)).children.map((node) => node.id)).toEqual(['c']);
        const parent = Option.getOrThrow(yield* JobWorker.take(queue, { waitFor: '5 seconds' }));
        expect(parent.id).toBe(id);
        yield* parent.complete('done');
      }),
    );

    test(
      'waits for children that its handler adds',
      Effect.gen(function* () {
        const queues = makeQueues();
        const child = JobQueue.define({
          name: uniqueQueueName('store-child'),
          payload: Task,
          result: Schema.String,
          defaults: DEFAULTS,
          store: Emails,
        });
        yield* JobWorker.make(child, ({ payload }) => Effect.succeed(`part ${payload.n}`), FAST);
        yield* JobWorker.make(
          queues.emails,
          (job) =>
            Effect.map(
              JobFlow.runChildren(job, 'parts', [JobFlow.job(child, { n: 1 }), JobFlow.job(child, { n: 2 })]),
              (parts) => parts.join(' and '),
            ),
          FAST,
        );
        expect(yield* queues.emails.execute({ n: 1 }, { timeout: '10 seconds' })).toBe('part 1 and part 2');
      }),
    );
  });
}

describe('a group in a named store', () => {
  it.live('runs the handler of each type', () => {
    const Welcome = JobType.define({ name: 'welcome', payload: Task, result: Schema.String });
    const Reset = JobType.define({ name: 'reset', payload: Task, result: Schema.String });
    const group = JobQueue.group({
      name: uniqueQueueName('store-group'),
      jobs: [Welcome, Reset],
      defaults: DEFAULTS,
      store: Emails,
    });
    return runTest(
      QueueStore.layer(Emails, MemoryBackend.layer),
      Effect.gen(function* () {
        yield* JobWorker.makeGroup(
          group,
          {
            welcome: { handler: (job) => Effect.succeed(`${job.name} ${job.payload.n}`) },
            reset: { handler: (job) => Effect.succeed(`${job.name} ${job.payload.n}`) },
          },
          FAST,
        );
        expect(yield* group.producer(Welcome).execute({ n: 1 }, { timeout: '5 seconds' })).toBe('welcome 1');
        expect(yield* group.producer(Reset).execute({ n: 2 }, { timeout: '5 seconds' })).toBe('reset 2');
        expect(yield* group.getCounts()).toMatchObject({ completed: 2 });
      }),
    );
  });
});

describe('a flow over two stores', () => {
  it.live('is refused, with nothing added', () => {
    const { emails, main } = makeQueues();
    return runTest(
      Layer.merge(MemoryBackend.layer, QueueStore.layer(Emails, MemoryBackend.layer)),
      Effect.gen(function* () {
        const flow = JobFlow.job(main, { n: 1 }, { children: [JobFlow.job(emails, { n: 2 })] });
        const refusal = {
          _tag: 'InvalidJobOptionsError',
          message: `the job on ${emails.name} is in the store emails, and the flow in default`,
        };
        expect(yield* Effect.flip(JobFlow.dispatch(flow))).toMatchObject(refusal);
        const roots = [JobFlow.job(main, { n: 1 }), JobFlow.job(emails, { n: 2 })] as const;
        // @ts-expect-error -- the roots are to be added in one step
        expect(yield* Effect.flip(JobFlow.dispatchMany(roots))).toMatchObject(refusal);
        expect(yield* main.getCounts()).toMatchObject({ 'waiting-children': 0, waiting: 0 });
      }),
    );
  });
});

describe('a transaction of the application', () => {
  it.live(
    'holds what goes to its database, and not what goes to another store',
    () => {
      const { emails, main } = makeQueues();
      const stores = Layer.merge(
        PostgresBackend.layer().pipe(Layer.provideMerge(POSTGRES_CLIENT)),
        QueueStore.layer(Emails, REDIS_BACKENDS.BunRedis),
      );
      return runTest(
        stores,
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          const error = yield* sql
            .withTransaction(
              Effect.gen(function* () {
                yield* main.dispatch({ n: 1 }, { jobId: 'a' });
                yield* emails.dispatch({ n: 1 }, { jobId: 'a' });
                return yield* new RollbackError();
              }),
            )
            .pipe(Effect.flip);
          expect(error).toBeInstanceOf(RollbackError);
          expect(yield* main.getJob('a')).toEqual(Option.none());
          expect(Option.getOrThrow(yield* emails.getJob('a')).state).toBe(JobState.WAITING);
        }),
      );
    },
    15_000,
  );
});

for (const [name, backend] of Object.entries(ALL_BACKENDS)) {
  describe(`a named store on ${name} that is the only one`, () => {
    it.live('needs no default store', () => {
      const queue = makeQueues().emails;
      return runTest(
        QueueStore.layer(Emails, backend),
        Effect.gen(function* () {
          const fiber = yield* Effect.forkChild(JobWorker.run(queue, () => Effect.succeed('done'), FAST));
          const { id } = yield* queue.dispatch({ n: 1 });
          yield* eventually(queue.getJob(id), (job) => Option.getOrThrow(job).state === JobState.COMPLETED);
          yield* Fiber.interrupt(fiber);
        }),
      );
    });
  });
}
