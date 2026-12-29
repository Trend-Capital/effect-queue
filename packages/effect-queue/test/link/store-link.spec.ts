import { describe, expect, expectTypeOf, it } from '@effect/vitest';
import { Data, Deferred, Effect, Layer, Option, Schema } from 'effect';
import type { Scope } from 'effect';
import { SqlClient } from 'effect/sql';
import { reporterQueue, standInQueue } from '../../src/backend/link.util.ts';
import {
  JobFlow,
  JobQueue,
  JobState,
  JobWorker,
  MemoryBackend,
  QueueBackend,
  QueueMonitor,
  QueueStore,
  StoreLink,
} from '../../src/index.ts';
import type { ChildFailurePolicy, FlowTree, JobContext, QueueBackendError } from '../../src/index.ts';
import { PostgresBackend } from '../../src/postgres.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { eventually, FAST, NO_JOBS } from '../support/job-test.util.ts';
import { awaitJob, newPrefix, ownStore, postgresAfterwards, STORE_PAIRS } from '../support/link-test.util.ts';
import { POSTGRES_CLIENT } from '../support/postgres.util.ts';

const Emails = QueueStore.named('emails');
type Emails = typeof Emails.Identifier;
type Stores = QueueBackend | Emails;

class RefusedError extends Schema.TaggedError<RefusedError>()('RefusedError', { code: Schema.String }) {}
class RollbackError extends Data.TaggedError('RollbackError') {}

const DEFAULTS = { attempts: 1, removeOnComplete: false, removeOnFail: false } as const;

/** `orders` and `parts` are in the default store, and `emails` in the other one, under the same name as `parts`. */
function makeQueues() {
  const parts = {
    name: uniqueQueueName('part'),
    payload: Schema.String,
    result: Schema.DateFromString,
    error: RefusedError,
    defaults: DEFAULTS,
  };
  return {
    orders: JobQueue.define({
      name: uniqueQueueName('order'),
      payload: Schema.String,
      result: Schema.Array(Schema.Unknown),
      defaults: DEFAULTS,
    }),
    parts: JobQueue.define(parts),
    emails: JobQueue.define({ ...parts, store: Emails }),
  };
}

type Queues = ReturnType<typeof makeQueues>;

const EPOCH = new Date(0);

const handlePart = ({ payload }: Pick<JobContext<string>, 'payload'>) =>
  payload.startsWith('refuse') ? Effect.fail(new RefusedError({ code: payload })) : Effect.succeed(EPOCH);

const linked = (parents: Layer.Layer<QueueBackend, unknown>, children: Layer.Layer<QueueBackend, unknown>) =>
  StoreLink.layer([QueueBackend, Emails]).pipe(
    Layer.provideMerge(Layer.merge(parents, QueueStore.layer(Emails, children))),
  );

/** What the parents of remote children wait for has all been dealt with. */
const linkIsIdle = (to: 'emails' | 'default' = 'emails') =>
  Effect.gen(function* () {
    const store = yield* to === 'emails' ? Effect.service(QueueBackend) : Effect.service(Emails);
    yield* eventually(
      store.getCounts(standInQueue(to)),
      ({ active, delayed, waiting }) => active + delayed + waiting === 0,
    );
  });

for (const [parentKind, childKind] of STORE_PAIRS) {
  describe(`a flow from ${parentKind} to ${childKind}`, () => {
    function test(
      title: string,
      body: (queues: Queues) => Effect.Effect<void, unknown, Stores | StoreLink | Scope.Scope>,
    ) {
      it.live(
        title,
        () =>
          runTest(
            linked(ownStore(parentKind), ownStore(childKind)),
            Effect.suspend(() => body(makeQueues())),
          ),
        30_000,
      );
    }

    /** Workers for the children, and for orders that complete with what they know of theirs. */
    const work = ({ emails, orders, parts }: Queues) =>
      Effect.all([
        Effect.forkScoped(
          JobWorker.run(
            orders,
            (job) =>
              Effect.map(JobFlow.getChildren(orders, job.id, emails), (children) =>
                children.map((child) =>
                  child.state === 'completed' ? [child.id, child.result.getTime()] : { state: child.state },
                ),
              ),
            FAST,
          ),
        ),
        Effect.forkScoped(JobWorker.run(parts, handlePart, FAST)),
        Effect.forkScoped(JobWorker.run(emails, handlePart, { ...FAST, concurrency: 10 })),
      ]);

    test('runs the parent once its children in both stores are done, with their results', (queues) =>
      Effect.gen(function* () {
        const { emails, orders, parts } = queues;
        yield* JobFlow.dispatch(
          JobFlow.job(orders, 'order', {
            options: { jobId: 'o' },
            children: [
              JobFlow.job(emails, 'a', { options: { jobId: 'a' } }),
              JobFlow.job(parts, 'b', { options: { jobId: 'a' } }),
              JobFlow.job(emails, 'c', { options: { jobId: 'c' } }),
            ],
          }),
        );
        const added = yield* awaitJob(emails, 'c', JobState.WAITING);
        expect(added.payload).toBe('c');
        expect(yield* orders.getCounts()).toEqual({ ...NO_JOBS, 'waiting-children': 1 });
        yield* work(queues);
        const done = yield* awaitJob(orders, 'o', JobState.COMPLETED);
        expect(done.result).toEqual([
          ['a', 0],
          ['c', 0],
        ]);
        expect(yield* JobFlow.getChildren(orders, 'o', parts)).toEqual([
          { id: 'a', onFailure: 'fail', state: 'completed', result: EPOCH },
        ]);
        const page = yield* JobFlow.getChildrenPage(orders, 'o', emails);
        expect(page).toMatchObject({ children: [{ id: 'a' }, { id: 'c' }], counts: { completed: 3 } });
        yield* linkIsIdle();
      }));

    test('goes there and back again for a flow of several levels', (queues) =>
      Effect.gen(function* () {
        const { emails, orders, parts } = queues;
        yield* work(queues);
        yield* JobFlow.dispatch(
          JobFlow.job(orders, 'order', {
            options: { jobId: 'o' },
            children: [
              JobFlow.job(emails, 'middle', {
                options: { jobId: 'm' },
                children: [
                  JobFlow.job(parts, 'low', { options: { jobId: 'l' } }),
                  JobFlow.job(emails, 'near', { options: { jobId: 'n' } }),
                ],
              }),
            ],
          }),
        );
        yield* awaitJob(orders, 'o', JobState.COMPLETED);
        expect(yield* JobFlow.getChildren(emails, 'm', parts)).toMatchObject([{ id: 'l', state: 'completed' }]);
        const tree = Option.getOrThrow(yield* JobFlow.getFlow(orders, 'o'));
        const outline = ({ children, id, job, outcome, queue, store }: FlowTree): unknown => ({
          at: `${store}/${queue}/${id}`,
          job: job?.state,
          outcome: outcome?.state,
          children: children.map(outline),
        });
        const low = { at: `default/${parts.name}/l`, job: 'completed', outcome: 'completed', children: [] };
        const near = { at: `emails/${emails.name}/n`, job: 'completed', outcome: 'completed', children: [] };
        expect(outline(tree)).toEqual({
          at: `default/${orders.name}/o`,
          job: 'completed',
          outcome: undefined,
          children: [{ at: `emails/${emails.name}/m`, job: 'completed', outcome: 'completed', children: [low, near] }],
        });
        yield* linkIsIdle();
        yield* linkIsIdle('default');
      }));

    const POLICIES: ReadonlyArray<readonly [ChildFailurePolicy, JobState, unknown]> = [
      ['fail', JobState.FAILED, undefined],
      ['ignore', JobState.COMPLETED, 'failed'],
      ['continue', JobState.COMPLETED, 'failed'],
      ['remove', JobState.COMPLETED, undefined],
    ];
    for (const [onFailure, state, seen] of POLICIES) {
      test(`has a child that fails with ${onFailure} do what it does in one store`, (queues) =>
        Effect.gen(function* () {
          const { emails, orders } = queues;
          yield* work(queues);
          const child = JobFlow.job(emails, 'refuse', { onFailure, options: { jobId: 'c' } });
          yield* JobFlow.dispatch(JobFlow.job(orders, 'order', { options: { jobId: 'o' }, children: [child] }));
          const order = yield* awaitJob(orders, 'o', state);
          const children = yield* JobFlow.getChildren(orders, 'o', emails);
          if (onFailure === 'remove') {
            expect(children).toEqual([]);
          } else {
            const [known] = children;
            expect(known).toMatchObject({
              id: 'c',
              state: 'failed',
              failedReason: 'RefusedError: {"code":"refuse"}',
              error: { code: 'refuse' },
            });
          }
          if (state === JobState.COMPLETED) {
            expect(order.result?.map((child) => (child as { state: string }).state)).toEqual(
              seen === undefined ? [] : [seen],
            );
          } else {
            expect(order.failedReason).toBe(
              `child job c on ${emails.name} in the store emails failed: RefusedError: {"code":"refuse"}`,
            );
          }
        }));
    }

    test('runs a failed parent after all once its child was retried', (queues) =>
      Effect.gen(function* () {
        const { emails, orders } = queues;
        let isBroken = true;
        yield* Effect.forkScoped(JobWorker.run(orders, () => Effect.succeed(['done']), FAST));
        yield* Effect.forkScoped(
          JobWorker.run(emails, () => (isBroken ? Effect.die('broken') : Effect.succeed(EPOCH)), FAST),
        );
        const child = JobFlow.job(emails, 'c', { options: { jobId: 'c' } });
        yield* JobFlow.dispatch(JobFlow.job(orders, 'order', { options: { jobId: 'o' }, children: [child] }));
        yield* awaitJob(orders, 'o', JobState.FAILED);
        // Once more it fails, and the parent stays as it is.
        yield* linkIsIdle();
        expect(yield* emails.retryJob('c')).toBe('retried');
        yield* awaitJob(emails, 'c', JobState.FAILED);
        isBroken = false;
        yield* eventually(emails.retryJob('c'), (result) => result === 'retried');
        const done = yield* awaitJob(orders, 'o', JobState.COMPLETED);
        expect(done.result).toEqual(['done']);
        expect(yield* JobFlow.getChildren(orders, 'o', emails)).toMatchObject([{ id: 'c', state: 'completed' }]);
      }));

    test('adds children that a handler asks for, and gives it their results', (queues) =>
      Effect.gen(function* () {
        const { emails, orders, parts } = queues;
        yield* Effect.forkScoped(
          JobWorker.run(
            orders,
            (job) =>
              Effect.gen(function* () {
                const [there, here] = yield* JobFlow.runChildren(job, 'first', [
                  JobFlow.job(emails, 'there', { options: { jobId: 'x' } }),
                  JobFlow.job(parts, 'here', { options: { jobId: 'x' } }),
                ]);
                const outcomes = yield* JobFlow.runChildren(
                  job,
                  'second',
                  [
                    JobFlow.job(emails, 'refuse', { onFailure: 'ignore', options: { jobId: 'y' } }),
                    JobFlow.job(emails, 'fine', { options: { jobId: 'z' } }),
                  ],
                  { mode: 'outcomes' },
                );
                return [there.getTime(), here.getTime(), ...outcomes.map(({ state }) => state)];
              }),
            FAST,
          ),
        );
        yield* Effect.forkScoped(JobWorker.run(parts, handlePart, FAST));
        yield* Effect.forkScoped(JobWorker.run(emails, handlePart, FAST));
        const { id } = yield* orders.dispatch('order');
        const done = yield* awaitJob(orders, id, JobState.COMPLETED);
        expect(done).toMatchObject({ result: [0, 0, 'failed', 'completed'], attemptsStarted: 3 });
      }));

    test('cancels the children with their parent, those that wait there and those that run', (queues) =>
      Effect.gen(function* () {
        const { emails, orders, parts } = queues;
        const running = yield* Deferred.make<void>();
        const interrupted = yield* Deferred.make<void>();
        yield* Effect.forkScoped(
          JobWorker.run(
            emails,
            () =>
              Deferred.succeed(running, undefined).pipe(
                Effect.andThen(Effect.never),
                Effect.onInterrupt(() => Deferred.succeed(interrupted, undefined)),
              ),
            FAST,
          ),
        );
        yield* JobFlow.dispatch(
          JobFlow.job(orders, 'order', {
            options: { jobId: 'o' },
            children: [
              JobFlow.job(emails, 'a', { options: { jobId: 'runs' } }),
              JobFlow.job(emails, 'b', {
                options: { jobId: 'waits', delay: '1 hour' },
                children: [JobFlow.job(parts, 'c', { options: { jobId: 'below', delay: '1 hour' } })],
              }),
            ],
          }),
        );
        yield* Deferred.await(running);
        yield* awaitJob(emails, 'waits', JobState.WAITING_CHILDREN);
        yield* awaitJob(parts, 'below', JobState.DELAYED);
        expect(yield* orders.cancel('o', { children: true, reason: 'changed my mind' })).toBe('cancelled');
        yield* awaitJob(orders, 'o', JobState.CANCELLED);
        for (const id of ['runs', 'waits']) {
          expect(yield* awaitJob(emails, id, JobState.CANCELLED)).toMatchObject({ failedReason: 'changed my mind' });
        }
        yield* awaitJob(parts, 'below', JobState.CANCELLED);
        yield* Deferred.await(interrupted);
        yield* linkIsIdle();
        yield* linkIsIdle('default');
      }));

    test('counts a child that is cancelled, removed or obliterated there as failed', (queues) =>
      Effect.gen(function* () {
        const { emails, orders } = queues;
        const dispatch = (id: string) =>
          JobFlow.dispatch(
            JobFlow.job(orders, 'order', {
              options: { jobId: id },
              children: [JobFlow.job(emails, 'child', { options: { jobId: id } })],
            }),
          );
        const ends: Record<string, Effect.Effect<unknown, QueueBackendError, Stores>> = {
          cancelled: emails.cancel('cancelled', { reason: 'no' }),
          removed: emails.remove('removed'),
          obliterated: emails.obliterate(),
        };
        for (const [id, end] of Object.entries(ends)) {
          yield* dispatch(id);
          yield* awaitJob(emails, id, JobState.WAITING);
          yield* end;
          const order = yield* awaitJob(orders, id, JobState.FAILED);
          expect(order.failedReason).toContain(id === 'cancelled' ? 'cancelled: no' : 'removed');
        }
      }));

    test('lets a child go that is detached there', (queues) =>
      Effect.gen(function* () {
        const { emails, orders } = queues;
        const children = ['a', 'b'].map((id) => JobFlow.job(emails, id, { options: { jobId: id } }));
        yield* JobFlow.dispatch(JobFlow.job(orders, 'order', { options: { jobId: 'o' }, children }));
        yield* awaitJob(emails, 'a', JobState.WAITING);
        yield* awaitJob(emails, 'b', JobState.WAITING);
        expect(yield* JobFlow.detach(emails, 'a')).toBe('detached');
        yield* eventually(JobFlow.getChildren(orders, 'o', emails), (known) => known.length === 1);
        expect(yield* JobFlow.detach(emails, 'b')).toBe('detached');
        yield* awaitJob(orders, 'o', JobState.WAITING);
        yield* linkIsIdle();
        expect(yield* emails.getCounts()).toEqual({ ...NO_JOBS, waiting: 2 });
      }));

    test('leaves the children that were sent when a parent or its unprocessed children are removed', (queues) =>
      Effect.gen(function* () {
        const { emails, orders, parts } = queues;
        yield* JobFlow.dispatch(
          JobFlow.job(orders, 'order', {
            options: { jobId: 'o' },
            children: [
              JobFlow.job(emails, 'a', { options: { jobId: 'a' } }),
              JobFlow.job(parts, 'b', { options: { jobId: 'b' } }),
            ],
          }),
        );
        yield* awaitJob(emails, 'a', JobState.WAITING);
        expect(yield* JobFlow.removeUnprocessedChildren(orders, 'o')).toBe(1);
        expect(yield* orders.remove('o', { children: true })).toBe('active');
        expect(yield* orders.remove('o')).toBe('removed');
        yield* work(queues);
        yield* awaitJob(emails, 'a', JobState.COMPLETED);
        yield* linkIsIdle();
        expect(yield* orders.getCounts()).toEqual(NO_JOBS);
      }));

    test('fails a child whose id is taken there, and leaves the job that has it alone', (queues) =>
      Effect.gen(function* () {
        const { emails, orders } = queues;
        yield* emails.dispatch('first', { jobId: 'taken' });
        const children = [
          JobFlow.job(emails, 'second', { onFailure: 'ignore', options: { jobId: 'taken' } }),
          JobFlow.job(emails, 'other', { options: { jobId: 'free' } }),
        ];
        yield* JobFlow.dispatch(JobFlow.job(orders, 'order', { options: { jobId: 'o' }, children }));
        yield* awaitJob(emails, 'free', JobState.WAITING);
        const [refused, other] = yield* eventually(
          JobFlow.getChildren(orders, 'o', emails),
          ([child]) => child?.state === 'failed',
        );
        expect(refused).toMatchObject({ failedReason: `a job with the id taken on ${emails.name} exists already` });
        expect(other?.state).toBe('pending');
        expect(Option.getOrThrow(yield* emails.getJob('taken'))).toMatchObject({ payload: 'first', state: 'waiting' });
      }));

    test('does not mistake one use of an id for the next', (queues) =>
      Effect.gen(function* () {
        const { emails, orders } = queues;
        yield* work(queues);
        for (const payload of ['fine', 'refuse', 'fine']) {
          const child = JobFlow.job(emails, payload, { onFailure: 'ignore', options: { jobId: 'same' } });
          yield* JobFlow.dispatch(JobFlow.job(orders, 'order', { options: { jobId: 'o' }, children: [child] }));
          const order = yield* awaitJob(orders, 'o', JobState.COMPLETED);
          expect(order.result).toMatchObject([payload === 'fine' ? ['same', 0] : { state: 'failed' }]);
          expect(yield* orders.remove('o')).toBe('removed');
          expect(yield* emails.remove('same')).toBe('removed');
        }
      }));

    test('takes many children, in one flow and in many', (queues) =>
      Effect.gen(function* () {
        const { emails, orders } = queues;
        const child = (id: string) => JobFlow.job(emails, 'c', { options: { jobId: id } });
        yield* JobFlow.dispatch(
          JobFlow.job(orders, 'big', {
            options: { jobId: 'big' },
            children: Array.from({ length: 450 }, (_, i) => child(`big-${i}`)),
          }),
        );
        yield* JobFlow.dispatchMany(
          Array.from({ length: 50 }, (_, i) =>
            JobFlow.job(orders, 'small', { options: { jobId: `s${i}` }, children: [child(`small-${i}`)] }),
          ),
        );
        yield* work(queues);
        const counts = yield* eventually(orders.getCounts(), ({ completed }) => completed === 51, '20 seconds');
        expect(counts).toEqual({ ...NO_JOBS, completed: 51 });
        expect(yield* emails.getCounts()).toEqual({ ...NO_JOBS, completed: 500 });
        yield* linkIsIdle();
      }));

    test('shows what is on its way to the other store among the queues', ({ emails, orders }) =>
      Effect.gen(function* () {
        const child = JobFlow.job(emails, 'c', { options: { jobId: 'c' } });
        yield* JobFlow.dispatch(JobFlow.job(orders, 'order', { options: { jobId: 'o' }, children: [child] }));
        const overviews = yield* QueueMonitor.overviews();
        const outbox = overviews.find(({ queue }) => queue === standInQueue('emails'));
        // It stays until the child has ended.
        const { active = 0, delayed = 0, waiting = 0 } = outbox?.counts ?? {};
        expect(active + delayed + waiting).toBe(1);
      }));

    test('leaves nothing behind but reporters that go by themselves', (queues) =>
      Effect.gen(function* () {
        const { emails, orders } = queues;
        yield* work(queues);
        const child = JobFlow.job(emails, 'c', { options: { jobId: 'c' } });
        yield* JobFlow.dispatch(JobFlow.job(orders, 'order', { options: { jobId: 'o' }, children: [child] }));
        yield* awaitJob(orders, 'o', JobState.COMPLETED);
        const parents = yield* QueueBackend;
        const children = yield* Emails;
        expect(yield* parents.getCounts(standInQueue('emails'))).toEqual(NO_JOBS);
        const { parent } = Option.getOrThrow(yield* emails.getJob('c'));
        expect(parent?.queue.startsWith(reporterQueue(''))).toBe(true);
        yield* eventually(children.getCounts(parent?.queue ?? ''), ({ completed }) => completed === 1);
      }));
  });
}

describe('StoreLink', () => {
  const memory = () => Layer.merge(MemoryBackend.layer, QueueStore.layer(Emails, MemoryBackend.layer));

  it('is asked for by the types of a flow over two stores, and of no other', () => {
    const { emails, orders, parts } = makeQueues();
    const across = JobFlow.dispatch(JobFlow.job(orders, 'o', { children: [JobFlow.job(emails, 'e')] }));
    expectTypeOf<Effect.Services<typeof across>>().toEqualTypeOf<QueueBackend | StoreLink>();
    const within = JobFlow.dispatch(JobFlow.job(orders, 'o', { children: [JobFlow.job(parts, 'p')] }));
    expectTypeOf<Effect.Services<typeof within>>().toEqualTypeOf<QueueBackend>();
    const low = JobFlow.job(parts, 'p', { children: [JobFlow.job(emails, 'e')] });
    const deep = JobFlow.dispatch(JobFlow.job(orders, 'o', { children: [low] }));
    expectTypeOf<Effect.Services<typeof deep>>().toEqualTypeOf<QueueBackend | StoreLink>();
    const named = JobFlow.dispatch(JobFlow.job(emails, 'e', { children: [JobFlow.job(emails, 'e')] }));
    expectTypeOf<Effect.Services<typeof named>>().toEqualTypeOf<Emails>();
    const handle = (job: JobContext<string>) => JobFlow.runChildren(job, 'k', [JobFlow.job(emails, 'e')]);
    expectTypeOf<Effect.Services<ReturnType<typeof handle>>>().toEqualTypeOf<QueueBackend | StoreLink>();
    const handleNear = (job: JobContext<string>) => JobFlow.runChildren(job, 'k', [JobFlow.job(parts, 'e')]);
    expectTypeOf<Effect.Services<ReturnType<typeof handleNear>>>().toEqualTypeOf<QueueBackend>();
    expectTypeOf(StoreLink.layer([QueueBackend, Emails])).toEqualTypeOf<Layer.Layer<StoreLink, never, Stores>>();
    expectTypeOf(StoreLink.layerDispatchOnly([QueueBackend, Emails])).toEqualTypeOf<Layer.Layer<StoreLink>>();
  });

  it.live('has to link the very stores that a flow is in', () => {
    const { emails, orders } = makeQueues();
    const other = StoreLink.layerDispatchOnly([QueueBackend, QueueStore.named('other')]);
    return runTest(
      Layer.merge(memory(), other),
      Effect.gen(function* () {
        const flow = JobFlow.job(orders, 'o', { children: [JobFlow.job(emails, 'e')] });
        expect(yield* Effect.flip(JobFlow.dispatch(flow))).toMatchObject({
          _tag: 'InvalidJobOptionsError',
          message: `the job on ${emails.name} is in the store emails and its parent in default, which no StoreLink links`,
        });
        expect(yield* orders.getCounts()).toEqual(NO_JOBS);
      }),
    );
  });

  it.live('refuses a child whose queue and id do not fit in the id of its stand-in', () => {
    const { emails, orders } = makeQueues();
    return runTest(
      Layer.merge(memory(), StoreLink.layerDispatchOnly([QueueBackend, Emails])),
      Effect.gen(function* () {
        const child = JobFlow.job(emails, 'e', { options: { jobId: '\u{1F600}'.repeat(256) } });
        const long = JobQueue.define({ name: '\u4e00'.repeat(255), payload: Schema.String, store: Emails });
        const longer = JobFlow.job(long, 'e', { options: { jobId: '\u4e00'.repeat(512) } });
        yield* JobFlow.dispatch(JobFlow.job(orders, 'o', { children: [child] }));
        expect(yield* Effect.flip(JobFlow.dispatch(JobFlow.job(orders, 'o', { children: [longer] })))).toMatchObject({
          message: 'the queue and the id of a child in another store must be at most 2000 bytes together',
        });
      }),
    );
  });

  it.live('needs no other store to dispatch, and leaves the deliveries to another program', () => {
    const queues = makeQueues();
    const { emails, orders } = queues;
    const program = Effect.gen(function* () {
      const flow = JobFlow.job(orders, 'o', {
        options: { jobId: 'o' },
        children: [JobFlow.job(emails, 'e', { options: { jobId: 'e' } })],
      });
      yield* JobFlow.dispatch(flow).pipe(Effect.provide(StoreLink.layerDispatchOnly([QueueBackend, Emails])));
      // It has no way to the other store.
      const tree = yield* JobFlow.getFlow(orders, 'o');
      expect(Option.getOrThrow(tree).children).toMatchObject([
        { store: 'emails', queue: emails.name, id: 'e', job: undefined, outcome: { state: 'pending', id: 'e' } },
      ]);
      yield* Effect.gen(function* () {
        yield* Effect.forkScoped(JobWorker.run(emails, handlePart, FAST));
        yield* awaitJob(orders, 'o', JobState.WAITING);
      }).pipe(Effect.scoped, Effect.provide(StoreLink.layer([QueueBackend, Emails])));
    });
    return runTest(memory(), program);
  });

  it.live(
    'holds back the children of a dispatch until the transaction of the application commits',
    () => {
      const { emails, orders } = makeQueues();
      const prefix = newPrefix();
      const stores = Layer.merge(
        PostgresBackend.layer({ prefix }).pipe(
          Layer.provideMerge(Layer.effectDiscard(postgresAfterwards(prefix))),
          Layer.provideMerge(POSTGRES_CLIENT),
        ),
        QueueStore.layer(Emails, ownStore('redis')),
      );
      return runTest(
        stores,
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          const dispatch = (id: string) =>
            JobFlow.dispatch(
              JobFlow.job(orders, 'o', {
                options: { jobId: id },
                children: [JobFlow.job(emails, 'e', { options: { jobId: id } })],
              }),
            );
          yield* Effect.gen(function* () {
            const error = yield* sql
              .withTransaction(Effect.andThen(dispatch('back'), Effect.fail(new RollbackError())))
              .pipe(Effect.flip);
            expect(error).toBeInstanceOf(RollbackError);
            yield* sql.withTransaction(
              Effect.gen(function* () {
                yield* dispatch('forth');
                yield* Effect.sleep('100 millis');
                expect(yield* emails.getCounts()).toEqual(NO_JOBS);
              }),
            );
            yield* awaitJob(emails, 'forth', JobState.WAITING);
            expect(yield* emails.getCounts()).toEqual({ ...NO_JOBS, waiting: 1 });
          }).pipe(Effect.provide(StoreLink.layer([QueueBackend, Emails])));
        }),
      );
    },
    20_000,
  );
});
