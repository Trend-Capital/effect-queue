import { describe, expect, it } from '@effect/vitest';
import { Effect, Metric, Option, Schema, Stream } from 'effect';
import type { Scope } from 'effect';
import {
  AttemptOutcome,
  JobFlow,
  JobMetric,
  JobQueue,
  JobState,
  JobType,
  JobWorker,
  QueueBackend,
  QueueBackendError,
} from '../../src/index.ts';
import type { FlowTree, FlowTreeOptions, JobContext, JobDefaults } from '../../src/index.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, awaitState, eventually, FAST, NO_JOBS } from '../support/job-test.util.ts';
import { wrapBackend } from '../support/worker-test.util.ts';

class RefusedError extends Schema.TaggedError<RefusedError>()('RefusedError', { code: Schema.String }) {}

const DEFAULTS: JobDefaults = { attempts: 1, removeOnComplete: false, removeOnFail: false };

/** The parents: their result is a list of what their handler saw. */
const makeOrders = (defaults: JobDefaults = {}) =>
  JobQueue.define({
    name: uniqueQueueName('orders'),
    payload: Schema.String,
    result: Schema.Array(Schema.Unknown),
    defaults: { ...DEFAULTS, ...defaults },
  });

/** The children: their result is stored in another form than its type, to show that it is decoded. */
const makeParts = () =>
  JobQueue.define({
    name: uniqueQueueName('parts'),
    payload: Schema.String,
    result: Schema.DateFromString,
    error: RefusedError,
    defaults: DEFAULTS,
  });

const EPOCH = new Date(0);

/** What a handler makes of the results of its parts. An order's own result has to be JSON. */
const countDates = <E, R>(results: Effect.Effect<ReadonlyArray<Date>, E, R>) =>
  Effect.map(results, (dates) => [dates.filter((date) => date instanceof Date).length]);

/** Completes with the epoch, or fails if the payload says so. */
const handlePart = ({ payload }: JobContext<string>) =>
  payload.startsWith('refuse') ? Effect.fail(new RefusedError({ code: payload })) : Effect.succeed(EPOCH);

for (const [backendName, layer] of Object.entries(ALL_BACKENDS)) {
  describe(`JobFlow.runChildren on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
      it.live(title, () => runTest(layer, body), 20_000);
    }

    test(
      'runs a parent and its children in the one slot they share, and gives the parent their results, typed',
      Effect.gen(function* () {
        const Sum = JobType.define({ name: 'sum', payload: Schema.Array(Schema.Int), result: Schema.Int });
        const Square = JobType.define({ name: 'square', payload: Schema.Int, result: Schema.Int });
        const Label = JobType.define({ name: 'label', payload: Schema.Int, result: Schema.String });
        const work = JobQueue.group({
          name: uniqueQueueName('run-group'),
          jobs: [Sum, Square, Label],
          defaults: DEFAULTS,
        });
        const order: Array<string> = [];
        yield* Effect.forkScoped(
          JobWorker.runGroup(
            work,
            {
              sum: {
                handler: (job) =>
                  Effect.gen(function* () {
                    order.push(`sum ${job.record.waits?.length ?? 0}`);
                    const squares = yield* JobFlow.runChildren(
                      job,
                      'squares',
                      job.payload.map((n) => JobFlow.job(work.producer(Square), n)),
                    );
                    const total: number = squares.reduce((sum, square) => sum + square, 0);
                    const [label, again] = yield* JobFlow.runChildren(job, 'then', [
                      JobFlow.job(work.producer(Label), total),
                      JobFlow.job(work.producer(Square), total),
                    ]);
                    const text: string = label;
                    return text.length + again;
                  }),
              },
              square: {
                handler: ({ payload }) => Effect.sync(() => (order.push(`square ${payload}`), payload * payload)),
              },
              label: { handler: ({ payload }) => Effect.sync(() => (order.push(`label ${payload}`), `=${payload}`)) },
            },
            { ...FAST, concurrency: 1, maxAttemptsStarted: 1 },
          ),
        );
        const { id } = yield* work.dispatch(Sum, [1, 2, 3]);
        const done = yield* awaitState(work.queue, id, JobState.COMPLETED);
        expect(done).toMatchObject({
          result: { name: 'sum', result: 3 + 14 * 14 },
          attemptsMade: 1,
          attemptsStarted: 3,
        });
        expect(order).toEqual(['sum 0', 'square 1', 'square 2', 'square 3', 'sum 1', 'label 14', 'square 14', 'sum 2']);
        expect(yield* work.getCounts()).toEqual({ ...NO_JOBS, completed: 6 });
        // The runs before a retry by hand do not count, nor do their waits a second time.
        for (const attemptsStarted of [4, 5]) {
          yield* work.queue.retryJob(id);
          yield* eventually(
            Effect.map(work.queue.getJob(id), Option.getOrThrow),
            (job) => job.state === JobState.COMPLETED && job.attemptsStarted === attemptsStarted,
          );
        }
      }),
    );

    /** Runs workers for orders and parts, and an order with `handler`. Returns the order's id and its contexts, run by run. */
    const startOrder = <E>(
      handler: (
        job: JobContext<string>,
        parts: ReturnType<typeof makeParts>,
      ) => Effect.Effect<ReadonlyArray<unknown>, E, QueueBackend>,
      options: { readonly defaults?: JobDefaults; readonly existingPart?: string } = {},
    ) =>
      Effect.gen(function* () {
        const orders = makeOrders(options.defaults);
        const parts = makeParts();
        const runs: Array<JobContext<string>> = [];
        if (options.existingPart !== undefined) {
          yield* parts.dispatch('first', { jobId: options.existingPart });
        }
        const { id } = yield* orders.dispatch('order');
        yield* Effect.forkScoped(
          JobWorker.run(
            orders,
            (job) =>
              Effect.suspend(() => {
                runs.push(job);
                return handler(job, parts);
              }),
            FAST,
          ),
        );
        yield* Effect.forkScoped(JobWorker.run(parts, handlePart, FAST));
        return { orders, parts, id, runs };
      });

    test(
      'records the runs that ended in a wait only if every run is to be recorded',
      Effect.gen(function* () {
        const add = (job: JobContext<string>, parts: ReturnType<typeof makeParts>) =>
          countDates(JobFlow.runChildren(job, 'parts', [JobFlow.job(parts, 'one')]));
        const all = yield* startOrder(add, { defaults: { recordAttempts: 'all' } });
        const usual = yield* startOrder(add);
        yield* awaitState(all.orders, all.id, JobState.COMPLETED);
        yield* awaitState(usual.orders, usual.id, JobState.COMPLETED);
        const outcomes = Effect.map(all.orders.getAttempts(all.id), (runs) =>
          runs.map((run) => [run.number, run.outcome]),
        );
        expect(yield* outcomes).toEqual([
          [1, AttemptOutcome.SUSPENDED],
          [2, AttemptOutcome.COMPLETED],
        ]);
        expect(yield* usual.orders.getAttempts(usual.id)).toEqual([]);
      }),
    );

    test(
      'adds the children once, though the handler fails after them, is retried, and later runs all over',
      Effect.gen(function* () {
        const { id, orders, parts, runs } = yield* startOrder(
          (job, queue) =>
            Effect.gen(function* () {
              const dates = yield* JobFlow.runChildren(job, 'parts', [
                JobFlow.job(queue, 'a'),
                JobFlow.job(queue, 'b'),
              ]);
              // After its wait, the first time.
              return job.record.attemptsStarted === 2
                ? yield* Effect.fail('broke')
                : [dates.length, dates[0] instanceof Date];
            }),
          { defaults: { attempts: 2, backoff: { type: 'fixed', delay: 1 } } },
        );
        expect((yield* awaitState(orders, id, JobState.COMPLETED)).result).toEqual([2, true]);
        expect(runs.map(({ attempt }) => attempt)).toEqual([1, 1, 2]);
        expect(yield* parts.getCounts()).toEqual({ ...NO_JOBS, completed: 2 });

        expect(yield* orders.retryJob(id)).toBe('retried');
        yield* eventually(
          Effect.sync(() => runs.length),
          (count) => count === 4,
        );
        yield* awaitState(orders, id, JobState.COMPLETED);
        expect(yield* parts.getCounts()).toEqual({ ...NO_JOBS, completed: 2 });
      }),
    );

    test(
      'fails the parent without another run if a child fails, and runs it on once that child is retried',
      Effect.gen(function* () {
        const { id, orders, parts, runs } = yield* startOrder((job, queue) =>
          countDates(
            JobFlow.runChildren(job, 'parts', [
              JobFlow.job(queue, 'a'),
              JobFlow.job(queue, 'refuse', { options: { jobId: 'refuse' } }),
            ]),
          ),
        );
        const failed = yield* awaitState(orders, id, JobState.FAILED);
        expect(failed.failedReason).toContain('child job refuse on');
        expect(runs).toHaveLength(1);
        expect(yield* orders.retryJob(id)).toBe('failed-by-child');
        yield* parts.updatePayload('refuse', 'accept');
        expect(yield* parts.retryJob('refuse')).toBe('retried');
        expect((yield* awaitState(orders, id, JobState.COMPLETED)).result).toEqual([2]);
        expect(runs).toHaveLength(2);
      }),
    );

    test(
      'gives outcomes for children whose failure is ignored, and fails a handler that wants their results',
      Effect.gen(function* () {
        const { id, orders } = yield* startOrder((job, queue) =>
          Effect.gen(function* () {
            const children = [
              JobFlow.job(queue, 'a', { options: { jobId: 'a' } }),
              JobFlow.job(queue, 'refuse', { options: { jobId: 'b' }, onFailure: 'ignore' }),
              JobFlow.job(queue, 'refuse', { onFailure: 'remove' }),
            ] as const;
            const [first, second, third] = yield* JobFlow.runChildren(job, 'parts', children, { mode: 'outcomes' });
            expect(first).toEqual({ id: 'a', onFailure: 'fail', state: 'completed', result: EPOCH });
            expect(second).toMatchObject({ id: 'b', state: 'failed', error: new RefusedError({ code: 'refuse' }) });
            expect(third).toEqual({ state: 'removed' });
            yield* JobFlow.runChildren(job, 'parts', children, { mode: 'discard' });
            const missing = yield* Effect.flip(JobFlow.runChildren(job, 'parts', children));
            return [missing._tag, 'child' in missing ? missing.child?.id : undefined, missing.message];
          }),
        );
        expect((yield* awaitState(orders, id, JobState.COMPLETED)).result).toEqual([
          'ChildResultMissingError',
          'b',
          expect.stringMatching(/^child job b on parts-\S+ has no result, it failed: /),
        ]);
      }),
    );

    test(
      'runs the parent at once when a child with `continue` fails, and has it wait for the others if it wants',
      Effect.gen(function* () {
        const { id, orders, parts, runs } = yield* startOrder((job, queue) =>
          Effect.gen(function* () {
            const later = { options: { delay: '1 minute', jobId: 'later' } } as const;
            const children = [JobFlow.job(queue, 'refuse', { onFailure: 'continue' }), JobFlow.job(queue, 'a', later)];
            const states = Effect.map(JobFlow.runChildren(job, 'parts', children, { mode: 'outcomes' }), (outcomes) =>
              outcomes.map(({ state }) => state),
            );
            const before = yield* states;
            yield* JobFlow.waitForChildren(job, 'rest');
            return [before, yield* states];
          }),
        );
        yield* eventually(
          Effect.sync(() => runs.length),
          (count) => count === 2,
        );
        yield* awaitState(orders, id, JobState.WAITING_CHILDREN);
        expect(yield* parts.promote('later')).toBe('promoted');
        expect((yield* awaitState(orders, id, JobState.COMPLETED)).result).toEqual([
          ['failed', 'completed'],
          ['failed', 'completed'],
        ]);
        expect(runs.map(({ record }) => record.waits?.map(({ key }) => key))).toEqual([
          undefined,
          ['parts'],
          ['parts', 'rest'],
        ]);
      }),
    );

    test(
      'lets a child wait for children of its own',
      Effect.gen(function* () {
        const queue = makeOrders();
        yield* Effect.forkScoped(
          JobWorker.run(
            queue,
            (job): Effect.Effect<ReadonlyArray<unknown>, unknown, QueueBackend> =>
              job.payload === ''
                ? Effect.succeed(['leaf'])
                : JobFlow.runChildren(
                    job,
                    'below',
                    Array.from({ length: job.payload.length }, (_, i) => JobFlow.job(queue, job.payload.slice(i + 1))),
                  ),
            FAST,
          ),
        );
        const { id } = yield* queue.dispatch('ab');
        expect((yield* awaitState(queue, id, JobState.COMPLETED)).result).toEqual([[['leaf']], ['leaf']]);
      }),
    );

    test(
      'fails the attempt, and adds nothing, if the id of a child exists',
      Effect.gen(function* () {
        const { id, orders, parts, runs } = yield* startOrder(
          (job, queue) =>
            job.attempt === 1
              ? countDates(
                  JobFlow.runChildren(job, 'parts', [
                    JobFlow.job(queue, 'new'),
                    JobFlow.job(queue, 'again', { options: { jobId: 'taken' } }),
                  ]),
                )
              : Effect.succeed([job.record.failedReason ?? null, job.record.waits ?? null]),
          { defaults: { attempts: 2, backoff: { type: 'fixed', delay: 1 } }, existingPart: 'taken' },
        );
        expect((yield* awaitState(orders, id, JobState.COMPLETED)).result).toEqual([
          expect.stringContaining(`the child job taken on ${parts.name} exists already`),
          null,
        ]);
        expect(runs).toHaveLength(2);
        yield* awaitState(parts, 'taken', JobState.COMPLETED);
        expect(yield* parts.getCounts()).toEqual({ ...NO_JOBS, completed: 1 });
      }),
    );

    test(
      'refuses children that it cannot add, and keys that it cannot store',
      Effect.gen(function* () {
        const { id, orders } = yield* startOrder((job, queue) =>
          Effect.gen(function* () {
            const refused = (key: string, children: ReadonlyArray<JobFlow.JobFlow>) =>
              Effect.map(Effect.flip(JobFlow.runChildren(job, key, children, { mode: 'discard' })), String);
            const twice = JobFlow.job(queue, 'a', { options: { jobId: 'same' } });
            const options = { deduplication: { id: 'k' } } as object;
            return [
              yield* refused('', []),
              yield* refused('x'.repeat(201), []),
              yield* refused('a\u0000', []),
              yield* refused('\ud800', []),
              yield* refused('k', [twice, twice]),
              yield* refused('k', [JobFlow.job(queue, 'a', { options })]),
              yield* JobFlow.runChildren(job, 'none', []),
            ];
          }),
        );
        expect((yield* awaitState(orders, id, JobState.COMPLETED)).result).toEqual([
          ...Array.from({ length: 4 }, (): unknown => expect.stringContaining('1 to 200 characters')),
          expect.stringContaining('have the id same'),
          expect.stringContaining('deduplication key'),
          [],
        ]);
      }),
    );

    test(
      'settles a wait whose answer was lost, without adding the children again',
      Effect.gen(function* () {
        const orders = makeOrders();
        const parts = makeParts();
        let suspensions = 0;
        const flaky = yield* wrapBackend((backend) => ({
          suspend: (queue, options) =>
            Effect.flatMap(backend.suspend(queue, options), (result) => {
              suspensions += 1;
              return suspensions === 1
                ? Effect.fail(new QueueBackendError({ message: 'the answer was lost' }))
                : Effect.succeed(result);
            }),
        }));
        const { id } = yield* orders.dispatch('order');
        yield* Effect.forkScoped(
          JobWorker.run(
            orders,
            (job) => countDates(JobFlow.runChildren(job, 'parts', [JobFlow.job(parts, 'a')])),
            FAST,
          ).pipe(Effect.provideService(QueueBackend, flaky)),
        );
        yield* awaitState(orders, id, JobState.WAITING_CHILDREN);
        yield* Effect.forkScoped(JobWorker.run(parts, handlePart, FAST));
        const done = yield* awaitState(orders, id, JobState.COMPLETED);
        expect(done).toMatchObject({ attemptsStarted: 2, attemptsMade: 1, stalledCount: 0 });
        expect(yield* parts.getCounts()).toEqual({ ...NO_JOBS, completed: 1 });
      }),
    );

    test(
      'works for a job taken by hand',
      Effect.gen(function* () {
        const orders = makeOrders();
        const parts = makeParts();
        const { id } = yield* orders.dispatch('order');
        const take = Effect.map(JobWorker.take(orders), Option.getOrThrow);
        const first = yield* take;
        const wait = yield* Effect.flip(JobFlow.runChildren(first, 'parts', [JobFlow.job(parts, 'a')]));
        expect(yield* first.fail(wait)).toBe(JobState.WAITING_CHILDREN);
        yield* Effect.forkScoped(JobWorker.run(parts, handlePart, FAST));
        yield* awaitState(orders, id, JobState.WAITING);
        const second = yield* take;
        expect(yield* JobFlow.runChildren(second, 'parts', [JobFlow.job(parts, 'a')])).toEqual([EPOCH]);
        expect(yield* second.complete([])).toBe(JobState.COMPLETED);
      }),
    );

    test(
      'counts a wait as `suspended`, and its children as dispatched',
      Effect.gen(function* () {
        const { id, orders, parts } = yield* startOrder((job, queue) =>
          countDates(JobFlow.runChildren(job, 'parts', [JobFlow.job(queue, 'a'), JobFlow.job(queue, 'b')])),
        );
        yield* awaitState(orders, id, JobState.COMPLETED);
        const settledAs = (outcome: JobMetric.JobOutcome) =>
          Metric.value(Metric.withAttributes(JobMetric.jobsSettled, { queue: orders.name, outcome }));
        expect(yield* settledAs(JobMetric.JobOutcome.SUSPENDED)).toMatchObject({ count: 1 });
        expect(yield* settledAs(JobMetric.JobOutcome.COMPLETED)).toMatchObject({ count: 1 });
        expect(
          yield* Metric.value(Metric.withAttributes(JobMetric.jobsDispatched, { queue: parts.name })),
        ).toMatchObject({ count: 2 });
      }),
    );

    test(
      'cancels a waiting parent with the children that it added',
      Effect.gen(function* () {
        const orders = makeOrders();
        const parts = makeParts();
        const { id } = yield* orders.dispatch('order');
        yield* Effect.forkScoped(
          JobWorker.run(
            orders,
            (job) => countDates(JobFlow.runChildren(job, 'parts', [JobFlow.job(parts, 'a')])),
            FAST,
          ),
        );
        yield* awaitState(orders, id, JobState.WAITING_CHILDREN);
        expect(yield* orders.cancel(id, { children: true })).toBe('cancelled');
        expect(yield* parts.getCounts()).toEqual({ ...NO_JOBS, cancelled: 1 });
      }),
    );
  });

  describe(`reading and changing flows on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
      it.live(title, () => runTest(layer, body), 20_000);
    }

    test(
      'dispatches many flows at once, or none of them',
      Effect.gen(function* () {
        const orders = makeOrders();
        const parts = makeParts();
        const flow = (jobId: string, part: string) =>
          JobFlow.job(orders, jobId, {
            options: { jobId },
            children: [JobFlow.job(parts, part, { options: { jobId: part } })],
          });
        expect(yield* JobFlow.dispatchMany([])).toEqual([]);
        yield* JobFlow.dispatch(flow('1', 'a'));
        expect(yield* JobFlow.dispatchMany([flow('1', 'x'), flow('2', 'b')])).toEqual([
          { id: '1', isDuplicate: true },
          { id: '2', isDuplicate: false },
        ]);
        const conflict = yield* Effect.flip(JobFlow.dispatchMany([flow('3', 'c'), flow('4', 'a')]));
        expect(conflict.message).toBe(`the flow's job a on ${parts.name} exists already`);
        const repeated = yield* Effect.flip(JobFlow.dispatchMany([flow('5', 'd'), flow('6', 'd')]));
        expect(repeated.message).toContain('two jobs of the flow have the id d');
        expect(yield* parts.getCounts()).toEqual({ ...NO_JOBS, waiting: 2 });
        expect(yield* orders.getCounts()).toEqual({ ...NO_JOBS, 'waiting-children': 2 });
      }),
    );

    /** An order `root` with 5 parts, of which `0` is an order with 3 parts of its own. */
    const dispatchTree = Effect.gen(function* () {
      const orders = makeOrders();
      const parts = makeParts();
      const part = (jobId: string) => JobFlow.job(parts, jobId, { options: { jobId } });
      yield* JobFlow.dispatch(
        JobFlow.job(orders, 'root', {
          options: { jobId: 'root' },
          children: [
            JobFlow.job(orders, '0', { options: { jobId: '0' }, children: ['0.0', '0.1', '0.2'].map(part) }),
            ...['1', '2', '3', '4'].map(part),
          ],
        }),
      );
      return { orders, parts };
    });

    const idsOf = ({ children, id }: FlowTree): unknown => (children.length === 0 ? id : [id, ...children.map(idsOf)]);

    test(
      'reads a flow as a tree, with bounds on its depth and size',
      Effect.gen(function* () {
        const { orders } = yield* dispatchTree;
        const read = (options?: FlowTreeOptions) =>
          Effect.map(JobFlow.getFlow(orders, 'root', options), Option.getOrThrow);
        const tree = yield* read();
        expect(idsOf(tree)).toEqual(['root', ['0', '0.0', '0.1', '0.2'], '1', '2', '3', '4']);
        expect(tree).toMatchObject({ outcome: undefined, job: { state: 'waiting-children' }, counts: { pending: 5 } });
        expect(tree.children[1]).toMatchObject({
          job: { state: 'waiting', data: '"1"' },
          outcome: { state: 'pending' },
        });
        expect(idsOf(yield* read({ depth: 1 }))).toEqual(['root', '0', '1', '2', '3', '4']);
        expect((yield* read({ depth: 1 })).children[0]?.counts.pending).toBe(3);
        expect(idsOf(yield* read({ depth: 0 }))).toBe('root');
        expect(idsOf(yield* read({ maxChildren: 2 }))).toEqual(['root', ['0', '0.0', '0.1'], '1']);
        expect(idsOf(yield* read({ maxJobs: 7 }))).toEqual(['root', ['0', '0.0'], '1', '2', '3', '4']);
        expect(yield* JobFlow.getFlow(orders, 'missing')).toEqual(Option.none());
      }),
    );

    test(
      'reads the outcomes of children page by page',
      Effect.gen(function* () {
        const { orders, parts } = yield* dispatchTree;
        yield* parts.cancel('2');
        yield* Effect.forkScoped(JobWorker.run(parts, handlePart, FAST));
        yield* awaitState(parts, '4', JobState.COMPLETED);
        yield* awaitState(orders, 'root', JobState.FAILED);
        const first = yield* JobFlow.getChildrenPage(orders, 'root', parts, { limit: 3 });
        // The first child is on another queue.
        expect(first.children.map(({ id, state }) => [id, state])).toEqual([
          ['1', 'completed'],
          ['2', 'failed'],
        ]);
        expect(first).toMatchObject({ next: 3, counts: { pending: 1, completed: 3, failed: 1 } });
        const rest = yield* JobFlow.getChildrenPage(orders, 'root', parts, { after: first.next });
        expect(rest).toMatchObject({ children: [{ id: '3', result: EPOCH }, { id: '4' }], next: undefined });
        const streamed = yield* Stream.runCollect(JobFlow.streamChildren(orders, 'root', parts));
        expect(streamed.map(({ id }) => id)).toEqual(['1', '2', '3', '4']);
      }),
    );

    test(
      'detaches a child, and removes those that did not start',
      Effect.gen(function* () {
        const { orders, parts } = yield* dispatchTree;
        expect(yield* JobFlow.detach(parts, '1')).toBe('detached');
        expect(yield* JobFlow.detach(parts, '1')).toBe('no-parent');
        expect(yield* JobFlow.detach(parts, 'missing')).toBe('not-found');
        expect(yield* JobFlow.removeUnprocessedChildren(orders, 'root')).toBe(4);
        expect(yield* parts.getCounts()).toEqual({ ...NO_JOBS, waiting: 1 });
        yield* awaitState(orders, 'root', JobState.WAITING);
      }),
    );
  });
}

describe('JobFlow.runChildren', () => {
  it.live('reads no children, and needs no store, to discard their results', () =>
    Effect.gen(function* () {
      const orders = makeOrders();
      const job = {
        id: 'order',
        queue: orders.name,
        record: { waits: [{ key: 'parts', from: 0, count: 1 }] },
      } as never;
      const part = JobFlow.job(makeParts(), 'a');
      const run: Effect.Effect<void, unknown> = JobFlow.runChildren(job, 'parts', [part], { mode: 'discard' });
      expect(yield* run).toBeUndefined();
      expect(yield* Effect.flip(JobFlow.waitForChildren(job, 'more'))).toMatchObject({ key: 'more', children: [] });
    }),
  );
});
