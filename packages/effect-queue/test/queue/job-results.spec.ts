import { describe, expect, expectTypeOf, it } from '@effect/vitest';
import { Deferred, Effect, Fiber, Schema } from 'effect';
import type { Scope } from 'effect';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import * as JobType from '../../src/job/job-type.definition.ts';
import {
  AwaitTimeoutError,
  JobCancelledError,
  JobFailedError,
  JobNotFoundError,
  JobRemovedError,
} from '../../src/job/job.error.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import type { AwaitResultError } from '../../src/queue/results.queue.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, awaitState, FAST } from '../support/job-test.util.ts';
import { wrapBackend } from '../support/worker-test.util.ts';

class NoFundsError extends Schema.TaggedError<NoFundsError>()('NoFundsError', { missing: Schema.Number }) {}

const Order = Schema.Struct({ order: Schema.String });
const Receipt = Schema.Struct({ paidAt: Schema.Date });
const AT = new Date('2026-12-22T00:00:00.000Z');

const Charge = JobType.define({
  name: 'charge',
  payload: Order,
  result: Receipt,
  error: NoFundsError,
  idempotencyKey: ({ order }) => order,
});
const Refund = JobType.define({ name: 'refund', payload: Order, result: Schema.Number });

function makePayments(removeOnComplete = false) {
  return JobQueue.define({
    name: uniqueQueueName('payment'),
    payload: Order,
    result: Receipt,
    error: NoFundsError,
    defaults: { attempts: 1, removeOnComplete, removeOnFail: removeOnComplete },
  });
}

/** Pays, fails or never ends, as the order says. */
function charge({ payload }: { readonly payload: { readonly order: string } }) {
  return payload.order === 'poor'
    ? Effect.fail(new NoFundsError({ missing: 3 }))
    : payload.order === 'broken'
      ? Effect.fail(new Error('no connection'))
      : payload.order === 'endless'
        ? Effect.never
        : Effect.succeed({ paidAt: AT });
}

describe('the type of what awaitResult and execute give', () => {
  it('has the typed errors of a definition, and none without a schema for them', () => {
    const payments = makePayments();
    const plain = JobQueue.define({ name: 'plain', payload: Order, result: Schema.Number });
    const group = JobQueue.group({ name: 'group', jobs: [Charge, Refund] });
    const typed = payments.awaitResult('id');
    const untyped = plain.awaitResult('id');
    const charged = group.execute(Charge, { order: 'a' });
    const refunded = group.awaitResult(Refund, 'id');
    expectTypeOf<Effect.Success<typeof typed>>().toEqualTypeOf<{ readonly paidAt: Date }>();
    expectTypeOf<Effect.Error<typeof typed>>().toEqualTypeOf<NoFundsError | AwaitResultError>();
    expectTypeOf<Effect.Error<typeof untyped>>().toEqualTypeOf<AwaitResultError>();
    expectTypeOf<Effect.Services<typeof untyped>>().toEqualTypeOf<QueueBackend>();
    expectTypeOf<Effect.Success<typeof charged>>().toEqualTypeOf<{ readonly paidAt: Date }>();
    expectTypeOf<Extract<Effect.Error<typeof charged>, NoFundsError>>().toEqualTypeOf<NoFundsError>();
    expectTypeOf<Effect.Error<typeof refunded>>().toEqualTypeOf<AwaitResultError>();
  });
});

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`results on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
      it.live(title, () => runTest(backendLayer, body), 15_000);
    }

    test(
      'gives the caller the decoded result or the typed error, though the job is deleted as it ends',
      Effect.gen(function* () {
        const queue = makePayments(true);
        yield* JobWorker.run(queue, charge, FAST).pipe(Effect.forkScoped);
        expect(yield* queue.execute({ order: 'a' })).toEqual({ paidAt: AT });
        const noFunds = yield* Effect.flip(queue.execute({ order: 'poor' }));
        expect(noFunds).toBeInstanceOf(NoFundsError);
        expect(noFunds).toMatchObject({ missing: 3 });
        const broken = yield* Effect.flip(queue.execute({ order: 'broken' }, { jobId: 'broken' }));
        expect(broken).toBeInstanceOf(JobFailedError);
        expect(broken).toMatchObject({ message: 'Error: no connection', jobId: 'broken' });
      }),
    );

    test(
      'gives the outcome only once the last attempt has failed',
      Effect.gen(function* () {
        const queue = makePayments();
        let attempts = 0;
        yield* JobWorker.run(
          queue,
          () =>
            Effect.suspend(() =>
              ++attempts < 3 ? Effect.fail(new NoFundsError({ missing: attempts })) : Effect.succeed({ paidAt: AT }),
            ),
          FAST,
        ).pipe(Effect.forkScoped);
        const retries = { attempts: 3, backoff: { type: 'fixed', delay: 10 } } as const;
        expect(yield* queue.execute({ order: 'a' }, retries)).toEqual({ paidAt: AT });
        expect(attempts).toBe(3);
      }),
    );

    test(
      'has an error of its own for a job that was cancelled, removed, is not there or takes too long',
      Effect.gen(function* () {
        const queue = makePayments();
        const waits = [];
        for (const jobId of ['cancelled', 'removed', 'slow']) {
          yield* queue.dispatch({ order: 'a' }, { jobId });
          const timeout = jobId === 'slow' ? '50 millis' : undefined;
          waits.push(
            yield* Effect.forkChild(Effect.flip(queue.awaitResult(jobId, { timeout })), { startImmediately: true }),
          );
        }
        const missing = yield* Effect.flip(queue.awaitResult('missing'));
        expect(missing).toBeInstanceOf(JobNotFoundError);
        expect(missing.message).toBe(`there is no job missing on ${queue.name}`);
        yield* queue.cancel('cancelled', { reason: 'changed my mind' });
        yield* queue.remove('removed');
        const [cancelled, removed, slow] = yield* Fiber.joinAll(waits);
        expect(cancelled).toBeInstanceOf(JobCancelledError);
        expect(cancelled).toMatchObject({ jobId: 'cancelled', reason: 'changed my mind' });
        expect(removed).toBeInstanceOf(JobRemovedError);
        expect(slow).toBeInstanceOf(AwaitTimeoutError);
        expect(slow?.message).toBe(`job slow on ${queue.name} had not finished after 50ms`);
        // Nobody waits for it any more, and it is still to be done.
        expect((yield* awaitState(queue, 'slow', JobState.WAITING)).id).toBe('slow');
      }),
    );

    test(
      'waits for the job that a repeated dispatch stands for, and answers from its record once that has ended',
      Effect.gen(function* () {
        const group = JobQueue.group({
          name: uniqueQueueName('group'),
          jobs: [Charge, Refund],
          defaults: { attempts: 1 },
        });
        let runs = 0;
        const handlers = {
          charge: {
            handler: (job: { readonly payload: typeof Order.Type }) =>
              Effect.andThen(
                Effect.sync(() => {
                  runs += 1;
                }),
                charge(job),
              ),
          },
          refund: { handler: () => Effect.succeed(7) },
        };
        yield* JobWorker.runGroup(group, handlers, FAST).pipe(Effect.forkScoped);
        const same = yield* Effect.all(
          [1, 2, 3].map(() => group.execute(Charge, { order: 'one' })),
          {
            concurrency: 'unbounded',
          },
        );
        expect(same).toEqual([{ paidAt: AT }, { paidAt: AT }, { paidAt: AT }]);
        expect(yield* group.producer(Charge).execute({ order: 'one' })).toEqual({ paidAt: AT });
        expect(runs).toBe(1);
        expect(yield* Effect.flip(group.execute(Charge, { order: 'poor' }))).toBeInstanceOf(NoFundsError);
        const { id } = yield* group.dispatch(Refund, { order: 'one' });
        expect(yield* group.awaitResult(Refund, id)).toBe(7);
        expect(yield* Effect.flip(group.awaitResult(Charge, id))).toMatchObject({ _tag: 'SchemaError' });
      }),
    );

    test(
      'cancels the job of an interrupted caller only when asked to, and only its own',
      Effect.gen(function* () {
        const queue = makePayments();
        yield* queue.dispatch({ order: 'a' }, { jobId: 'shared' });
        const wait = (jobId: string, cancelOnInterrupt?: boolean) =>
          Effect.gen(function* () {
            const started = yield* Deferred.make<void>();
            const backend = yield* wrapBackend(({ addAwaited }) => ({
              addAwaited: (name, job) => Effect.tap(addAwaited(name, job), () => Deferred.succeed(started, undefined)),
            }));
            const fiber = yield* queue
              .execute({ order: 'a' }, { jobId, cancelOnInterrupt })
              .pipe(Effect.provideService(QueueBackend, backend), Effect.forkChild);
            yield* Deferred.await(started);
            yield* Fiber.interrupt(fiber);
          });
        yield* wait('left');
        yield* wait('cancelled', true);
        yield* wait('shared', true);
        const cancelled = yield* awaitState(queue, 'cancelled', JobState.CANCELLED);
        expect(cancelled.failedReason).toBe('nobody waits for its result any more');
        expect((yield* queue.getCounts()).waiting).toBe(2);
      }),
    );

    test(
      'cancels a job that is interrupted while it is dispatched',
      Effect.gen(function* () {
        const queue = makePayments();
        const isAdding = yield* Deferred.make<void>();
        const backend = yield* wrapBackend(({ addAwaited }) => ({
          addAwaited: (name, job) =>
            Effect.gen(function* () {
              yield* Deferred.succeed(isAdding, undefined);
              yield* Effect.sleep('50 millis');
              return yield* addAwaited(name, job);
            }),
        }));
        const fiber = yield* queue
          .execute({ order: 'a' }, { jobId: 'a', cancelOnInterrupt: true })
          .pipe(Effect.provideService(QueueBackend, backend), Effect.forkChild);
        yield* Deferred.await(isAdding);
        yield* Fiber.interrupt(fiber);
        expect((yield* awaitState(queue, 'a', JobState.CANCELLED)).id).toBe('a');
      }),
    );

    test(
      'stops the handler of a job that took longer than its caller would wait',
      Effect.gen(function* () {
        const queue = makePayments();
        const isStopped = yield* Deferred.make<void>();
        yield* JobWorker.run(
          queue,
          (job) => Effect.onInterrupt(charge(job), () => Deferred.succeed(isStopped, undefined)),
          FAST,
        ).pipe(Effect.forkScoped);
        const error = yield* Effect.flip(
          queue.execute({ order: 'endless' }, { jobId: 'a', waitTimeout: '200 millis', cancelOnInterrupt: true }),
        );
        expect(error).toBeInstanceOf(AwaitTimeoutError);
        yield* Effect.timeout(Deferred.await(isStopped), '5 seconds');
        yield* awaitState(queue, 'a', JobState.CANCELLED);
      }),
    );

    test(
      'refuses what dispatch refuses, before anything is added',
      Effect.gen(function* () {
        const queue = makePayments();
        expect(yield* Effect.flip(queue.execute({ order: 'a' }, { attempts: 0 }))).toMatchObject({
          _tag: 'InvalidJobOptionsError',
        });
        expect(yield* Effect.flip(queue.execute({ order: 1 as never }))).toMatchObject({ _tag: 'SchemaError' });
        const counts = yield* queue.getCounts();
        expect(counts.waiting).toBe(0);
      }),
    );
  });
}
