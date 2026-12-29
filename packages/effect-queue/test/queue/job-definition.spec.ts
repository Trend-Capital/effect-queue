import { describe, expect, expectTypeOf, it } from '@effect/vitest';
import { Duration, Effect, Option, Schema } from 'effect';
import type { Scope } from 'effect';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import * as JobFlow from '../../src/flow/job-flow.definition.ts';
import * as JobType from '../../src/job/job-type.definition.ts';
import { UnrecoverableError } from '../../src/job/job.error.ts';
import { JobState } from '../../src/job/job.type.ts';
import { InvalidJobOptionsError } from '../../src/queue/invalid-job-options.error.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, awaitState, FAST, NO_JOBS } from '../support/job-test.util.ts';

class DeclinedError extends Schema.TaggedError<DeclinedError>()('DeclinedError', {
  code: Schema.String,
  at: Schema.Date,
}) {}

class OfflineError extends Schema.TaggedError<OfflineError>()('OfflineError', { host: Schema.String }) {}

const AT = new Date('2026-12-22T00:00:00.000Z');
const PaymentError = Schema.Union([DeclinedError, OfflineError]);
const Payment = Schema.Struct({ order: Schema.String });

const Charge = JobType.define({
  name: 'charge',
  payload: Payment,
  error: PaymentError,
  retryable: (error) => error._tag === 'OfflineError',
  idempotencyKey: ({ order }) => order,
  maxPayloadBytes: 60,
});
const Refund = JobType.define({ name: 'refund', payload: Payment, idempotencyKey: ({ order }) => order });

function makePayments() {
  return JobQueue.define({
    name: uniqueQueueName('payment'),
    payload: Payment,
    error: PaymentError,
    defaults: { attempts: 3, backoff: { type: 'fixed', delay: 10 } },
  });
}

describe('a definition without an error schema', () => {
  it('has no typed errors, and is still a queue of two types', () => {
    const queue = JobQueue.define({ name: 'plain', payload: Payment, result: Schema.Number });
    expectTypeOf(queue).toEqualTypeOf<JobQueue.JobQueue<typeof Payment, typeof Schema.Number>>();
    type PlainJob = Option.Option.Value<Effect.Success<ReturnType<typeof queue.getJob>>>;
    expectTypeOf<PlainJob['error']>().toEqualTypeOf<undefined>();
    expectTypeOf<PlainJob['result']>().toEqualTypeOf<number | undefined>();
  });
});

describe('an invalid definition', () => {
  it('is refused when it is made', () => {
    const config = { name: 'payment', payload: Payment };
    expect(() => JobQueue.define({ ...config, maxPayloadBytes: 0 })).toThrow(RangeError);
    expect(() => JobType.define({ ...config, maxPayloadBytes: 1.5 })).toThrow(RangeError);
    expect(() => JobQueue.define({ ...config, defaults: { timeout: 0 } })).toThrow(/timeout must be/);
    expect(() => JobQueue.group({ name: 'work', jobs: [Refund], maxPayloadBytes: 0 })).toThrow(RangeError);
  });
});

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`a definition on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
      it.live(title, () => runTest(backendLayer, body), 15_000);
    }

    test(
      'gives a failure that fits its error schema back as it was, and forgets it when the job is retried',
      Effect.gen(function* () {
        const queue = makePayments();
        let isBroken = true;
        yield* JobWorker.run(
          queue,
          () => (isBroken ? Effect.fail(new DeclinedError({ code: 'limit \u0000 "é"', at: AT })) : Effect.void),
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch({ order: 'a' });
        const failed = yield* awaitState(queue, id, JobState.FAILED);
        expectTypeOf(failed.error).toEqualTypeOf<DeclinedError | OfflineError | undefined>();
        expect(failed.error).toEqual(new DeclinedError({ code: 'limit \u0000 "é"', at: AT }));
        expect(failed.error).toBeInstanceOf(DeclinedError);
        expect(failed.failedReason).toContain('DeclinedError');
        expect(failed.attemptsMade).toBe(3);

        isBroken = false;
        yield* queue.retryJob(id);
        const completed = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(completed.error).toBeUndefined();
      }),
    );

    test(
      'leaves a failure that does not fit as text',
      Effect.gen(function* () {
        const queue = makePayments();
        yield* JobWorker.run(
          queue,
          ({ payload }) => (payload.order === 'die' ? Effect.die('a defect') : Effect.fail(new Error('surprise'))),
          FAST,
        ).pipe(Effect.forkScoped);
        for (const [order, reason] of [
          ['fail', 'surprise'],
          ['die', 'a defect'],
        ] as const) {
          const { id } = yield* queue.dispatch({ order }, { attempts: 1 });
          const job = yield* awaitState(queue, id, JobState.FAILED);
          expect(job.error).toBeUndefined();
          expect(job.failedReason).toContain(reason);
        }
      }),
    );

    test(
      'stores the cause of an UnrecoverableError if that fits',
      Effect.gen(function* () {
        const queue = makePayments();
        const cause = new OfflineError({ host: 'bank' });
        yield* JobWorker.run(queue, () => new UnrecoverableError({ message: 'give up', cause }), FAST).pipe(
          Effect.forkScoped,
        );
        const { id } = yield* queue.dispatch({ order: 'a' });
        const job = yield* awaitState(queue, id, JobState.FAILED);
        expect(job.error).toEqual(cause);
        expect(job.attemptsMade).toBe(1);
      }),
    );

    test(
      'fails a job at once if `retryable` turns its failure down, and retries it if that throws',
      Effect.gen(function* () {
        const queue = JobQueue.define({
          name: uniqueQueueName('payment'),
          payload: Payment,
          error: PaymentError,
          retryable: (error) => {
            if (error._tag === 'OfflineError' && error.host === 'bug') {
              throw new Error('a bug');
            }
            return error._tag === 'OfflineError';
          },
          defaults: { attempts: 3, backoff: { type: 'fixed', delay: 10 } },
        });
        yield* JobWorker.run(
          queue,
          ({ payload: { order } }) =>
            Effect.fail(
              order === 'declined'
                ? new DeclinedError({ code: 'limit', at: AT })
                : order === 'other'
                  ? new Error('does not fit')
                  : new OfflineError({ host: order }),
            ),
          FAST,
        ).pipe(Effect.forkScoped);
        for (const [order, attempts] of [
          ['declined', 1],
          ['offline', 3],
          ['bug', 3],
          ['other', 3],
        ] as const) {
          const { id } = yield* queue.dispatch({ order });
          expect((yield* awaitState(queue, id, JobState.FAILED)).attemptsMade).toBe(attempts);
        }
      }),
    );

    test(
      "applies each job type's own error schema, retryable, key and limit in a group",
      Effect.gen(function* () {
        const work = JobQueue.group({
          name: uniqueQueueName('work'),
          jobs: [Charge, Refund],
          defaults: { attempts: 2, backoff: { type: 'fixed', delay: 10 } },
          maxPayloadBytes: 1_000,
        });
        const declined = new DeclinedError({ code: 'limit', at: AT });
        yield* JobWorker.runGroup(
          work,
          { charge: { handler: () => Effect.fail(declined) }, refund: { handler: () => Effect.fail(declined) } },
          FAST,
        ).pipe(Effect.forkScoped);

        const charge = yield* work.dispatch(Charge, { order: '1' });
        const refund = yield* work.dispatch(Refund, { order: '1' });
        expect([charge.id, refund.id]).toEqual(['charge/1', 'refund/1']);
        expect(yield* work.dispatch(Charge, { order: '1' })).toEqual({ id: 'charge/1', isDuplicate: true });

        const failedCharge = yield* awaitState(work.queue, charge.id, JobState.FAILED);
        expect(failedCharge.error).toEqual({ name: 'charge', error: declined });
        expect(failedCharge.attemptsMade).toBe(1);
        const failedRefund = yield* awaitState(work.queue, refund.id, JobState.FAILED);
        expect(failedRefund.error).toBeUndefined();
        expect(failedRefund.attemptsMade).toBe(2);
        const job = Option.getOrThrow(yield* work.getJob(charge.id));
        expect(job.name === 'charge' ? job.error : undefined).toEqual(declined);

        const long = { order: 'x'.repeat(100) };
        expect(yield* Effect.flip(work.dispatch(Charge, long))).toBeInstanceOf(InvalidJobOptionsError);
        yield* work.dispatch(Refund, long);
      }),
    );

    test(
      'makes one job per idempotency key, for as long as the job is kept',
      Effect.gen(function* () {
        const queue = JobQueue.define({
          name: uniqueQueueName('payment'),
          payload: Payment,
          idempotencyKey: ({ order }) => order,
        });
        const all = yield* queue.dispatchMany(['a', 'b', 'a'].map((order) => ({ payload: { order } })));
        expect(all).toEqual([
          { id: 'a', isDuplicate: false },
          { id: 'b', isDuplicate: false },
          { id: 'a', isDuplicate: true },
        ]);
        // No valid job id by itself.
        const long = 'x'.repeat(2_000);
        const { id } = yield* queue.dispatch({ order: long });
        expect(yield* queue.dispatch({ order: long })).toEqual({ id, isDuplicate: true });
        expect((yield* queue.dispatch({ order: 'a' }, { jobId: 'own' })).id).toBe('own');
        expect(yield* Effect.flip(queue.dispatch({ order: '' }))).toMatchObject({
          message: 'idempotencyKey must return a non-empty string',
        });
        expect((yield* queue.getCounts()).waiting).toBe(4);
        yield* queue.remove('a');
        expect((yield* queue.dispatch({ order: 'a' })).isDuplicate).toBe(false);
      }),
    );

    test(
      'refuses a payload by its size in bytes, and every job dispatched with it',
      Effect.gen(function* () {
        const queue = JobQueue.define({ name: uniqueQueueName('note'), payload: Schema.String, maxPayloadBytes: 8 });
        // Two bytes are the quotes of the JSON.
        yield* queue.dispatch('123456');
        yield* queue.dispatch('€€');
        const error = yield* Effect.flip(queue.dispatchMany([{ payload: 'a' }, { payload: '€€€' }]));
        expect(error).toMatchObject({ message: 'the payload takes 11 bytes, and maxPayloadBytes is 8' });
        expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, waiting: 2 });
      }),
    );

    test(
      "interrupts an attempt at the shorter of the job's and the worker's timeout",
      Effect.gen(function* () {
        const queue = JobQueue.define({
          name: uniqueQueueName('slow'),
          payload: Schema.String,
          defaults: { attempts: 1, timeout: '30 millis' },
        });
        yield* JobWorker.run(queue, () => Effect.never, { ...FAST, timeout: '300 millis', concurrency: 5 }).pipe(
          Effect.forkScoped,
        );
        const own = yield* queue.dispatch('own');
        const workers = yield* queue.dispatch('worker', { timeout: '1 hour' });
        expect(Option.getOrThrow(yield* queue.getJob(own.id)).options.timeoutMs).toBe(30);
        expect((yield* awaitState(queue, own.id, JobState.FAILED)).failedReason).toMatch(/30\s?ms/);
        expect((yield* awaitState(queue, workers.id, JobState.FAILED)).failedReason).toMatch(/300\s?ms/);
        expect(yield* Effect.flip(queue.dispatch('a', { timeout: Duration.infinity }))).toMatchObject({
          message: 'timeout must be a valid, finite duration of at least 1 millisecond',
        });
      }),
    );

    test(
      "gives a flow's parent the typed errors of its children",
      Effect.gen(function* () {
        const payments = makePayments();
        const orders = JobQueue.define({ name: uniqueQueueName('order'), payload: Schema.String });
        const offline = new OfflineError({ host: 'bank' });
        yield* JobWorker.run(
          payments,
          ({ payload }) => Effect.fail(payload.order === 'text' ? new Error('no schema') : offline),
          FAST,
        ).pipe(Effect.forkScoped);
        const flow = yield* JobFlow.dispatch(
          JobFlow.job(orders, 'parent', {
            children: ['typed', 'text'].map((order) =>
              JobFlow.job(payments, { order }, { options: { attempts: 1, jobId: order }, onFailure: 'ignore' }),
            ),
          }),
        );
        yield* awaitState(orders, flow.id, JobState.WAITING);
        const children = yield* JobFlow.getChildren(orders, flow.id, payments);
        const errors = Object.fromEntries(
          children.map((child) => [child.id, child.state === 'failed' ? child.error : child.state]),
        );
        expect(errors).toEqual({ typed: offline, text: undefined });
      }),
    );
  });
}
