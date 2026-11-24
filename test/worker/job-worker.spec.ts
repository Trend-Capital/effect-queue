import { describe, expect, it } from 'bun:test';
import { Effect, Exit, Fiber, Layer, Option, Ref, Schedule, Schema, Scope } from 'effect';
import type { Duration } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import { RetryLaterError, UnrecoverableError } from '../../src/job/job.error.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { JobDefaults } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import type { JobWorkerOptions } from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { POSTGRES_BACKENDS } from '../support/postgres.util.ts';
import { REDIS_BACKENDS } from '../support/redis.util.ts';

const BACKENDS: Record<string, Layer.Layer<QueueBackend, unknown>> = {
  memory: MemoryBackend.layer,
  ...REDIS_BACKENDS,
  ...POSTGRES_BACKENDS,
};

const Email = Schema.Struct({ to: Schema.String, sentAt: Schema.Date });
const Receipt = Schema.Struct({ messageId: Schema.String });

function makeQueue(defaults: JobDefaults = {}) {
  return JobQueue.define({
    name: uniqueQueueName('email-send'),
    payload: Email,
    result: Receipt,
    defaults: { backoff: { type: 'fixed', delay: 20 }, ...defaults },
  });
}

type EmailQueue = ReturnType<typeof makeQueue>;

const FAST: JobWorkerOptions = { blockTimeout: '200 millis', stalledInterval: '100 millis' };

function email(to: string) {
  return { to, sentAt: new Date('2026-01-01T00:00:00Z') };
}

function awaitState(queue: EmailQueue, id: string, state: JobState, timeout: Duration.Input = '5 seconds') {
  return queue.getJob(id).pipe(
    Effect.map(Option.getOrUndefined),
    Effect.repeat({ schedule: Schedule.spaced('20 millis'), until: (job) => job?.state === state }),
    Effect.timeout(timeout),
    Effect.map((job) => {
      if (job === undefined) {
        throw new Error(`job ${id} disappeared`);
      }
      return job;
    }),
  );
}

for (const [backendName, backendLayer] of Object.entries(BACKENDS)) {
  describe(`JobWorker on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>, timeout = 15_000) {
      it(title, async () => await runTest(backendLayer, body), timeout);
    }

    test(
      'processes a dispatched job and stores its typed result',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* JobWorker.run(queue, ({ payload }) => Effect.succeed({ messageId: `sent-to-${payload.to}` }), FAST).pipe(
          Effect.forkScoped,
        );
        const { id } = yield* queue.dispatch(email('a@example.com'));
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job.result).toEqual({ messageId: 'sent-to-a@example.com' });
        expect(job.payload.sentAt).toEqual(new Date('2026-01-01T00:00:00Z'));
        expect(job.attemptsMade).toBe(1);
      }),
    );

    test(
      'claims a job for every free slot in one call',
      Effect.gen(function* () {
        const queue = makeQueue();
        const backend = yield* QueueBackend;
        const batches: Array<number> = [];
        const counting: QueueBackend['Service'] = {
          ...backend,
          claim: (name, options) =>
            backend.claim(name, options).pipe(
              Effect.tap((result) =>
                Effect.sync(() => {
                  if (result._tag === 'Claimed') {
                    batches.push(result.jobs.length);
                  }
                }),
              ),
            ),
        };
        const added = yield* queue.dispatchMany(
          ['a', 'b', 'c', 'd'].map((to) => ({ payload: email(`${to}@example.com`) })),
        );
        yield* JobWorker.run(queue, () => Effect.succeed({ messageId: 'sent' }), { ...FAST, concurrency: 4 }).pipe(
          Effect.provideService(QueueBackend, counting),
          Effect.forkScoped,
        );
        for (const { id } of added) {
          yield* awaitState(queue, id, JobState.COMPLETED);
        }
        expect(batches).toEqual([4]);
      }),
    );

    test(
      'wakes promptly when a job arrives at an idle worker',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* JobWorker.run(queue, () => Effect.succeed({ messageId: 'x' }), { blockTimeout: '10 seconds' }).pipe(
          Effect.forkScoped,
        );
        yield* Effect.sleep('300 millis');
        const started = Date.now();
        const { id } = yield* queue.dispatch(email('a@example.com'));
        yield* awaitState(queue, id, JobState.COMPLETED);
        expect(Date.now() - started).toBeLessThan(1_000);
      }),
    );

    test(
      'retries a failing handler, then completes',
      Effect.gen(function* () {
        const queue = makeQueue();
        const attempts = yield* Ref.make<Array<number>>([]);
        yield* JobWorker.run(
          queue,
          ({ attempt }) =>
            Ref.update(attempts, (seen) => [...seen, attempt]).pipe(
              Effect.andThen(attempt < 3 ? Effect.fail(new Error('flaky')) : Effect.succeed({ messageId: 'ok' })),
            ),
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch(email('a@example.com'));
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(yield* Ref.get(attempts)).toEqual([1, 2, 3]);
        expect(job.attemptsMade).toBe(3);
      }),
    );

    test(
      'fails a job once its attempts run out',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 2 });
        yield* JobWorker.run(queue, () => Effect.fail(new Error('always broken')), FAST).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch(email('a@example.com'));
        const job = yield* awaitState(queue, id, JobState.FAILED);
        expect(job.attemptsMade).toBe(2);
        expect(job.failedReason).toContain('always broken');
      }),
    );

    test(
      'fails at once on UnrecoverableError',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 5 });
        yield* JobWorker.run(queue, () => Effect.fail(new UnrecoverableError({ message: 'bad address' })), FAST).pipe(
          Effect.forkScoped,
        );
        const { id } = yield* queue.dispatch(email('a@example.com'));
        const job = yield* awaitState(queue, id, JobState.FAILED);
        expect(job.attemptsMade).toBe(1);
        expect(job.failedReason).toContain('bad address');
      }),
    );

    test(
      'releases a job on RetryLaterError without spending an attempt',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 1 });
        const attempts = yield* Ref.make<Array<number>>([]);
        yield* JobWorker.run(
          queue,
          ({ attempt }) =>
            Effect.gen(function* () {
              const seen = yield* Ref.updateAndGet(attempts, (all) => [...all, attempt]);
              if (seen.length < 3) {
                return yield* new RetryLaterError({ delay: '30 millis', reason: 'rate limited' });
              }
              return { messageId: 'ok' };
            }),
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch(email('a@example.com'));
        yield* awaitState(queue, id, JobState.COMPLETED);
        expect(yield* Ref.get(attempts)).toEqual([1, 1, 1]);
      }),
    );

    test(
      'fails a job whose payload does not decode, without retrying',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 5 });
        const backend = yield* QueueBackend;
        yield* backend.add(queue.name, [
          { id: 'bad', data: '{"to":42}', options: queue.defaults, priority: 0, delayMs: 0 },
        ]);
        yield* JobWorker.run(queue, () => Effect.succeed({ messageId: 'x' }), FAST).pipe(Effect.forkScoped);
        const record = yield* backend
          .getJob(queue.name, 'bad')
          .pipe(
            Effect.map(Option.getOrUndefined),
            Effect.repeat({ schedule: Schedule.spaced('20 millis'), until: (job) => job?.state === JobState.FAILED }),
            Effect.timeout('5 seconds'),
          );
        expect(record?.attemptsMade).toBe(1);
        expect(record?.failedReason).toContain('invalid payload');
      }),
    );

    test(
      'runs up to `concurrency` jobs at once',
      Effect.gen(function* () {
        const queue = makeQueue();
        const running = yield* Ref.make(0);
        const peak = yield* Ref.make(0);
        yield* JobWorker.run(
          queue,
          () =>
            Effect.gen(function* () {
              const now = yield* Ref.updateAndGet(running, (n) => n + 1);
              yield* Ref.update(peak, (max) => Math.max(max, now));
              yield* Effect.sleep('100 millis');
              yield* Ref.update(running, (n) => n - 1);
              return { messageId: 'x' };
            }),
          { ...FAST, concurrency: 3 },
        ).pipe(Effect.forkScoped);
        const results = yield* queue.dispatchMany(
          Array.from({ length: 9 }, (_, i) => ({ payload: email(`${i}@example.com`) })),
        );
        yield* Effect.forEach(results, ({ id }) => awaitState(queue, id, JobState.COMPLETED), {
          concurrency: 'unbounded',
        });
        expect(yield* Ref.get(peak)).toBe(3);
      }),
    );

    test(
      'processes jobs in priority order',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* queue.dispatchMany([
          { payload: email('low'), options: { priority: 10 } },
          { payload: email('normal-1') },
          { payload: email('high'), options: { priority: 0 } },
          { payload: email('normal-2'), options: { priority: 5 } },
        ]);
        const order = yield* Ref.make<Array<string>>([]);
        yield* JobWorker.run(
          queue,
          ({ payload }) => Ref.update(order, (seen) => [...seen, payload.to]).pipe(Effect.as({ messageId: 'x' })),
          FAST,
        ).pipe(Effect.forkScoped);
        yield* Ref.get(order).pipe(
          Effect.repeat({ schedule: Schedule.spaced('20 millis'), until: (seen) => seen.length === 4 }),
          Effect.timeout('5 seconds'),
        );
        expect(yield* Ref.get(order)).toEqual(['normal-1', 'high', 'normal-2', 'low']);
      }),
    );

    test(
      'waits out a delayed job',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* JobWorker.run(queue, () => Effect.succeed({ messageId: 'x' }), FAST).pipe(Effect.forkScoped);
        const started = Date.now();
        const { id } = yield* queue.dispatch(email('a@example.com'), { delay: '300 millis' });
        expect((yield* queue.getJob(id)).pipe(Option.map((job) => job.state))).toEqual(Option.some(JobState.DELAYED));
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect((job.processedAt ?? 0) - job.createdAt).toBeGreaterThanOrEqual(290);
        expect(Date.now() - started).toBeLessThan(2_000);
      }),
    );

    test(
      'keeps a long job alive by renewing its lock',
      Effect.gen(function* () {
        const queue = makeQueue();
        const runs = yield* Ref.make(0);
        yield* JobWorker.run(
          queue,
          () =>
            Ref.update(runs, (n) => n + 1).pipe(
              Effect.andThen(Effect.sleep('800 millis')),
              Effect.as({ messageId: 'x' }),
            ),
          { ...FAST, lockDuration: '300 millis' },
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch(email('a@example.com'));
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(yield* Ref.get(runs)).toBe(1);
        expect(job.stalledCount).toBe(0);
      }),
    );

    test(
      'recovers a job abandoned by a crashed worker',
      Effect.gen(function* () {
        const queue = makeQueue();
        const backend = yield* QueueBackend;
        const { id } = yield* queue.dispatch(email('a@example.com'));
        // A worker that claims the job and dies without settling it.
        yield* backend.claim(queue.name, { token: 'crashed', lockMs: 100 });
        yield* JobWorker.run(queue, () => Effect.succeed({ messageId: 'recovered' }), FAST).pipe(Effect.forkScoped);
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job.stalledCount).toBe(1);
        expect(job.result).toEqual({ messageId: 'recovered' });
      }),
    );

    test(
      'fails an attempt that overruns the timeout and retries it',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 2 });
        yield* JobWorker.run(queue, () => Effect.never, { ...FAST, timeout: '100 millis' }).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch(email('a@example.com'));
        const job = yield* awaitState(queue, id, JobState.FAILED);
        expect(job.attemptsMade).toBe(2);
        expect(job.failedReason).toContain('timed out');
      }),
    );

    test(
      'starts a delayed job on time even while idle with a long block timeout',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* JobWorker.run(queue, () => Effect.succeed({ messageId: 'x' }), { blockTimeout: '10 seconds' }).pipe(
          Effect.forkScoped,
        );
        yield* Effect.sleep('200 millis');
        const started = Date.now();
        const { id } = yield* queue.dispatch(email('a@example.com'), { delay: '300 millis' });
        yield* awaitState(queue, id, JobState.COMPLETED);
        expect(Date.now() - started).toBeLessThan(1_500);
      }),
    );

    test(
      'reports progress',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* JobWorker.run(
          queue,
          ({ updateProgress }) => updateProgress({ percent: 50 }).pipe(Effect.as({ messageId: 'x' })),
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch(email('a@example.com'));
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job.progress).toEqual({ percent: 50 });
      }),
    );

    test(
      'holds claims to the rate limit',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* JobWorker.run(queue, () => Effect.succeed({ messageId: 'x' }), {
          ...FAST,
          concurrency: 5,
          limiter: { max: 2, duration: '500 millis' },
        }).pipe(Effect.forkScoped);
        const started = Date.now();
        const results = yield* queue.dispatchMany(
          Array.from({ length: 5 }, (_, i) => ({ payload: email(`${i}@example.com`) })),
        );
        yield* Effect.forEach(results, ({ id }) => awaitState(queue, id, JobState.COMPLETED), {
          concurrency: 'unbounded',
        });
        // 5 jobs at 2 per 500ms need at least three windows.
        expect(Date.now() - started).toBeGreaterThanOrEqual(950);
      }),
    );

    test(
      'does not process while the queue is paused',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* queue.pause();
        yield* JobWorker.run(queue, () => Effect.succeed({ messageId: 'x' }), FAST).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch(email('a@example.com'));
        yield* Effect.sleep('400 millis');
        expect((yield* queue.getJob(id)).pipe(Option.map((job) => job.state))).toEqual(Option.some(JobState.WAITING));
        yield* queue.resume();
        yield* awaitState(queue, id, JobState.COMPLETED);
      }),
    );

    test(
      'lets an in-flight job finish on graceful shutdown',
      Effect.gen(function* () {
        const queue = makeQueue();
        const scope = yield* Scope.make();
        yield* JobWorker.run(queue, () => Effect.sleep('300 millis').pipe(Effect.as({ messageId: 'finished' })), {
          ...FAST,
          shutdownTimeout: '5 seconds',
        }).pipe(Effect.forkIn(scope));
        const { id } = yield* queue.dispatch(email('a@example.com'));
        yield* awaitState(queue, id, JobState.ACTIVE);
        yield* Scope.close(scope, Exit.void);
        const job = yield* awaitState(queue, id, JobState.COMPLETED, '1 second');
        expect(job.result).toEqual({ messageId: 'finished' });
      }),
    );

    test(
      'puts a job back without spending an attempt when shutdown times out',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 1 });
        const scope = yield* Scope.make();
        yield* JobWorker.run(queue, () => Effect.never, { ...FAST, shutdownTimeout: '100 millis' }).pipe(
          Effect.forkIn(scope),
        );
        const { id } = yield* queue.dispatch(email('a@example.com'));
        yield* awaitState(queue, id, JobState.ACTIVE);
        const fiber = yield* Scope.close(scope, Exit.void).pipe(Effect.forkChild);
        yield* Fiber.join(fiber).pipe(Effect.timeout('2 seconds'));
        const job = yield* awaitState(queue, id, JobState.WAITING, '1 second');
        expect(job.attemptsMade).toBe(0);
        expect(job.attemptsStarted).toBe(1);
      }),
    );
  });
}

describe('JobWorker', () => {
  it('rejects invalid options before it starts', () => {
    const queue = makeQueue();
    const handler = () => Effect.succeed({ messageId: 'x' });
    expect(() => JobWorker.run(queue, handler, { lockDuration: -1 })).toThrow(RangeError);
    expect(() => JobWorker.run(queue, handler, { concurrency: 0 })).toThrow(RangeError);
    expect(() => JobWorker.run(queue, handler, { limiter: { max: 0, duration: '1 second' } })).toThrow(RangeError);
    expect(() => JobWorker.run(queue, handler, { blockTimeout: 'soon' as never })).toThrow(RangeError);
  });

  it('retries a settlement that fails transiently instead of running the handler again', async () => {
    let failuresLeft = 2;
    // The memory backend, except that `complete` fails twice before going through.
    const FlakyBackend = Layer.effect(
      QueueBackend,
      Effect.map(Effect.service(QueueBackend), (backend) => ({
        ...backend,
        complete: (name: string, options: Parameters<typeof backend.complete>[1]) =>
          failuresLeft-- > 0
            ? Effect.fail(new QueueBackendError({ message: 'connection reset' }))
            : backend.complete(name, options),
      })),
    ).pipe(Layer.provide(MemoryBackend.layer));
    await runTest(
      FlakyBackend,
      Effect.gen(function* () {
        const queue = makeQueue();
        const runs = yield* Ref.make(0);
        yield* JobWorker.run(
          queue,
          () => Ref.update(runs, (n) => n + 1).pipe(Effect.as({ messageId: 'x' })),
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch(email('a@example.com'));
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(yield* Ref.get(runs)).toBe(1);
        expect(job.stalledCount).toBe(0);
      }),
    );
  });
});
