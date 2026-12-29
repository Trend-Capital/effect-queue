import { describe, expect, it } from '@effect/vitest';
import { Deferred, Duration, Effect, Exit, Fiber, Option, Schema, Scope } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { LockLostError, QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import * as JobType from '../../src/job/job-type.definition.ts';
import { RateLimitedError, RetryLaterError, UnrecoverableError } from '../../src/job/job.error.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { JobDefaults } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { newJob } from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, awaitState, NO_JOBS } from '../support/job-test.util.ts';
import { timed, wrapBackend } from '../support/worker-test.util.ts';

class DeclinedError extends Schema.TaggedError<DeclinedError>()('DeclinedError', { code: Schema.String }) {}

function makeQueue(defaults: JobDefaults = {}) {
  return JobQueue.define({
    name: uniqueQueueName('lease'),
    payload: Schema.String,
    result: Schema.Int,
    error: DeclinedError,
    defaults: { attempts: 2, backoff: { type: 'fixed', delay: 60_000 }, ...defaults },
  });
}

type Queue = ReturnType<typeof makeQueue>;

const takeOne = (queue: Queue, options?: JobWorker.TakeOptions<string>) =>
  Effect.map(JobWorker.take(queue, options), Option.getOrThrow);

const jobOf = (queue: Queue, id: string) => Effect.map(queue.getJob(id), Option.getOrThrow);

for (const [backendName, layer] of Object.entries(ALL_BACKENDS)) {
  describe(`JobWorker.take on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
      it.live(title, () => runTest(layer, body), 20_000);
    }

    test(
      'takes jobs one by one until there is none, and completes them',
      Effect.gen(function* () {
        const queue = makeQueue();
        const ids = (yield* queue.dispatchMany([{ payload: 'a' }, { payload: 'b' }])).map(({ id }) => id);
        const taken: Array<string> = [];
        const step = Effect.scoped(
          Effect.gen(function* () {
            const lease = yield* JobWorker.take(queue);
            if (Option.isNone(lease)) {
              return false;
            }
            const { attempt, complete, id, maxAttempts, payload, updateProgress } = lease.value;
            taken.push(id);
            expect({ attempt, maxAttempts, payload }).toEqual({
              attempt: 1,
              maxAttempts: 2,
              payload: taken.length === 1 ? 'a' : 'b',
            });
            yield* updateProgress('halfway');
            expect((yield* jobOf(queue, id)).state).toBe(JobState.ACTIVE);
            expect(yield* complete(taken.length)).toBe(JobState.COMPLETED);
            return true;
          }),
        );
        yield* Effect.repeat(step, { while: (hadJob) => hadJob });
        expect(taken).toEqual(ids);
        expect(yield* jobOf(queue, ids[1] ?? '')).toMatchObject({ result: 2, progress: 'halfway' });
        expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, completed: 2 });
      }),
    );

    test(
      'fails a job by the rules for a handler that fails',
      Effect.gen(function* () {
        const queue = makeQueue();
        const error = new DeclinedError({ code: 'expired' });
        const { id } = yield* queue.dispatch('a');
        const first = yield* takeOne(queue, { backoff: ({ attempt }) => attempt * 5 });
        expect(yield* first.fail(error)).toBe(JobState.DELAYED);
        const second = yield* takeOne(queue, { waitFor: '5 seconds' });
        expect([second.id, second.attempt]).toEqual([id, 2]);
        expect(yield* second.fail(error)).toBe(JobState.FAILED);
        expect((yield* jobOf(queue, id)).error).toEqual(error);

        yield* queue.dispatch('b');
        const third = yield* takeOne(queue);
        expect(yield* third.fail(new UnrecoverableError({ message: 'no use' }))).toBe(JobState.FAILED);
        yield* queue.dispatch('c');
        const fourth = yield* takeOne(queue);
        expect(yield* fourth.fail(new RetryLaterError({ delay: '1 hour' }))).toBe(JobState.DELAYED);
        expect((yield* jobOf(queue, fourth.id)).attemptsMade).toBe(0);
      }),
    );

    test(
      'puts a job back, at once or for later, without counting the attempt',
      Effect.gen(function* () {
        const queue = makeQueue();
        const { id } = yield* queue.dispatch('a');
        const first = yield* takeOne(queue);
        expect(yield* first.release()).toBe(JobState.WAITING);
        const second = yield* takeOne(queue);
        expect(() => second.release({ delay: Number.NaN })).toThrow(RangeError);
        expect(yield* second.release({ delay: '1 hour', reason: 'closed today' })).toBe(JobState.DELAYED);
        expect(yield* jobOf(queue, id)).toMatchObject({ attemptsMade: 0, failedReason: 'closed today' });
        expect(yield* JobWorker.take(queue)).toEqual(Option.none());
      }),
    );

    test(
      'settles a job once',
      Effect.gen(function* () {
        const queue = makeQueue();
        const { id } = yield* queue.dispatch('a');
        const lease = yield* takeOne(queue);
        const states = yield* Effect.all(
          [lease.complete(1), Effect.flip(lease.complete(2)), Effect.flip(lease.release())],
          {
            concurrency: 'unbounded',
          },
        );
        expect(states).toEqual([
          JobState.COMPLETED,
          new LockLostError({ jobId: id }),
          new LockLostError({ jobId: id }),
        ]);
        expect((yield* jobOf(queue, id)).result).toBe(1);
      }),
    );

    test(
      'keeps the job when its result does not fit the schema',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* queue.dispatch('a');
        const lease = yield* takeOne(queue);
        expect((yield* Effect.flip(lease.complete(1.5)))._tag).toBe('SchemaError');
        expect(yield* lease.complete(1)).toBe(JobState.COMPLETED);
      }),
    );

    test(
      'puts the job back when the scope closes without a word, and counts a failure when it closes with one',
      Effect.gen(function* () {
        const queue = makeQueue();
        const { id } = yield* queue.dispatch('a');
        yield* Effect.scoped(takeOne(queue));
        expect(yield* jobOf(queue, id)).toMatchObject({ state: JobState.WAITING, attemptsMade: 0 });

        const isHeld = yield* Deferred.make<void>();
        const holder = yield* takeOne(queue).pipe(
          Effect.andThen(Deferred.succeed(isHeld, undefined)),
          Effect.andThen(Effect.never),
          Effect.scoped,
          Effect.forkChild,
        );
        yield* Deferred.await(isHeld);
        yield* Fiber.interrupt(holder);
        expect(yield* jobOf(queue, id)).toMatchObject({ state: JobState.WAITING, attemptsMade: 0 });

        const error = new DeclinedError({ code: 'expired' });
        expect(yield* Effect.exit(Effect.scoped(Effect.andThen(takeOne(queue), Effect.fail(error))))).toEqual(
          Exit.fail(error),
        );
        expect(yield* jobOf(queue, id)).toMatchObject({ state: JobState.DELAYED, attemptsMade: 1 });
      }),
    );

    test(
      'keeps the lock for as long as the job is held',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* queue.dispatch('a');
        const lease = yield* takeOne(queue, { lockDuration: '300 millis' });
        // Another taker sweeps every time, and would find the job if its lock had lapsed.
        for (let i = 0; i < 12; i++) {
          yield* Effect.sleep('100 millis');
          expect(yield* JobWorker.take(queue, { stalledInterval: 1 })).toEqual(Option.none());
        }
        expect(yield* lease.complete(1)).toBe(JobState.COMPLETED);
      }),
    );

    test(
      'says when the lock is lost, and leaves the job alone from then on',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* queue.dispatch('a');
        // It cannot renew its lock.
        const mute = yield* wrapBackend(() => ({
          extendLocks: () => Effect.fail(new QueueBackendError({ message: 'unreachable' })),
        }));
        const scope = yield* Scope.make();
        const lease = yield* takeOne(queue, { lockDuration: '200 millis', stalledInterval: '50 millis' }).pipe(
          Effect.provideService(QueueBackend, mute),
          Scope.provide(scope),
        );
        const [took, why] = yield* timed(lease.awaitRevoked);
        expect(why).toBe('lock-lost');
        expect(took).toBeLessThan(1_500);
        const next = yield* takeOne(queue, { waitFor: '5 seconds', stalledInterval: '50 millis' });
        expect(yield* Effect.flip(lease.complete(1))).toBeInstanceOf(LockLostError);
        yield* Scope.close(scope, Exit.fail('too bad'));
        expect((yield* jobOf(queue, next.id)).state).toBe(JobState.ACTIVE);
        expect(yield* next.complete(2)).toBe(JobState.COMPLETED);
      }),
    );

    test(
      'says when the job is to be cancelled, and cancels it however it is settled',
      Effect.gen(function* () {
        const queue = makeQueue();
        const { id } = yield* queue.dispatch('a');
        const scope = yield* Scope.make();
        const lease = yield* Scope.provide(takeOne(queue), scope);
        expect(yield* queue.cancel(id)).toBe('requested');
        const [took, why] = yield* timed(lease.awaitRevoked);
        expect(why).toBe('cancelled');
        expect(took).toBeLessThan(2_500);
        yield* Scope.close(scope, Exit.void);
        expect((yield* jobOf(queue, id)).state).toBe(JobState.CANCELLED);

        const other = yield* queue.dispatch('b');
        const second = yield* takeOne(queue);
        yield* queue.cancel(other.id);
        expect(yield* second.complete(1)).toBe(JobState.CANCELLED);
      }),
    );

    test(
      'waits for a job if it is told to, and no longer than that',
      Effect.gen(function* () {
        const queue = makeQueue();
        const [emptyTook, none] = yield* timed(JobWorker.take(queue, { waitFor: '300 millis' }));
        expect(none).toEqual(Option.none());
        expect(emptyTook).toBeGreaterThanOrEqual(290);
        expect(emptyTook).toBeLessThan(2_000);

        const waiting = yield* Effect.forkChild(timed(takeOne(queue, { waitFor: '15 seconds' })));
        yield* Effect.sleep('100 millis');
        yield* queue.dispatch('now');
        const [took, lease] = yield* Fiber.join(waiting);
        expect(took).toBeLessThan(3_000);
        yield* lease.complete(1);

        yield* queue.dispatch('soon', { delay: '300 millis' });
        const [dueTook, due] = yield* timed(takeOne(queue, { waitFor: '15 seconds' }));
        expect(due.payload).toBe('soon');
        expect(dueTook).toBeLessThan(3_000);
      }),
    );

    test(
      'waits its turn under a limiter',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* queue.dispatchMany([{ payload: 'a' }, { payload: 'b' }]);
        const limiter = { max: 1, duration: '500 millis' } as const;
        yield* takeOne(queue, { limiter });
        expect(yield* JobWorker.take(queue, { limiter })).toEqual(Option.none());
        expect((yield* takeOne(queue, { limiter, waitFor: '5 seconds' })).payload).toBe('b');
      }),
    );

    test(
      'waits for room under the limits of the queue',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* queue.setLimits({ concurrency: 1 });
        yield* queue.dispatchMany([{ payload: 'a' }, { payload: 'b' }, { payload: 'c' }]);
        const first = yield* takeOne(queue);
        expect(yield* JobWorker.take(queue)).toEqual(Option.none());
        const waiting = yield* Effect.forkChild(timed(takeOne(queue, { waitFor: '15 seconds' })));
        yield* Effect.sleep('200 millis');
        yield* first.fail(new RateLimitedError({ delay: '600 millis' }));
        const [took, second] = yield* Fiber.join(waiting);
        expect(second.attempt).toBe(1);
        expect(took).toBeGreaterThanOrEqual(700);
        expect(took).toBeLessThan(4_000);
      }),
    );

    test(
      'skips what cannot be worked on, after settling it as a worker does',
      Effect.gen(function* () {
        const queue = makeQueue();
        const backend = yield* QueueBackend;
        yield* backend.add(queue.name, [newJob('broken', { data: '{"not":"a string"}' })]);
        const { id } = yield* queue.dispatch('fine');
        const lease = yield* takeOne(queue);
        expect(lease.id).toBe(id);
        expect((yield* queue.getCounts()).failed).toBe(1);

        yield* lease.release();
        // It was started once before.
        expect(yield* JobWorker.take(queue, { maxAttemptsStarted: 1 })).toEqual(Option.none());
        expect((yield* queue.getCounts()).failed).toBe(2);
      }),
    );

    test(
      'recovers stalled jobs of a queue that nobody but takers looks after',
      Effect.gen(function* () {
        const queue = makeQueue();
        const { id } = yield* queue.dispatch('a');
        const backend = yield* QueueBackend;
        yield* backend.claim(queue.name, { token: 'gone', lockMs: 50 });
        yield* Effect.sleep('100 millis');
        const lease = yield* takeOne(queue, { waitFor: '5 seconds', stalledInterval: '100 millis' });
        expect([lease.id, lease.record.stalledCount]).toEqual([id, 1]);
      }),
    );

    test(
      'tells a waiting worker of the delayed job that only it was told of',
      Effect.gen(function* () {
        const queue = makeQueue();
        const waiting = yield* Effect.forkChild(JobWorker.take(queue, { waitFor: '30 seconds' }));
        yield* Effect.sleep('100 millis');
        const worker = yield* JobWorker.make(queue, () => Effect.succeed(1), { blockTimeout: '30 seconds' });
        yield* worker.awaitIdle;
        yield* Effect.sleep('100 millis');
        const { id } = yield* queue.dispatch('later', { delay: '600 millis' });
        yield* Effect.sleep('100 millis');
        yield* Fiber.interrupt(waiting);
        yield* awaitState(queue, id, JobState.COMPLETED, '3 seconds');
      }),
    );
  });
}

describe('JobWorker.take', () => {
  function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>, timeout = 20_000) {
    it.live(title, () => runTest(MemoryBackend.layer, body), timeout);
  }

  test(
    'puts back the job of a claim that is answered after the taker was interrupted',
    Effect.gen(function* () {
      const queue = makeQueue();
      const { id } = yield* queue.dispatch('a');
      const isAsked = yield* Deferred.make<void>();
      const mayAnswer = yield* Deferred.make<void>();
      const slow = yield* wrapBackend(({ claim }) => ({
        claim: (name, options) =>
          Effect.tap(claim(name, options), () =>
            Effect.andThen(Deferred.succeed(isAsked, undefined), Deferred.await(mayAnswer)),
          ),
      }));
      const taker = yield* takeOne(queue).pipe(
        Effect.provideService(QueueBackend, slow),
        Effect.scoped,
        Effect.forkChild,
      );
      yield* Deferred.await(isAsked);
      const interruption = yield* Effect.forkChild(Fiber.interrupt(taker));
      yield* Effect.sleep('30 millis');
      yield* Deferred.succeed(mayAnswer, undefined);
      yield* Fiber.join(interruption);
      expect(yield* jobOf(queue, id)).toMatchObject({ state: JobState.WAITING, attemptsMade: 0 });
    }),
  );

  test(
    'still holds a job that the store could not settle, and learns that it had',
    Effect.gen(function* () {
      const queue = makeQueue();
      let isDown = true;
      const flaky = yield* wrapBackend(({ complete }) => ({
        // Does as asked, but its answers are lost.
        complete: (name, options) =>
          Effect.flatMap(Effect.exit(complete(name, options)), (exit) =>
            isDown ? Effect.fail(new QueueBackendError({ message: 'no answer' })) : exit,
          ),
      }));
      yield* queue.dispatch('a');
      const lease = yield* Effect.provideService(takeOne(queue), QueueBackend, flaky);
      expect((yield* Effect.flip(lease.complete(1)))._tag).toBe('QueueBackendError');
      isDown = false;
      expect(yield* lease.complete(1)).toBe(JobState.COMPLETED);
    }),
  );

  test(
    'does not hold up the scope for long when the store is silent',
    Effect.gen(function* () {
      const queue = makeQueue();
      yield* queue.dispatch('a');
      const silent = yield* wrapBackend(() => ({ retry: () => Effect.never }));
      const [took] = yield* timed(Effect.scoped(Effect.provideService(takeOne(queue), QueueBackend, silent)));
      expect(took).toBeGreaterThan(4_000);
      expect(took).toBeLessThan(7_000);
    }),
  );

  test(
    'stops looking after a job once it is settled, however long the scope stays open',
    Effect.gen(function* () {
      const queue = makeQueue();
      let renewals = 0;
      const counting = yield* wrapBackend(({ extendLocks }) => ({
        extendLocks: (...args) =>
          Effect.andThen(
            Effect.sync(() => renewals++),
            extendLocks(...args),
          ),
      }));
      const scope = yield* Scope.make();
      const before = finalizersOf(scope);
      for (let i = 0; i < 20; i++) {
        yield* queue.dispatch('a');
        const lease = yield* takeOne(queue, { lockDuration: '60 millis' }).pipe(
          Effect.provideService(QueueBackend, counting),
          Scope.provide(scope),
        );
        yield* lease.complete(1);
      }
      expect(finalizersOf(scope)).toBe(before);
      const soFar = renewals;
      yield* Effect.sleep('100 millis');
      expect(renewals).toBe(soFar);
    }),
  );

  test(
    'takes the jobs of a group with their name',
    Effect.gen(function* () {
      const Welcome = JobType.define({ name: 'welcome', payload: Schema.String, result: Schema.Int });
      const Count = JobType.define({ name: 'count', payload: Schema.Int, error: DeclinedError });
      const group = JobQueue.group({ name: uniqueQueueName('lease-group'), jobs: [Welcome, Count] });
      const takeNext = Effect.map(JobWorker.takeGroup(group), Option.getOrThrow);
      const welcome = yield* group.dispatch(Welcome, 'ada');
      const count = yield* group.dispatch(Count, 3, { attempts: 1 });
      const first = yield* takeNext;
      if (first.name === 'welcome') {
        expect(first.payload.toUpperCase()).toBe('ADA');
        yield* first.complete(7);
      }
      expect(Option.getOrThrow(yield* group.getJob(welcome.id))).toMatchObject({ name: 'welcome', result: 7 });
      const second = yield* takeNext;
      expect([second.name, second.payload]).toEqual(['count', 3]);
      const error = new DeclinedError({ code: 'odd' });
      expect(yield* second.fail(error)).toBe(JobState.FAILED);
      expect(Option.getOrThrow(yield* group.getJob(count.id))).toMatchObject({ name: 'count', error });
    }),
  );

  test(
    'rejects options that make no sense',
    Effect.sync(() => {
      const queue = makeQueue();
      expect(() => JobWorker.take(queue, { waitFor: -1 })).toThrow(RangeError);
      expect(() => JobWorker.take(queue, { waitFor: Duration.infinity })).toThrow(RangeError);
      expect(() => JobWorker.take(queue, { lockDuration: 0 })).toThrow(RangeError);
    }),
  );
});

/** How much a scope has yet to clean up. */
function finalizersOf(scope: Scope.Closeable): number {
  if (scope.state._tag !== 'Open') {
    return 0;
  }
  return scope.state.finalizers?.size ?? (scope.state.finalizer === undefined ? 0 : 1);
}
