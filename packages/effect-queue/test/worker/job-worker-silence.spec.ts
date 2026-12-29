import { PgClient } from '@effect/sql-pg';
import { describe, expect, it } from '@effect/vitest';
import { Cause, Deferred, Effect, Exit, Layer, Logger, Option, Redacted, Schema, Scope } from 'effect';
import { TestClock } from 'effect/testing';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';
import { QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import * as RedisBackend from '../../src/backend/redis.backend.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import type { JobWorkerOptions } from '../../src/worker/job.worker.ts';
import { cutProxy } from '../support/cut-proxy.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { awaitState, eventually, FAST } from '../support/job-test.util.ts';
import { POSTGRES_URL } from '../support/postgres.util.ts';
import { hasOneRedis, REDIS_CLIENTS, REDIS_URL } from '../support/redis.util.ts';
import { silentProxy } from '../support/silent-proxy.util.ts';
import { timed, wrapBackend } from '../support/worker-test.util.ts';

const postgresAt = (url: string) =>
  PostgresBackend.layer().pipe(Layer.provide(PgClient.layer({ url: Redacted.make(url) })));

/** Each networked backend, at a URL of the test's choosing. */
const NETWORKED: Record<
  string,
  { readonly url: string; readonly at: (url: string) => Layer.Layer<QueueBackend, unknown> }
> = {
  ...Object.fromEntries(
    Object.entries(REDIS_CLIENTS).map(([name, client]) => [
      name,
      { url: REDIS_URL, at: (url: string) => RedisBackend.layer().pipe(Layer.provide(client(url))) },
    ]),
  ),
  postgres: {
    url: POSTGRES_URL,
    at: postgresAt,
  },
};

function makeQueue() {
  return JobQueue.define({ name: uniqueQueueName('task-run'), payload: Schema.String, result: Schema.String });
}

/** Collects the messages logged by what it is provided to. */
function makeLog() {
  const messages: Array<string> = [];
  const layer = Logger.layer([Logger.make(({ message }) => messages.push(String(message)))]);
  return { messages, layer };
}

function until(isDone: () => boolean, timeout: `${number} seconds` = '5 seconds') {
  return eventually(Effect.sync(isDone), (done) => done, timeout);
}

for (const [backendName, { at, url }] of Object.entries(NETWORKED)) {
  // They go through a proxy to one server.
  describe.skipIf(!hasOneRedis && backendName !== 'postgres')(`JobWorker with a silent store on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>, timeout = 40_000) {
      it.live(title, () => runTest(at(url), body), timeout);
    }

    /** A worker whose connections can go silent. The test body's own backend does not go through the proxy. */
    const startCutOffWorker = (
      queue: ReturnType<typeof makeQueue>,
      handler: () => Effect.Effect<string>,
      options: JobWorkerOptions,
    ) =>
      Effect.gen(function* () {
        const proxy = yield* silentProxy(url);
        const backend = yield* Layer.build(at(proxy.url));
        const log = makeLog();
        const scope = yield* Scope.fork(yield* Effect.scope);
        yield* JobWorker.run(queue, handler, { ...FAST, ...options }).pipe(
          Effect.provide(backend),
          Effect.provide(log.layer),
          Effect.forkIn(scope),
        );
        return { proxy, messages: log.messages, stop: Scope.close(scope, Exit.void) };
      });

    test(
      'interrupts a handler when its lock must have lapsed, though the store never says so',
      Effect.gen(function* () {
        const queue = makeQueue();
        let interruptedAt: number | undefined;
        // The store has the job as active before the worker has the answer, which must not be lost.
        let isRunning = false;
        const cutOff = yield* startCutOffWorker(
          queue,
          () =>
            Effect.andThen(
              Effect.sync(() => {
                isRunning = true;
              }),
              Effect.never,
            ).pipe(
              Effect.onInterrupt(() =>
                Effect.sync(() => {
                  interruptedAt = Date.now();
                }),
              ),
            ),
          { lockDuration: '1 second', shutdownTimeout: 0 },
        );
        const { id } = yield* queue.dispatch('a');
        yield* until(() => isRunning);
        cutOff.proxy.silence();

        let takenOverAt: number | undefined;
        yield* JobWorker.run(
          queue,
          () =>
            Effect.sync(() => {
              takenOverAt = Date.now();
              return 'taken over';
            }),
          FAST,
        ).pipe(Effect.forkScoped);
        expect((yield* awaitState(queue, id, JobState.COMPLETED)).result).toBe('taken over');
        yield* until(() => interruptedAt !== undefined, '1 seconds');
        // The store's lock starts later than the worker's count of it. The margin is for the two timers.
        expect((interruptedAt ?? Infinity) - (takenOverAt ?? 0)).toBeLessThan(300);
        // Lets the worker stop at once.
        cutOff.proxy.restore();
      }),
    );

    test(
      'carries on after a silence shorter than the lock',
      Effect.gen(function* () {
        const queue = makeQueue();
        let runs = 0;
        const cutOff = yield* startCutOffWorker(
          queue,
          () => Effect.sync(() => runs++).pipe(Effect.andThen(Effect.sleep('4 seconds')), Effect.as('done')),
          { lockDuration: '3 seconds' },
        );
        const { id } = yield* queue.dispatch('a');
        yield* until(() => runs === 1);
        // Covers a renewal, which is answered once the silence is over.
        cutOff.proxy.silence();
        yield* Effect.sleep('1300 millis');
        cutOff.proxy.restore();
        const job = yield* awaitState(queue, id, JobState.COMPLETED, '8 seconds');
        expect(job.result).toBe('done');
        expect(job.stalledCount).toBe(0);
        expect(runs).toBe(1);
      }),
    );

    test(
      'shuts down in bounded time when the store never answers, and says what it left behind',
      Effect.gen(function* () {
        const queue = makeQueue();
        let isRunning = false;
        const cutOff = yield* startCutOffWorker(
          queue,
          () =>
            Effect.suspend(() => {
              isRunning = true;
              return Effect.never;
            }),
          { concurrency: 2, shutdownTimeout: 0 },
        );
        const { id } = yield* queue.dispatch('a');
        // Not for the job to be active in the store: the worker may not have the answer to its claim by then.
        yield* until(() => isRunning);
        cutOff.proxy.silence();
        // Long enough for the worker's idle slot to be waiting for the store, on Redis for the end of a `BLPOP`.
        yield* Effect.sleep('300 millis');
        const [elapsed] = yield* timed(cutOff.stop);
        // 5 seconds for the store to answer; on Postgres, up to 5 more in the client, for its `UNLISTEN`.
        expect(elapsed).toBeLessThan(14_000);
        expect(cutOff.messages.join('\n')).toContain('Shutting down without an answer from the store on settling');
        // Its lock of 30 seconds still holds. The stalled sweep takes it from there.
        expect(Option.getOrThrow(yield* queue.getJob(id)).state).toBe(JobState.ACTIVE);
      }),
    );
  });
}

describe('JobWorker with a slow or silent store', () => {
  function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>, timeout = 20_000) {
    it.live(title, () => runTest(MemoryBackend.layer, body), timeout);
  }

  test(
    'sends the next renewal when one is never answered',
    Effect.gen(function* () {
      const queue = makeQueue();
      let renewals = 0;
      const flaky = yield* wrapBackend((backend) => ({
        extendLocks: (name, locks, lockMs) =>
          Effect.suspend(() =>
            locks.length > 0 && ++renewals === 1 ? Effect.never : backend.extendLocks(name, locks, lockMs),
          ),
      }));
      yield* JobWorker.run(queue, () => Effect.as(Effect.sleep('1500 millis'), 'done'), {
        ...FAST,
        lockDuration: '600 millis',
      }).pipe(Effect.provideService(QueueBackend, flaky), Effect.forkScoped);
      const { id } = yield* queue.dispatch('a');
      const job = yield* awaitState(queue, id, JobState.COMPLETED);
      expect(job.stalledCount).toBe(0);
      expect(job.attemptsStarted).toBe(1);
    }),
  );

  test(
    'starts the next job without waiting for the store to confirm the last, but only one per slot',
    Effect.gen(function* () {
      const queue = makeQueue();
      const started: Array<string> = [];
      const answers = yield* Deferred.make<void>();
      const slow = yield* wrapBackend((backend) => ({
        complete: (name, options) => Effect.andThen(Deferred.await(answers), backend.complete(name, options)),
      }));
      yield* JobWorker.run(queue, (job) => Effect.sync(() => `${started.push(job.payload)}`), FAST).pipe(
        Effect.provideService(QueueBackend, slow),
        Effect.forkScoped,
      );
      const jobs = yield* queue.dispatchMany(['a', 'b', 'c', 'd'].map((payload) => ({ payload })));
      yield* until(() => started.length === 2);
      yield* Effect.sleep('300 millis');
      expect(started).toEqual(['a', 'b']);
      yield* Deferred.succeed(answers, undefined);
      for (const { id } of jobs) {
        expect((yield* awaitState(queue, id, JobState.COMPLETED)).attemptsStarted).toBe(1);
      }
      expect(started).toEqual(['a', 'b', 'c', 'd']);
    }),
  );

  test(
    'keeps the slot of a job that failed until the store has it',
    Effect.gen(function* () {
      const queue = makeQueue();
      const started: Array<string> = [];
      const answers = yield* Deferred.make<void>();
      const slow = yield* wrapBackend((backend) => ({
        retry: (name, options) => Effect.andThen(Deferred.await(answers), backend.retry(name, options)),
        fail: (name, options) => Effect.andThen(Deferred.await(answers), backend.fail(name, options)),
      }));
      yield* JobWorker.run(
        queue,
        (job) => {
          started.push(job.payload);
          return Effect.fail(new Error('broken'));
        },
        FAST,
      ).pipe(Effect.provideService(QueueBackend, slow), Effect.forkScoped);
      yield* queue.dispatchMany([{ payload: 'a' }, { payload: 'b' }]);
      yield* until(() => started.length === 1);
      yield* Effect.sleep('300 millis');
      expect(started).toEqual(['a']);
      yield* Deferred.succeed(answers, undefined);
      yield* until(() => started.includes('b'));
    }),
  );

  test(
    'stops at once when its first job is what stops it, before the store is done answering',
    Effect.gen(function* () {
      const queue = makeQueue();
      const stop = yield* Deferred.make<void>();
      yield* queue.dispatch('a');
      const scope = yield* Scope.make();
      // The memory store answers without a pause, so the job runs, and closes the scope, while the worker still starts.
      const [elapsed] = yield* timed(
        Effect.gen(function* () {
          yield* JobWorker.run(queue, () => Effect.as(Deferred.succeed(stop, undefined), 'done'), {
            blockTimeout: '100 millis',
          }).pipe(Effect.forkIn(scope));
          yield* Deferred.await(stop);
          yield* Scope.close(scope, Exit.void);
        }),
      );
      expect(elapsed).toBeLessThan(5_000);
    }),
  );

  test(
    'waits in a shutdown for a completion that is still to be confirmed',
    Effect.gen(function* () {
      const queue = makeQueue();
      let isSettling = false;
      const slow = yield* wrapBackend((backend) => ({
        complete: (name, options) =>
          Effect.suspend(() => {
            isSettling = true;
            return Effect.andThen(Effect.sleep('400 millis'), backend.complete(name, options));
          }),
      }));
      const { id } = yield* queue.dispatch('a');
      const scope = yield* Scope.make();
      yield* JobWorker.run(queue, () => Effect.succeed('done'), FAST).pipe(
        Effect.provideService(QueueBackend, slow),
        Effect.forkIn(scope),
      );
      yield* until(() => isSettling);
      yield* Scope.close(scope, Exit.void);
      expect(Option.getOrThrow(yield* queue.getJob(id)).state).toBe(JobState.COMPLETED);
    }),
  );

  test(
    'gives up a settlement that is never answered once the lock has lapsed, and frees its slot',
    Effect.gen(function* () {
      const queue = makeQueue();
      let settlements = 0;
      const silent = yield* wrapBackend((backend) => ({
        extendLocks: () => Effect.never,
        complete: (name, options) =>
          Effect.suspend(() => (++settlements === 1 ? Effect.never : backend.complete(name, options))),
      }));
      yield* JobWorker.run(queue, (job) => Effect.succeed(`run ${job.record.attemptsStarted}`), {
        ...FAST,
        lockDuration: '400 millis',
      }).pipe(Effect.provideService(QueueBackend, silent), Effect.forkScoped);
      const { id } = yield* queue.dispatch('a');
      // The second run, or a later one: no lock is renewed here, so a slow machine can lose another.
      expect((yield* awaitState(queue, id, JobState.COMPLETED)).result).toMatch(/^run [2-9]$/);
    }),
  );

  test(
    'runs a job whose claim reached the store later than the lock lasts',
    Effect.gen(function* () {
      const queue = makeQueue();
      let interrupted = 0;
      const slow = yield* wrapBackend((backend) => ({
        claim: (name, options) => Effect.andThen(Effect.sleep('500 millis'), backend.claim(name, options)),
      }));
      const { id } = yield* queue.dispatch('a');
      yield* JobWorker.run(
        queue,
        () =>
          Effect.sleep('600 millis').pipe(
            Effect.onInterrupt(() => Effect.sync(() => interrupted++)),
            Effect.as('done'),
          ),
        { ...FAST, lockDuration: '400 millis' },
      ).pipe(Effect.provideService(QueueBackend, slow), Effect.forkScoped);
      const job = yield* awaitState(queue, id, JobState.COMPLETED);
      expect(job.stalledCount).toBe(0);
      expect(interrupted).toBe(0);
    }),
  );

  test(
    'claims on when the renewal after a slow claim gets no answer, and starts no job whose lock has lapsed',
    Effect.gen(function* () {
      const queue = makeQueue();
      const runs: Array<number> = [];
      let renewals = 0;
      const silent = yield* wrapBackend((backend) => ({
        claim: (name, options) =>
          Effect.tap(backend.claim(name, options), () => Effect.sleep(runs.length > 0 ? 0 : 250)),
        extendLocks: (name, locks, lockMs) =>
          Effect.suspend(() =>
            locks.length > 0 && ++renewals === 1 ? Effect.never : backend.extendLocks(name, locks, lockMs),
          ),
      }));
      const { id } = yield* queue.dispatch('a');
      yield* JobWorker.run(
        queue,
        ({ record }) => {
          runs.push(record.attemptsStarted);
          return Effect.succeed('done');
        },
        { ...FAST, lockDuration: '600 millis' },
      ).pipe(Effect.provideService(QueueBackend, silent), Effect.forkScoped);
      yield* awaitState(queue, id, JobState.COMPLETED, '15 seconds');
      expect(runs).toEqual([2]);
    }),
  );

  test(
    'does not start a job whose lock has lapsed if the renewal after the slow claim fails',
    Effect.gen(function* () {
      const queue = makeQueue();
      const runs: Array<number> = [];
      let claims = 0;
      let renewals = 0;
      const failing = yield* wrapBackend((backend) => ({
        claim: (name, options) =>
          Effect.tap(backend.claim(name, options), () => Effect.sleep(++claims === 1 ? '600 millis' : 0)),
        extendLocks: (name, locks, lockMs) =>
          Effect.suspend(() =>
            locks.length > 0 && ++renewals === 1
              ? Effect.fail(new QueueBackendError({ message: 'no answer' }))
              : backend.extendLocks(name, locks, lockMs),
          ),
      }));
      const { id } = yield* queue.dispatch('a');
      yield* JobWorker.run(
        queue,
        ({ record }) => {
          runs.push(record.attemptsStarted);
          return Effect.succeed('done');
        },
        { ...FAST, lockDuration: '400 millis' },
      ).pipe(Effect.provideService(QueueBackend, failing), Effect.forkScoped);
      yield* awaitState(queue, id, JobState.COMPLETED);
      expect(runs).toEqual([2]);
    }),
  );

  test(
    'sends a completion again that gets no answer while the renewals of its lock do',
    Effect.gen(function* () {
      const queue = makeQueue();
      const settled: Array<string> = [];
      let completions = 0;
      const silent = yield* wrapBackend((backend) => ({
        // Lost on its way to the store, which therefore renews the lock of the job.
        complete: (name, options) =>
          Effect.suspend(() => (++completions === 1 ? Effect.never : backend.complete(name, options))),
      }));
      yield* JobWorker.run(queue, ({ payload }) => Effect.succeed(payload), {
        ...FAST,
        lockDuration: '400 millis',
        onSettled: ({ payload, record }, state) => settled.push(`${payload} ${record.attemptsStarted} ${state}`),
      }).pipe(Effect.provideService(QueueBackend, silent), Effect.forkScoped);
      const jobs = yield* queue.dispatchMany(['a', 'b', 'c'].map((payload) => ({ payload })));
      for (const { id } of jobs) {
        expect((yield* awaitState(queue, id, JobState.COMPLETED, '12 seconds')).attemptsStarted).toBe(1);
      }
      yield* until(() => settled.length === 3);
      expect(settled.toSorted()).toEqual(['a 1 completed', 'b 1 completed', 'c 1 completed']);
    }),
  );

  test(
    'gives up a completion without an answer though the id of its job is in use again',
    Effect.gen(function* () {
      const queue = makeQueue();
      let completions = 0;
      const silent = yield* wrapBackend((backend) => ({
        complete: (name, options) =>
          Effect.suspend(() =>
            ++completions === 1
              ? Effect.andThen(backend.complete(name, options), Effect.never)
              : backend.complete(name, options),
          ),
      }));
      const worker = yield* JobWorker.make(queue, () => Effect.succeed('done'), {
        ...FAST,
        lockDuration: '400 millis',
      }).pipe(Effect.provideService(QueueBackend, silent));
      yield* queue.dispatch('first', { jobId: 'same', removeOnComplete: true });
      yield* until(() => completions === 1);
      yield* queue.dispatch('second', { jobId: 'same' });
      yield* awaitState(queue, 'same', JobState.COMPLETED);
      yield* Effect.timeout(worker.awaitIdle, '12 seconds');
    }),
  );

  describe('with several claims under way', () => {
    const JOBS = 60;

    /** A worker whose third, fourth and fifth claims reach the store and get no answer. */
    const startLosing = (
      body: (worker: JobWorker.JobWorker, seen: { claims: number }) => Effect.Effect<void, unknown>,
    ) =>
      Effect.gen(function* () {
        const queue = makeQueue();
        const seen = { claims: 0 };
        let running = 0;
        let most = 0;
        const losing = yield* wrapBackend((backend) => ({
          claim: (name, options) =>
            Effect.suspend(() => {
              const isLost = ++seen.claims >= 3 && seen.claims <= 5;
              // Slow enough for the slots to get free one by one meanwhile.
              const claim = Effect.andThen(Effect.sleep('15 millis'), backend.claim(name, options));
              return isLost ? Effect.andThen(claim, Effect.never) : claim;
            }),
        }));
        const jobs = yield* queue.dispatchMany(Array.from({ length: JOBS }, (_, i) => ({ payload: String(i) })));
        const scope = yield* Scope.fork(yield* Effect.scope);
        const worker = yield* JobWorker.make(
          queue,
          ({ payload }) =>
            Effect.acquireUseRelease(
              Effect.sync(() => {
                most = Math.max(most, ++running);
              }),
              () => Effect.as(Effect.sleep(5 + (Number(payload) % 7) * 5), 'done'),
              () => Effect.sync(() => running--),
            ),
          { ...FAST, concurrency: 8, lockDuration: '1 second', shutdownTimeout: '1 second' },
        ).pipe(Effect.provideService(QueueBackend, losing), Scope.provide(scope));
        yield* until(() => seen.claims >= 5);
        yield* body(worker, seen);
        expect(most).toBeLessThanOrEqual(8);
        return { queue, jobs, scope, worker };
      });

    test(
      'runs every job once their answers are given up',
      Effect.gen(function* () {
        const { jobs, queue, worker } = yield* startLosing(() => Effect.void);
        for (const { id } of jobs) {
          expect((yield* awaitState(queue, id, JobState.COMPLETED, '15 seconds')).stalledCount).toBeLessThanOrEqual(1);
        }
        yield* Effect.timeout(worker.awaitIdle, '10 seconds');
        expect((yield* worker.state).active).toBe(0);
      }),
      30_000,
    );

    test(
      'ends a pause once their answers are given up, and goes on with a changed concurrency',
      Effect.gen(function* () {
        const { jobs, queue, worker } = yield* startLosing((running, seen) =>
          Effect.gen(function* () {
            yield* running.setConcurrency(3);
            yield* Effect.timeout(running.pause, '10 seconds');
            const { claims } = seen;
            yield* Effect.sleep('300 millis');
            expect(seen.claims).toBe(claims);
            expect((yield* running.state).active).toBe(0);
            yield* running.resume;
          }),
        );
        for (const { id } of jobs) {
          yield* awaitState(queue, id, JobState.COMPLETED, '15 seconds');
        }
        yield* Effect.timeout(worker.awaitIdle, '10 seconds');
      }),
      40_000,
    );

    test(
      'stops in bounded time, and leaves the jobs to others',
      Effect.gen(function* () {
        const { jobs, queue, scope } = yield* startLosing(() => Effect.void);
        const [elapsed] = yield* timed(Scope.close(scope, Exit.void));
        expect(elapsed).toBeLessThan(9_000);
        yield* JobWorker.make(queue, () => Effect.succeed('done'), { ...FAST, concurrency: 8 });
        for (const { id } of jobs) {
          yield* awaitState(queue, id, JobState.COMPLETED);
        }
      }),
      30_000,
    );
  });

  test(
    'waits for work anew when the store does not let it wait, as a worker and as a taker',
    Effect.gen(function* () {
      const queue = makeQueue();
      let waiters = 0;
      const silent = yield* wrapBackend((backend) => ({
        waiter: (name) => Effect.suspend(() => (++waiters === 1 ? Effect.never : backend.waiter(name))),
      }));
      const [elapsed, taken] = yield* timed(
        Effect.exit(JobWorker.take(queue, { waitFor: '1 second' })).pipe(Effect.provideService(QueueBackend, silent)),
      );
      expect(Exit.isFailure(taken)).toBe(true);
      expect(elapsed).toBeLessThan(7_000);
      waiters = 0;
      yield* JobWorker.make(queue, () => Effect.succeed('done'), FAST).pipe(
        Effect.provideService(QueueBackend, silent),
      );
      yield* until(() => waiters === 1);
      const { id } = yield* queue.dispatch('a');
      yield* awaitState(queue, id, JobState.COMPLETED, '10 seconds');
    }),
    30_000,
  );

  test(
    'claims again when a claim gets no answer, and puts back what that one got if it is answered after all',
    Effect.gen(function* () {
      const queue = makeQueue();
      let claims = 0;
      const late = yield* wrapBackend((backend) => ({
        claim: (name, options) =>
          Effect.suspend(() =>
            // The second is lost for good, with a slot, and the first only slow.
            ++claims > 2
              ? backend.claim(name, options)
              : claims === 2
                ? Effect.never
                : Effect.andThen(Effect.sleep('7 seconds'), backend.claim(name, options)),
          ),
      }));
      const log = makeLog();
      const { id } = yield* queue.dispatch('held', { delay: '6500 millis' });
      yield* JobWorker.run(queue, () => Effect.succeed('done'), { ...FAST, lockDuration: '1 second' }).pipe(
        Effect.provideService(QueueBackend, late),
        Effect.provide(log.layer),
        Effect.forkScoped,
      );
      const job = yield* awaitState(queue, id, JobState.COMPLETED, '20 seconds');
      expect(claims).toBeGreaterThan(2);
      expect(job).toMatchObject({ attemptsStarted: 2, attemptsMade: 1, stalledCount: 0 });
      expect(log.messages.filter((message) => message.startsWith('Failed to claim'))).toHaveLength(1);
    }),
    30_000,
  );

  it.live(
    'works on over another connection to Postgres when those it has never answer again',
    () =>
      runTest(
        postgresAt(POSTGRES_URL),
        Effect.gen(function* () {
          const queue = makeQueue();
          const proxy = yield* cutProxy(POSTGRES_URL);
          const store = yield* Layer.build(postgresAt(proxy.url));
          // Closing the pool waits for a silent `COMMIT`, which nothing can interrupt, until the connection closes.
          yield* Effect.addFinalizer(() => Effect.sync(proxy.cut));
          const scope = yield* Scope.make();
          yield* JobWorker.run(queue, () => Effect.succeed('done'), { ...FAST, lockDuration: '1 second' }).pipe(
            Effect.provide(store),
            Effect.forkIn(scope),
          );
          const first = yield* queue.dispatch('a');
          yield* awaitState(queue, first.id, JobState.COMPLETED);
          proxy.freeze('all');
          const second = yield* queue.dispatch('b');
          yield* awaitState(queue, second.id, JobState.COMPLETED, '50 seconds');
          // The worker itself stops although some of its connections are still silent.
          yield* Scope.close(scope, Exit.void).pipe(Effect.timeout('20 seconds'));
        }),
      ),
    80_000,
  );

  test(
    'waits for the answer to a renewal that the process was too busy to read before it gives the lock up',
    Effect.gen(function* () {
      const queue = makeQueue();
      let renewals = 0;
      const heldUp = yield* wrapBackend((backend) => ({
        extendLocks: (name, locks, lockMs) =>
          Effect.suspend(() => {
            const renewal = backend.extendLocks(name, locks, lockMs);
            // The second renewal reaches the store, then nothing runs until the lock would have lapsed without it.
            // Node runs the timers that are due by then before it reads the answer.
            return locks.length === 0 || ++renewals !== 2
              ? renewal
              : renewal.pipe(
                  Effect.tap(() => Effect.sync(() => Bun.sleepSync(1100))),
                  Effect.tap(() => Effect.sleep('20 millis')),
                );
          }),
      }));
      yield* JobWorker.run(queue, () => Effect.as(Effect.sleep('2500 millis'), 'done'), {
        ...FAST,
        lockDuration: '1500 millis',
      }).pipe(Effect.provideService(QueueBackend, heldUp), Effect.forkScoped);
      const { id } = yield* queue.dispatch('a');
      const job = yield* awaitState(queue, id, JobState.COMPLETED);
      expect(renewals).toBeGreaterThan(2);
      expect(job.attemptsStarted).toBe(1);
    }),
  );

  test(
    'puts back the job of a claim that is answered after the shutdown began',
    Effect.gen(function* () {
      const queue = makeQueue();
      let isClaiming = false;
      const slow = yield* wrapBackend((backend) => ({
        claim: (name, options) =>
          Effect.sync(() => {
            isClaiming = true;
          }).pipe(Effect.andThen(Effect.sleep('500 millis')), Effect.andThen(backend.claim(name, options))),
      }));
      const { id } = yield* queue.dispatch('a');
      const scope = yield* Scope.make();
      yield* JobWorker.run(queue, () => Effect.never, { ...FAST, shutdownTimeout: 0 }).pipe(
        Effect.provideService(QueueBackend, slow),
        Effect.forkIn(scope),
      );
      yield* until(() => isClaiming);
      yield* Scope.close(scope, Exit.void);
      const job = Option.getOrThrow(yield* queue.getJob(id));
      expect(job.attemptsStarted).toBe(1);
      expect(job.state).toBe(JobState.WAITING);
      expect(job.attemptsMade).toBe(0);
    }),
  );

  test(
    'shuts down in bounded time while a claim is never answered',
    Effect.gen(function* () {
      const queue = makeQueue();
      const log = makeLog();
      let isClaiming = false;
      const silent = yield* wrapBackend(() => ({
        claim: () =>
          Effect.suspend(() => {
            isClaiming = true;
            return Effect.never;
          }),
      }));
      const scope = yield* Scope.make();
      yield* JobWorker.run(queue, () => Effect.never, { ...FAST, shutdownTimeout: 0 }).pipe(
        Effect.provideService(QueueBackend, silent),
        Effect.provide(log.layer),
        Effect.forkIn(scope),
      );
      yield* until(() => isClaiming);
      const [elapsed] = yield* timed(Scope.close(scope, Exit.void));
      expect(elapsed).toBeLessThan(8_000);
      expect(log.messages.join('\n')).toContain('Shutting down without an answer from the store on a claim');
    }),
  );

  test(
    'keeps the lock of a job that takes longer than its lock to clean up in a shutdown',
    Effect.gen(function* () {
      const queue = makeQueue();
      const events: Array<string> = [];
      const scope = yield* Scope.make();
      yield* JobWorker.run(
        queue,
        () =>
          Effect.never.pipe(
            Effect.onInterrupt(() =>
              Effect.sleep('1 second').pipe(Effect.andThen(Effect.sync(() => events.push('cleaned up')))),
            ),
          ),
        { ...FAST, lockDuration: '300 millis', shutdownTimeout: 0 },
      ).pipe(Effect.forkIn(scope));
      const { id } = yield* queue.dispatch('a');
      yield* awaitState(queue, id, JobState.ACTIVE);
      yield* JobWorker.run(queue, () => Effect.sync(() => `run ${events.push('ran elsewhere')}`), FAST).pipe(
        Effect.forkScoped,
      );
      yield* Scope.close(scope, Exit.void);
      const job = yield* awaitState(queue, id, JobState.COMPLETED);
      expect(events).toEqual(['cleaned up', 'ran elsewhere']);
      expect(job.stalledCount).toBe(0);
    }),
  );

  test(
    'renews the other locks and goes on claiming while a handler that lost its lock is slow to end',
    Effect.gen(function* () {
      const queue = makeQueue();
      const events: Array<string> = [];
      const lossy = yield* wrapBackend((backend) => ({
        extendLocks: (name, locks, lockMs) =>
          Effect.map(backend.extendLocks(name, locks, lockMs), (lost) => [
            ...lost,
            ...locks.map((lock) => lock.id).filter((id) => id === 'lost'),
          ]),
      }));
      yield* JobWorker.run(
        queue,
        ({ id }) =>
          id === 'lost'
            ? Effect.never.pipe(
                Effect.onInterrupt(() =>
                  Effect.sync(() => events.push('interrupted')).pipe(
                    Effect.andThen(Effect.sleep('1500 millis')),
                    Effect.andThen(Effect.sync(() => events.push('ended'))),
                  ),
                ),
              )
            : Effect.as(Effect.sleep(id === 'long' ? '1200 millis' : 0), id),
        { ...FAST, stalledInterval: '10 seconds', concurrency: 3, lockDuration: '300 millis' },
      ).pipe(Effect.provideService(QueueBackend, lossy), Effect.forkScoped);
      yield* queue.dispatch('a', { jobId: 'lost' });
      yield* queue.dispatch('a', { jobId: 'long' });
      yield* until(() => events.includes('interrupted'));
      yield* queue.dispatch('a', { jobId: 'next' });
      yield* awaitState(queue, 'next', JobState.COMPLETED, '500 millis');
      const long = yield* awaitState(queue, 'long', JobState.COMPLETED);
      expect(long.result).toBe('long');
      expect(long.stalledCount).toBe(0);
      expect(events).toEqual(['interrupted']);
    }),
  );

  it.effect('keeps a lock by the test clock for as long as it is renewed, and not longer', () =>
    runTest(
      MemoryBackend.layer,
      Effect.gen(function* () {
        const queue = makeQueue();
        let isSilent = false;
        const exits: Array<Exit.Exit<void>> = [];
        const backend = yield* wrapBackend((real) => ({
          extendLocks: (name, locks, lockMs) =>
            Effect.suspend(() => (isSilent ? Effect.never : real.extendLocks(name, locks, lockMs))),
        }));
        yield* JobWorker.run(
          queue,
          () =>
            Effect.sleep('10 minutes').pipe(
              Effect.onExit((exit) => Effect.sync(() => exits.push(exit))),
              Effect.as('done'),
            ),
          { stalledInterval: '1 hour' },
        ).pipe(Effect.provideService(QueueBackend, backend), Effect.forkScoped);
        const awaitActive = (id: string) => TestClock.withLive(awaitState(queue, id, JobState.ACTIVE));

        const { id: renewed } = yield* queue.dispatch('a');
        yield* awaitActive(renewed);
        yield* TestClock.adjust('11 minutes');
        expect((yield* TestClock.withLive(awaitState(queue, renewed, JobState.COMPLETED))).stalledCount).toBe(0);

        const { id: lapsed } = yield* queue.dispatch('a');
        yield* awaitActive(lapsed);
        isSilent = true;
        yield* TestClock.adjust('19 seconds');
        expect(exits).toHaveLength(1);
        yield* TestClock.adjust('11 seconds');
        yield* TestClock.withLive(until(() => exits.length === 2));
        const [, second = Exit.void] = exits;
        expect(Exit.isFailure(second) && Cause.hasInterruptsOnly(second.cause)).toBe(true);
      }),
    ),
  );
});
