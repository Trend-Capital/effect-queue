import { describe, expect, it } from '@effect/vitest';
import { Effect, Exit, Layer, Logger, Option, Schema, Scope } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { LockLostError, QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { JobDefaults } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, awaitState, eventually, FAST, NO_JOBS } from '../support/job-test.util.ts';
import { timed, wrapBackend } from '../support/worker-test.util.ts';

const Task = Schema.Struct({ label: Schema.String });

function makeQueue(defaults: JobDefaults = {}) {
  return JobQueue.define({
    name: uniqueQueueName('task-run'),
    payload: Task,
    result: Schema.String,
    defaults: { backoff: { type: 'fixed', delay: 20 }, ...defaults },
  });
}

type TaskQueue = ReturnType<typeof makeQueue>;

/** Claims `count` ready jobs the way a worker would, then never settles or renews them: a crashed worker. */
function abandon(queue: TaskQueue, count = 1, lockMs = 60) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    const result = yield* backend.claim(queue.name, { token: `crashed-${crypto.randomUUID()}`, lockMs, count });
    expect(result._tag === 'Claimed' ? result.jobs.length : 0).toBe(count);
    yield* Effect.sleep(`${lockMs + 30} millis`);
  });
}

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`JobWorker locks on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>, timeout = 15_000) {
      it.live(title, () => runTest(backendLayer, body), timeout);
    }

    describe('lost locks', () => {
      test(
        'interrupts a handler whose lock is reported lost, and leaves the job unsettled',
        Effect.gen(function* () {
          const queue = makeQueue();
          const settlements: Array<string> = [];
          let isInterrupted = false;
          const recordSettlement = (kind: string) => Effect.sync(() => settlements.push(kind));
          const lossy = yield* wrapBackend((backend) => ({
            extendLocks: (_name, locks) => Effect.succeed(locks.map((lock) => lock.id)),
            complete: (name, options) => Effect.andThen(recordSettlement('complete'), backend.complete(name, options)),
            retry: (name, options) => Effect.andThen(recordSettlement('retry'), backend.retry(name, options)),
            fail: (name, options) => Effect.andThen(recordSettlement('fail'), backend.fail(name, options)),
          }));
          yield* JobWorker.run(
            queue,
            () =>
              Effect.never.pipe(
                Effect.onInterrupt(() =>
                  Effect.sync(() => {
                    isInterrupted = true;
                  }),
                ),
              ),
            { ...FAST, lockRenewInterval: '50 millis' },
          ).pipe(Effect.provideService(QueueBackend, lossy), Effect.forkScoped);
          const { id } = yield* queue.dispatch({ label: 'a' });
          yield* eventually(
            Effect.sync(() => isInterrupted),
            (interrupted) => interrupted,
          );
          yield* Effect.sleep('150 millis');
          // Whoever holds the lock now owns the job: this worker neither completes, releases nor fails it.
          expect(settlements).toEqual([]);
          const job = Option.getOrThrow(yield* queue.getJob(id));
          expect(job.state).toBe(JobState.ACTIVE);
          expect(job.attemptsMade).toBe(0);
          expect(job.attemptsStarted).toBe(1);
        }),
      );

      test(
        'cannot settle a job that another worker took over after its lock lapsed',
        Effect.gen(function* () {
          const queue = makeQueue();
          const runs: Array<string> = [];
          const settlements: Array<Exit.Exit<JobState, QueueBackendError | LockLostError>> = [];
          // A worker that never renews its locks and never learns they are gone, as if it were partitioned away.
          const forgetful = yield* wrapBackend((backend) => ({
            extendLocks: () => Effect.succeed([]),
            complete: (name, options) =>
              backend.complete(name, options).pipe(Effect.onExit((exit) => Effect.sync(() => settlements.push(exit)))),
          }));
          yield* JobWorker.run(
            queue,
            () =>
              Effect.sync(() => runs.push('slow')).pipe(
                Effect.andThen(Effect.sleep('500 millis')),
                Effect.as('from the slow worker'),
              ),
            { ...FAST, lockDuration: '150 millis' },
          ).pipe(Effect.provideService(QueueBackend, forgetful), Effect.forkScoped);
          const { id } = yield* queue.dispatch({ label: 'a' });
          yield* awaitState(queue, id, JobState.ACTIVE);

          yield* JobWorker.run(
            queue,
            () => Effect.sync(() => runs.push('fast')).pipe(Effect.as('from the fast worker')),
            FAST,
          ).pipe(Effect.forkScoped);
          const taken = yield* awaitState(queue, id, JobState.COMPLETED);
          expect(taken.result).toBe('from the fast worker');
          expect(taken.stalledCount).toBe(1);

          // The slow worker finishes later and tries to complete the job with its old token.
          yield* eventually(
            Effect.sync(() => settlements.length),
            (count) => count === 1,
          );
          const errors = settlements.map((exit) => Option.getOrUndefined(Exit.findErrorOption(exit)));
          expect(errors).toEqual([expect.any(LockLostError)]);
          const job = Option.getOrThrow(yield* queue.getJob(id));
          expect(job.result).toBe('from the fast worker');
          expect(job.attemptsMade).toBe(1);
          expect(job.finishedAt).toBe(taken.finishedAt);
          expect(runs).toEqual(['slow', 'fast']);
          expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, completed: 1 });
        }),
      );

      test(
        'fails updateProgress with LockLostError once the lock has lapsed',
        Effect.gen(function* () {
          const queue = makeQueue();
          const errors: Array<unknown> = [];
          const forgetful = yield* wrapBackend(() => ({ extendLocks: () => Effect.succeed([]) }));
          yield* JobWorker.run(
            queue,
            ({ record, updateProgress }) =>
              record.attemptsStarted > 1
                ? Effect.succeed('second run')
                : Effect.sleep('350 millis').pipe(
                    Effect.andThen(updateProgress({ percent: 50 })),
                    Effect.catch((error) => Effect.sync(() => errors.push(error))),
                    Effect.as('first run'),
                  ),
            { ...FAST, lockDuration: '150 millis' },
          ).pipe(Effect.provideService(QueueBackend, forgetful), Effect.forkScoped);
          const { id } = yield* queue.dispatch({ label: 'a' });
          const job = yield* awaitState(queue, id, JobState.COMPLETED);
          expect(errors).toHaveLength(1);
          expect(errors[0]).toBeInstanceOf(LockLostError);
          expect((errors[0] as LockLostError).jobId).toBe(id);
          // The first run's result was rejected too: the job was requeued and its second run completed it.
          expect(job.result).toBe('second run');
          expect(job.progress).toBeUndefined();
          expect(job.stalledCount).toBe(1);
        }),
      );

      test(
        'interrupts its earlier handler when it claims again a job it lost, frees that slot, and keeps the new lock renewed',
        Effect.gen(function* () {
          const queue = makeQueue();
          let isRenewalDown = false;
          let starts = 0;
          let interrupted = 0;
          const flaky = yield* wrapBackend((backend) => ({
            extendLocks: (name, locks, lockMs) =>
              Effect.suspend(() =>
                isRenewalDown
                  ? Effect.fail(new QueueBackendError({ message: 'cannot renew' }))
                  : backend.extendLocks(name, locks, lockMs),
              ),
          }));
          yield* JobWorker.run(
            queue,
            ({ payload }) =>
              Effect.suspend(() => {
                if (payload.label !== 'lost') {
                  return Effect.succeed(payload.label);
                }
                // The first run never ends by itself; the second outlives its lock twice over. The lock is long enough that a
                // busy store does not make it lapse again.
                return ++starts === 1
                  ? Effect.never.pipe(Effect.onInterrupt(() => Effect.sync(() => interrupted++)))
                  : Effect.as(Effect.sleep('3500 millis'), 'second run');
              }),
            { ...FAST, concurrency: 2, lockDuration: '1500 millis' },
          ).pipe(Effect.provideService(QueueBackend, flaky), Effect.forkScoped);
          const { id } = yield* queue.dispatch({ label: 'lost' });
          yield* eventually(
            Effect.sync(() => starts),
            (count) => count === 1,
          );
          isRenewalDown = true;
          // The lock lapses, the worker's own sweep requeues the job, and the worker claims it with its free slot.
          yield* eventually(
            Effect.sync(() => starts),
            (count) => count === 2,
          );
          isRenewalDown = false;
          yield* eventually(
            Effect.sync(() => interrupted),
            (count) => count === 1,
          );

          // Both slots would be taken if the earlier handler still held one.
          const other = yield* queue.dispatch({ label: 'other' });
          expect((yield* awaitState(queue, other.id, JobState.COMPLETED, '1 second')).result).toBe('other');
          expect(Option.getOrThrow(yield* queue.getJob(id)).state).toBe(JobState.ACTIVE);

          const job = yield* awaitState(queue, id, JobState.COMPLETED);
          expect(job.result).toBe('second run');
          // Stalled once, by the failed renewals. The second claim's lock was renewed until its handler finished.
          expect(job.stalledCount).toBe(1);
          expect(job.attemptsStarted).toBe(2);
          expect(starts).toBe(2);
          expect(interrupted).toBe(1);
        }),
      );

      test(
        'renews the lock of every job running at once',
        Effect.gen(function* () {
          const queue = makeQueue();
          let runs = 0;
          yield* JobWorker.run(
            queue,
            ({ payload }) =>
              Effect.sync(() => runs++).pipe(Effect.andThen(Effect.sleep('700 millis')), Effect.as(payload.label)),
            { ...FAST, concurrency: 4, lockDuration: '250 millis' },
          ).pipe(Effect.forkScoped);
          const added = yield* queue.dispatchMany(
            Array.from({ length: 4 }, (_, i) => ({ payload: { label: `job-${i}` } })),
          );
          for (const { id } of added) {
            const job = yield* awaitState(queue, id, JobState.COMPLETED);
            expect(job.stalledCount).toBe(0);
            expect(job.attemptsStarted).toBe(1);
          }
          expect(runs).toBe(4);
        }),
      );
    });

    describe('stalled jobs', () => {
      test(
        'recovers every job a crashed worker abandoned, then keeps processing new ones',
        Effect.gen(function* () {
          const queue = makeQueue();
          const added = yield* queue.dispatchMany(
            Array.from({ length: 5 }, (_, i) => ({ payload: { label: `job-${i}` } })),
          );
          yield* abandon(queue, 5);
          yield* JobWorker.run(queue, ({ payload }) => Effect.succeed(payload.label), { ...FAST, concurrency: 2 }).pipe(
            Effect.forkScoped,
          );
          for (const [i, { id }] of added.entries()) {
            const job = yield* awaitState(queue, id, JobState.COMPLETED);
            expect(job.result).toBe(`job-${i}`);
            expect(job.stalledCount).toBe(1);
            expect(job.attemptsStarted).toBe(2);
            expect(job.attemptsMade).toBe(1);
          }
          const { id: fresh } = yield* queue.dispatch({ label: 'fresh' });
          expect((yield* awaitState(queue, fresh, JobState.COMPLETED)).stalledCount).toBe(0);
        }),
      );

      test(
        'requeues a job until it has stalled more than maxStalledCount times, then fails it',
        Effect.gen(function* () {
          const queue = makeQueue();
          const backend = yield* QueueBackend;
          const { id: thrice } = yield* queue.dispatch({ label: 'thrice' });
          for (let i = 0; i < 2; i++) {
            yield* abandon(queue);
            expect(yield* backend.recoverStalled(queue.name, { maxStalledCount: 2, intervalMs: 1 })).toEqual({
              requeued: [thrice],
              failed: [],
              cancelled: [],
            });
          }
          const { id: once } = yield* queue.dispatch({ label: 'once' });
          yield* abandon(queue, 2);

          const runs: Array<string> = [];
          yield* JobWorker.run(
            queue,
            ({ payload }) => Effect.sync(() => runs.push(payload.label)).pipe(Effect.as(payload.label)),
            { ...FAST, maxStalledCount: 2 },
          ).pipe(Effect.forkScoped);
          const failed = yield* awaitState(queue, thrice, JobState.FAILED);
          expect(failed.stalledCount).toBe(3);
          expect(failed.failedReason).toContain('stalled more than 2 time');
          const recovered = yield* awaitState(queue, once, JobState.COMPLETED);
          expect(recovered.stalledCount).toBe(1);
          expect(runs).toEqual(['once']);
        }),
      );

      test(
        'fails a stalled job at once with maxStalledCount 0, honouring its removeOnFail',
        Effect.gen(function* () {
          const queue = makeQueue({ removeOnFail: false });
          const { id: kept } = yield* queue.dispatch({ label: 'kept' });
          const { id: removed } = yield* queue.dispatch({ label: 'removed' }, { removeOnFail: true });
          yield* abandon(queue, 2);
          let runs = 0;
          yield* JobWorker.run(queue, () => Effect.sync(() => runs++).pipe(Effect.as('ran')), {
            ...FAST,
            maxStalledCount: 0,
          }).pipe(Effect.forkScoped);
          const job = yield* awaitState(queue, kept, JobState.FAILED);
          expect(job.stalledCount).toBe(1);
          expect(job.failedReason).toContain('stalled more than 0 time');
          expect(job.finishedAt).toBeGreaterThan(0);
          yield* eventually(queue.getJob(removed), Option.isNone);
          expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, failed: 1 });
          expect(runs).toBe(0);
        }),
      );
    });

    describe('graceful shutdown', () => {
      test(
        'settles a handler that fails during shutdown as a failed attempt, not a release',
        Effect.gen(function* () {
          const queue = makeQueue({ attempts: 2, backoff: { type: 'fixed', delay: 60_000 } });
          const scope = yield* Scope.make();
          yield* JobWorker.run(
            queue,
            () => Effect.sleep('250 millis').pipe(Effect.andThen(Effect.fail(new Error('failed while shutting down')))),
            { ...FAST, shutdownTimeout: '5 seconds' },
          ).pipe(Effect.forkIn(scope));
          const { id } = yield* queue.dispatch({ label: 'a' });
          yield* awaitState(queue, id, JobState.ACTIVE);
          yield* Scope.close(scope, Exit.void);
          const job = Option.getOrThrow(yield* queue.getJob(id));
          expect(job.state).toBe(JobState.DELAYED);
          expect(job.attemptsMade).toBe(1);
          expect(job.failedReason).toContain('failed while shutting down');
        }),
      );

      test(
        'keeps renewing the lock of a job that outlives its lock duration during shutdown',
        Effect.gen(function* () {
          const queue = makeQueue();
          const scope = yield* Scope.make();
          let runs = 0;
          yield* JobWorker.run(
            queue,
            () => Effect.sync(() => runs++).pipe(Effect.andThen(Effect.sleep('2500 millis')), Effect.as('finished')),
            { ...FAST, lockDuration: '1 second', shutdownTimeout: '10 seconds' },
          ).pipe(Effect.forkIn(scope));
          const { id } = yield* queue.dispatch({ label: 'a' });
          yield* awaitState(queue, id, JobState.ACTIVE);
          // A second worker, started once the job is taken, that would take it over if its lock lapsed.
          yield* JobWorker.run(queue, () => Effect.sync(() => runs++).pipe(Effect.as('taken over')), FAST).pipe(
            Effect.forkScoped,
          );
          yield* Effect.sleep('50 millis');
          yield* Scope.close(scope, Exit.void);
          const job = Option.getOrThrow(yield* queue.getJob(id));
          expect(job.state).toBe(JobState.COMPLETED);
          expect(job.stalledCount).toBe(0);
          expect(runs).toBe(1);
        }),
      );

      test(
        'claims no new job once shutdown has begun',
        Effect.gen(function* () {
          const queue = makeQueue();
          const scope = yield* Scope.make();
          yield* JobWorker.run(queue, () => Effect.sleep('250 millis').pipe(Effect.as('finished')), {
            ...FAST,
            shutdownTimeout: '5 seconds',
          }).pipe(Effect.forkIn(scope));
          const [first, second] = yield* queue.dispatchMany([{ payload: { label: 'a' } }, { payload: { label: 'b' } }]);
          yield* awaitState(queue, first?.id ?? '', JobState.ACTIVE);
          yield* Scope.close(scope, Exit.void);
          expect(Option.getOrThrow(yield* queue.getJob(first?.id ?? '')).state).toBe(JobState.COMPLETED);
          yield* Effect.sleep('100 millis');
          const waiting = Option.getOrThrow(yield* queue.getJob(second?.id ?? ''));
          expect(waiting.state).toBe(JobState.WAITING);
          expect(waiting.attemptsStarted).toBe(0);
        }),
      );

      test(
        'lets every job in flight finish before shutdown completes',
        Effect.gen(function* () {
          const queue = makeQueue();
          const scope = yield* Scope.make();
          yield* JobWorker.run(queue, ({ payload }) => Effect.sleep('250 millis').pipe(Effect.as(payload.label)), {
            ...FAST,
            concurrency: 3,
            shutdownTimeout: '5 seconds',
          }).pipe(Effect.forkIn(scope));
          const added = yield* queue.dispatchMany(
            Array.from({ length: 3 }, (_, i) => ({ payload: { label: `job-${i}` } })),
          );
          yield* eventually(queue.getCounts(), (counts) => counts.active === 3);
          yield* Scope.close(scope, Exit.void);
          for (const [i, { id }] of added.entries()) {
            const job = Option.getOrThrow(yield* queue.getJob(id));
            expect(job.state).toBe(JobState.COMPLETED);
            expect(job.result).toBe(`job-${i}`);
          }
        }),
      );

      test(
        'releases in-flight jobs at once with a zero shutdownTimeout',
        Effect.gen(function* () {
          const queue = makeQueue({ attempts: 1 });
          const scope = yield* Scope.make();
          yield* JobWorker.run(queue, () => Effect.never, { ...FAST, concurrency: 2, shutdownTimeout: 0 }).pipe(
            Effect.forkIn(scope),
          );
          const added = yield* queue.dispatchMany([{ payload: { label: 'a' } }, { payload: { label: 'b' } }]);
          yield* eventually(queue.getCounts(), (counts) => counts.active === 2);
          const [elapsed] = yield* timed(Scope.close(scope, Exit.void));
          expect(elapsed).toBeLessThan(1_000);
          for (const { id } of added) {
            const job = Option.getOrThrow(yield* queue.getJob(id));
            expect(job.state).toBe(JobState.WAITING);
            expect(job.attemptsMade).toBe(0);
            expect(job.attemptsStarted).toBe(1);
          }
        }),
      );

      test(
        'runs as a layer: starts when built and shuts down gracefully when released',
        Effect.gen(function* () {
          const queue = makeQueue();
          const scope = yield* Scope.make();
          const worker = JobWorker.layer(
            queue,
            ({ payload }) =>
              payload.label === 'slow'
                ? Effect.sleep('250 millis').pipe(Effect.as('slow finished'))
                : Effect.succeed('quick finished'),
            { ...FAST, shutdownTimeout: '5 seconds' },
          );
          yield* Layer.buildWithScope(worker, scope);
          const { id: quick } = yield* queue.dispatch({ label: 'quick' });
          expect((yield* awaitState(queue, quick, JobState.COMPLETED)).result).toBe('quick finished');

          const { id: slow } = yield* queue.dispatch({ label: 'slow' });
          yield* awaitState(queue, slow, JobState.ACTIVE);
          yield* Scope.close(scope, Exit.void);
          expect(Option.getOrThrow(yield* queue.getJob(slow)).result).toBe('slow finished');

          const { id: late } = yield* queue.dispatch({ label: 'late' });
          yield* Effect.sleep('150 millis');
          expect(Option.getOrThrow(yield* queue.getJob(late)).state).toBe(JobState.WAITING);
        }),
      );
    });
  });
}

describe('JobWorker lock renewal', () => {
  function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>, timeout = 15_000) {
    it.live(title, () => runTest(MemoryBackend.layer, body), timeout);
  }

  test(
    'renews a lock while its job runs and stops once the job has settled',
    Effect.gen(function* () {
      const queue = makeQueue();
      const renewals: Array<ReadonlyArray<string>> = [];
      const recording = yield* wrapBackend((backend) => ({
        extendLocks: (name, locks, lockMs) =>
          Effect.sync(() => renewals.push(locks.map((lock) => lock.id))).pipe(
            Effect.andThen(backend.extendLocks(name, locks, lockMs)),
          ),
      }));
      yield* JobWorker.run(
        queue,
        ({ payload }) => Effect.sleep(payload.label === 'slow' ? '400 millis' : '120 millis').pipe(Effect.as('done')),
        { ...FAST, concurrency: 2, lockRenewInterval: '30 millis' },
      ).pipe(Effect.provideService(QueueBackend, recording), Effect.forkScoped);
      const [quick, slow] = yield* queue.dispatchMany([
        { payload: { label: 'quick' } },
        { payload: { label: 'slow' } },
      ]);
      yield* awaitState(queue, quick?.id ?? '', JobState.COMPLETED);
      // One renewal may have been in flight when the job settled.
      const settledAt = renewals.length + 1;
      yield* awaitState(queue, slow?.id ?? '', JobState.COMPLETED);
      yield* Effect.sleep('100 millis');

      const before = renewals.slice(0, settledAt);
      const after = renewals.slice(settledAt);
      expect(before.some((ids) => ids.includes(quick?.id ?? ''))).toBe(true);
      expect(after.length).toBeGreaterThan(3);
      expect(after.some((ids) => ids.includes(slow?.id ?? ''))).toBe(true);
      expect(after.filter((ids) => ids.includes(quick?.id ?? ''))).toEqual([]);
      // With nothing in flight there is nothing left to renew.
      expect(renewals.at(-1)).toEqual([]);
    }),
  );

  test(
    'keeps a job alive through lock renewals that fail for a while',
    Effect.gen(function* () {
      const queue = makeQueue();
      let failuresLeft = 3;
      let runs = 0;
      const flaky = yield* wrapBackend((backend) => ({
        extendLocks: (name, locks, lockMs) =>
          locks.length > 0 && failuresLeft-- > 0
            ? Effect.fail(new QueueBackendError({ message: 'connection reset' }))
            : backend.extendLocks(name, locks, lockMs),
      }));
      yield* JobWorker.run(
        queue,
        () => Effect.sync(() => runs++).pipe(Effect.andThen(Effect.sleep('700 millis')), Effect.as('done')),
        { ...FAST, lockDuration: '400 millis', lockRenewInterval: '50 millis' },
      ).pipe(Effect.provideService(QueueBackend, flaky), Effect.forkScoped);
      const { id } = yield* queue.dispatch({ label: 'a' });
      const job = yield* awaitState(queue, id, JobState.COMPLETED);
      expect(failuresLeft).toBeLessThanOrEqual(0);
      expect(job.stalledCount).toBe(0);
      expect(runs).toBe(1);

      // The worker is still healthy afterwards.
      const { id: next } = yield* queue.dispatch({ label: 'b' });
      yield* awaitState(queue, next, JobState.COMPLETED);
      expect(runs).toBe(2);
    }),
  );

  test(
    'does not take a late answer about an earlier claim of a job for one about its new claim',
    Effect.gen(function* () {
      const queue = makeQueue();
      let answer: (() => void) | undefined;
      const answered = new Promise<void>((resolve) => {
        answer = resolve;
      });
      let interrupted = 0;
      let runs = 0;
      let hasRenewed = false;
      const slow = yield* wrapBackend((backend) => ({
        extendLocks: (name, locks, lockMs) =>
          Effect.suspend(() => {
            if (locks.length === 0 || hasRenewed) {
              return backend.extendLocks(name, locks, lockMs);
            }
            hasRenewed = true;
            // The store looks at the locks after the first run has settled.
            return Effect.promise(async () => await answered).pipe(
              Effect.andThen(Effect.succeed(locks.map((lock) => lock.id))),
            );
          }),
      }));
      yield* JobWorker.run(
        queue,
        () =>
          Effect.suspend(() => {
            if (++runs === 1) {
              return eventually(
                Effect.sync(() => hasRenewed),
                (isDone) => isDone,
              ).pipe(Effect.orDie, Effect.andThen(Effect.die('first run fails')));
            }
            answer?.();
            return Effect.sleep('300 millis').pipe(
              Effect.onInterrupt(() => Effect.sync(() => interrupted++)),
              Effect.as('second run'),
            );
          }),
        { ...FAST, lockRenewInterval: '50 millis', backoff: () => 1 },
      ).pipe(Effect.provideService(QueueBackend, slow), Effect.forkScoped);
      const { id } = yield* queue.dispatch({ label: 'a' });
      yield* eventually(
        Effect.sync(() => runs === 2),
        (isDone) => isDone,
      );
      yield* Effect.sleep('400 millis');
      expect(interrupted).toBe(0);
      expect(Option.getOrThrow(yield* queue.getJob(id)).state).toBe(JobState.COMPLETED);
    }),
  );

  test(
    'does not warn of a lost lock when a renewal crosses the settlement that ended it',
    Effect.gen(function* () {
      const queue = makeQueue();
      const messages: Array<string> = [];
      let renewed = 0;
      const slow = yield* wrapBackend((backend) => ({
        extendLocks: (name, locks, lockMs) =>
          Effect.tap(backend.extendLocks(name, locks, lockMs), (lost) =>
            Effect.sync(() => {
              renewed += lost.length;
            }),
          ),
        // Settled at once, with the answer under way for a while.
        complete: (name, options) =>
          Effect.tap(backend.complete(name, options), () =>
            eventually(
              Effect.sync(() => renewed > 0),
              (isDone) => isDone,
            ).pipe(Effect.orDie),
          ),
      }));
      yield* JobWorker.run(queue, () => Effect.succeed('done'), { ...FAST, lockRenewInterval: '50 millis' }).pipe(
        Effect.provideService(QueueBackend, slow),
        Effect.provide(Logger.layer([Logger.make(({ message }) => messages.push(String(message)))])),
        Effect.forkScoped,
      );
      const { id } = yield* queue.dispatch({ label: 'a' });
      yield* awaitState(queue, id, JobState.COMPLETED);
      yield* eventually(
        Effect.sync(() => renewed > 0),
        (isDone) => isDone,
      );
      yield* Effect.sleep('50 millis');
      expect(messages.filter((message) => message.includes('lock'))).toEqual([]);
      expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, completed: 1 });
    }),
  );
});
