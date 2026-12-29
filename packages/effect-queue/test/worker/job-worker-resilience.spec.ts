import { describe, expect, it } from '@effect/vitest';
import { Effect, Exit, Logger, References, Schema, Scope } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import type { QueueBackendShape } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import type { JobWorkerOptions } from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { awaitState, eventually, FAST } from '../support/job-test.util.ts';
import { timed, wrapBackend } from '../support/worker-test.util.ts';

const Task = Schema.Struct({ label: Schema.String });

function makeQueue() {
  return JobQueue.define({
    name: uniqueQueueName('task-run'),
    payload: Task,
    result: Schema.String,
    defaults: { backoff: { type: 'fixed', delay: 20 } },
  });
}

function outage(message: string) {
  return new QueueBackendError({ message });
}

/**
 * The backend with every call a worker makes failing while `isDown()` holds, like a store that cannot be reached.
 * Reads the test itself makes (`getJob`, `getCounts`) go to the real backend, which is not wrapped.
 */
function unreliable(isDown: () => boolean) {
  const check = Effect.suspend(() => (isDown() ? Effect.fail(outage('the store is down')) : Effect.void));
  const guard = <A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A, E | QueueBackendError, R> =>
    Effect.andThen(check, effect);
  return wrapBackend((backend): Partial<QueueBackendShape> => ({
    claim: (name, options) => guard(backend.claim(name, options)),
    waiter: (name) =>
      guard(backend.waiter(name)).pipe(
        Effect.map((waiter) => ({ await: (timeoutMs: number) => guard(waiter.await(timeoutMs)) })),
      ),
    complete: (name, options) => guard(backend.complete(name, options)),
    retry: (name, options) => guard(backend.retry(name, options)),
    fail: (name, options) => guard(backend.fail(name, options)),
    extendLocks: (name, locks, lockMs) => guard(backend.extendLocks(name, locks, lockMs)),
    updateProgress: (name, options) => guard(backend.updateProgress(name, options)),
    recoverStalled: (name, options) => guard(backend.recoverStalled(name, options)),
  }));
}

describe('JobWorker resilience', () => {
  function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>, timeout = 20_000) {
    it.live(title, () => runTest(MemoryBackend.layer, body), timeout);
  }

  test(
    'keeps going when claims fail, and processes the job once they work again',
    Effect.gen(function* () {
      const queue = makeQueue();
      let claims = 0;
      const flaky = yield* wrapBackend((backend) => ({
        claim: (name, options) =>
          ++claims <= 2 ? Effect.fail(outage('connection refused')) : backend.claim(name, options),
      }));
      const { id } = yield* queue.dispatch({ label: 'a' });
      const [elapsed] = yield* timed(
        Effect.gen(function* () {
          yield* JobWorker.run(queue, () => Effect.succeed('done'), FAST).pipe(
            Effect.provideService(QueueBackend, flaky),
            Effect.forkScoped,
          );
          yield* awaitState(queue, id, JobState.COMPLETED, '8 seconds');
        }),
      );
      expect(claims).toBeGreaterThanOrEqual(3);
      // It backs off between failed claims rather than spinning.
      expect(elapsed).toBeGreaterThanOrEqual(1_500);
    }),
  );

  test(
    'replaces a waiter that cannot be acquired or whose connection drops, releasing the broken one',
    Effect.gen(function* () {
      const queue = makeQueue();
      let acquisitions = 0;
      let released = 0;
      const flaky = yield* wrapBackend((backend) => ({
        waiter: (name) =>
          Effect.suspend(() => {
            acquisitions++;
            if (acquisitions === 1) {
              return Effect.fail(outage('no connection to reserve'));
            }
            if (acquisitions === 2) {
              return Effect.acquireRelease(
                Effect.succeed({ await: () => Effect.fail(outage('blocking connection dropped')) }),
                () => Effect.sync(() => released++),
              );
            }
            return backend.waiter(name);
          }),
      }));
      yield* JobWorker.run(queue, () => Effect.succeed('done'), { blockTimeout: '10 seconds' }).pipe(
        Effect.provideService(QueueBackend, flaky),
        Effect.forkScoped,
      );
      yield* eventually(
        Effect.sync(() => acquisitions),
        (count) => count === 3,
        '8 seconds',
      );
      expect(released).toBe(1);
      // Idle on the working waiter now: only its wake-up gets the job done before the 10 second block timeout.
      yield* Effect.sleep('100 millis');
      const { id } = yield* queue.dispatch({ label: 'a' });
      const [elapsed] = yield* timed(awaitState(queue, id, JobState.COMPLETED));
      expect(elapsed).toBeLessThan(1_000);
      expect(acquisitions).toBe(3);
    }),
  );

  test(
    'names the queue and the worker on everything it logs, while the store is down and as it shuts down',
    Effect.gen(function* () {
      const queue = makeQueue();
      const lines: Array<{ readonly message: string; readonly annotations: Readonly<Record<string, unknown>> }> = [];
      const logger = Logger.make(({ fiber, message }) => {
        lines.push({ message: String(message), annotations: fiber.getRef(References.CurrentLogAnnotations) });
      });
      const awaitLine = (text: string) =>
        eventually(
          Effect.suspend(() => Effect.succeed(lines.some(({ message }) => message.includes(text)))),
          (isLogged) => isLogged,
        );
      let isDown = true;
      let isStarted = false;
      const down = yield* unreliable(() => isDown);
      const scope = yield* Scope.make();
      yield* JobWorker.run(
        queue,
        () =>
          Effect.suspend(() => {
            isStarted = true;
            return Effect.never;
          }),
        { ...FAST, lockRenewInterval: '50 millis', shutdownTimeout: 0 },
      ).pipe(
        Effect.provideService(QueueBackend, { ...down, waiter: () => Effect.fail(outage('no connection to reserve')) }),
        Effect.provide(Logger.layer([logger])),
        // All but the first line of an outage.
        Effect.provideService(References.MinimumLogLevel, 'Debug'),
        Effect.forkIn(scope),
      );
      yield* awaitLine('Failed to claim');
      yield* awaitLine('Failed to renew locks');
      yield* awaitLine('Failed to recover stalled jobs');
      isDown = false;
      yield* awaitLine('Waiting for work failed');
      yield* queue.dispatch({ label: 'a' });
      yield* eventually(
        Effect.suspend(() => Effect.succeed(isStarted)),
        (started) => started,
      );
      yield* Scope.close(scope, Exit.void);
      yield* awaitLine('still running after the shutdown timeout');
      for (const { annotations, message } of lines) {
        expect([message, annotations['queue'], typeof annotations['workerId']]).toEqual([
          message,
          queue.name,
          'string',
        ]);
      }
    }),
  );

  test(
    'replaces a waiter whose wait the store never ends',
    Effect.gen(function* () {
      const queue = makeQueue();
      let waiters = 0;
      const silent = yield* wrapBackend((backend) => ({
        waiter: (name) =>
          Effect.suspend(() =>
            ++waiters === 1 ? Effect.succeed({ await: () => Effect.never }) : backend.waiter(name),
          ),
      }));
      yield* JobWorker.run(queue, () => Effect.succeed('done'), FAST).pipe(
        Effect.provideService(QueueBackend, silent),
        Effect.forkScoped,
      );
      yield* eventually(
        Effect.sync(() => waiters === 1),
        (isDone) => isDone,
      );
      const { id } = yield* queue.dispatch({ label: 'a' });
      expect((yield* awaitState(queue, id, JobState.COMPLETED, '10 seconds')).result).toBe('done');
      // It may still be about to wait again.
      yield* eventually(
        Effect.sync(() => waiters),
        (count) => count > 1,
      );
    }),
  );

  test(
    'processes jobs while the stalled sweep keeps failing',
    Effect.gen(function* () {
      const queue = makeQueue();
      let sweeps = 0;
      const flaky = yield* wrapBackend(() => ({
        recoverStalled: () => Effect.failSync(() => outage(`sweep ${++sweeps} failed`)),
      }));
      yield* JobWorker.run(queue, ({ payload }) => Effect.succeed(payload.label), {
        ...FAST,
        stalledInterval: '30 millis',
      }).pipe(Effect.provideService(QueueBackend, flaky), Effect.forkScoped);
      for (const label of ['a', 'b', 'c']) {
        const { id } = yield* queue.dispatch({ label });
        expect((yield* awaitState(queue, id, JobState.COMPLETED)).result).toBe(label);
        yield* Effect.sleep('40 millis');
      }
      expect(sweeps).toBeGreaterThanOrEqual(3);
    }),
  );

  test(
    'leaves a job it cannot settle to the stalled sweep, which runs it again',
    Effect.gen(function* () {
      const queue = makeQueue();
      let completions = 0;
      let runs = 0;
      // The first settlement and all five of its retries fail.
      const flaky = yield* wrapBackend((backend) => ({
        complete: (name, options) =>
          ++completions <= 6 ? Effect.fail(outage('connection reset')) : backend.complete(name, options),
      }));
      yield* JobWorker.run(queue, () => Effect.sync(() => `run ${++runs}`), {
        ...FAST,
        lockDuration: '300 millis',
      }).pipe(Effect.provideService(QueueBackend, flaky), Effect.forkScoped);
      const { id } = yield* queue.dispatch({ label: 'a' });
      const job = yield* awaitState(queue, id, JobState.COMPLETED, '10 seconds');
      expect(job.result).toBe('run 2');
      expect(job.stalledCount).toBe(1);
      expect(completions).toBe(7);

      // The worker survived all of it.
      const { id: next } = yield* queue.dispatch({ label: 'b' });
      expect((yield* awaitState(queue, next, JobState.COMPLETED)).result).toBe('run 3');
    }),
  );

  test(
    'shuts down promptly while idle, even when every backend call fails',
    Effect.gen(function* () {
      const queue = makeQueue();
      let isDown = false;
      const scope = yield* Scope.make();
      const backend = yield* unreliable(() => isDown);
      yield* JobWorker.run(queue, () => Effect.succeed('done'), FAST).pipe(
        Effect.provideService(QueueBackend, backend),
        Effect.forkIn(scope),
      );
      yield* Effect.sleep('100 millis');
      isDown = true;
      yield* Effect.sleep('400 millis');
      const [elapsed] = yield* timed(Scope.close(scope, Exit.void));
      expect(elapsed).toBeLessThan(3_000);
    }),
  );

  test(
    'shuts down in bounded time with a job in flight when every backend call fails, and the job is recovered later',
    Effect.gen(function* () {
      const queue = makeQueue();
      let isDown = false;
      const scope = yield* Scope.make();
      const backend = yield* unreliable(() => isDown);
      yield* JobWorker.run(queue, () => Effect.never, {
        ...FAST,
        lockDuration: '300 millis',
        shutdownTimeout: '100 millis',
      }).pipe(Effect.provideService(QueueBackend, backend), Effect.forkIn(scope));
      const { id } = yield* queue.dispatch({ label: 'a' });
      yield* awaitState(queue, id, JobState.ACTIVE);
      isDown = true;
      const [elapsed] = yield* timed(Scope.close(scope, Exit.void));
      // The release is retried for about three seconds before the worker gives the job up to the stalled sweep.
      expect(elapsed).toBeLessThan(8_000);

      isDown = false;
      yield* JobWorker.run(queue, () => Effect.succeed('recovered'), FAST).pipe(Effect.forkScoped);
      const job = yield* awaitState(queue, id, JobState.COMPLETED);
      expect(job.result).toBe('recovered');
      expect(job.stalledCount).toBe(1);
    }),
  );

  test(
    'processes jobs dispatched before, during and after an outage',
    Effect.gen(function* () {
      const queue = makeQueue();
      let isDown = false;
      const backend = yield* unreliable(() => isDown);
      const runs = new Map<string, number>();
      yield* JobWorker.run(
        queue,
        ({ payload }) =>
          Effect.sync(() => runs.set(payload.label, (runs.get(payload.label) ?? 0) + 1)).pipe(Effect.as(payload.label)),
        { ...FAST, concurrency: 2 },
      ).pipe(Effect.provideService(QueueBackend, backend), Effect.forkScoped);
      const { id: before } = yield* queue.dispatch({ label: 'before' });
      yield* awaitState(queue, before, JobState.COMPLETED);

      isDown = true;
      const { id: during } = yield* queue.dispatch({ label: 'during' });
      yield* Effect.sleep('500 millis');
      expect(runs.get('during')).toBeUndefined();

      isDown = false;
      const { id: after } = yield* queue.dispatch({ label: 'after' });
      yield* awaitState(queue, during, JobState.COMPLETED, '8 seconds');
      yield* awaitState(queue, after, JobState.COMPLETED, '8 seconds');
      expect([...runs.entries()].sort()).toEqual([
        ['after', 1],
        ['before', 1],
        ['during', 1],
      ]);
    }),
  );
});

describe('JobWorker options', () => {
  const queue = makeQueue();
  const handler = () => Effect.succeed('done');

  it.each<[string, JobWorkerOptions]>([
    ['a NaN concurrency', { concurrency: Number.NaN }],
    ['a zero concurrency', { concurrency: 0 }],
    ['a negative concurrency', { concurrency: -1 }],
    ['a fractional concurrency', { concurrency: 1.5 }],
    ['an infinite concurrency', { concurrency: Infinity }],
    ['a negative maxStalledCount', { maxStalledCount: -1 }],
    ['a fractional maxStalledCount', { maxStalledCount: 0.5 }],
    ['a NaN maxStalledCount', { maxStalledCount: Number.NaN }],
    ['a zero heartbeatInterval', { heartbeatInterval: 0 }],
    ['a zero stalledInterval', { stalledInterval: 0 }],
    ['a negative stalledInterval', { stalledInterval: -100 }],
    ['an unparseable stalledInterval', { stalledInterval: 'often' as never }],
    ['a zero lockDuration', { lockDuration: 0 }],
    ['a negative lockDuration', { lockDuration: '-1 second' as never }],
    ['an infinite lockDuration', { lockDuration: Infinity }],
    ['a zero lockRenewInterval', { lockRenewInterval: 0 }],
    ['a negative lockRenewInterval', { lockRenewInterval: -5 }],
    ['an unparseable lockRenewInterval', { lockRenewInterval: 'sometimes' as never }],
    ['a blockTimeout under 10 milliseconds', { blockTimeout: 9 }],
    ['a zero blockTimeout', { blockTimeout: 0 }],
    ['an infinite blockTimeout', { blockTimeout: Infinity }],
    ['a negative shutdownTimeout', { shutdownTimeout: -1 }],
    ['an infinite shutdownTimeout', { shutdownTimeout: Infinity }],
    ['a negative timeout', { timeout: -1 }],
    ['a zero timeout', { timeout: 0 }],
    ['a NaN timeout', { timeout: Number.NaN }],
    ['a zero limiter max', { limiter: { max: 0, duration: '1 second' } }],
    ['a fractional limiter max', { limiter: { max: 2.5, duration: '1 second' } }],
    ['a NaN limiter max', { limiter: { max: Number.NaN, duration: '1 second' } }],
    ['a zero limiter duration', { limiter: { max: 1, duration: 0 } }],
    ['a negative limiter duration', { limiter: { max: 1, duration: -1 } }],
    ['an unparseable limiter duration', { limiter: { max: 1, duration: 'a while' as never } }],
  ])('rejects %s with a RangeError before the worker starts', (_, options) => {
    expect(() => JobWorker.run(queue, handler, options)).toThrow(RangeError);
    expect(() => JobWorker.layer(queue, handler, options)).toThrow(RangeError);
  });

  it.each<[string, JobWorkerOptions]>([
    ['no options', {}],
    ['a concurrency of 1', { concurrency: 1 }],
    ['a large concurrency', { concurrency: 10_000 }],
    ['a maxStalledCount of 0', { maxStalledCount: 0 }],
    ['a stalledInterval of 1 millisecond', { stalledInterval: 1 }],
    ['a lockDuration of 1 millisecond', { lockDuration: 1 }],
    ['a lockRenewInterval of 1 millisecond', { lockRenewInterval: 1 }],
    ['a blockTimeout of 10 milliseconds', { blockTimeout: 10 }],
    ['a shutdownTimeout of 0', { shutdownTimeout: 0 }],
    ['a timeout of 1 millisecond', { timeout: 1 }],
    ['a limiter of 1 per millisecond', { limiter: { max: 1, duration: 1 } }],
    ['durations given as strings', { lockDuration: '1 minute', blockTimeout: '2 seconds', timeout: '5 minutes' }],
    ['either trace mode', { trace: 'parent' }],
  ])('accepts %s', (_, options) => {
    expect(Effect.isEffect(JobWorker.run(queue, handler, options))).toBe(true);
  });
});
