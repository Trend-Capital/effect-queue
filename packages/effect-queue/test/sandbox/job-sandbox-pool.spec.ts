import { NodeWorker } from '@effect/platform-node';
import { describe, expect, it } from '@effect/vitest';
import { Effect, Exit, Layer, Option, Scope } from 'effect';
import { Worker } from 'effect/workers';
import ChildProcess from 'node:child_process';
import { once } from 'node:events';
import WorkerThreads from 'node:worker_threads';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { AttemptOutcome } from '../../src/job/job-history.type.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as Sandbox from '../../src/sandbox/job.sandbox.ts';
import type { JobWorkerOptions } from '../../src/worker/job.worker.ts';
import { runTest } from '../support/effect-test.util.ts';
import { eventually } from '../support/job-test.util.ts';
import { awaitState, IDLE_ENTRY, makeQueue, PLATFORMS } from './sandbox-platform.util.ts';
import type { TaskQueue } from './sandbox-platform.util.ts';

type Killable = { readonly terminate?: () => unknown; readonly kill?: (signal: 'SIGKILL') => unknown };

/** The threads that a pool has made, in order. */
type Spawned = Array<Killable>;

function kill(thread: Killable | undefined) {
  if (thread?.terminate === undefined) {
    thread?.kill?.('SIGKILL');
  } else {
    void thread.terminate();
  }
}

for (const [platformName, platform] of Object.entries(PLATFORMS)) {
  describe(`the pool of a sandbox on ${platformName}`, () => {
    function test(
      title: string,
      { entry, ...options }: Partial<Sandbox.SandboxOptions> & JobWorkerOptions & { readonly entry?: URL },
      body: (
        queue: TaskQueue,
        pool: Sandbox.SandboxPool['Service'],
        spawned: Spawned,
      ) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
    ) {
      it.live(
        title,
        () => {
          const queue = makeQueue();
          const spawned: Spawned = [];
          const recording = Layer.effect(
            Worker.Spawner,
            Effect.map(Effect.service(Worker.Spawner), (spawn) => (id: number) => {
              const thread = spawn(id);
              spawned.push(thread as Killable);
              return thread;
            }),
          );
          return runTest(
            Sandbox.layerPool({ size: 1, ...options }).pipe(
              Layer.provide(recording),
              Layer.provide(platform.layer(entry)),
              Layer.provideMerge(MemoryBackend.layer),
            ),
            Effect.gen(function* () {
              const pool = yield* Sandbox.SandboxPool;
              yield* Sandbox.make(queue, { blockTimeout: '200 millis', ...options });
              yield* body(queue, pool, spawned);
            }),
          );
        },
        20_000,
      );
    }

    test(
      'starts threads as jobs need them, and lets those over the minimum go',
      { size: 3, idleTimeout: '400 millis' },
      (queue, pool, spawned) =>
        Effect.gen(function* () {
          expect(yield* pool.state).toEqual({ threads: 1, starting: 0, busy: 0, idle: 1, waiting: 0 });
          yield* awaitState(queue, (yield* queue.dispatch({ kind: 'ok' })).id, JobState.COMPLETED);
          expect(spawned).toHaveLength(1);
          // Longer than two threads take to start, also on a small machine.
          const slow = { payload: { kind: 'slow', sleepMs: 3_000 } };
          yield* queue.dispatchMany([slow, slow, slow]);
          yield* eventually(pool.state, ({ busy }) => busy === 3, '10 seconds');
          expect(spawned).toHaveLength(3);
          yield* eventually(queue.getCounts(), ({ completed }) => completed === 4, '10 seconds');
          yield* eventually(pool.state, ({ threads }) => threads === 1, '10 seconds');
          // The one that is left still works.
          yield* awaitState(queue, (yield* queue.dispatch({ kind: 'ok' })).id, JobState.COMPLETED);
          expect(spawned).toHaveLength(3);
        }),
    );

    test(
      'has no thread until there is a job, with a minimum of 0',
      { minSize: 0, idleTimeout: '300 millis' },
      (queue, pool, spawned) =>
        Effect.gen(function* () {
          expect(spawned).toHaveLength(0);
          yield* awaitState(queue, (yield* queue.dispatch({ kind: 'ok' })).id, JobState.COMPLETED);
          yield* eventually(pool.state, ({ threads }) => threads === 0, '10 seconds');
          yield* awaitState(queue, (yield* queue.dispatch({ kind: 'ok' })).id, JobState.COMPLETED);
          expect(spawned).toHaveLength(2);
        }),
    );

    test('replaces a thread after a number of jobs', { maxJobsPerThread: 2 }, (queue, _pool, spawned) =>
      Effect.gen(function* () {
        const jobs = yield* queue.dispatchMany(Array.from({ length: 5 }, () => ({ payload: { kind: 'ok' } })));
        const threads: Array<string> = [];
        for (const { id } of jobs) {
          const job = yield* awaitState(queue, id, JobState.COMPLETED);
          expect(job.attemptsStarted).toBe(1);
          threads.push(`${job.result?.pid}/${job.result?.threadId}`);
        }
        expect(new Set(threads).size).toBe(3);
        expect(spawned).toHaveLength(3);
      }),
    );

    test(
      'replaces a thread that has come to use too much memory',
      { maxMemoryPerThread: 150_000_000 },
      (queue, _pool, spawned) =>
        Effect.gen(function* () {
          for (let i = 0; i < 3; i++) {
            yield* awaitState(queue, (yield* queue.dispatch({ kind: 'ok' })).id, JobState.COMPLETED);
          }
          expect(spawned).toHaveLength(1);
          for (let i = 0; spawned.length === 1 && i < 60; i++) {
            yield* awaitState(queue, (yield* queue.dispatch({ kind: 'hoard' })).id, JobState.COMPLETED);
          }
          expect(spawned).toHaveLength(2);
          const { id } = yield* queue.dispatch({ kind: 'ok' });
          expect((yield* awaitState(queue, id, JobState.COMPLETED)).attemptsStarted).toBe(1);
        }),
    );

    test(
      'replaces a thread that ends without a job, and no job sees it',
      { size: 2, minSize: 2 },
      (queue, pool, spawned) =>
        Effect.gen(function* () {
          yield* eventually(pool.state, ({ idle }) => idle === 2, '10 seconds');
          kill(spawned[0]);
          kill(spawned[1]);
          yield* eventually(pool.state, ({ idle }) => idle === 0);
          yield* eventually(pool.state, ({ idle }) => idle === 2, '10 seconds');
          expect(spawned).toHaveLength(4);
          const { id } = yield* queue.dispatch({ kind: 'ok' });
          expect((yield* awaitState(queue, id, JobState.COMPLETED)).attemptsStarted).toBe(1);
        }),
    );

    test(
      'waits longer before each start of a sandbox that does not start',
      { minSize: 0, entry: IDLE_ENTRY },
      (queue, pool, spawned) =>
        Effect.gen(function* () {
          const { id } = yield* queue.dispatch({ kind: 'ok' });
          yield* awaitState(queue, id, JobState.DELAYED);
          yield* queue.dispatchMany(Array.from({ length: 50 }, () => ({ payload: { kind: 'ok' } })));
          yield* Effect.sleep('1 second');
          // After 0.1, 0.2, 0.4 and 0.8 seconds, with the time that a start takes.
          expect(spawned.length).toBeGreaterThan(1);
          expect(spawned.length).toBeLessThan(6);
          // They wait for their turn in the store, and not all at once in the pool.
          expect((yield* pool.state).waiting).toBeLessThanOrEqual(1);
          expect((yield* queue.getCounts()).failed).toBe(0);
        }),
    );

    const reasons: ReadonlyArray<readonly [kind: string, reason: string, stack: string | undefined]> = [
      ['exit-error', 'exited with code: 1', undefined],
      ['crash', 'Error: thread crashed', 'sandbox.fixture.ts'],
      ['reject', 'Error: nobody caught this', 'sandbox.fixture.ts'],
      ...(platform.isProcess ? [['segfault', 'was killed by SIGSEGV', undefined] as const] : []),
    ];
    for (const [kind, reason, stack] of reasons) {
      test(
        `says why the sandbox of a job ended after ${kind}, and loses no other job`,
        { size: 2, minSize: 2 },
        (queue) =>
          Effect.gen(function* () {
            const { id: other } = yield* queue.dispatch({ kind: 'slow', sleepMs: 500 });
            const { id } = yield* queue.dispatch({ kind }, { attempts: 1 });
            const job = yield* awaitState(queue, id, JobState.FAILED);
            expect(job.failedReason).toContain('SandboxError: sandbox thread failed');
            expect(job.failedReason).toContain(reason);
            const [attempt] = yield* queue.getAttempts(id);
            expect(attempt).toMatchObject({ outcome: AttemptOutcome.FAILED, error: { tag: 'SandboxError' } });
            if (stack !== undefined) {
              expect(attempt?.error?.cause?.stack).toContain(stack);
            }
            expect((yield* awaitState(queue, other, JobState.COMPLETED)).attemptsStarted).toBe(1);
          }),
      );
    }

    test(
      'settles a job whose handler is busy outside JavaScript when it is killed, and goes on without that thread',
      { killAfter: '200 millis', timeout: '300 millis' },
      (queue) =>
        Effect.gen(function* () {
          const startedAt = Date.now();
          const { id } = yield* queue.dispatch({ kind: 'native' }, { attempts: 1 });
          const { id: next } = yield* queue.dispatch({ kind: 'ok' });
          const job = yield* awaitState(queue, id, JobState.FAILED);
          expect(job.failedReason).toContain('timed out');
          yield* awaitState(queue, next, JobState.COMPLETED);
          // The call itself takes 3 seconds.
          expect(Date.now() - startedAt).toBeLessThan(2_700);
        }),
    );

    it.live(
      'gives up on an entry file that does not serve in time, and ends its thread',
      () => {
        const spawned: Spawned = [];
        // Runs for ever, and has nothing to do with a sandbox.
        const never = NodeWorker.layer(() => {
          const thread = platform.isProcess
            ? ChildProcess.fork('-e', ['setInterval(() => {}, 1000)'], { execArgv: [] })
            : new WorkerThreads.Worker('setInterval(() => {}, 1000)', { eval: true });
          spawned.push(thread);
          return thread;
        });
        return Effect.gen(function* () {
          const pool = Sandbox.layerPool({ size: 1, startTimeout: '500 millis' }).pipe(Layer.provide(never));
          const error = yield* Effect.flip(Effect.scoped(Layer.build(pool)));
          expect(error.message).toContain('did not call Sandbox.serve within 500ms');
          expect(spawned).toHaveLength(1);
        });
      },
      20_000,
    );

    it.live(
      'ends every thread when its scope closes, idle, busy or starting',
      () => {
        const ended: Array<Promise<unknown>> = [];
        const watching = Layer.effect(
          Worker.Spawner,
          Effect.map(Effect.service(Worker.Spawner), (spawn) => (id: number) => {
            const thread = spawn(id);
            ended.push(
              platform.isBunWorker
                ? new Promise((resolve) => (thread as EventTarget).addEventListener('close', resolve))
                : once(thread as ChildProcess.ChildProcess, 'exit'),
            );
            return thread;
          }),
        );
        return runTest(
          MemoryBackend.layer,
          Effect.gen(function* () {
            const queue = makeQueue();
            const scope = yield* Scope.make();
            const context = yield* Layer.buildWithScope(
              Sandbox.layerPool({ size: 4, killAfter: '500 millis' }).pipe(
                Layer.provide(watching),
                Layer.provide(platform.layer()),
              ),
              scope,
            );
            const pool = yield* Effect.provide(Sandbox.SandboxPool, context);
            const run = yield* Effect.provide(Sandbox.handler(queue), context);
            const { id } = yield* queue.dispatch({ kind: 'spin' });
            const record = Option.getOrThrow(yield* queue.getJob(id));
            const context_ = {
              id,
              record: { ...record, data: '{"kind":"spin"}' },
              updateProgress: () => Effect.void,
            } as never;
            // Outside of any worker, so that nobody interrupts it before the pool closes.
            const running = yield* Effect.forkChild(Effect.exit(run(context_)));
            yield* eventually(pool.state, ({ busy }) => busy === 1);
            const others = yield* Effect.forkChild(
              Effect.exit(Effect.all([run(context_), run(context_)], { concurrency: 2 })),
            );
            yield* eventually(pool.state, ({ starting }) => starting === 2);
            const startedAt = Date.now();
            yield* Scope.close(scope, Exit.void);
            expect(Date.now() - startedAt).toBeLessThan(2_000);
            expect(ended).toHaveLength(3);
            yield* Effect.timeout(
              Effect.promise(async () => await Promise.all(ended)),
              '100 millis',
            );
            expect(running.pollUnsafe()).toBeDefined();
            others.interruptUnsafe();
          }),
        );
      },
      20_000,
    );
  });
}

describe('the options of a sandbox', () => {
  it.each([
    [{ size: 0 }],
    [{ size: 1.5 }],
    [{ size: 2, minSize: 3 }],
    [{ size: 2, minSize: -1 }],
    [{ size: 1, idleTimeout: 0 }],
    [{ size: 1, killAfter: -1 }],
    [{ size: 1, startTimeout: Number.NaN }],
    [{ size: 1, maxJobsPerThread: 0 }],
    [{ size: 1, maxMemoryPerThread: 0 }],
  ])('are refused before anything starts: %o', (options) => {
    expect(() => Sandbox.layerPool(options)).toThrow(RangeError);
  });
});
