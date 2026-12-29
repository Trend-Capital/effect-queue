import { NodeWorker } from '@effect/platform-node';
import { describe, expect, it } from '@effect/vitest';
import { Effect, Exit, Layer, Option, Scope } from 'effect';
import ChildProcess from 'node:child_process';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as Sandbox from '../../src/sandbox/job.sandbox.ts';
import type { JobWorkerOptions } from '../../src/worker/job.worker.ts';
import { GREETING_VARIABLE } from '../fixture/sandbox.fixture.ts';
import { runTest } from '../support/effect-test.util.ts';
import { eventually } from '../support/job-test.util.ts';
import {
  awaitState,
  BROKEN_ENTRY,
  IDLE_ENTRY,
  makeQueue,
  MISSING_ENTRY,
  NODE_ENTRY,
  PLATFORMS,
  sandboxLayer,
} from './sandbox-platform.util.ts';
import type { TaskQueue } from './sandbox-platform.util.ts';

// Node threads and forked processes inherit the environment as it is when they are spawned.
process.env[GREETING_VARIABLE] = 'inherited from the parent';

type Location = { readonly pid: number; readonly threadId: number };

/** Waits for a `hang` task to report where it runs. */
function awaitLocation(queue: TaskQueue, id: string) {
  return eventually(
    Effect.map(queue.getJob(id), (job) => Option.getOrUndefined(job)?.progress as Location | undefined),
    (location) => location !== undefined,
    '10 seconds',
  ).pipe(Effect.map((location) => location ?? { pid: 0, threadId: 0 }));
}

function isAlive(pid: number): boolean {
  try {
    return process.kill(pid, 0);
  } catch {
    return false;
  }
}

for (const [platformName, platform] of Object.entries(PLATFORMS)) {
  describe(`Sandbox lifecycle on ${platformName}`, () => {
    function test(
      title: string,
      options: Partial<Sandbox.SandboxOptions> & JobWorkerOptions,
      body: (queue: TaskQueue) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
      register: typeof it.live = it.live,
    ) {
      register(
        title,
        () => {
          const queue = makeQueue();
          return runTest(sandboxLayer(queue, platform, options), body(queue));
        },
        20_000,
      );
    }

    test('runs jobs at the same time, one per sandbox of the pool', { size: 2 }, (queue) =>
      Effect.gen(function* () {
        const [first, second] = yield* queue.dispatchMany([
          { payload: { kind: 'slow', sleepMs: 700 } },
          { payload: { kind: 'slow', sleepMs: 700 } },
        ]);
        const a = (yield* awaitState(queue, first?.id ?? '', JobState.COMPLETED)).result;
        const b = (yield* awaitState(queue, second?.id ?? '', JobState.COMPLETED)).result;
        if (a === undefined || b === undefined) {
          throw new Error('a completed job has no result');
        }
        // Each started before the other finished.
        expect(a.startedAt).toBeLessThan(b.finishedAt);
        expect(b.startedAt).toBeLessThan(a.finishedAt);
        if (platform.isProcess) {
          expect(a.pid).not.toBe(b.pid);
          expect(a.pid).not.toBe(process.pid);
        } else {
          expect(a.threadId).not.toBe(b.threadId);
          expect(a.pid).toBe(process.pid);
        }
      }),
    );

    test(
      'matches the concurrency to the pool when the option is undefined',
      { size: 2, concurrency: undefined, shutdownTimeout: '100 millis' },
      (queue) =>
        Effect.gen(function* () {
          const added = yield* queue.dispatchMany([{ payload: { kind: 'hang' } }, { payload: { kind: 'hang' } }]);
          // Neither ever finishes, so both run only if they run at the same time.
          yield* Effect.forEach(added, ({ id }) => awaitLocation(queue, id));
        }),
    );

    test('reuses its one sandbox for job after job when the pool has a single sandbox', { size: 1 }, (queue) =>
      Effect.gen(function* () {
        const locations: Array<string> = [];
        for (let i = 0; i < 3; i++) {
          const { id } = yield* queue.dispatch({ kind: 'ok' });
          const { result } = yield* awaitState(queue, id, JobState.COMPLETED);
          locations.push(`${result?.pid}/${result?.threadId}`);
        }
        expect(new Set(locations).size).toBe(1);
      }),
    );

    test('runs one job at a time per sandbox', { size: 1 }, (queue) =>
      Effect.gen(function* () {
        const added = yield* queue.dispatchMany(
          Array.from({ length: 3 }, () => ({ payload: { kind: 'slow', sleepMs: 100 } })),
        );
        const results = yield* Effect.forEach(added, ({ id }) =>
          Effect.map(awaitState(queue, id, JobState.COMPLETED), (job) => job.result),
        );
        const spans = results.flatMap((result) => (result === undefined ? [] : [result]));
        expect(spans).toHaveLength(3);
        spans.sort((a, b) => a.startedAt - b.startedAt);
        for (let i = 1; i < spans.length; i++) {
          expect(spans[i]?.startedAt).toBeGreaterThanOrEqual(spans[i - 1]?.finishedAt ?? Infinity);
        }
      }),
    );

    test(
      'interrupts a sandboxed handler that overruns the timeout, and the same sandbox serves the next job',
      { size: 1, timeout: '400 millis' },
      (queue) =>
        Effect.gen(function* () {
          // A first job starts the sandbox, so its start-up time is not counted against the timeout below.
          const { id: first } = yield* queue.dispatch({ kind: 'ok' });
          const warm = yield* awaitState(queue, first, JobState.COMPLETED, '10 seconds');
          const location: Location = { pid: warm.result?.pid ?? 0, threadId: warm.result?.threadId ?? 0 };

          const { id } = yield* queue.dispatch({ kind: 'hang' }, { attempts: 1 });
          const hung = yield* awaitState(queue, id, JobState.FAILED);
          expect(hung.failedReason).toContain('timed out');
          expect(hung.attemptsMade).toBe(1);
          expect(hung.progress).toEqual(location);

          const startedAt = Date.now();
          const { id: next } = yield* queue.dispatch({ kind: 'ok' });
          const job = yield* awaitState(queue, next, JobState.COMPLETED);
          expect({ pid: job.result?.pid, threadId: job.result?.threadId }).toEqual(location);
          // Well within the timeout: the sandbox was free, not hung or being respawned.
          expect(Date.now() - startedAt).toBeLessThan(400);
        }),
    );

    it.live(
      'kills and replaces a sandbox whose handler never yields after the timeout, and later jobs run normally',
      () => {
        const queue = makeQueue();
        return runTest(
          sandboxLayer(queue, platform, { size: 1, timeout: '1 second', killAfter: '1 second' }),
          Effect.gen(function* () {
            const [spinning, ...others] = yield* queue.dispatchMany(
              ['spin', 'ok', 'ok', 'ok'].map((kind) => ({ payload: { kind }, options: { attempts: 1 } })),
            );
            const spun = yield* awaitState(queue, spinning?.id ?? '', JobState.FAILED);
            expect(spun.failedReason).toContain('timed out');
            const location = spun.progress as Location;

            for (const { id } of others) {
              const job = yield* awaitState(queue, id, JobState.COMPLETED);
              expect(job.attemptsStarted).toBe(1);
              expect({ pid: job.result?.pid, threadId: job.result?.threadId }).not.toEqual(location);
            }
            if (platform.isProcess) {
              expect(isAlive(location.pid)).toBe(false);
            }
          }),
        );
      },
      20_000,
    );

    // The worker may claim more jobs than the pool has threads, so a job may be waiting for the first free thread.
    it.live(
      'leaves the other jobs of the pool alone while it kills a sandbox',
      () => {
        const queue = makeQueue();
        return runTest(
          sandboxLayer(queue, platform, { size: 2, concurrency: 4, timeout: '1500 millis', killAfter: '1 second' }),
          Effect.gen(function* () {
            const { id: spinning } = yield* queue.dispatch({ kind: 'spin' }, { attempts: 1 });
            yield* awaitLocation(queue, spinning);
            // Together they outlast the kill, one after the other on the other thread.
            const others = yield* queue.dispatchMany(
              Array.from({ length: 12 }, () => ({ payload: { kind: 'slow', sleepMs: 250 }, options: { attempts: 1 } })),
            );
            for (const { id } of others) {
              yield* awaitState(queue, id, JobState.COMPLETED);
            }
            yield* awaitState(queue, spinning, JobState.FAILED);
          }),
        );
      },
      20_000,
    );

    test(
      'lets an interrupted handler run its finalizers, and keeps its sandbox',
      { size: 1, timeout: '1 second' },
      (queue) =>
        Effect.gen(function* () {
          const { id } = yield* queue.dispatch({ kind: 'cleanup', sleepMs: 500 }, { attempts: 1 });
          const { id: next } = yield* queue.dispatch({ kind: 'ok' });
          const cleaned = yield* awaitState(queue, id, JobState.FAILED);
          expect(cleaned.failedReason).toContain('timed out');
          const job = yield* awaitState(queue, next, JobState.COMPLETED);
          expect({ pid: job.result?.pid, threadId: job.result?.threadId }).toEqual(cleaned.progress);
          expect(job.result?.cleanups).toBe(1);
        }),
    );

    it.live(
      'shuts down although a handler never yields, and puts its job back',
      () => {
        const queue = makeQueue();
        const worker = Sandbox.layer(queue, {
          size: 1,
          blockTimeout: '200 millis',
          shutdownTimeout: '300 millis',
          killAfter: '1 second',
        }).pipe(Layer.provide(platform.layer()));
        return runTest(
          MemoryBackend.layer,
          Effect.gen(function* () {
            const scope = yield* Scope.make();
            yield* Layer.buildWithScope(worker, scope);
            const { id } = yield* queue.dispatch({ kind: 'spin' });
            const { pid } = yield* awaitLocation(queue, id);
            const startedAt = Date.now();
            yield* Scope.close(scope, Exit.void);
            // 300 ms of shutdown timeout and 1 second of grace.
            expect(Date.now() - startedAt).toBeLessThan(2_300);

            const job = Option.getOrThrow(yield* queue.getJob(id));
            expect(job.state).toBe(JobState.WAITING);
            expect(job.attemptsMade).toBe(0);
            if (platform.isProcess) {
              expect(isAlive(pid)).toBe(false);
            }
          }),
        );
      },
      20_000,
    );

    // Bun's own Worker copies the environment the process started with, so a variable set later is not in it.
    if (!platform.isBunWorker) {
      test('inherits the environment of the process that spawns it', { size: 1 }, (queue) =>
        Effect.gen(function* () {
          const { id } = yield* queue.dispatch({ kind: 'env' });
          const job = yield* awaitState(queue, id, JobState.COMPLETED);
          expect(job.result?.greeting).toBe('inherited from the parent');
        }),
      );
    }

    it.live(
      'lets an in-flight sandboxed job finish on graceful shutdown',
      () => {
        const queue = makeQueue();
        const worker = Sandbox.layer(queue, {
          size: 1,
          blockTimeout: '200 millis',
          shutdownTimeout: '10 seconds',
        }).pipe(Layer.provide(platform.layer()));
        return runTest(
          MemoryBackend.layer,
          Effect.gen(function* () {
            const scope = yield* Scope.make();
            yield* Layer.buildWithScope(worker, scope);
            const { id } = yield* queue.dispatch({ kind: 'slow', sleepMs: 600 });
            yield* awaitState(queue, id, JobState.ACTIVE);
            yield* Scope.close(scope, Exit.void);

            // Shutdown returned only once the job was settled.
            const job = Option.getOrThrow(yield* queue.getJob(id));
            expect(job.state).toBe(JobState.COMPLETED);
            expect(job.attemptsMade).toBe(1);
            expect((job.result?.finishedAt ?? 0) - (job.result?.startedAt ?? 0)).toBeGreaterThanOrEqual(590);
          }),
        );
      },
      20_000,
    );

    for (const [problem, entry] of [
      ['fails to load', BROKEN_ENTRY],
      ['does not exist', MISSING_ENTRY],
      ['ends without serving', IDLE_ENTRY],
    ] as const) {
      it.live(
        `fails the layer, and touches no job, when the entry file ${problem}`,
        () => {
          const queue = makeQueue();
          return runTest(
            MemoryBackend.layer,
            Effect.gen(function* () {
              const { id } = yield* queue.dispatch({ kind: 'ok' });
              const worker = Sandbox.layer(queue, { size: 2 }).pipe(Layer.provide(platform.layer(entry)));
              const error = yield* Effect.flip(Effect.scoped(Layer.build(worker)));
              expect(error).toMatchObject({ _tag: 'SandboxError', reason: 'not-started' });
              expect(error.message).toContain('the sandbox did not start');
              if (entry === BROKEN_ENTRY) {
                expect(error.message).toContain(
                  platform.isProcess ? 'exited with code: 1' : 'the sandbox entry file is broken',
                );
              }
              expect(Option.getOrThrow(yield* queue.getJob(id))).toMatchObject({ state: JobState.WAITING });
            }),
          );
        },
        20_000,
      );

      it.live(
        `puts jobs back, and says why, when the entry file of a sandbox that starts with them ${problem}`,
        () => {
          const queue = makeQueue();
          return runTest(
            sandboxLayer(queue, platform, { size: 1, minSize: 0 }, entry),
            Effect.gen(function* () {
              const { id } = yield* queue.dispatch({ kind: 'ok' }, { attempts: 1 });
              const job = yield* awaitState(queue, id, JobState.DELAYED);
              expect(job.failedReason).toContain('the sandbox did not start');
              expect(job).toMatchObject({ attemptsMade: 0, attemptsStarted: 1 });
              // Not at once, or a queue would go round and round.
              expect((job.processAt ?? 0) - (job.processedAt ?? 0)).toBeGreaterThanOrEqual(1_000);
            }),
          );
        },
        20_000,
      );
    }

    // Regression: on BunWorker an exited thread used to keep its pool slot, so the job only ended by timing out and
    // every later job on that slot hung.
    for (const [kind, code] of [
      ['exit-clean', 0],
      ['exit-error', 1],
    ] as const) {
      test(
        `fails the attempt when its sandbox exits with code ${code}, and a new sandbox serves the next job`,
        { size: 1 },
        (queue) =>
          Effect.gen(function* () {
            const { id } = yield* queue.dispatch({ kind }, { attempts: 1 });
            const job = yield* awaitState(queue, id, JobState.FAILED);
            expect(job.failedReason).toContain('sandbox thread failed');
            expect(job.failedReason).toContain(`exited with code: ${code}`);
            expect(job.attemptsMade).toBe(1);

            const { id: next } = yield* queue.dispatch({ kind: 'ok' });
            const served = yield* awaitState(queue, next, JobState.COMPLETED);
            expect(served.attemptsMade).toBe(1);
          }),
      );
    }

    test('retries a job whose sandbox exited, in a new sandbox', { size: 1 }, (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'exit-once' }, { attempts: 2 });
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job.attemptsMade).toBe(2);
        expect(job.attemptsStarted).toBe(2);
        expect(job.failedReason).toContain('exited with code: 1');
      }),
    );

    if (platform.isProcess) {
      test(
        'fails the attempt when its process is killed mid-job, and a new process serves the next job',
        { size: 1 },
        (queue) =>
          Effect.gen(function* () {
            const { id } = yield* queue.dispatch({ kind: 'hang' }, { attempts: 1 });
            const { pid } = yield* awaitLocation(queue, id);
            expect(pid).not.toBe(process.pid);
            process.kill(pid, 'SIGKILL');

            const killed = yield* awaitState(queue, id, JobState.FAILED);
            expect(killed.failedReason).toContain('sandbox thread failed');
            expect(killed.attemptsMade).toBe(1);

            const { id: next } = yield* queue.dispatch({ kind: 'ok' });
            const job = yield* awaitState(queue, next, JobState.COMPLETED);
            expect(job.result?.pid).not.toBe(pid);
            expect(job.result?.pid).not.toBe(process.pid);
          }),
      );

      it.live(
        'passes the environment given in the fork options to the process',
        () => {
          const queue = makeQueue();
          const worker = Sandbox.layer(queue, { size: 1, blockTimeout: '200 millis' }).pipe(
            Layer.provide(
              NodeWorker.layer(() =>
                ChildProcess.fork(NODE_ENTRY.pathname, {
                  env: { ...process.env, [GREETING_VARIABLE]: 'set by the fork' },
                }),
              ),
            ),
            Layer.provideMerge(MemoryBackend.layer),
          );
          return runTest(
            worker,
            Effect.gen(function* () {
              const { id } = yield* queue.dispatch({ kind: 'env' });
              const job = yield* awaitState(queue, id, JobState.COMPLETED);
              expect(job.result?.greeting).toBe('set by the fork');
            }),
          );
        },
        20_000,
      );
    }
  });
}
