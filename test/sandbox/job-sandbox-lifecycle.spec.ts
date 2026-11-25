import { NodeWorker } from '@effect/platform-node';
import { describe, expect, it } from 'bun:test';
import { Effect, Exit, Layer, Option, Scope } from 'effect';
import ChildProcess from 'node:child_process';
import {
  awaitState,
  BROKEN_ENTRY,
  makeQueue,
  MISSING_ENTRY,
  NODE_ENTRY,
  PLATFORMS,
  sandboxLayer,
} from './sandbox-platform.util.ts';
import type { TaskQueue } from './sandbox-platform.util.ts';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as Sandbox from '../../src/sandbox/job.sandbox.ts';
import type { JobWorkerOptions } from '../../src/worker/job.worker.ts';
import { GREETING_VARIABLE } from '../fixture/sandbox.fixture.ts';
import { runTest } from '../support/effect-test.util.ts';
import { eventually } from '../support/job-test.util.ts';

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

for (const [platformName, platform] of Object.entries(PLATFORMS)) {
  describe(`Sandbox lifecycle on ${platformName}`, () => {
    function test(
      title: string,
      options: Partial<Sandbox.SandboxOptions> & JobWorkerOptions,
      body: (queue: TaskQueue) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
      register: (title: string, run: () => Promise<void>, timeout: number) => void = it,
    ) {
      register(
        title,
        async () => {
          const queue = makeQueue();
          await runTest(sandboxLayer(queue, platform, options), body(queue));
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

    it('lets an in-flight sandboxed job finish on graceful shutdown', async () => {
      const queue = makeQueue();
      const worker = Sandbox.layer(queue, { size: 1, blockTimeout: '200 millis', shutdownTimeout: '10 seconds' }).pipe(
        Layer.provide(platform.layer()),
      );
      await runTest(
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
    }, 20_000);

    it.each([
      ['fails to load', BROKEN_ENTRY],
      ['does not exist', MISSING_ENTRY],
    ])(
      'fails the job instead of hanging when the entry file %s',
      async (_, entry) => {
        const queue = makeQueue();
        await runTest(
          sandboxLayer(queue, platform, { size: 1 }, entry),
          Effect.gen(function* () {
            const { id } = yield* queue.dispatch({ kind: 'ok' }, { attempts: 1 });
            const job = yield* awaitState(queue, id, JobState.FAILED);
            expect(job.failedReason).toContain('sandbox thread failed');
            expect(job.attemptsMade).toBe(1);
          }),
        );
      },
      20_000,
    );

    if (platform.isBunWorker) {
      // README, "Known limitations": BunWorker does not notice a thread that exits, so only the timeout ends the job.
      for (const kind of ['exit-clean', 'exit-error']) {
        test(
          `fails a job whose thread exits (${kind}) once the timeout passes`,
          { size: 1, timeout: '400 millis' },
          (queue) =>
            Effect.gen(function* () {
              const { id } = yield* queue.dispatch({ kind }, { attempts: 1 });
              const job = yield* awaitState(queue, id, JobState.FAILED);
              expect(job.failedReason).toContain('timed out');
              expect(job.attemptsMade).toBe(1);
            }),
        );
      }

      // BUG: beyond the documented limitation, the exited thread is never replaced: the pool keeps sending it jobs,
      // and each of them only ends by timing out. A pool of one never completes another job.
      test(
        'serves later jobs after a thread exits',
        { size: 1, timeout: '400 millis' },
        (queue) =>
          Effect.gen(function* () {
            const { id } = yield* queue.dispatch({ kind: 'exit-clean' }, { attempts: 1 });
            yield* awaitState(queue, id, JobState.FAILED);
            // Long enough for a replacement thread to start; Effect's worker pool respawns after a second.
            yield* Effect.sleep('1500 millis');
            const { id: next } = yield* queue.dispatch({ kind: 'ok' }, { attempts: 1 });
            const job = yield* eventually(
              Effect.map(queue.getJob(next), Option.getOrThrow),
              (found) => found.state === JobState.COMPLETED || found.state === JobState.FAILED,
            );
            expect(job.state).toBe(JobState.COMPLETED);
          }),
        it.failing,
      );
    } else {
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
    }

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

      it('passes the environment given in the fork options to the process', async () => {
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
        await runTest(
          worker,
          Effect.gen(function* () {
            const { id } = yield* queue.dispatch({ kind: 'env' });
            const job = yield* awaitState(queue, id, JobState.COMPLETED);
            expect(job.result?.greeting).toBe('set by the fork');
          }),
        );
      }, 20_000);
    }
  });
}
