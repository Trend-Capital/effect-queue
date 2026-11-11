import { BunWorker } from '@effect/platform-bun';
import { NodeWorker } from '@effect/platform-node';
import { describe, expect, it } from 'bun:test';
import { Effect, Layer, Option, Schedule } from 'effect';
import type { Duration, Scope } from 'effect';
import type { Worker } from 'effect/workers';
import ChildProcess from 'node:child_process';
import WorkerThreads from 'node:worker_threads';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import { fromTraceContext } from '../../src/job/trace-context.util.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as Sandbox from '../../src/sandbox/job.sandbox.ts';
import { Task, TaskResult } from '../fixture/sandbox.fixture.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';

const BUN_ENTRY = new URL('../fixture/bun-sandbox.entry.ts', import.meta.url);
const NODE_ENTRY = new URL('../fixture/node-sandbox.entry.ts', import.meta.url);

/** The same sandbox on each platform's worker primitive. */
const PLATFORMS: Record<string, Layer.Layer<Worker.WorkerPlatform | Worker.Spawner>> = {
  'BunWorker (thread)': BunWorker.layer(() => new globalThis.Worker(BUN_ENTRY.href)),
  'NodeWorker (worker_threads)': NodeWorker.layer(() => new WorkerThreads.Worker(NODE_ENTRY)),
  'NodeWorker (child process)': NodeWorker.layer(() => ChildProcess.fork(NODE_ENTRY.pathname)),
};

function makeQueue() {
  return JobQueue.define({
    name: uniqueQueueName('sandbox-task'),
    payload: Task,
    result: TaskResult,
    defaults: { attempts: 2, backoff: { type: 'fixed', delay: 20 } },
  });
}

type TaskQueue = ReturnType<typeof makeQueue>;

function awaitState(queue: TaskQueue, id: string, state: JobState, timeout: Duration.Input = '10 seconds') {
  return queue.getJob(id).pipe(
    Effect.map(Option.getOrUndefined),
    Effect.repeat({ schedule: Schedule.spaced('25 millis'), until: (job) => job?.state === state }),
    Effect.timeout(timeout),
    Effect.map((job) => {
      if (job === undefined) {
        throw new Error(`job ${id} disappeared`);
      }
      return job;
    }),
  );
}

for (const [platform, platformLayer] of Object.entries(PLATFORMS)) {
  describe(`Sandbox on ${platform}`, () => {
    function test(
      title: string,
      body: (queue: TaskQueue) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
      timeout = 20_000,
    ) {
      it(
        title,
        async () => {
          const queue = makeQueue();
          const worker = Sandbox.layer(queue, { size: 2, blockTimeout: '200 millis' }).pipe(
            Layer.provide(platformLayer),
          );
          await runTest(worker.pipe(Layer.provideMerge(MemoryBackend.layer)), body(queue));
        },
        timeout,
      );
    }

    it('continues the dispatching trace inside the sandbox', async () => {
      const queue = makeQueue();
      const worker = Sandbox.layer(queue, { size: 1, blockTimeout: '200 millis', trace: 'parent' }).pipe(
        Layer.provide(platformLayer),
      );
      await runTest(
        worker.pipe(Layer.provideMerge(MemoryBackend.layer)),
        Effect.gen(function* () {
          const { id } = yield* queue.dispatch({ kind: 'trace' });
          const job = yield* awaitState(queue, id, JobState.COMPLETED);
          const dispatcher = Option.getOrThrow(fromTraceContext(job.traceContext));
          expect(job.progress).toEqual({ traceId: dispatcher.traceId });
        }),
      );
    }, 20_000);

    test('runs the handler off the main thread and returns its result', (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'ok' });
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        if (platform.includes('child process')) {
          expect(job.result?.pid).not.toBe(process.pid);
        } else {
          expect(job.result?.isMainThread).toBe(false);
        }
      }));

    test('retries an ordinary failure, then fails the job', (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'fail' });
        const job = yield* awaitState(queue, id, JobState.FAILED);
        expect(job.attemptsMade).toBe(2);
        expect(job.failedReason).toContain('task failed in the sandbox');
      }));

    test('fails at once on UnrecoverableError', (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'unrecoverable' });
        const job = yield* awaitState(queue, id, JobState.FAILED);
        expect(job.attemptsMade).toBe(1);
        expect(job.failedReason).toContain('cannot ever work');
      }));

    test('carries RetryLaterError across the boundary without spending an attempt', (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'later' });
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job.attemptsMade).toBe(1);
        expect(job.attemptsStarted).toBe(2);
      }));

    test('forwards progress from the sandbox', (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'progress' });
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job.progress).toEqual({ percent: 50 });
      }));

    test('fails only the job whose handler dies', (queue) =>
      Effect.gen(function* () {
        const [dying, healthy] = yield* queue.dispatchMany([{ payload: { kind: 'die' } }, { payload: { kind: 'ok' } }]);
        yield* awaitState(queue, healthy?.id ?? '', JobState.COMPLETED);
        const job = yield* awaitState(queue, dying?.id ?? '', JobState.FAILED);
        expect(job.failedReason).toContain('defect in the sandbox');
      }));

    test('survives a crashed sandbox and keeps processing', (queue) =>
      Effect.gen(function* () {
        const { id: crashing } = yield* queue.dispatch({ kind: 'crash' }, { attempts: 1 });
        yield* awaitState(queue, crashing, JobState.FAILED);
        const { id } = yield* queue.dispatch({ kind: 'ok' });
        yield* awaitState(queue, id, JobState.COMPLETED);
      }));
  });
}
