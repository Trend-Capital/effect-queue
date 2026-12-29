import { BunWorker } from '@effect/platform-bun';
import { NodeWorker } from '@effect/platform-node';
import { Effect, Layer, Option, Schedule } from 'effect';
import type { Duration } from 'effect';
import type { Worker } from 'effect/workers';
import ChildProcess from 'node:child_process';
import WorkerThreads from 'node:worker_threads';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import type { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as Sandbox from '../../src/sandbox/job.sandbox.ts';
import type { JobWorkerOptions } from '../../src/worker/job.worker.ts';
import { RejectedError, Task, TaskResult } from '../fixture/sandbox.fixture.ts';
import { uniqueQueueName } from '../support/effect-test.util.ts';

export const BUN_ENTRY = new URL('../fixture/bun-sandbox.entry.ts', import.meta.url);
export const NODE_ENTRY = new URL('../fixture/node-sandbox.entry.ts', import.meta.url);
export const BROKEN_ENTRY = new URL('../fixture/broken-sandbox.entry.ts', import.meta.url);
export const IDLE_ENTRY = new URL('../fixture/idle-sandbox.entry.ts', import.meta.url);
export const MISSING_ENTRY = new URL('../fixture/missing-sandbox.entry.ts', import.meta.url);

const BUN_GROUP_ENTRY = new URL('../fixture/bun-group-sandbox.entry.ts', import.meta.url);
const NODE_GROUP_ENTRY = new URL('../fixture/node-group-sandbox.entry.ts', import.meta.url);

export type SandboxPlatform = {
  /** Sandboxes are separate processes, not threads of this one. */
  readonly isProcess: boolean;
  /** Bun's own `Worker` threads, behind Effect's `BunWorker`. */
  readonly isBunWorker: boolean;
  /** The entry file that serves the group of `group-sandbox.fixture.ts`. */
  readonly groupEntry: URL;
  /** The platform's worker layer, spawning `entry` (the fixture's entry file by default). */
  readonly layer: (entry?: URL) => Layer.Layer<Worker.WorkerPlatform | Worker.Spawner>;
};

/** The same sandbox on each platform's worker primitive. */
export const PLATFORMS: Record<string, SandboxPlatform> = {
  'BunWorker (thread)': {
    isProcess: false,
    isBunWorker: true,
    groupEntry: BUN_GROUP_ENTRY,
    layer: (entry = BUN_ENTRY) => BunWorker.layer(() => new globalThis.Worker(entry.href)),
  },
  'NodeWorker (worker_threads)': {
    isProcess: false,
    isBunWorker: false,
    groupEntry: NODE_GROUP_ENTRY,
    layer: (entry = NODE_ENTRY) => NodeWorker.layer(() => new WorkerThreads.Worker(entry)),
  },
  'NodeWorker (child process)': {
    isProcess: true,
    isBunWorker: false,
    groupEntry: NODE_GROUP_ENTRY,
    layer: (entry = NODE_ENTRY) => NodeWorker.layer(() => ChildProcess.fork(entry.pathname)),
  },
};

export function makeQueue() {
  return JobQueue.define({
    name: uniqueQueueName('sandbox-task'),
    payload: Task,
    result: TaskResult,
    error: RejectedError,
    defaults: { attempts: 2, backoff: { type: 'fixed', delay: 20 } },
  });
}

export type TaskQueue = ReturnType<typeof makeQueue>;

/** A sandboxed worker for `queue` on `platform`, with the memory backend it runs on. */
export function sandboxLayer(
  queue: TaskQueue,
  platform: SandboxPlatform,
  options: Partial<Sandbox.SandboxOptions> & JobWorkerOptions = {},
  entry?: URL,
) {
  return Sandbox.layer(queue, { size: 2, blockTimeout: '200 millis', captureLogs: true, ...options }).pipe(
    Layer.provide(platform.layer(entry)),
    Layer.provideMerge(MemoryBackend.layer),
  );
}

export function awaitState(queue: TaskQueue, id: string, state: JobState, timeout: Duration.Input = '10 seconds') {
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
