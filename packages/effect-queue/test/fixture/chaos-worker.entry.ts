/** A process with a sandboxed worker, for the chaos tests. It kills its own threads at random, if it is told to. */
import { BunWorker } from '@effect/platform-bun';
import { NodeRedis, NodeRuntime, NodeWorker } from '@effect/platform-node';
import { Effect, Layer } from 'effect';
import { Worker } from 'effect/workers';
import ChildProcess from 'node:child_process';
import WorkerThreads from 'node:worker_threads';
import * as RedisBackend from '../../src/backend/redis.backend.ts';
import * as Sandbox from '../../src/sandbox/job.sandbox.ts';
import type { ChaosEnvironment } from './chaos-sandbox.fixture.ts';
import { chaosQueue } from './chaos-sandbox.fixture.ts';

const { CHAOS_KILL_MS, CHAOS_LEDGER, CHAOS_PLATFORM, CHAOS_QUEUE } = process.env as ChaosEnvironment;
// It is built for the tests, with this file next to it.
const entry = new URL('chaos-sandbox.entry.js', import.meta.url);

const platforms = {
  'web-worker': () => BunWorker.layer(() => new globalThis.Worker(entry.href)),
  thread: () =>
    NodeWorker.layer(() => new WorkerThreads.Worker(entry, { resourceLimits: { maxOldGenerationSizeMb: 64 } })),
  // The argument is only for `ps`.
  process: () =>
    NodeWorker.layer(() =>
      ChildProcess.fork(entry, [CHAOS_LEDGER], {
        execArgv: process.versions.bun === undefined ? ['--max-old-space-size=64'] : [],
      }),
    ),
};

/** On a slow machine threads could otherwise be killed faster than they start. */
const MAX_KILLS = 25;

type RawThread = {
  readonly terminate?: () => unknown;
  readonly kill?: (signal: NodeJS.Signals) => unknown;
  readonly on?: (event: string, listener: () => void) => unknown;
  readonly addEventListener?: (event: string, listener: () => void) => unknown;
};

const killing = Layer.effect(
  Worker.Spawner,
  Effect.gen(function* () {
    const spawn = yield* Worker.Spawner;
    const longest = Number(CHAOS_KILL_MS);
    const threads = new Set<RawThread>();
    /** Those that have said something, so they run jobs. On a slow machine most of the others are still starting. */
    const started = new Set<RawThread>();
    const killOne = Effect.suspend(() => {
      const isAny = started.size === 0 || Math.random() < 0.5;
      const candidates = [...(isAny ? threads : started)];
      const thread = candidates[Math.floor(Math.random() * candidates.length)];
      if (thread !== undefined) {
        threads.delete(thread);
        started.delete(thread);
        process.stdout.write('@killed\n');
        if (thread.terminate === undefined) {
          thread.kill?.(Math.random() < 0.5 ? 'SIGKILL' : 'SIGSEGV');
        } else {
          void thread.terminate();
        }
      }
      return Effect.sleep(Math.random() * longest);
    });
    if (longest > 0) {
      // Not the very first one, or the worker does not start.
      yield* Effect.forkScoped(Effect.andThen(Effect.sleep('1 second'), Effect.repeat(killOne, { times: MAX_KILLS })));
    }
    return (id: number) => {
      const thread = spawn(id) as RawThread;
      threads.add(thread);
      const forget = () => {
        threads.delete(thread);
        started.delete(thread);
      };
      const noteStart = () => {
        if (threads.has(thread)) {
          started.add(thread);
        }
      };
      thread.addEventListener?.('message', noteStart);
      thread.on?.('message', noteStart);
      thread.addEventListener?.('close', forget);
      thread.on?.('exit', forget);
      return thread;
    };
  }),
);

const worker = Sandbox.layer(chaosQueue(CHAOS_QUEUE), {
  size: 3,
  maxJobsPerThread: 10,
  blockTimeout: '200 millis',
  lockDuration: '5 seconds',
  stalledInterval: '500 millis',
  maxStalledCount: 10,
}).pipe(
  Layer.provide(killing),
  Layer.provide(platforms[CHAOS_PLATFORM]()),
  Layer.provide(RedisBackend.layer()),
  Layer.provide(NodeRedis.layer({ url: process.env['REDIS_URL'] ?? '' })),
);

process.stdout.write(`@started on ${process.versions.bun === undefined ? 'node' : 'bun'}\n`);
NodeRuntime.runMain(Layer.launch(worker));
