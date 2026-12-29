import { layer as spawnerLayer } from '@effect/platform-node/NodeWorker';
import { Sandbox } from '@trendcapital/effect-queue/sandbox';
import { Effect, Layer } from 'effect';
import ChildProcess from 'node:child_process';
import type { ForkOptions } from 'node:child_process';
import WorkerThreads from 'node:worker_threads';
import type { WorkerOptions as ThreadOptions } from 'node:worker_threads';
import type { AnyJobType } from './job-processor.type.ts';
import type { AnyHandler } from './processor-handler.util.ts';
import type { WorkerSandbox } from './worker-sandbox.type.ts';

/** `size`, the most threads at once, and the other options of `Sandbox.layerPool`, such as `maxJobsPerThread`, and: */
export type SandboxConfig = Sandbox.SandboxOptions & {
  /**
   * The compiled file that calls `serveProcessors`: `new URL('./image.entry.js', import.meta.url)`, or
   * `path.join(__dirname, 'image.entry.js')`.
   */
  readonly entry: string | URL;
  /** The job types that run in it. All of the group unless it says otherwise. */
  readonly types?: ReadonlyArray<AnyJobType> | undefined;
  /**
   * Runs them in processes rather than threads. A process takes longer to start, and survives what a thread takes the
   * app down with, such as a crash in native code.
   */
  readonly useProcesses?: boolean | undefined;
  /** For `new Worker(entry, ...)`, such as `resourceLimits`. */
  readonly threadOptions?: ThreadOptions | undefined;
  /** For `fork(entry, ...)`, such as `execArgv: ['--max-old-space-size=512']`. */
  readonly processOptions?: ForkOptions | undefined;
};

/** Runs jobs of a worker in threads or processes: `EffectQueueModule.worker(Work, { sandbox: sandbox({ entry, size: 4 }) })`. */
export function sandbox({
  entry,
  processOptions,
  threadOptions,
  types,
  useProcesses = false,
  ...options
}: SandboxConfig): WorkerSandbox {
  const spawner = spawnerLayer(() =>
    useProcesses ? ChildProcess.fork(entry, processOptions) : new WorkerThreads.Worker(entry, threadOptions),
  );
  const pool = Layer.provide(Sandbox.layerPool(options), spawner);
  return {
    size: options.size,
    types,
    start: (group) =>
      Effect.gen(function* () {
        const threads = yield* Layer.build(pool);
        const handlers: unknown = yield* Effect.provide(Sandbox.handlerGroup(group), threads);
        // By name, and an `AnyJobType` needs no services.
        return handlers as Readonly<Record<string, Pick<AnyHandler, 'handler'>>>;
      }),
  };
}
