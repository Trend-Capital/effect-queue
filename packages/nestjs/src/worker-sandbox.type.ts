import type { JobQueueGroup } from '@trendcapital/effect-queue';
import type { Effect, Scope } from 'effect';
import type { AnyJobType } from './job-processor.type.ts';
import type { AnyHandler } from './processor-handler.util.ts';

/** Threads or processes for the jobs of a worker: `sandbox({ entry, size })` from `@trendcapital/effect-queue-nestjs/sandbox`. */
export type WorkerSandbox = {
  readonly size: number;
  /** The job types that run in it. Undefined means all of the group. */
  readonly types: ReadonlyArray<AnyJobType> | undefined;
  /** Starts it, and gives the handler for each type by its name. */
  readonly start: <T extends AnyJobType, Store>(
    group: JobQueueGroup<T, never, never, Store>,
  ) => Effect.Effect<Readonly<Record<string, Pick<AnyHandler, 'handler'>>>, unknown, Scope.Scope>;
};
