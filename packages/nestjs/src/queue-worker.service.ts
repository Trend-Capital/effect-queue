import type { OnApplicationBootstrap, OnModuleDestroy, Type } from '@nestjs/common';
import type { ModuleRef } from '@nestjs/core';
import { Effect, Fiber } from 'effect';
import { JobWorker } from 'effect-queue';
import type { GroupHandler, GroupHandlers, GroupJobContext, JobQueueGroup, QueueBackend } from 'effect-queue';
import type {
  AnyJobType,
  AnyProcessor,
  JobProcessor,
  JobWrapper,
  ProcessorJob,
  WorkerOptions,
} from './job-processor.type.ts';
import { processedType } from './processor.decorator.ts';
import type { QueueRuntime } from './queue-runtime.service.ts';

export type QueueWorkerConfig = WorkerOptions & {
  /** One `@Processor` class for every job type of the group. Each must be a provider of some module of the app. */
  readonly processors: ReadonlyArray<Type<AnyProcessor>>;
  /** An injectable class that wraps every job of this worker. It must be a provider of some module of the app. */
  readonly around?: Type<JobWrapper> | undefined;
};

/** A `JobWorker` that runs while the app does: from when every module is initialised until modules are destroyed. */
export class QueueWorker<T extends AnyJobType> implements OnApplicationBootstrap, OnModuleDestroy {
  private worker: Fiber.Fiber<never, unknown> | undefined;
  private stopping: Promise<void> | undefined;

  constructor(
    private readonly group: JobQueueGroup<T>,
    private readonly config: QueueWorkerConfig,
    private readonly moduleRef: ModuleRef,
    private readonly runtime: QueueRuntime,
  ) {}

  /** Throws, which stops the app from starting, if the processors do not cover the group's job types exactly. */
  public onApplicationBootstrap(): void {
    const { around, processors, ...options } = this.config;
    const wrapper = around === undefined ? undefined : this.resolve(around);
    const handlers = new Map<string, GroupHandler<AnyJobType, unknown, never>>();
    for (const target of processors) {
      const type = processedType(target);
      if (type === undefined) {
        throw new Error(`${this.describe()}: ${target.name} has no @Processor decorator`);
      }
      if (handlers.has(type.name)) {
        throw new Error(`${this.describe()}: ${target.name} is a second processor for ${type.name}`);
      }
      // The group hands each processor only the jobs of its own type.
      handlers.set(type.name, this.toHandler(this.resolve(target) as JobProcessor<AnyJobType>, wrapper));
    }
    // `never`: that every job type has its handler is only known at runtime here, and `runGroup` checks it.
    const byName = Object.fromEntries(handlers) as never;
    const worker = JobWorker.runGroup<T, GroupHandlers<T>>(this.group, byName, options);
    // The handlers above need no services, and neither do an `AnyJobType`'s schemas.
    // oxlint-disable-next-line effecttsgo/unsafe-effect-type-assertion
    this.worker = this.runtime.fork(worker as Effect.Effect<never, never, QueueBackend>);
  }

  /** Stops claiming, then waits up to `shutdownTimeout` for the jobs in progress. */
  public async onModuleDestroy(): Promise<void> {
    if (this.worker !== undefined) {
      // Nest 11 runs this again for a second `close()`, such as a signal that arrives during the first.
      this.stopping ??= this.runtime.run(Fiber.interrupt(this.worker));
      await this.stopping;
    }
  }

  private toHandler(
    processor: JobProcessor<AnyJobType>,
    wrapper: JobWrapper | undefined,
  ): GroupHandler<AnyJobType, unknown, never> {
    return {
      handler: (context) =>
        // The job fails with exactly what the processor threw, which `backoff` is then given.
        // oxlint-disable-next-line effecttsgo/unknown-in-effect-catch
        Effect.tryPromise({
          try: async (signal) => {
            const job = this.toProcessorJob(context, signal);
            const next = async () => await processor.process(job);
            return await (wrapper === undefined ? next() : wrapper.around(job, next));
          },
          catch: (error) => error,
        }),
      backoff: (context, error) => processor.backoff?.(this.toProcessorJob(context, AbortSignal.abort()), error),
    };
  }

  private toProcessorJob(context: GroupJobContext<AnyJobType>, signal: AbortSignal): ProcessorJob<AnyJobType> {
    return {
      ...context,
      queueName: this.group.name,
      signal,
      updateProgress: async (progress) => await this.runtime.run(context.updateProgress(progress)),
    };
  }

  private resolve<T>(target: Type<T>): T {
    try {
      return this.moduleRef.get<T>(target, { strict: false });
    } catch (cause) {
      throw new Error(`${this.describe()}: ${target.name} must be a singleton provider of a module of this app`, {
        cause,
      });
    }
  }

  private describe(): string {
    return `EffectQueueModule.worker(${this.group.name})`;
  }
}
