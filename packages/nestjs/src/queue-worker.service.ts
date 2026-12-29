import type { OnApplicationBootstrap, OnModuleDestroy, OnModuleInit, Type } from '@nestjs/common';
import type { ModuleRef } from '@nestjs/core';
import { Effect } from 'effect';
import type { Scope } from 'effect';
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
import { makePromiseWorker } from './promise-worker.service.ts';
import type { PromiseWorker } from './promise-worker.service.ts';
import type { QueueRuntime } from './queue-runtime.service.ts';

export type QueueWorkerConfig = WorkerOptions & {
  /** One `@Processor` class for every job type of the group. Each must be a provider of some module of the app. */
  readonly processors: ReadonlyArray<Type<AnyProcessor>>;
  /** An injectable class that wraps every job of this worker. It must be a provider of some module of the app. */
  readonly around?: Type<JobWrapper> | undefined;
};

/** A `JobWorker` that runs while the app does: from when every module is initialised until modules are destroyed. */
export class QueueWorker<T extends AnyJobType> implements OnModuleInit, OnApplicationBootstrap, OnModuleDestroy {
  /** For whoever injects this worker. */
  public readonly handle: PromiseWorker;
  private worker: Effect.Effect<JobWorker.JobWorker, never, QueueBackend | Scope.Scope> | undefined;
  private started: JobWorker.JobWorker | undefined;

  constructor(
    private readonly group: JobQueueGroup<T>,
    private readonly config: QueueWorkerConfig,
    private readonly moduleRef: ModuleRef,
    private readonly runtime: QueueRuntime,
  ) {
    const started = () => {
      if (this.started === undefined) {
        throw new Error(`${this.describe()} only starts once the app has; use its option startPaused to hold it back`);
      }
      return this.started;
    };
    this.handle = makePromiseWorker({ name: config.name, queue: group.name }, started, runtime);
  }

  /**
   * Rejects, which stops the app from starting, if the worker is misconfigured. That is before any worker starts, and
   * disconnects from the store: `NestFactory.createApplicationContext` leaves its caller no app to close.
   */
  public async onModuleInit(): Promise<void> {
    try {
      this.worker = this.make();
    } catch (error) {
      await this.runtime.close();
      throw error;
    }
  }

  public async onApplicationBootstrap(): Promise<void> {
    if (this.worker !== undefined) {
      this.started = await this.runtime.startWorker(this.worker);
    }
  }

  /** Stops claiming, then waits up to `shutdownTimeout` for the jobs in progress. */
  public async onModuleDestroy(): Promise<void> {
    await this.runtime.stopWorkers();
  }

  /** Throws if the processors do not cover the group's job types exactly, or an option is invalid. */
  private make(): Effect.Effect<JobWorker.JobWorker, never, QueueBackend | Scope.Scope> {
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
    // `never`: that every job type has its handler is only known at runtime here, and `makeGroup` checks it.
    const byName = Object.fromEntries(handlers) as never;
    const worker = JobWorker.makeGroup<T, GroupHandlers<T>>(this.group, byName, options);
    // The handlers above need no services, and neither do an `AnyJobType`'s schemas.
    // oxlint-disable-next-line effecttsgo/unsafe-effect-type-assertion
    return worker as Effect.Effect<JobWorker.JobWorker, never, QueueBackend | Scope.Scope>;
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
      log: (line) => Effect.runSync(context.log(line)),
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
