import { Module } from '@nestjs/common';
import type { DynamicModule, FactoryProvider, ModuleMetadata, Provider } from '@nestjs/common';
import { ModuleRef, ModulesContainer } from '@nestjs/core';
import type { Layer } from 'effect';
import type { JobQueueGroup, QueueBackend } from 'effect-queue';
import { FlowService } from './flow.service.ts';
import type { AnyJobType } from './job-processor.type.ts';
import { MonitorService } from './monitor.service.ts';
import { getQueueToken, makePromiseQueue } from './promise-queue.service.ts';
import { getWorkerToken } from './promise-worker.service.ts';
import { QueueRuntime } from './queue-runtime.service.ts';
import { QueueWorker } from './queue-worker.service.ts';
import type { QueueWorkerConfig } from './queue-worker.service.ts';

export type EffectQueueOptions = {
  /** Where jobs are stored: `RedisBackend`, `PostgresBackend` or, for tests, `MemoryBackend`, with its client. */
  readonly backend: Layer.Layer<QueueBackend, unknown>;
};

export type EffectQueueAsyncOptions = Pick<ModuleMetadata, 'imports'> & {
  readonly inject?: FactoryProvider['inject'];
  // The arguments are whatever `inject` lists, which Nest's own types do not relate either.
  // oxlint-disable-next-line typescript/no-explicit-any
  readonly useFactory: (...args: Array<any>) => EffectQueueOptions | Promise<EffectQueueOptions>;
};

/**
 * effect-queue in a Nest app. `forRoot` once, `forFeature` where a queue is dispatched to, and `worker` in the
 * processes that run jobs. The app connects to the store as it starts and fails to start if it cannot.
 */
export class EffectQueueModule {
  /** Connects the app to its store. Import it once, in the root module; it is global. */
  public static forRoot(options: EffectQueueOptions): DynamicModule {
    return EffectQueueModule.forRootAsync({ useFactory: () => options });
  }

  /** `forRoot` with options from a factory, for a backend configured by other providers. */
  public static forRootAsync({ imports = [], inject = [], useFactory }: EffectQueueAsyncOptions): DynamicModule {
    const runtime: Provider = {
      provide: QueueRuntime,
      inject,
      useFactory: async (...args: ReadonlyArray<unknown>) =>
        await QueueRuntime.make((await useFactory(...args)).backend),
    };
    const flows: Provider = {
      provide: FlowService,
      inject: [QueueRuntime],
      useFactory: (queueRuntime: QueueRuntime) => new FlowService(queueRuntime),
    };
    const monitor: Provider = {
      provide: MonitorService,
      inject: [QueueRuntime],
      useFactory: (queueRuntime: QueueRuntime) => new MonitorService(queueRuntime),
    };
    return {
      module: EffectQueueModule,
      global: true,
      imports,
      providers: [runtime, flows, monitor],
      exports: [QueueRuntime, FlowService, MonitorService],
    };
  }

  /** Makes each group's `PromiseQueue` injectable with `@InjectQueue(group)` in the importing module. */
  public static forFeature<Types extends ReadonlyArray<AnyJobType>>(groups: {
    readonly [Index in keyof Types]: JobQueueGroup<Types[Index]>;
  }): DynamicModule {
    const providers = groups.map((group) => ({
      provide: getQueueToken(group),
      inject: [QueueRuntime],
      useFactory: (runtime: QueueRuntime) => makePromiseQueue(group, runtime),
    }));
    return { module: EffectQueueModule, providers, exports: providers.map(({ provide }) => provide) };
  }

  /**
   * Runs a worker for `group` in this app. It starts once every module is initialised. When the app closes its workers
   * are the first thing to stop: they claim no more and wait up to `shutdownTimeout` (30 s) for the jobs in progress.
   * For that to happen on a signal, call `app.enableShutdownHooks()`.
   *
   * `@InjectWorker(group)` gives its `PromiseWorker`, to control it, in the importing module.
   */
  public static worker<T extends AnyJobType>(group: JobQueueGroup<T>, config: QueueWorkerConfig): DynamicModule {
    const token = Symbol(`EffectQueueWorker:${group.name}`);
    const worker: Provider = {
      provide: token,
      inject: [ModuleRef, QueueRuntime, ModulesContainer],
      useFactory: (moduleRef: ModuleRef, runtime: QueueRuntime, modules: ModulesContainer) => {
        startLastAndStopFirst(token, modules);
        return new QueueWorker(group, config, moduleRef, runtime);
      },
    };
    const handle: Provider = {
      provide: getWorkerToken(group, config.name),
      inject: [token],
      useFactory: (queueWorker: QueueWorker<T>) => queueWorker.handle,
    };
    return { module: EffectQueueModule, providers: [worker, handle], exports: [handle.provide] };
  }
}

/**
 * Nest destroys modules by their distance from the root module, the root itself first. A worker has to stop before
 * all of them, or a job in progress loses the database it is using. Distances are set before any provider is created
 * and read after, so this is the time to change one; the root's is 1.
 */
function startLastAndStopFirst(token: symbol, modules: ModulesContainer): void {
  for (const module of modules.values()) {
    if (module.providers.has(token)) {
      module.distance = 0;
    }
  }
}

// Called rather than written as a decorator, so the source needs no decorator settings from whoever compiles it.
Module({})(EffectQueueModule);
