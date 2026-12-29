import type { DynamicModule, InjectionToken, ModuleMetadata, Provider, Type } from '@nestjs/common';
import { Module } from '@nestjs/common';
import { QueueStore, StoreLink } from '@trendcapital/effect-queue';
import type { JobQueueGroup, QueueBackend } from '@trendcapital/effect-queue';
import type { Layer } from 'effect';
import type { AnyJobType } from './job-processor.type.ts';
import type { Factory } from './module-options.type.ts';
import { makePromiseQueue } from './promise-queue.service.ts';
import { ProviderLookup } from './provider-lookup.service.ts';
import { EffectQueueCoreModule } from './queue-core.module.ts';
import { QueueLifecycle } from './queue-lifecycle.service.ts';
import { QueueRuntime } from './queue-runtime.service.ts';
import { QueueWorker } from './queue-worker.service.ts';
import type { QueueWorkerConfig, SharedWorkerOptions } from './queue-worker.service.ts';
import { describeStore, getOptionsToken, getQueueToken, getWorkerToken, storeNameOf } from './token.util.ts';
import type { QueueReference } from './token.util.ts';

export type EffectQueueOptions = {
  /**
   * Where jobs are kept: `redis({ url })` from `@trendcapital/effect-queue-nestjs/redis`, `postgres({ url })` from
   * `@trendcapital/effect-queue-nestjs/postgres`, or any `QueueBackend` layer with its client.
   */
  readonly backend: Layer.Layer<QueueBackend, unknown>;
  /** Options for every worker of this app on the store. Those of a worker win over them, one by one. */
  readonly defaultWorkerOptions?: SharedWorkerOptions | undefined;
};

type StoreOption = {
  /** For an app that keeps queues in several stores: the one that this is, made with `QueueStore.named`. */
  readonly store?: QueueStore.QueueStore<unknown> | undefined;
};

/** An injectable class that makes the options of `forRootAsync`. */
export type EffectQueueOptionsFactory = {
  readonly createEffectQueueOptions: () => EffectQueueOptions | Promise<EffectQueueOptions>;
};

export type EffectQueueAsyncOptions = StoreOption &
  (
    | Factory<EffectQueueOptions>
    | (Pick<ModuleMetadata, 'imports'> & {
        /** Makes the options, as a provider of this module: it can inject what `imports` export. */
        readonly useClass: Type<EffectQueueOptionsFactory>;
      })
    | (Pick<ModuleMetadata, 'imports'> & {
        /** The same with a provider that `imports` export, or that is global. */
        readonly useExisting: InjectionToken<EffectQueueOptionsFactory>;
      })
  );

export type QueueWorkerAsyncConfig = Factory<QueueWorkerConfig & { readonly name?: never }> & {
  /** What to call the worker, for its logs and `@InjectWorker(group, name)`. */
  readonly name?: string | undefined;
};

/** A group of any job types whose schemas need no Effect services. */
type AnyGroup = QueueReference & { readonly jobs: ReadonlyArray<AnyJobType> };

/**
 * effect-queue in a Nest app. `forRoot` once, `forFeature` where a queue is dispatched to, and `worker` in the
 * processes that run jobs. The app connects to the store as it starts and fails to start if it cannot.
 */
export class EffectQueueModule {
  /** Connects the app to its store. Import it once for each store, in the root module; it is global. */
  public static forRoot({ store, ...options }: EffectQueueOptions & StoreOption): DynamicModule {
    return EffectQueueModule.forRootAsync({ store, useFactory: () => options });
  }

  /** `forRoot` with options that other providers have a part in: from a factory, or from a class that makes them. */
  public static forRootAsync(config: EffectQueueAsyncOptions): DynamicModule {
    const { imports = [], store = QueueStore.storeOf({}) } = config;
    const optionsToken = getOptionsToken(store);
    const connection: Provider = {
      provide: describeStore(storeNameOf({ store })),
      inject: [QueueRuntime, optionsToken],
      useFactory: async (runtime: QueueRuntime, options: Partial<EffectQueueOptions> | undefined) =>
        await runtime.startUp(async () => {
          if (options?.backend === undefined) {
            throw new TypeError(`${describeStore(storeNameOf({ store }))}: the options have no \`backend\``);
          }
          await runtime.connect(store, options.backend);
          return options;
        }),
    };
    return {
      module: EffectQueueModule,
      global: true,
      imports: [...imports, EffectQueueCoreModule],
      providers: [...optionProviders(optionsToken, config), connection],
      exports: [connection.provide],
    };
  }

  /**
   * Lets a job wait for jobs in another store: links the default store and `stores`, each with each. Import it once, next to
   * the `forRoot` of each of them. Every app that has it takes children to the other stores and their outcomes back, also those
   * of other apps, so any number may, and one has to run.
   */
  public static link(...stores: ReadonlyArray<QueueStore.QueueStore<unknown>>): DynamicModule {
    const linked = [QueueStore.storeOf({}) as QueueStore.QueueStore<unknown>, ...stores];
    return linkModule(
      StoreLink.layer(linked),
      linked.map((store) => describeStore(storeNameOf({ store }))),
    );
  }

  /**
   * `link` for an app that only dispatches such flows, and may not even reach `stores`, so that it needs no `forRoot` for them.
   * Another app has to have `link` for them.
   */
  public static linkDispatchOnly(...stores: ReadonlyArray<QueueStore.QueueStore<unknown>>): DynamicModule {
    return linkModule(StoreLink.layerDispatchOnly([QueueStore.storeOf({}), ...stores]), []);
  }

  /** Makes each group's `PromiseQueue` injectable with `@InjectQueue(group)` in the importing module. */
  public static forFeature(groups: ReadonlyArray<AnyGroup>): DynamicModule {
    const providers = groups.map((group) => ({
      provide: getQueueToken(group),
      // The connection is not used here: it is there once this is created.
      inject: [QueueRuntime, describeStore(storeNameOf(group))],
      useFactory: (runtime: QueueRuntime) =>
        makePromiseQueue(group as JobQueueGroup<AnyJobType, string, string, unknown>, runtime),
    }));
    return {
      module: EffectQueueModule,
      imports: [EffectQueueCoreModule],
      providers,
      exports: providers.map(({ provide }) => provide),
    };
  }

  /**
   * Runs a worker for `group` in this app, with the `@Processor` classes that its modules provide. It starts once every
   * module is initialised. When the app closes its workers are the first thing to stop: they claim no more and wait up
   * to `shutdownTimeout` (30 s) for the jobs in progress. For that to happen on a signal, call `app.enableShutdownHooks()`.
   *
   * `@InjectWorker(group)` gives its `PromiseWorker`, to control it, in the importing module. Of two workers for one group in an
   * app, give one a `name`.
   */
  public static worker(
    group: AnyGroup,
    { name, ...config }: QueueWorkerConfig & { readonly name?: string | undefined } = {},
  ): DynamicModule {
    return EffectQueueModule.workerAsync(group, { name, useFactory: () => config });
  }

  /** `worker` with options from a factory, such as a `concurrency` that comes from the configuration. */
  public static workerAsync(
    group: AnyGroup,
    { imports = [], inject = [], name, useFactory }: QueueWorkerAsyncConfig,
  ): DynamicModule {
    const optionsToken = `${getWorkerToken(group, name)} options`;
    const options: Provider = { provide: optionsToken, inject, useFactory };
    const worker: Provider = {
      provide: getWorkerToken(group, name),
      inject: [describeStore(storeNameOf(group)), optionsToken, QueueRuntime, ProviderLookup, QueueLifecycle],
      useFactory: (
        { defaultWorkerOptions }: EffectQueueOptions,
        config: QueueWorkerConfig,
        runtime: QueueRuntime,
        providers: ProviderLookup,
        lifecycle: QueueLifecycle,
      ) => {
        const host = { runtime, providers, lifecycle };
        const merged = withDefaults(defaultWorkerOptions, config);
        return new QueueWorker(group as JobQueueGroup<AnyJobType, never, never, unknown>, name, merged, host).handle;
      },
    };
    return {
      module: EffectQueueModule,
      imports: [...imports, EffectQueueCoreModule],
      providers: [options, worker],
      exports: [worker.provide],
    };
  }
}

/** `stores` are the tokens of those that have to be connected before. */
function linkModule(link: Layer.Layer<StoreLink, never, unknown>, stores: ReadonlyArray<string>): DynamicModule {
  return {
    module: EffectQueueModule,
    imports: [EffectQueueCoreModule],
    providers: [
      {
        provide: 'EffectQueueModule.link',
        inject: [QueueRuntime, ...stores],
        useFactory: async (runtime: QueueRuntime) => await runtime.provide('EffectQueueModule.link()', link),
      },
    ],
  };
}

function optionProviders(provide: string, config: EffectQueueAsyncOptions): ReadonlyArray<Provider> {
  if ('useFactory' in config) {
    return [{ provide, inject: config.inject ?? [], useFactory: config.useFactory }];
  }
  const useFactory = async (factory: EffectQueueOptionsFactory) => await factory.createEffectQueueOptions();
  return 'useClass' in config
    ? [config.useClass, { provide, inject: [config.useClass], useFactory }]
    : [{ provide, inject: [config.useExisting], useFactory }];
}

/** `options` over `defaults`. An option that is there but undefined does not hide its default. */
function withDefaults(defaults: SharedWorkerOptions | undefined, options: QueueWorkerConfig): QueueWorkerConfig {
  return { ...defaults, ...Object.fromEntries(Object.entries(options).filter(([, value]) => value !== undefined)) };
}

// Called rather than written as a decorator, so the source needs no decorator settings from whoever compiles it.
Module({})(EffectQueueModule);
