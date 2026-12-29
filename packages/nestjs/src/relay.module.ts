import type { DynamicModule, Provider } from '@nestjs/common';
import { Module } from '@nestjs/common';
import { Relay } from '@trendcapital/effect-queue/relay';
import type { RelayOptions, RelayStore } from '@trendcapital/effect-queue/relay';
import { Layer } from 'effect';
import type { Factory } from './module-options.type.ts';
import { ProviderLookup } from './provider-lookup.service.ts';
import { EffectQueueCoreModule } from './queue-core.module.ts';
import { QueueLifecycle } from './queue-lifecycle.service.ts';
import { QueueRuntime } from './queue-runtime.service.ts';
import { relaySources } from './relay-listener.util.ts';
import { RelayService } from './relay.service.ts';

export type RelayModuleOptions = RelayOptions & {
  /**
   * What carries the messages: `redisRelay({ url })` from `@trendcapital/effect-queue-nestjs/redis`, `postgresRelay({ url })` from
   * `@trendcapital/effect-queue-nestjs/postgres`, or any `RelayStore` layer, such as `MemoryRelay.layer` for one process.
   */
  readonly store: Layer.Layer<RelayStore, unknown>;
};

const OPTIONS = 'RelayModule.forRoot() options';

/**
 * Publish and subscribe between all processes that share a store, and leases, with `RelayService` and `@OnTopic`. It needs no
 * `EffectQueueModule`, and works next to one.
 */
export class RelayModule {
  /** Makes `RelayService` injectable everywhere. Import it once, in the root module. */
  public static forRoot(options: RelayModuleOptions): DynamicModule {
    return RelayModule.forRootAsync({ useFactory: () => options });
  }

  /** `forRoot` with options from a factory. */
  public static forRootAsync({ imports = [], inject = [], useFactory }: Factory<RelayModuleOptions>): DynamicModule {
    const service: Provider = {
      provide: RelayService,
      inject: [QueueRuntime, ProviderLookup, QueueLifecycle, OPTIONS],
      useFactory: async (
        runtime: QueueRuntime,
        providers: ProviderLookup,
        lifecycle: QueueLifecycle,
        { store, ...options }: RelayModuleOptions,
      ) => {
        // `layer` throws for an invalid option.
        await runtime.startUp(async () => {
          await runtime.provide('RelayModule.forRoot()', Layer.provide(Relay.layer(options), store));
        });
        lifecycle.addSources(() => relaySources(providers));
        return new RelayService(runtime);
      },
    };
    return {
      module: RelayModule,
      global: true,
      imports: [...imports, EffectQueueCoreModule],
      providers: [{ provide: OPTIONS, inject, useFactory }, service],
      exports: [RelayService],
    };
  }
}

Module({})(RelayModule);
