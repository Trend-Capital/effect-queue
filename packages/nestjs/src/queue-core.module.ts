import { Global, Module } from '@nestjs/common';
import type { FactoryProvider, InjectionToken } from '@nestjs/common';
import { DiscoveryModule, DiscoveryService, MetadataScanner, ModuleRef, ModulesContainer } from '@nestjs/core';
import { FlowService } from './flow.service.ts';
import { MonitorService } from './monitor.service.ts';
import { ProviderLookup } from './provider-lookup.service.ts';
import { QueueHealthService } from './queue-health.service.ts';
import { QueueLifecycle, SERVES_SANDBOX } from './queue-lifecycle.service.ts';
import { queueSources } from './queue-listener.util.ts';
import { QueueRuntime } from './queue-runtime.service.ts';

/** Makes a class injectable without the metadata that a decorator and a compiler would have to give it. */
function provide<Args extends ReadonlyArray<unknown>, T>(
  target: new (...args: Args) => T,
  inject: { readonly [Index in keyof Args]: InjectionToken<Args[Index]> },
): FactoryProvider<T> {
  return {
    provide: target,
    inject: [...inject] as Array<InjectionToken>,
    useFactory: (...args: Args) => new target(...args),
  };
}

/** What there is one of in an app: the connections. Global, so Nest destroys it after every other module. */
class QueueRuntimeModule {}
Module({ providers: [provide(QueueRuntime, [])], exports: [QueueRuntime] })(QueueRuntimeModule);
Global()(QueueRuntimeModule);

/**
 * What starts and stops with the app. Nest starts modules by their distance from the root module, the furthest first, and
 * destroys them the other way round, the root itself first. A worker has to stop before all of them, or a job in progress
 * loses the database it is using. Distances are set before any provider is created and read after, so that is the time to
 * change this one's; the root's is 1.
 */
class QueueLifecycleModule {}
Module({
  imports: [DiscoveryModule, QueueRuntimeModule],
  providers: [
    provide(ProviderLookup, [DiscoveryService, ModuleRef, MetadataScanner]),
    {
      provide: QueueLifecycle,
      inject: [QueueRuntime, ProviderLookup, ModulesContainer, { token: SERVES_SANDBOX, optional: true }],
      useFactory: (
        runtime: QueueRuntime,
        providers: ProviderLookup,
        modules: ModulesContainer,
        servesSandbox?: boolean,
      ) => {
        for (const module of modules.values()) {
          if (module.metatype === QueueLifecycleModule) {
            module.distance = 0;
          }
        }
        const lifecycle = new QueueLifecycle(runtime, servesSandbox);
        lifecycle.addSources(() => queueSources(providers, runtime));
        return lifecycle;
      },
    },
  ],
  exports: [ProviderLookup, QueueLifecycle],
})(QueueLifecycleModule);

/** The services that are injectable everywhere, whatever stores the app has. */
export class EffectQueueCoreModule {}
Module({
  imports: [QueueRuntimeModule, QueueLifecycleModule],
  providers: [
    provide(FlowService, [QueueRuntime]),
    provide(MonitorService, [QueueRuntime]),
    provide(QueueHealthService, [QueueRuntime, QueueLifecycle]),
  ],
  exports: [QueueRuntimeModule, QueueLifecycleModule, FlowService, MonitorService, QueueHealthService],
})(EffectQueueCoreModule);
Global()(EffectQueueCoreModule);
