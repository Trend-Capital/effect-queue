import { layer as runnerLayer } from '@effect/platform-node/NodeWorkerRunner';
import { Module } from '@nestjs/common';
import type { DynamicModule, LoggerService, Type } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import type { JobQueueGroup } from '@trendcapital/effect-queue';
import { Sandbox } from '@trendcapital/effect-queue/sandbox';
import { Cause, Effect, Exit, Fiber, Layer } from 'effect';
import type { AnyJobType } from './job-processor.type.ts';
import { ProcessorHandlers } from './processor-handler.util.ts';
import type { AnyHandler, ProcessorChoice } from './processor-handler.util.ts';
import { ProviderLookup } from './provider-lookup.service.ts';
import { EffectQueueCoreModule } from './queue-core.module.ts';
import { SERVES_SANDBOX } from './queue-lifecycle.service.ts';
import { QueueRuntime } from './queue-runtime.service.ts';

export type ServeProcessorsOptions<T extends AnyJobType> = ProcessorChoice & {
  /** The same as those of `sandbox`, if that has them. */
  readonly types?: ReadonlyArray<T> | undefined;
  /** For `NestFactory`. By default the thread logs warnings and errors. */
  readonly logger?: LoggerService | false | undefined;
};

/** What a thread is made of besides the module of the app. */
class SandboxModule {}
Module({})(SandboxModule);

/**
 * The thread's side of `sandbox`: starts a Nest app of `module` without a server, and has its `@Processor` classes do the
 * jobs that the worker sends. Call it in the entry file, which is a file of its own:
 *
 * ```ts
 * await serveProcessors(ImageModule, Work);
 * ```
 *
 * `module` can be any that provides the processors, with what they inject. If it imports workers, those do not run here, and
 * neither do methods with `@OnQueueEvent` or `@OnTopic`. The app is closed, with its hooks, when the worker lets go of the thread.
 */
export async function serveProcessors<T extends AnyJobType, Store>(
  module: Type | DynamicModule,
  group: JobQueueGroup<T, never, never, Store>,
  { logger, types = group.jobs, ...choice }: ServeProcessorsOptions<T> = {},
): Promise<void> {
  const root: DynamicModule = {
    module: SandboxModule,
    global: true,
    imports: [module, EffectQueueCoreModule],
    providers: [{ provide: SERVES_SANDBOX, useValue: true }],
    exports: [SERVES_SANDBOX],
  };
  const app = await NestFactory.createApplicationContext(root, {
    logger: logger ?? ['warn', 'error', 'fatal'],
    abortOnError: false,
  });
  try {
    const host = { runtime: app.get(QueueRuntime), providers: app.get(ProviderLookup) };
    const processors = new ProcessorHandlers(`serveProcessors(${group.name})`, types, choice, host);
    const { workerMethods } = processors;
    if (workerMethods.length > 0) {
      throw new Error(
        `serveProcessors(${group.name}): ${workerMethods.join(', ')} would never be called, as the worker is not in this thread. Use the \`backoff\` of the job type and @OnQueueEvent in the app`,
      );
    }
    const handlers = Object.fromEntries(
      group.jobs.map((type): [string, Pick<AnyHandler, 'handler'>] => [
        type.name,
        types.includes(type) ? { handler: processors.handlerOf(type).handler } : { handler: () => notServed(type) },
      ]),
    );
    // Which type a handler is for only shows in its key, so the compiler cannot match them.
    const served = Sandbox.serveGroup(group, handlers as never);
    // The worker lets go of this thread by an interrupt, which is no failure. A fiber cannot look past its own, so this takes two.
    await host.runtime.run(
      Effect.flatMap(Effect.forkChild(Layer.launch(Layer.provide(served, runnerLayer))), awaitEnd),
    );
  } finally {
    await app.close();
  }
  // Something of the app may still hold the thread open.
  process.exit();
}

function awaitEnd<A, E>(fiber: Fiber.Fiber<A, E>): Effect.Effect<void, E> {
  return Effect.flatMap(Fiber.await(fiber), (exit) =>
    Exit.isFailure(exit) && !Cause.hasInterruptsOnly(exit.cause) ? Effect.failCause(exit.cause) : Effect.void,
  );
}

function notServed({ name }: AnyJobType): Effect.Effect<never> {
  return Effect.die(
    new Error(`This sandbox does not serve ${name}: \`types\` of serveProcessors and of sandbox differ`),
  );
}
