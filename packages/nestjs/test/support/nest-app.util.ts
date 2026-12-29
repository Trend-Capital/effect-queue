import { NodeRedis } from '@effect/platform-node';
import { ConsoleLogger, Module } from '@nestjs/common';
import type { DynamicModule, INestApplicationContext, Provider, Type } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { MemoryBackend } from '@trendcapital/effect-queue';
import type { QueueBackend } from '@trendcapital/effect-queue';
import { RedisBackend } from '@trendcapital/effect-queue/redis';
import { Layer } from 'effect';
import { EffectQueueModule, getQueueToken } from '../../src/index.ts';
import type { PromiseQueue, QueueReference } from '../../src/index.ts';

export const REDIS_URL = process.env['REDIS_URL'] ?? 'redis://localhost:56390';
export const POSTGRES_URL = process.env['POSTGRES_URL'] ?? 'postgres://postgres:postgres@localhost:56391/postgres';

export const RedisStore: Layer.Layer<QueueBackend, unknown> = RedisBackend.layer().pipe(
  Layer.provide(NodeRedis.layer({ url: REDIS_URL })),
);

/** Worker options that keep idle waits and the stalled sweep short. */
export const FAST = { blockTimeout: '200 millis', stalledInterval: '100 millis' } as const;

export function uniqueName(): string {
  return `nest-${crypto.randomUUID()}`;
}

const apps = new Set<{ readonly close: () => Promise<void> }>();

/** For `afterEach`. */
export async function closeApps(): Promise<void> {
  const open = [...apps];
  apps.clear();
  await Promise.all(open.map(async (app) => await app.close()));
}

export function closeLater<App extends { readonly close: () => Promise<void> }>(app: App): App {
  apps.add(app);
  return app;
}

type ModuleParts = {
  readonly imports?: ReadonlyArray<DynamicModule | Type | Promise<DynamicModule>>;
  readonly providers?: ReadonlyArray<Provider>;
  readonly exports?: ReadonlyArray<Provider | DynamicModule | Type | string | symbol>;
  readonly controllers?: ReadonlyArray<Type>;
};

export function makeModule({ controllers = [], exports = [], imports = [], providers = [] }: ModuleParts): Type {
  class PartModule {}
  Module({
    imports: [...imports],
    providers: [...providers],
    exports: [...exports] as Array<Type>,
    controllers: [...controllers],
  })(PartModule);
  return PartModule;
}

/** Starts an app that is made of these parts, over a memory store unless they bring another. */
export async function startApp(
  { imports = [], ...parts }: ModuleParts,
  backend: Layer.Layer<QueueBackend, unknown> = MemoryBackend.layer,
): Promise<INestApplicationContext> {
  return await startModule(makeModule({ imports: [EffectQueueModule.forRoot({ backend }), ...imports], ...parts }));
}

export async function startModule(root: Type): Promise<INestApplicationContext> {
  const module = await Test.createTestingModule({ imports: [root] })
    .setLogger(new ConsoleLogger({ logLevels: ['warn', 'error', 'fatal'] }))
    .compile();
  return closeLater(await module.init());
}

export function queueOf<Group extends QueueReference>(
  app: Pick<INestApplicationContext, 'get'>,
  group: Group,
): PromiseQueue<Group> {
  return app.get<PromiseQueue<Group>>(getQueueToken(group), { strict: false });
}
