import type { QueueBackend } from '@trendcapital/effect-queue';
import type { Layer } from 'effect';
import { env } from './env.ts';

const stores = {
  postgres: async () => await import('./nest-store-postgres.ts'),
  redis: async () => await import('./nest-store-redis.ts'),
};

/** The same as in `store.ts`, as a NestJS app has it. */
export const Store: Layer.Layer<QueueBackend, unknown> = (
  await (env('STORE') === 'postgres' ? stores.postgres() : stores.redis())
).Store;
