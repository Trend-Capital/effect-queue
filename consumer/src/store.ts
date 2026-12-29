import type { Layer } from 'effect';
import type { QueueBackend } from 'effect-queue';
import { env } from './env.ts';

const stores = {
  postgres: async () => await import('./store-postgres.ts'),
  redis: async () => await import('./store-redis.ts'),
};

/** Where this process keeps its jobs. */
export const Store: Layer.Layer<QueueBackend, unknown> = (
  await (env('STORE') === 'postgres' ? stores.postgres() : stores.redis())
).Store;
