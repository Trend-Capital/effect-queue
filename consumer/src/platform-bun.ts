import { BunRedis, BunRuntime, BunWorker, BunWorkerRunner } from '@effect/platform-bun';
import type { Layer } from 'effect';
import type { Redis } from 'effect/persistence';

export const runMain = BunRuntime.runMain;
export const redis = (url: string): Layer.Layer<Redis.Redis, unknown> => BunRedis.layer({ url });
export const threads = (entry: URL) => BunWorker.layer(() => new globalThis.Worker(entry.href));
/** Bun runs Node's as well, but not in one entry file with its own threads. */
export const processes = undefined;
export const threadRunner = BunWorkerRunner.layer;
