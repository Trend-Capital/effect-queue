import { NodeRedis, NodeRuntime, NodeWorker, NodeWorkerRunner } from '@effect/platform-node';
import type { Layer } from 'effect';
import type { Redis } from 'effect/persistence';
import WorkerThreads from 'node:worker_threads';

export const runMain = NodeRuntime.runMain;
export const redis = (url: string): Layer.Layer<Redis.Redis, unknown> => NodeRedis.layer({ url });
export const threads = (entry: URL) => NodeWorker.layer(() => new WorkerThreads.Worker(entry));
export const threadRunner = NodeWorkerRunner.layer;
