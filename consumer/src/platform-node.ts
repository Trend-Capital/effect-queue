import { NodeRedis, NodeRuntime, NodeWorker, NodeWorkerRunner } from '@effect/platform-node';
import type { Layer } from 'effect';
import type { Redis } from 'effect/persistence';
import ChildProcess from 'node:child_process';
import WorkerThreads from 'node:worker_threads';

export const runMain = NodeRuntime.runMain;
export const redis = (url: string): Layer.Layer<Redis.Redis, unknown> => NodeRedis.layer({ url });
export const threads = (entry: URL) => NodeWorker.layer(() => new WorkerThreads.Worker(entry));
export const processes = (entry: URL) => NodeWorker.layer(() => ChildProcess.fork(entry));
export const threadRunner = NodeWorkerRunner.layer;
