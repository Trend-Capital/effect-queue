import { JobWorker } from '@trendcapital/effect-queue';
// A process that only works. It runs until it is told to stop.
import { Effect, Layer } from 'effect';
import { platform } from './platform.ts';
import { Store } from './store.ts';
import { double, TaskQueue } from './task.queue.ts';

JobWorker.layer(TaskQueue, double(false), { concurrency: 5 }).pipe(
  Layer.provide(Store),
  Layer.launch,
  Effect.onInterrupt(() => Effect.sync(() => process.stdout.write('worker stopped\n'))),
  platform.runMain,
);
