import { Sandbox } from '@trendcapital/effect-queue/sandbox';
// The entry file of a sandbox thread.
import { Layer } from 'effect';
import { platform } from './platform.ts';
import { double, TaskQueue } from './task.queue.ts';

Sandbox.serve(TaskQueue, double(true)).pipe(Layer.provide(platform.threadRunner), Layer.launch, platform.runMain);
