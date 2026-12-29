import { Sandbox } from '@trendcapital/effect-queue/sandbox';
// The same jobs with their handler in threads, and in processes on Node.
import { Effect, Layer } from 'effect';
import { platform } from './platform.ts';
import { Store } from './store.ts';
import { checkTasks } from './task.check.ts';
import { TaskQueue } from './task.queue.ts';

// The entry file sits next to this one, as `.ts` in the source and `.js` once it is compiled.
const entry = new URL(import.meta.url.replace(/sandbox\.(\w+)$/, 'sandbox.entry.$1'));
const { processes, threads } = platform;

Effect.forEach(processes === undefined ? [threads] : [threads, processes], (start) => {
  const Worker = Sandbox.layer(TaskQueue, { size: 2 }).pipe(Layer.provide(start(entry)));
  return Effect.andThen(checkTasks(true), TaskQueue.obliterate()).pipe(Effect.provide(Worker));
}).pipe(Effect.provide(Store), platform.runMain);
