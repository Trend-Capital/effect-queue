// The same jobs with their handler in threads.
import { Effect, Layer } from 'effect';
import { Sandbox } from 'effect-queue/sandbox';
import { platform } from './platform.ts';
import { Store } from './store.ts';
import { checkTasks } from './task.check.ts';
import { TaskQueue } from './task.queue.ts';

// The entry file sits next to this one, as `.ts` in the source and `.js` once it is compiled.
const entry = new URL(import.meta.url.replace(/sandbox\.(\w+)$/, 'sandbox.entry.$1'));
const Worker = Sandbox.layer(TaskQueue, { size: 2 }).pipe(Layer.provide(platform.threads(entry)));

checkTasks(true).pipe(
  Effect.andThen(TaskQueue.obliterate()),
  Effect.provide(Worker.pipe(Layer.provideMerge(Store))),
  platform.runMain,
);
