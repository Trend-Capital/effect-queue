// A process that only dispatches, and waits for what `worker.ts` makes of it.
import { Effect } from 'effect';
import { platform } from './platform.ts';
import { Store } from './store.ts';
import { checkTasks } from './task.check.ts';
import { TaskQueue } from './task.queue.ts';

checkTasks(false).pipe(Effect.andThen(TaskQueue.obliterate()), Effect.provide(Store), platform.runMain);
