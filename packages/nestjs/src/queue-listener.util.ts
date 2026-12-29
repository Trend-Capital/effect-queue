import { Effect } from 'effect';
import { QueueStore } from 'effect-queue';
import type { QueueEvent } from 'effect-queue';
import type { EventSource } from './event-source.type.ts';
import type { ProviderLookup } from './provider-lookup.service.ts';
import { QUEUE_EVENT_KEY } from './queue-event.decorator.ts';
import type { QueueEventMark } from './queue-event.decorator.ts';
import type { QueueRuntime } from './queue-runtime.service.ts';
import { getQueueToken, storeNameOf } from './token.util.ts';

/** The queues that methods of the app listen to with `@OnQueueEvent`. */
export function queueSources(providers: ProviderLookup, runtime: QueueRuntime): ReadonlyArray<EventSource<QueueEvent>> {
  const methods = providers.markedMethods<QueueEventMark>(QUEUE_EVENT_KEY);
  // By name, since each `JobQueue.group` with one name and store is the same queue.
  return [...Map.groupBy(methods, ({ mark }) => getQueueToken(mark.group)).values()].flatMap((ofQueue) => {
    const [first] = ofQueue;
    if (first === undefined) {
      return [];
    }
    const { name, store } = first.mark.group;
    runtime.requireStore(storeNameOf({ store }));
    const backend = Effect.service(QueueStore.storeOf<unknown>({ store }));
    return {
      name: `the events of ${name}`,
      open: Effect.map(backend, ({ events }) => events(name)),
      // The stream first asks the store where it is, and does not say when it knows. What is asked after it is answered later.
      settle: Effect.flatMap(backend, ({ time }) => time(name)),
      listeners: ofQueue.map(({ call, mark, name: method }) => ({
        description: `@OnQueueEvent ${method}`,
        accepts: ({ type }) => type === mark.type,
        call,
      })),
    };
  });
}
