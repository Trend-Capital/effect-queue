import { QueueStore } from '@trendcapital/effect-queue';

/** What names a queue, and the store that it is in unless that is the default one. A `JobQueue.group` is one. */
export type QueueReference = Pick<QueueStore.QueueAddress<unknown>, 'name' | 'store'>;

// Nest puts a token that it cannot find in its error, so each says how to make it findable.

/** `EffectQueueModule.forRoot()`, or `EffectQueueModule.forRoot({ store: emails })`. */
export function describeStore(name: string): string {
  return name === 'default' ? 'EffectQueueModule.forRoot()' : `EffectQueueModule.forRoot({ store: ${name} })`;
}

/** The injection token of a group's `PromiseQueue`, to get it from an app or to override it in a test. */
export function getQueueToken(group: QueueReference): string {
  return `EffectQueueModule.forFeature([${placeOf(group)}])`;
}

/** The injection token of a worker's `PromiseWorker`. `name` is that of its options. */
export function getWorkerToken(group: QueueReference, name?: string): string {
  return `EffectQueueModule.worker(${placeOf(group)}${name === undefined ? '' : `, { name: ${JSON.stringify(name)} }`})`;
}

/** The name of the store that a queue is in. */
export function storeNameOf({ store }: Pick<QueueReference, 'store'>): string {
  return QueueStore.nameOf(QueueStore.storeOf({ store }));
}

/** The injection token of what `forRoot` was given, or its factory made, to override it in a test. */
export function getOptionsToken(store?: QueueStore.QueueStore<unknown>): string {
  return `${describeStore(storeNameOf({ store }))} options`;
}

/** Names a queue. Two stores can have queues of one name. */
function placeOf(group: QueueReference): string {
  const store = storeNameOf(group);
  // Quoted, as a name can have anything in it.
  const [queue, place] = [JSON.stringify(group.name), JSON.stringify(store)];
  return store === 'default' ? queue : `${queue} in ${place}`;
}
