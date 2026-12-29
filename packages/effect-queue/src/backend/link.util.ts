/** What `QueueStore.nameOf` calls the store of `QueueBackend`. */
export const DEFAULT_STORE = 'default';

/**
 * Queues that only `StoreLink` uses, for the edges of flows between two stores. The stores have a few rules for the jobs on
 * them, see `contract/link.type.ts`. A queue of the application cannot have such a name.
 */
const STAND_IN_PREFIX = '~to/';
const REPORTER_PREFIX = '~for/';

/** The queue in a parent's store for the children that are kept in the store called `store`. */
export function standInQueue(store: string): string {
  return STAND_IN_PREFIX + store;
}

/** The queue in a child's store for the parents that are kept in the store with this identity. */
export function reporterQueue(identity: string): string {
  return REPORTER_PREFIX + identity;
}

export function isStandInQueue(queue: string): boolean {
  return queue.startsWith(STAND_IN_PREFIX);
}

export function isReporterQueue(queue: string): boolean {
  return queue.startsWith(REPORTER_PREFIX);
}

/** The store that a queue of stand-ins is about. */
export function storeOfStandIns(queue: string): string {
  return queue.slice(STAND_IN_PREFIX.length);
}

/** What a stand-in that is to be cancelled has as its progress. */
export type CancelNote = { readonly cancel: string };

export function packCancel(reason: string): string {
  return JSON.stringify({ cancel: reason } satisfies CancelNote);
}
