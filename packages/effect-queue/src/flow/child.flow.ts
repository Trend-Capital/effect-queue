import { Effect, Option, Stream } from 'effect';
import type { Schema } from 'effect';
import type { ChildCounts, DetachResult } from '../backend/contract/flow.type.ts';
import type { ChildRecord, QueueBackend, QueueBackendError } from '../backend/queue-backend.service.ts';
import { nameOf, storeOf } from '../backend/queue-store.definition.ts';
import type { QueueAddress, QueueStore } from '../backend/queue-store.definition.ts';
import type { ChildFailurePolicy } from '../job/job.type.ts';
import { childOf } from '../link/stand-in.util.ts';
import type { JobQueue } from '../queue/job-queue.definition.ts';

const DEFAULT_PAGE = 100;
/** Children that one call to the store reads. */
export const MAX_PAGE = 500;

/** What a parent knows of one of its children. */
export type FlowChild<Result, E = never> = {
  readonly id: string;
  readonly onFailure: ChildFailurePolicy;
} & (
  | { readonly state: 'pending' }
  | { readonly state: 'completed'; readonly result: Result }
  /** It failed for good, was cancelled, or was removed before it finished. `error` is set if the `error` schema fits. */
  | { readonly state: 'failed'; readonly failedReason: string; readonly error: E | undefined }
);

export type FlowChildPage<Result, E = never> = {
  readonly children: ReadonlyArray<FlowChild<Result, E>>;
  /** The `after` of the next page, or undefined after the last one. */
  readonly next: number | undefined;
  /** How many children the parent has, on any queue. */
  readonly counts: ChildCounts;
};

export type FlowChildPageOptions = {
  /** The `next` of the page before. */
  readonly after?: number | undefined;
  /** How many children to look at: 1 to 500, 100 by default. Those on other queues count, but are left out. */
  readonly limit?: number | undefined;
};

/** What reads the stored outcomes of a queue's or a job type's jobs. */
export type OutcomeDecoder<Result, E, R> = {
  readonly name: string;
  readonly decodeResult: (data: string) => Effect.Effect<Result, Schema.SchemaError, R>;
  readonly decodeError: (data: string) => Effect.Effect<Option.Option<E>, never, R>;
};

type ChildQueue<R extends Schema.Constraint, E extends Schema.Constraint> = Pick<
  JobQueue<Schema.Constraint, R, E>,
  'name' | 'result' | 'error' | 'decodeResult' | 'decodeError'
> & { readonly store: QueueStore<unknown> };

/** Of what a parent in `parent` knows of its children, those on a queue, as the jobs that they are there. */
function onQueue(
  parent: QueueStore<unknown>,
  { name, store }: { readonly name: string; readonly store: QueueStore<unknown> },
  records: ReadonlyArray<ChildRecord>,
): ReadonlyArray<ChildRecord> {
  return records.flatMap((record) => {
    const child = childOf(nameOf(parent), record);
    return child.queue === name && child.store === nameOf(store) ? [{ ...record, id: child.id }] : [];
  });
}

export function decodeChild<Result, E, R>(
  decoder: Omit<OutcomeDecoder<Result, E, R>, 'name'>,
  { error, failedReason, id, onFailure, result, state }: ChildRecord,
): Effect.Effect<FlowChild<Result, E>, Schema.SchemaError, R> {
  return Effect.gen(function* (): Effect.fn.Return<FlowChild<Result, E>, Schema.SchemaError, R> {
    switch (state) {
      case 'pending':
        return { id, onFailure, state };
      case 'completed':
        return { id, onFailure, state, result: yield* decoder.decodeResult(result ?? 'null') };
      case 'failed':
        return {
          id,
          onFailure,
          state,
          failedReason: failedReason ?? '',
          error: error === undefined ? undefined : Option.getOrUndefined(yield* decoder.decodeError(error)),
        };
    }
  });
}

/**
 * The children of a job that are on one queue, in the order they were dispatched, with their results. A handler calls
 * it with its own job's id to read what it waited for. For a group, pass `Work.queue`: a result carries its type's
 * name. The outcomes are stored with the parent, so they are there even if the children have been deleted. For more
 * children than fit in memory there are `streamChildren` and `getChildrenPage`.
 */
export function getChildren<R extends Schema.Constraint, E extends Schema.Constraint, Store = QueueBackend>(
  parent: QueueAddress<Store>,
  parentId: string,
  child: ChildQueue<R, E>,
): Effect.Effect<
  ReadonlyArray<FlowChild<R['Type'], E['Type']>>,
  QueueBackendError | Schema.SchemaError,
  Store | R['DecodingServices'] | E['DecodingServices']
> {
  return Effect.gen(function* () {
    const backend = yield* Effect.service(storeOf(parent));
    const records = yield* backend.getChildren(parent.name, parentId);
    return yield* Effect.forEach(onQueue(storeOf(parent), child, records), (record) => decodeChild(child, record));
  });
}

/**
 * A page of `getChildren`, with the number of children there are in each state. A page can be short, or empty, and still
 * have a `next`: it says so if some of its children are on other queues.
 */
export function getChildrenPage<R extends Schema.Constraint, E extends Schema.Constraint, Store = QueueBackend>(
  parent: QueueAddress<Store>,
  parentId: string,
  child: ChildQueue<R, E>,
  options: FlowChildPageOptions = {},
): Effect.Effect<
  FlowChildPage<R['Type'], E['Type']>,
  QueueBackendError | Schema.SchemaError,
  Store | R['DecodingServices'] | E['DecodingServices']
> {
  return Effect.gen(function* () {
    const backend = yield* Effect.service(storeOf(parent));
    const page = yield* backend.getChildPage(parent.name, parentId, {
      from: Math.max(0, Math.floor(options.after ?? 0)),
      limit: Math.min(MAX_PAGE, Math.max(1, Math.floor(options.limit ?? DEFAULT_PAGE))),
    });
    return {
      children: yield* Effect.forEach(
        onQueue(
          storeOf(parent),
          child,
          page.children.map(({ record }) => record),
        ),
        (record) => decodeChild(child, record),
      ),
      next: page.next,
      counts: page.counts,
    };
  });
}

/** `getChildren` page by page, for a parent with very many. Not one moment's view: children end while it reads. */
export function streamChildren<R extends Schema.Constraint, E extends Schema.Constraint, Store = QueueBackend>(
  parent: QueueAddress<Store>,
  parentId: string,
  child: ChildQueue<R, E>,
): Stream.Stream<
  FlowChild<R['Type'], E['Type']>,
  QueueBackendError | Schema.SchemaError,
  Store | R['DecodingServices'] | E['DecodingServices']
> {
  return Stream.paginate(0, (after) =>
    Effect.map(getChildrenPage(parent, parentId, child, { after, limit: MAX_PAGE }), ({ children, next }) => [
      children,
      Option.fromUndefinedOr(next),
    ]),
  );
}

/**
 * Makes a job independent of its parent, which forgets it: the parent no longer waits for it, nor hears of its outcome.
 * A parent that this child has failed stays failed, but can be retried then. Answers `'no-parent'` for a job without one.
 */
export function detach<Store = QueueBackend>(
  queue: QueueAddress<Store>,
  id: string,
): Effect.Effect<DetachResult, QueueBackendError, Store> {
  return Effect.flatMap(Effect.service(storeOf(queue)), (backend) => backend.detachChild(queue.name, id));
}

/**
 * Removes the children of a job that no worker has started, with the jobs below them, and returns how many children that
 * were. The parent forgets them, and goes on if it waited for nothing else. A child that runs, has finished, or has a
 * running job below it stays. Not one atomic step, but it can be repeated.
 */
export function removeUnprocessedChildren<Store = QueueBackend>(
  parent: QueueAddress<Store>,
  parentId: string,
): Effect.Effect<number, QueueBackendError, Store> {
  return Effect.flatMap(Effect.service(storeOf(parent)), (backend) =>
    backend.removePendingChildren(parent.name, parentId),
  );
}
