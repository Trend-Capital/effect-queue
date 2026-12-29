import { Effect, Option } from 'effect';
import type { ChildCounts, ChildEntry } from '../backend/contract/flow.type.ts';
import type { ChildRecord, QueueBackend, QueueBackendError } from '../backend/queue-backend.service.ts';
import { nameOf, storeOf } from '../backend/queue-store.definition.ts';
import type { QueueAddress } from '../backend/queue-store.definition.ts';
import type { JobRecord } from '../job/job.type.ts';
import { childOf } from '../link/stand-in.util.ts';
import { StoreLink } from '../link/store-link.service.ts';
import { MAX_PAGE } from './child.flow.ts';

const DEFAULT_DEPTH = 10;
const DEFAULT_CHILDREN = 20;
const DEFAULT_JOBS = 1_000;
/** Jobs whose children are read at once. */
const READ_CONCURRENCY = 10;

export type FlowTreeOptions = {
  /** How many levels of children to read below the job. 10 by default, and 0 reads the job alone. */
  readonly depth?: number | undefined;
  /** The most children to read of any one job: up to 500, 20 by default. */
  readonly maxChildren?: number | undefined;
  /** The most jobs to read in all, level by level. 1,000 by default. */
  readonly maxJobs?: number | undefined;
};

/** A job of a flow as it is stored, with those below it. */
export type FlowTree = {
  /** The name of the store that it is in. */
  readonly store: string;
  readonly queue: string;
  readonly id: string;
  /** Undefined if the job has been deleted, is still to be added in another store, or is in one that is out of reach. */
  readonly job: JobRecord | undefined;
  /** What its parent knows of it, also once the job is deleted. Undefined for the job that was asked for. */
  readonly outcome: ChildRecord | undefined;
  readonly children: ReadonlyArray<FlowTree>;
  /** How many children it has. More than there are in `children` if an option has left some out. */
  readonly counts: ChildCounts;
};

type Node = Omit<FlowTree, 'children' | 'counts'> & { children: Array<Node>; counts: ChildCounts };

/**
 * A job with the jobs below it, or None if it does not exist. The ends of `depth`, `maxChildren` and `maxJobs` show in the
 * `counts` of a job. To read a flow from its root, follow `job.record.parent` up first. It is not one moment's view: the
 * flow goes on while it is read.
 *
 * With `StoreLink.layer` it goes on into the other stores. Without, the jobs there have an `outcome` but no `job`.
 */
export function getFlow<Store = QueueBackend>(
  queue: QueueAddress<Store>,
  id: string,
  options: FlowTreeOptions = {},
): Effect.Effect<Option.Option<FlowTree>, QueueBackendError, Store> {
  return Effect.gen(function* () {
    const backend = yield* Effect.service(storeOf(queue));
    const store = nameOf(storeOf(queue));
    const linked = Option.getOrUndefined(yield* Effect.serviceOption(StoreLink))?.backends;
    const backendOf = (name: string) => (name === store ? backend : linked?.get(name));
    const job = Option.getOrUndefined(yield* backend.getJob(queue.name, id));
    if (job === undefined) {
      return Option.none();
    }
    const depth = options.depth ?? DEFAULT_DEPTH;
    const maxChildren = Math.min(MAX_PAGE, Math.max(0, Math.floor(options.maxChildren ?? DEFAULT_CHILDREN)));
    let room = Math.max(0, Math.floor(options.maxJobs ?? DEFAULT_JOBS) - 1);

    /** Reads the children of a job, of which there is no room for more than `limit`. Without any it still counts them. */
    const readChildren = (parent: Node, limit: number) =>
      Effect.gen(function* () {
        const own = backendOf(parent.store);
        if (own === undefined) {
          return [];
        }
        const page = { from: 0, limit: Math.max(1, limit), withJobs: limit > 0 };
        const { children, counts } = yield* own.getChildPage(parent.queue, parent.id, page);
        parent.counts = counts;
        return yield* Effect.forEach(children.slice(0, limit), (child) => toNode(parent.store, child), {
          concurrency: READ_CONCURRENCY,
        });
      });

    const toNode = (parentStore: string, { job: stored, record }: ChildEntry) => {
      const place = childOf(parentStore, record);
      const node = (childJob: JobRecord | undefined): Node => ({
        ...place,
        job: childJob,
        outcome: { ...record, queue: place.queue, id: place.id },
        children: [],
        counts: NO_CHILDREN,
      });
      const other = place.store === parentStore ? undefined : backendOf(place.store);
      return other === undefined
        ? Effect.succeed(node(place.store === parentStore ? stored : undefined))
        : Effect.map(other.getJob(place.queue, place.id), (found) => node(Option.getOrUndefined(found)));
    };

    const root: Node = { store, queue: queue.name, id, job, outcome: undefined, children: [], counts: NO_CHILDREN };
    let level = [root];
    for (let below = 0; level.length > 0; below += 1) {
      const next: Array<Node> = [];
      for (let at = 0; at < level.length; at += READ_CONCURRENCY) {
        const parents = level.slice(at, at + READ_CONCURRENCY);
        const limit = below < depth ? Math.min(maxChildren, room) : 0;
        const found = yield* Effect.forEach(parents, (parent) => readChildren(parent, limit), {
          concurrency: READ_CONCURRENCY,
        });
        // In order, so that the jobs that there is room for do not depend on which answer came first.
        parents.forEach((parent, i) => {
          parent.children = (found[i] ?? []).slice(0, room);
          room -= parent.children.length;
          next.push(...parent.children);
        });
      }
      level = next;
    }
    return Option.some(root);
  });
}

const NO_CHILDREN: ChildCounts = { pending: 0, completed: 0, failed: 0 };
