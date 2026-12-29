import { Effect } from 'effect';
import type { ChildFailurePolicy } from '../job/job.type.ts';
import { childOfStandIn, isStandInQueue, storeOfStandIns } from './link.util.ts';
import type { NewFlow, NewFlowChild, NewJob } from './queue-backend.service.ts';

/** The longest time that every store can add to the present: 142,000 years. */
const MAX_MS = 2 ** 52;

/**
 * A duration in whole, non-negative milliseconds, rounded up so that a delay never ends early. Every number has to go
 * through this before it reaches a store, which takes no fraction, and no exponent as a larger one is written with.
 */
export function whole(value: number): number {
  return value > 0 ? Math.min(MAX_MS, Math.ceil(value)) : 0;
}

/** Why a child that no longer exists counts as failed. */
export const REMOVED_REASON = 'removed before it finished';

export function stalledReason(maxStalledCount: number): string {
  return `job stalled more than ${maxStalledCount} time(s)`;
}

/** Why flows were not added that came after their `notAfter`. */
export const LATE_REASON = 'the flows came too late to be added';

/** Why a parent failed. Names the child itself where a stand-in failed for it. The Redis scripts build the same text. */
export function childFailedReason(queue: string, id: string, reason: string): string {
  const child = isStandInQueue(queue) ? childOfStandIn(id) : undefined;
  return child === undefined
    ? `child job ${id} on ${queue} failed: ${reason}`
    : `child job ${child.id} on ${child.queue} in the store ${storeOfStandIns(queue)} failed: ${reason}`;
}

/** Why a child that was cancelled counts as failed. The Redis scripts build the same text. */
export function cancelledReason(reason: string | undefined): string {
  return reason === undefined ? 'cancelled' : `cancelled: ${reason}`;
}

/**
 * When a job is due, as one number: its delay in milliseconds, or below zero the point in time, in epoch milliseconds.
 * The store makes a delay of that with its own clock, once the delay starts. So both take the same room.
 */
export function dueCode({ atMs, delayMs }: Pick<NewJob, 'atMs' | 'delayMs'>): number {
  if (atMs !== undefined) {
    return 0 - whole(atMs);
  }
  return whole(delayMs);
}

/** The delay from now on that a `dueCode` stands for. */
export function delayFrom(code: number, now: number): number {
  return code < 0 ? Math.max(0, -code - now) : code;
}

/** The most characters that calls which are sent together bring to the store, unless one of them alone has more. */
export const MAX_BATCH_SIZE = 1_000_000;

/** `items` in order, in parts of at most `maxCount` that are not too large for one call. */
export function splitBatch<A>(
  items: ReadonlyArray<A>,
  maxCount: number,
  sizeOf: (item: A) => number,
): ReadonlyArray<ReadonlyArray<A>> {
  const parts: Array<Array<A>> = [];
  let part: Array<A> = [];
  let size = 0;
  for (const item of items) {
    const itemSize = sizeOf(item);
    if (part.length === maxCount || (part.length > 0 && size + itemSize > MAX_BATCH_SIZE)) {
      parts.push(part);
      part = [];
      size = 0;
    }
    part.push(item);
    size += itemSize;
  }
  return part.length === 0 ? parts : [...parts, part];
}

/** Runs one batch after another until one is the last. Returns the sum of what they did. */
export function sumBatches<E>(
  batch: (done: number) => Effect.Effect<{ readonly count: number; readonly isLast: boolean }, E>,
): Effect.Effect<number, E> {
  return Effect.gen(function* () {
    let done = 0;
    for (;;) {
      const { count, isLast } = yield* batch(done);
      done += count;
      if (isLast) {
        return done;
      }
    }
  });
}

/** One job of a flow, with its place among the others. */
export type FlowEntry = {
  readonly queue: string;
  readonly job: NewJob;
  readonly childCount: number;
  /** Undefined for the root. */
  readonly parent:
    | {
        readonly queue: string;
        readonly id: string;
        /** The child's place among its siblings. */
        readonly position: number;
        readonly onFailure: ChildFailurePolicy;
      }
    | undefined;
};

/** The jobs of a flow, every parent before its children. */
export function flattenFlow(root: NewFlow): ReadonlyArray<FlowEntry> {
  return flattenFrom(root, undefined);
}

/** The same for flows that are added to a job that is there already, from a position among its children on. */
export function flattenChildren(
  parent: { readonly queue: string; readonly id: string },
  children: ReadonlyArray<NewFlowChild>,
  from: number,
): ReadonlyArray<FlowEntry> {
  return children.flatMap((child, i) =>
    flattenFrom(child, { ...parent, position: from + i, onFailure: child.onFailure }),
  );
}

function flattenFrom(root: NewFlow, above: FlowEntry['parent']): ReadonlyArray<FlowEntry> {
  const entries: Array<FlowEntry> = [];
  const visit = (flow: NewFlow, parent: FlowEntry['parent']): void => {
    entries.push({ queue: flow.queue, job: flow.job, childCount: flow.children.length, parent });
    flow.children.forEach((child, position) =>
      visit(child, { queue: flow.queue, id: flow.job.id, position, onFailure: child.onFailure }),
    );
  };
  visit(root, above);
  return entries;
}
