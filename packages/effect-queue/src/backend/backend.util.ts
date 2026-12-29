import type { ChildFailurePolicy } from '../job/job.type.ts';
import type { NewFlow, NewJob } from './queue-backend.service.ts';

/** Why a child that no longer exists counts as failed. */
export const REMOVED_REASON = 'removed before it finished';

export function stalledReason(maxStalledCount: number): string {
  return `job stalled more than ${maxStalledCount} time(s)`;
}

/** Why a parent failed. The Redis scripts build the same text. */
export function childFailedReason(queue: string, id: string, reason: string): string {
  return `child job ${id} on ${queue} failed: ${reason}`;
}

/** Why a child that was cancelled counts as failed. The Redis scripts build the same text. */
export function cancelledReason(reason: string | undefined): string {
  return reason === undefined ? 'cancelled' : `cancelled: ${reason}`;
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
  const entries: Array<FlowEntry> = [];
  const visit = (flow: NewFlow, parent: FlowEntry['parent']): void => {
    entries.push({ queue: flow.queue, job: flow.job, childCount: flow.children.length, parent });
    flow.children.forEach((child, position) =>
      visit(child, { queue: flow.queue, id: flow.job.id, position, onFailure: child.onFailure }),
    );
  };
  visit(root, undefined);
  return entries;
}
