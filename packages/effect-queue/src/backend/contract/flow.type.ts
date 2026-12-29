import type { Effect } from 'effect';
import type { JobRecord, JobState } from '../../job/job.type.ts';
import type {
  ChildRecord,
  Lock,
  LockLostError,
  NewFlow,
  NewFlowChild,
  QueueBackendError,
} from '../queue-backend.service.ts';
import type { AttemptNote } from './history.type.ts';

export type AddFlowsResult =
  /** Per flow, whether its root's id existed. Nothing of such a flow was added. */
  | { readonly _tag: 'Added'; readonly isDuplicate: ReadonlyArray<boolean> }
  /** A root is new, but the id of a job below it exists. Nothing of any flow was added. */
  | { readonly _tag: 'Conflict'; readonly queue: string; readonly id: string };

export type SuspendResult =
  /** The claim is over. */
  | { readonly _tag: 'Settled'; readonly state: JobState }
  /** The id of one of the children, or of a job below them, exists. Nothing happened: the job is still held. */
  | { readonly _tag: 'Conflict'; readonly queue: string; readonly id: string };

/** A child, with its place among the children that its parent has ever had. The place never changes. */
export type ChildEntry = {
  readonly position: number;
  readonly record: ChildRecord;
  /** Its job, if that was asked for and the job is still there. */
  readonly job: JobRecord | undefined;
};

export type ChildCounts = {
  readonly pending: number;
  readonly completed: number;
  /** Whatever their failure means for the parent. */
  readonly failed: number;
};

export type ChildPage = {
  readonly children: ReadonlyArray<ChildEntry>;
  /** The position to go on from, or undefined after the last page. */
  readonly next: number | undefined;
  /** Of all the children of the parent. */
  readonly counts: ChildCounts;
};

export type DetachResult = 'detached' | 'not-found' | 'no-parent';

export type FlowOperations = {
  /**
   * `addFlow` for many flows: all of them, or none. No two jobs of one call may have the same id, here and in `suspend`. The jobs of a big flow may be put in place in several steps after the
   * one that decides, in which case a crash in between is made good by the next stalled sweep of the first root's queue. No
   * parent runs before its children have, whichever of them are there yet.
   *
   * With `notAfter`, a point in time by the store's clock, it adds nothing later than that and fails, however long the call was
   * under way. So a caller that stops for an hour cannot add what was dealt with meanwhile.
   */
  readonly addFlows: (
    flows: ReadonlyArray<NewFlow>,
    options?: { readonly notAfter?: number | undefined },
  ) => Effect.Effect<AddFlowsResult, QueueBackendError>;

  /**
   * Ends the claim of an active job without counting an attempt, and adds `children` to it, in one atomic step. The job is
   * `WAITING_CHILDREN` then, and holds no slot, until none of its children is pending, those of before included. It is
   * put in line like the parent of a flow is, without a delay.
   *
   * `key` names the wait, and is kept with the job, in `JobRecord.waits`. If the job has waited under that key already,
   * no child is added. A job with nothing to wait for goes to `WAITING`. One that a child has failed, which counts from
   * now on, is `FAILED`. As with every settlement, one that is to be cancelled is `CANCELLED`, without the children.
   *
   * With a `note`, the run is recorded as `SUSPENDED`.
   */
  readonly suspend: (
    queue: string,
    options: Lock & {
      readonly key: string;
      readonly children: ReadonlyArray<NewFlowChild>;
      readonly note?: AttemptNote | undefined;
    },
  ) => Effect.Effect<SuspendResult, QueueBackendError | LockLostError>;

  /** The children of a job from a position on, at most `limit` of them. Empty if it has none or does not exist. */
  readonly getChildPage: (
    queue: string,
    id: string,
    options: { readonly from: number; readonly limit: number; readonly withJobs?: boolean | undefined },
  ) => Effect.Effect<ChildPage, QueueBackendError>;

  /**
   * Makes a job a job of its own: its parent forgets it, as if it had never been a child. That can put the parent in line.
   * A parent that this child has failed stays failed, but `retryJob` works on it then.
   */
  readonly detachChild: (queue: string, id: string) => Effect.Effect<DetachResult, QueueBackendError>;

  /**
   * Removes the children of a job that are not active and have not finished, with the jobs below them, and makes the
   * parent forget them. A child with an active job below it is left alone. That can put the parent in line. Returns how
   * many children were removed. Each child is removed in one atomic step, but not all of them together.
   */
  readonly removePendingChildren: (queue: string, id: string) => Effect.Effect<number, QueueBackendError>;
};
