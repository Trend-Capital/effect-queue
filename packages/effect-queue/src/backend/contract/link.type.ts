import type { Effect } from 'effect';
import type { JobRecord } from '../../job/job.type.ts';
import type { QueueBackendError } from '../queue-backend.service.ts';

/**
 * What a flow with children in another store needs of each of the two (`docs/design.md`, "Flows across stores"). A child
 * there has a **stand-in** here, on a queue that `isStandInQueue` knows, which is a child like any other: so what its end
 * means for the parent is decided in one step. In the child's store its parent is a **reporter**, on a queue that
 * `isReporterQueue` knows, which runs once the child has ended.
 *
 * The other operations have these rules for the two:
 *
 * - **A stand-in that was claimed before counts as running until it has ended**, because its child may be there: `remove`
 *   with `children` answers `active`, and `removePendingChildren` leaves it.
 * - **`cancel` of such a stand-in** ends nothing. It takes the job from its holder, if it has one, stores `packCancel` of the
 *   reason as its progress, puts it in line at once and answers `requested`. Whoever claims it cancels the child. One that was
 *   never claimed is cancelled like any job.
 * - **A parent that a stand-in fails** has a `failedReason` that names the child: `childFailedReason` makes it of the id.
 * - **`retryJob` of a child whose reporter has finished** makes the reporter wait for it again, so that it reports the new
 *   outcome as well. If the child had failed, that holds for a reporter in any state, and one that is active is taken from
 *   its holder. So no holder ends a reporter with an outcome that is no longer that of the child.
 */
export type LinkOperations = {
  /**
   * Claims jobs by their ids, wherever they are in line: those of them that are `WAITING` or `DELAYED`. Neither limits nor a
   * pause hold it up. The others are left alone. It is as if `claim` had come to these jobs.
   */
  readonly claimJobs: (
    queue: string,
    ids: ReadonlyArray<string>,
    options: { readonly token: string; readonly lockMs: number },
  ) => Effect.Effect<ReadonlyArray<JobRecord>, QueueBackendError>;
};
