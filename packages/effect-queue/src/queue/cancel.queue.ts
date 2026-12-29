import { Effect } from 'effect';
import type { CancelOptions, CancelResult } from '../backend/contract/cancel.type.ts';
import type { QueueBackend, QueueBackendError } from '../backend/queue-backend.service.ts';
import type { QueueStore } from '../backend/queue-store.definition.ts';
import { count } from '../job/job-metric.util.ts';
import { jobsCancelled } from '../job/job.metric.ts';

export type CancelMethods<Store = QueueBackend> = {
  /**
   * Cancels a job, so that it does not run, or not again. Returns what came of it: `'cancelled'` for a job that was not
   * running, `'requested'` for one that is, whose worker interrupts the handler within about a second, `'finished'` for
   * one that had ended already, and `'not-found'`.
   *
   * A request stays with the job: however the run ends, also if its worker is gone, the job ends as `CANCELLED`. In a
   * flow, a cancelled job counts as a failed child. With `children`, the unfinished jobs below it are cancelled too, in
   * the same atomic step, and then the result is still that of the job itself.
   */
  readonly cancel: (id: string, options?: CancelOptions) => Effect.Effect<CancelResult, QueueBackendError, Store>;
  /** `cancel` for the job that holds a deduplication key. */
  readonly cancelByDeduplication: (
    deduplicationId: string,
    options?: Pick<CancelOptions, 'reason'>,
  ) => Effect.Effect<CancelResult, QueueBackendError, Store>;
};

export function cancelMethods<Store>({
  name: queue,
  store,
}: {
  readonly name: string;
  readonly store: QueueStore<Store>;
}): CancelMethods<Store> {
  const counted = <E, R>(cancellation: Effect.Effect<CancelResult, E, R>) =>
    Effect.tap(cancellation, (result) => (result === 'cancelled' ? count(jobsCancelled, { queue }, 1) : Effect.void));
  return {
    cancel: (id, options = {}) =>
      counted(Effect.flatMap(Effect.service(store), (backend) => backend.cancel(queue, id, options))),
    cancelByDeduplication: (deduplicationId, options = {}) =>
      counted(
        Effect.flatMap(Effect.service(store), (backend) =>
          backend.cancelByDeduplication(queue, deduplicationId, options),
        ),
      ),
  };
}
