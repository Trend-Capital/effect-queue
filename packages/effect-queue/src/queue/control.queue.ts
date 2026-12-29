import { Effect, Formatter } from 'effect';
import type { Duration } from 'effect';
import type {
  CleanableState,
  EditResult,
  FinishedState,
  PromoteResult,
  RemoveResult,
  RetryResult,
} from '../backend/contract/control.type.ts';
import type { QueueBackend, QueueBackendError, QueueBackendShape } from '../backend/queue-backend.service.ts';
import type { QueueStore } from '../backend/queue-store.definition.ts';
import { isCount, toMillis } from '../job/job-options.util.ts';
import { invalidPriority } from '../job/job-priority.util.ts';
import { JobState } from '../job/job.type.ts';
import { InvalidJobOptionsError } from './invalid-job-options.error.ts';

const FINISHED: ReadonlySet<JobState> = new Set([JobState.COMPLETED, JobState.FAILED, JobState.CANCELLED]);
const CLEANABLE: ReadonlySet<JobState> = new Set([
  ...FINISHED,
  JobState.WAITING,
  JobState.DELAYED,
  JobState.WAITING_CHILDREN,
]);

type Control<A, Store> = Effect.Effect<A, QueueBackendError, Store>;
type CheckedControl<A, Store> = Effect.Effect<A, QueueBackendError | InvalidJobOptionsError, Store>;

/**
 * What the owner of a queue does to its jobs. The methods for one job are one atomic step, and answer with what came of
 * it. Those for many (`promoteAll`, `retryJobs`, `removeMany`, `drain` and `clean`) go in batches, so that workers and
 * dispatches carry on meanwhile. Interrupt one, and calling it again does the rest.
 */
export type ControlMethods<Store = QueueBackend> = {
  /** Puts a delayed job in line at once, whether it waits for its first run or for a retry. */
  readonly promote: (id: string) => Control<PromoteResult, Store>;
  /** Promotes every job that is delayed now. Returns how many. */
  readonly promoteAll: () => Control<number, Store>;
  /**
   * Makes a job due after `delay` from now, whether it is delayed or already in line. A parent that waits for its children
   * has the delay changed that follows them.
   */
  readonly changeDelay: (id: string, delay: Duration.Input) => CheckedControl<EditResult, Store>;
  /** Gives a job the place in line that it would have, had it been dispatched with this priority. */
  readonly changePriority: (id: string, priority: number) => CheckedControl<EditResult, Store>;
  /**
   * Moves a finished job back to waiting, as if it had never run. In a flow, a parent that still waits for its children
   * waits for this one again, and so does a parent that its failure had failed. A parent that a child failed is
   * `'failed-by-child'`: retry the child. If that is gone, the parent is retried, and finds the failure among its children.
   */
  readonly retryJob: (id: string) => Control<RetryResult, Store>;
  /**
   * `retryJob` for the jobs that are in a state now, or the first `limit` of them to have ended. Returns how many. It leaves out
   * every job that a child failed, also if the child is gone.
   */
  readonly retryJobs: (options: {
    readonly state: FinishedState;
    readonly limit?: number | undefined;
  }) => CheckedControl<number, Store>;
  /**
   * Removes a job that is not active, and frees its deduplication key. The jobs below it in a flow run on by themselves,
   * unless `children` removes them too. Then nothing is removed if any of them is active.
   */
  readonly remove: (id: string, options?: { readonly children?: boolean | undefined }) => Control<RemoveResult, Store>;
  /** `remove` for several jobs. Returns what came of each, in order. */
  readonly removeMany: (ids: ReadonlyArray<string>) => Control<ReadonlyArray<RemoveResult>, Store>;
  /**
   * Removes the jobs that wait now, and with `delayed` those that are delayed, so that nothing dispatched before is left to
   * start. Running and finished jobs stay, and parents that wait for a child elsewhere. Returns how many it removed.
   */
  readonly drain: (options?: { readonly delayed?: boolean | undefined }) => Control<number, Store>;
  /**
   * Removes the jobs in a state that ended at least `olderThan` ago, or for a state that is not final, that were
   * dispatched that long ago. At most `limit`, for finished jobs those that ended first. Returns how many.
   */
  readonly clean: (options: {
    readonly state: CleanableState;
    readonly olderThan: Duration.Input;
    readonly limit?: number | undefined;
  }) => CheckedControl<number, Store>;
  /** Deletes the queue's events but the last `count`. Returns how many. */
  readonly trimEvents: (count: number) => CheckedControl<number, Store>;
};

export function controlMethods<Store>({
  name: queue,
  store,
}: {
  readonly name: string;
  readonly store: QueueStore<Store>;
}): ControlMethods<Store> {
  const withBackend = <A, E>(f: (backend: QueueBackendShape) => Effect.Effect<A, E>) =>
    Effect.flatMap(Effect.service(store), f);
  return {
    promote: (id) => withBackend((backend) => backend.promote(queue, id)),
    promoteAll: () => withBackend((backend) => backend.promoteAll(queue)),
    changeDelay: (id, delay) => {
      const delayMs = toMillis(delay);
      return delayMs === undefined
        ? invalidDuration('delay', delay)
        : withBackend((backend) => backend.changeDelay(queue, id, delayMs));
    },
    changePriority: (id, priority) => {
      const reason = invalidPriority(priority);
      return reason === undefined
        ? withBackend((backend) => backend.changePriority(queue, id, priority))
        : invalid(reason);
    },
    retryJob: (id) => withBackend((backend) => backend.retryJob(queue, id)),
    retryJobs: (options) => {
      const reason = invalidState(options.state, FINISHED) ?? invalidLimit(options.limit);
      return reason === undefined ? withBackend((backend) => backend.retryJobs(queue, options)) : invalid(reason);
    },
    remove: (id, options) => withBackend((backend) => backend.remove(queue, id, options)),
    removeMany: (ids) => withBackend((backend) => backend.removeMany(queue, ids)),
    drain: (options = {}) => withBackend((backend) => backend.drain(queue, options)),
    clean: ({ limit, olderThan, state }) => {
      const olderThanMs = toMillis(olderThan);
      if (olderThanMs === undefined) {
        return invalidDuration('olderThan', olderThan);
      }
      const reason = invalidState(state, CLEANABLE) ?? invalidLimit(limit);
      return reason === undefined
        ? withBackend((backend) => backend.clean(queue, { state, olderThanMs, limit }))
        : invalid(reason);
    },
    trimEvents: (count) => {
      return isCount(count)
        ? withBackend((backend) => backend.trimEvents(queue, count))
        : invalid(`count must be a non-negative integer, got ${count}`);
    },
  };
}

function invalid(message: string): Effect.Effect<never, InvalidJobOptionsError> {
  return Effect.fail(new InvalidJobOptionsError({ message }));
}

function invalidDuration(name: string, value: Duration.Input): Effect.Effect<never, InvalidJobOptionsError> {
  return invalid(`${name} must be a valid, finite, non-negative duration, got ${Formatter.format(value)}`);
}

function invalidLimit(limit: number | undefined): string | undefined {
  return limit === undefined || limit === Infinity || isCount(limit)
    ? undefined
    : `limit must be a non-negative integer, got ${limit}`;
}

function invalidState(state: JobState, valid: ReadonlySet<JobState>): string | undefined {
  return valid.has(state) ? undefined : `state must be one of ${[...valid].join(', ')}, got ${state}`;
}
