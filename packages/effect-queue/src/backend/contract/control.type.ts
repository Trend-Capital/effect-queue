import type { Effect } from 'effect';
import type { JobTags } from '../../job/job-metadata.util.ts';
import type { JobState } from '../../job/job.type.ts';
import type { QueueBackendError } from '../queue-backend.service.ts';

/** `active`: the job is running, or with `children` one below it is. Nothing was removed. */
export type RemoveResult = 'removed' | 'not-found' | 'active';

/** `not-delayed`: it is in line already, waits for its children, runs or has ended. */
export type PromoteResult = 'promoted' | 'not-delayed' | 'not-found';

/** What came of changing a job that is stored. A running job is not changed: its handler has what it was claimed with. */
export type EditResult = 'changed' | 'active' | 'finished' | 'not-found';

/**
 * - `unfinished`: it waits for its turn already, or it runs.
 * - `failed-by-child`: a child whose failure fails it has failed. Retry that child, and the job waits for it again. If no
 *   such child is there any more, the job is retried, and finds their failures as if they had been added with `ignore`.
 */
export type RetryResult = 'retried' | 'unfinished' | 'failed-by-child' | 'not-found';

export type FinishedState = JobState.COMPLETED | JobState.FAILED | JobState.CANCELLED;

/** The states whose jobs `clean` can remove: every one but `ACTIVE`. */
export type CleanableState = Exclude<JobState, JobState.ACTIVE>;

/**
 * Operations on jobs from outside, by whoever runs the queue. The first ones are for one job, and one atomic step each.
 *
 * The others are for as many jobs as there are, so they go in batches, each an atomic step that is short enough not to
 * hold up the store's other clients. Workers and dispatches go on in between. A call deals with the jobs that are there
 * as it starts, and each of them once: not with those dispatched after, nor again with one that has run meanwhile. If it
 * is interrupted, what it did stays done, and calling it again does the rest.
 */
export type ControlOperations = {
  /** Puts a delayed job in line at once, whether it waits for its first run or for a retry. */
  readonly promote: (queue: string, id: string) => Effect.Effect<PromoteResult, QueueBackendError>;

  /**
   * Makes a job due `delayMs` from now, whether it is delayed or already in line. A job that waits for its children has
   * its delay changed, which starts when they have finished.
   */
  readonly changeDelay: (queue: string, id: string, delayMs: number) => Effect.Effect<EditResult, QueueBackendError>;

  /** Gives a job the place in line it would have, had it been dispatched with this priority. */
  readonly changePriority: (
    queue: string,
    id: string,
    priority: number,
  ) => Effect.Effect<EditResult, QueueBackendError>;

  /**
   * Replaces a job's data. A claim at the same moment either gets the new data, or the answer is `active`. That of a
   * finished job is replaced too, for when it is retried. With `tags`, they replace all that the job had: its metadata, and
   * what `search` finds it by.
   */
  readonly updatePayload: (
    queue: string,
    id: string,
    data: string,
    tags?: JobTags,
  ) => Effect.Effect<Exclude<EditResult, 'finished'>, QueueBackendError>;

  /**
   * Removes a job that is not active, and frees its deduplication key, in every mode. With `children` it removes every
   * job below it in its flow too, finished ones included, or none if any of them is active.
   */
  readonly remove: (
    queue: string,
    id: string,
    options?: { readonly children?: boolean | undefined },
  ) => Effect.Effect<RemoveResult, QueueBackendError>;

  /**
   * Moves a finished job back to waiting, as if it had never run: its attempts are counted anew, and its result and the
   * reason it was cancelled for are gone. What `getAttempts` and `getLogs` return stays, and is added to.
   *
   * A parent that still waits for its children waits for a child that is retried, and one that the failure of that
   * child, and of no other, had failed goes back to `WAITING_CHILDREN`. A parent that has been put in line since keeps
   * the result it was given.
   */
  readonly retryJob: (queue: string, id: string) => Effect.Effect<RetryResult, QueueBackendError>;

  /** `promote` for every delayed job. Returns how many there were. */
  readonly promoteAll: (queue: string) => Effect.Effect<number, QueueBackendError>;

  /**
   * `retryJob` for up to `limit` jobs in a state, those that finished first before the others. A parent that a failed child
   * keeps from it has its turn once that child is retried. Returns how many it retried.
   */
  readonly retryJobs: (
    queue: string,
    options: { readonly state: FinishedState; readonly limit?: number | undefined },
  ) => Effect.Effect<number, QueueBackendError>;

  /** `remove` for several jobs, in order. Returns what came of each. */
  readonly removeMany: (
    queue: string,
    ids: ReadonlyArray<string>,
  ) => Effect.Effect<ReadonlyArray<RemoveResult>, QueueBackendError>;

  /**
   * Removes every waiting job, and with `delayed` every delayed one, with what `keep-last` has put aside for them. A
   * parent that this puts in line is removed as well. Returns how many jobs it removed.
   */
  readonly drain: (
    queue: string,
    options: { readonly delayed?: boolean | undefined },
  ) => Effect.Effect<number, QueueBackendError>;

  /**
   * Removes up to `limit` jobs in a state: finished ones that ended at least `olderThanMs` ago, those that ended first
   * before the others, and jobs in the other states that were dispatched that long ago. Returns how many.
   *
   * A finished job goes as its retention would have it: without an event, and a `throttle` key stays for its time. For
   * any other this is `remove`.
   */
  readonly clean: (
    queue: string,
    options: {
      readonly state: CleanableState;
      readonly olderThanMs: number;
      readonly limit?: number | undefined;
    },
  ) => Effect.Effect<number, QueueBackendError>;

  /** Deletes the oldest events but the last `count`. Returns how many. */
  readonly trimEvents: (queue: string, count: number) => Effect.Effect<number, QueueBackendError>;
};
