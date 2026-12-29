import type { Effect, Scope } from 'effect';
import type { AddResult, NewJob, QueueBackendError } from '../queue-backend.service.ts';

/** How a job ended, or why nobody will ever know. */
export type JobEnd =
  | { readonly state: 'completed'; readonly result: string }
  | { readonly state: 'failed'; readonly reason: string; readonly error: string | undefined }
  | { readonly state: 'cancelled'; readonly reason: string | undefined }
  /** It was removed before it finished, on its own or with its queue. */
  | { readonly state: 'removed' }
  /** There is no such job: it never existed, or was deleted before this call. */
  | { readonly state: 'not-found' };

export type AwaitedJob = AddResult & {
  /** Waits for the end of the job that stands for the dispatch. */
  readonly end: Effect.Effect<JobEnd, QueueBackendError>;
};

export type ResultOperations = {
  /**
   * Waits until a job has ended for good, and at once returns how one did that has. A job that is retried has not ended.
   * An id that `keep-last` gave out for a dispatch it keeps for later can be waited for before its job exists.
   *
   * The wait is registered in the step that reads the job's state, and whatever ends the job answers it in the same step.
   * So no end is missed: not if retention deletes the job at once, and not if the connection is lost meanwhile. A job that
   * nobody waits for costs no more than one that has no such operation.
   *
   * Any number of waits of a process share one connection to the store.
   */
  readonly awaitResult: (queue: string, id: string) => Effect.Effect<JobEnd, QueueBackendError>;

  /**
   * `add` for one job, with a wait for it that is there before any worker can have the job. The wait ends with the
   * scope.
   */
  readonly addAwaited: (queue: string, job: NewJob) => Effect.Effect<AwaitedJob, QueueBackendError, Scope.Scope>;
};
