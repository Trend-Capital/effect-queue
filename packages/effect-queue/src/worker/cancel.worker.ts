import { Effect } from 'effect';
import type { Fiber } from 'effect';
import type { QueueBackend, QueueBackendError } from '../backend/queue-backend.service.ts';

/** How often a busy worker asks which of its jobs are to be cancelled. An idle one does not ask. */
export const CANCEL_CHECK_INTERVAL = '1 second';

/** A job that the worker runs. */
type RunningJob = {
  readonly id: string;
  /** Its handler is done. */
  readonly isSettling: boolean;
  readonly fiber: Fiber.Fiber<unknown> | undefined;
};

/**
 * Interrupts the handlers of the jobs that were asked to be cancelled. The worker then settles them like any job that
 * is interrupted, by putting them back, and the store makes that a cancellation: it knows of the request and the worker
 * may not. So a job is not lost if this acts on an old answer.
 */
export function interruptCancelled(
  backend: QueueBackend['Service'],
  queue: string,
  running: ReadonlyMap<string, RunningJob>,
): Effect.Effect<void, QueueBackendError> {
  return Effect.suspend(() => {
    // Taken before the store is asked: a job that starts under one of these ids later is another run.
    const asked = [...running.values()];
    if (asked.length === 0) {
      return Effect.void;
    }
    return Effect.flatMap(backend.getCancelRequests(queue), (ids) => {
      const requested = new Set(ids);
      const jobs = asked.filter((job) => requested.has(job.id) && running.get(job.id) === job && !job.isSettling);
      return Effect.forEach(
        jobs,
        (job) =>
          Effect.logInfo('The job is to be cancelled; interrupting it').pipe(
            Effect.annotateLogs({ jobId: job.id }),
            Effect.andThen(Effect.sync(() => job.fiber?.interruptUnsafe())),
          ),
        { discard: true },
      );
    });
  });
}
