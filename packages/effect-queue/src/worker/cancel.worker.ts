import { Effect } from 'effect';
import type { CancelResult } from '../backend/contract/cancel.type.ts';
import type { QueueBackendError, QueueBackendShape } from '../backend/queue-backend.service.ts';
import { noted, noting } from '../outage.util.ts';
import { abandonable, interruptJob, STORE_GRACE_MS } from './internal.worker.ts';
import type { InFlight, WorkerInternals } from './internal.worker.ts';

/**
 * Interrupts the handlers of the jobs that were asked to be cancelled. The worker then settles them like any job that
 * is interrupted, by putting them back, and the store makes that a cancellation: it knows of the request and the worker
 * may not. So a job is not lost if this acts on an old answer.
 */
export function interruptCancelled(
  backend: QueueBackendShape,
  queue: string,
  running: ReadonlyMap<string, InFlight>,
): Effect.Effect<void, QueueBackendError> {
  return Effect.suspend(() => {
    // Taken before the store is asked: a job that starts under one of these ids later is another run.
    const asked = [...running.values()];
    if (asked.length === 0) {
      return Effect.void;
    }
    return Effect.flatMap(backend.getCancelRequests(queue), (ids) => {
      const requested = new Set(ids);
      const jobs = asked.filter((job) => requested.has(job.id) && running.get(job.id) === job);
      for (const job of jobs) {
        job.isCancelled = true;
      }
      return Effect.forEach(
        jobs.filter((job) => !job.isSettling),
        (job) =>
          Effect.logInfo('The job is to be cancelled; interrupting it').pipe(
            Effect.annotateLogs({ jobId: job.id }),
            Effect.andThen(Effect.sync(() => interruptJob(job))),
          ),
        { discard: true },
      );
    });
  });
}

/** Does so again and again, for as long as the worker has jobs. */
export function watchCancelRequests({
  awaitJob,
  backend,
  config,
  inFlight,
  queue,
}: WorkerInternals): Effect.Effect<never> {
  const check = Effect.timeoutOption(abandonable(interruptCancelled(backend, queue, inFlight)), STORE_GRACE_MS);
  return noting(backend, { isSteady: false }, (caller) =>
    Effect.andThen(awaitJob, config.awaitCancelCheck).pipe(
      Effect.andThen(noted(caller, 'Failed to read the cancel requests', check)),
      Effect.forever,
    ),
  );
}

/** Interrupts the job right away if `cancellation` finds that it runs, and that is here. */
export function cancelRunning(
  running: ReadonlyMap<string, InFlight>,
  id: string,
  cancellation: Effect.Effect<CancelResult, QueueBackendError>,
): Effect.Effect<CancelResult, QueueBackendError> {
  return Effect.suspend(() => {
    // Taken before the store is asked, as above.
    const job = running.get(id);
    return Effect.tap(cancellation, (result) =>
      Effect.sync(() => {
        if (result === 'requested' && job !== undefined && running.get(id) === job) {
          job.isCancelled = true;
          if (!job.isSettling) {
            interruptJob(job);
          }
        }
      }),
    );
  });
}
