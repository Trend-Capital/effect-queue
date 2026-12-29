import { Cause, Data, Duration, Effect, ErrorReporter } from 'effect';
import type { StalledResult } from '../backend/queue-backend.service.ts';
import { count } from '../job/job-metric.util.ts';
import { jobsStalled, StalledOutcome } from '../job/job.metric.ts';
import { noted } from '../outage.util.ts';
import type { StoreCaller } from '../outage.util.ts';
import type { WorkerInternals } from './internal.worker.ts';

/** Reported to `ErrorReporter` when the stalled sweep fails a job that stalled more than `maxStalledCount` times. */
export class JobStalledError extends Data.TaggedError('JobStalledError')<{
  readonly message: string;
  readonly queue: string;
  readonly jobId: string;
}> {}

/** Recovers the queue's stalled jobs, unless another worker has within the interval, and reports on them. */
export function sweepStalled({ backend, config, queue }: WorkerInternals, caller: StoreCaller): Effect.Effect<void> {
  const report = ({ cancelled, failed, requeued }: StalledResult) =>
    Effect.gen(function* () {
      yield* Effect.logWarning('Recovered stalled jobs').pipe(Effect.annotateLogs({ requeued, failed, cancelled }));
      yield* count(jobsStalled, { queue, outcome: StalledOutcome.REQUEUED }, requeued.length);
      yield* count(jobsStalled, { queue, outcome: StalledOutcome.FAILED }, failed.length);
      yield* count(jobsStalled, { queue, outcome: StalledOutcome.CANCELLED }, cancelled.length);
      for (const jobId of failed) {
        const error = new JobStalledError({
          message: `job ${jobId} stalled more than ${config.maxStalledCount} time(s)`,
          queue,
          jobId,
        });
        yield* ErrorReporter.report(Cause.fail(error)).pipe(Effect.annotateLogs({ jobId }));
      }
    });
  return backend
    .recoverStalled(queue, {
      maxStalledCount: config.maxStalledCount,
      intervalMs: Duration.toMillis(config.stalledInterval),
    })
    .pipe(
      Effect.tap((result) =>
        result.requeued.length + result.failed.length + result.cancelled.length === 0 ? Effect.void : report(result),
      ),
      (sweep) => noted(caller, 'Failed to recover stalled jobs', sweep),
    );
}
