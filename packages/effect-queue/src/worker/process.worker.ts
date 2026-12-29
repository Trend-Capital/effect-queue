import { Cause, Data, Duration, Effect, Exit, Option } from 'effect';
import type { Schema } from 'effect';
import { describeCause } from '../job/job-failure.util.ts';
import type { JobRecord } from '../job/job.type.ts';
import { fromTraceContext } from '../job/trace-context.util.ts';
import type { JobQueue } from '../queue/job-queue.definition.ts';
import { annotateJobName } from './internal.worker.ts';
import type { InFlight, WorkerInternals } from './internal.worker.ts';
import type { JobContext, JobHandler, JobNaming, JobWorkerOptions } from './job-worker.type.ts';
import { makeSettlement } from './settle.worker.ts';
import type { Slots } from './slot.worker.ts';

/** The handler ran longer than the `timeout` of the job or the worker. */
export class JobTimeoutError extends Data.TaggedError('JobTimeoutError')<{
  readonly message: string;
}> {}

/** Makes what runs one claimed job: its handler, and then the settlement that the handler's outcome asks for. */
export function makeProcessJob<
  P extends Schema.Constraint,
  Res extends Schema.Constraint,
  Err extends Schema.Constraint,
  E,
  R,
>(
  internals: WorkerInternals,
  slots: Slots,
  queue: JobQueue<P, Res, Err>,
  handler: JobHandler<P['Type'], Res['Type'], E, R>,
  backoff: JobWorkerOptions<P['Type']>['backoff'],
  naming: JobNaming<P['Type']> | undefined,
): (
  record: JobRecord,
  job: InFlight,
) => Effect.Effect<void, never, R | P['DecodingServices'] | Res['EncodingServices'] | Err['EncodingServices']> {
  const { backend, config, currentTimeMillis, metricsOf } = internals;
  const { releaseUnknown, settle, settleFailure } = makeSettlement(internals, slots, queue, backoff, naming);

  const processSpanOptions = (record: JobRecord, attempt: number, jobName: string | undefined) => {
    const dispatcher = Option.getOrUndefined(fromTraceContext(record.traceContext));
    return {
      kind: 'consumer' as const,
      // It would only show this file.
      captureStackTrace: false,
      attributes: { queue: queue.name, jobId: record.id, attempt, ...(jobName === undefined ? {} : { jobName }) },
      // A root, or it would join the trace of whatever span the worker was started in.
      ...(dispatcher === undefined
        ? { root: true }
        : config.trace === 'parent'
          ? { parent: dispatcher }
          : { root: true, links: [{ span: dispatcher, attributes: {} }] }),
    };
  };

  return (record, job) =>
    Effect.uninterruptibleMask((restore) =>
      Effect.gen(function* () {
        const decoded = yield* Effect.exit(restore(queue.decodePayload(record.data)));
        job.name = Exit.isSuccess(decoded) ? naming?.nameOf(decoded.value) : naming?.storedNameOf(record.data);
        const metrics = metricsOf(job.name);
        if (record.attemptsStarted === 1 && record.processedAt !== undefined) {
          const dueAt = record.processAt ?? record.createdAt;
          metrics.waited(Math.max(0, record.processedAt - dueAt));
        }
        if (Exit.isFailure(decoded)) {
          if (Cause.hasInterruptsOnly(decoded.cause)) {
            return yield* settle(record, job, decoded, undefined);
          }
          if (job.name !== undefined && naming?.isKnown(job.name) === false) {
            return yield* releaseUnknown(record, job, job.name);
          }
          const reason = `invalid payload: ${describeCause(decoded.cause)}`;
          return yield* settleFailure(record, job, reason, decoded.cause).pipe(annotateJobName(job));
        }
        const jobContext: JobContext<P['Type']> = {
          id: record.id,
          payload: decoded.value,
          attempt: record.attemptsMade + 1,
          maxAttempts: record.options.attempts,
          record,
          updateProgress: (progress) =>
            backend.updateProgress(queue.name, {
              id: record.id,
              token: job.token,
              progress: JSON.stringify(progress) ?? 'null',
            }),
        };
        const startedAt = currentTimeMillis();
        const exit = yield* Effect.exit(
          restore(
            // Suspended, so a handler that throws before returning its Effect fails the attempt like any defect.
            withTimeout(
              Effect.suspend(() => handler(jobContext)),
              attemptTimeout(config.timeout, record.options.timeoutMs),
            ).pipe(
              Effect.withSpan('effect-queue.process', processSpanOptions(record, jobContext.attempt, job.name)),
              annotateJobName(job),
            ),
          ),
        );
        metrics.ran(currentTimeMillis() - startedAt);
        yield* settle(record, job, exit, jobContext).pipe(annotateJobName(job));
      }),
    ).pipe(Effect.annotateLogs({ jobId: record.id }));
}

/** The shorter of the worker's timeout and the job's own. */
function attemptTimeout(
  worker: Duration.Duration | undefined,
  jobMs: number | undefined,
): Duration.Duration | undefined {
  if (jobMs === undefined) {
    return worker;
  }
  const own = Duration.millis(jobMs);
  return worker === undefined ? own : Duration.min(worker, own);
}

function withTimeout<A, E, R>(
  effect: Effect.Effect<A, E, R>,
  timeout: Duration.Duration | undefined,
): Effect.Effect<A, E | JobTimeoutError, R> {
  if (timeout === undefined) {
    return effect;
  }
  return Effect.timeoutOrElse(effect, {
    duration: timeout,
    orElse: () => Effect.fail(new JobTimeoutError({ message: `attempt timed out after ${Duration.format(timeout)}` })),
  });
}
