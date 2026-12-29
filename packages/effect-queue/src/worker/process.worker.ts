import { Cause, Data, Duration, Effect, Exit, identity, Option } from 'effect';
import type { Schema } from 'effect';
import type { LockLostError, QueueBackendError } from '../backend/queue-backend.service.ts';
import { describeCause } from '../job/job-failure.util.ts';
import { UnrecoverableError } from '../job/job.error.ts';
import type { JobRecord } from '../job/job.type.ts';
import { processAttributes, spanName } from '../job/messaging-span.util.ts';
import { fromTraceContext } from '../job/trace-context.util.ts';
import type { JobQueue } from '../queue/job-queue.definition.ts';
import { capturingLogs, logOf, SkippedLines } from './history.worker.ts';
import { annotateJobName } from './internal.worker.ts';
import type { AttemptTimer, InFlight, WorkerInternals } from './internal.worker.ts';
import type { JobContext, JobHandler, JobNaming, JobWorkerOptions } from './job-worker.type.ts';
import { logUnsettled } from './settle.worker.ts';
import type { Settlement } from './settle.worker.ts';

/** The handler ran longer than the `timeout` of the job or the worker. */
export class JobTimeoutError extends Data.TaggedError('JobTimeoutError')<{
  readonly message: string;
}> {}

type Restore = <A, E, R>(effect: Effect.Effect<A, E, R>) => Effect.Effect<A, E, R>;

/**
 * Makes what reads a claimed job for whoever works on it. A job that is not to be worked on is settled right away, and
 * gives undefined: its payload does not decode, it was started too often, or its type is one this worker does not know.
 */
export function makeOpenJob<
  P extends Schema.Constraint,
  Res extends Schema.Constraint,
  Err extends Schema.Constraint,
  Store,
>(
  internals: WorkerInternals,
  queue: JobQueue<P, Res, Err, never, never, Store>,
  settlement: Settlement<P['Type'], Res['EncodingServices'] | Err['EncodingServices']>,
  naming: JobNaming<P['Type']> | undefined,
): (
  job: InFlight,
  restore: Restore,
) => Effect.Effect<JobContext<P['Type'], Store> | undefined, QueueBackendError | LockLostError, P['DecodingServices']> {
  const { backend, config, metricsOf } = internals;

  const countWait = ({ name, record }: InFlight) => {
    if (record.attemptsStarted === 1 && record.processedAt !== undefined) {
      metricsOf(name).waited(Math.max(0, record.processedAt - (record.processAt ?? record.createdAt)));
    }
  };

  const contextOf = (job: InFlight, payload: P['Type']): JobContext<P['Type'], Store> => {
    const log = logOf(internals, job);
    return {
      id: job.id,
      queue: queue.name,
      store: queue.store,
      payload,
      attempt: job.record.attemptsMade + 1,
      maxAttempts: job.record.options.attempts,
      record: job.record,
      schedule: job.record.options.schedule,
      updateProgress: (progress) =>
        backend.updateProgress(queue.name, {
          id: job.id,
          token: job.token,
          progress: JSON.stringify(progress) ?? 'null',
        }),
      log: (line: string, skipped?: unknown) =>
        Effect.sync(() => log(line, skipped instanceof SkippedLines ? skipped.count : 0)),
    };
  };

  const settleUnread = (job: InFlight, cause: Cause.Cause<unknown>) => {
    if (Cause.hasInterruptsOnly(cause)) {
      return settlement.release(job, 0, undefined);
    }
    if (job.name !== undefined && naming?.isKnown(job.name) === false) {
      return settlement.releaseUnknown(job, job.name);
    }
    return annotateJobName(job)(settlement.fail(job, `invalid payload: ${describeCause(cause)}`, cause));
  };

  return (job, restore) =>
    Effect.matchCauseEffect(restore(queue.decodePayload(job.record.data)), {
      onFailure: (cause) => {
        job.name = naming?.storedNameOf(job.record.data);
        countWait(job);
        return Effect.as(settleUnread(job, cause), undefined);
      },
      onSuccess: (payload) => {
        job.name = naming?.nameOf(payload);
        countWait(job);
        const { attemptsStarted, options, waits } = job.record;
        // Each of its waits ended a run in which the job got on.
        if (attemptsStarted - (waits?.length ?? 0) - (options.startsBefore ?? 0) > config.maxAttemptsStarted) {
          const error = new UnrecoverableError({
            message: `job was started more than ${config.maxAttemptsStarted} time(s)`,
          });
          return Effect.as(
            annotateJobName(job)(settlement.fail(job, describeCause(Cause.fail(error)), Cause.fail(error))),
            undefined,
          );
        }
        return Effect.succeed(contextOf(job, payload));
      },
    });
}

/** Makes what runs one claimed job: its handler, and then the settlement that the handler's outcome asks for. */
export function makeProcessJob<
  P extends Schema.Constraint,
  Res extends Schema.Constraint,
  Err extends Schema.Constraint,
  E,
  R,
  Store,
>(
  internals: WorkerInternals,
  queue: JobQueue<P, Res, Err, never, never, Store>,
  handler: JobHandler<P['Type'], Res['Type'], E, R, Store>,
  settlement: Settlement<P['Type'], Res['EncodingServices'] | Err['EncodingServices']>,
  naming: JobNaming<P['Type']> | undefined,
  onSettled: JobWorkerOptions<P['Type']>['onSettled'],
): (
  job: InFlight,
) => Effect.Effect<void, never, R | P['DecodingServices'] | Res['EncodingServices'] | Err['EncodingServices']> {
  const { config, currentTimeMillis, metricsOf } = internals;
  const openJob = makeOpenJob(internals, queue, settlement, naming);

  const name = spanName('process', queue.name);
  const spanOptions = (record: JobRecord, attempt: number, jobName: string | undefined) => {
    const dispatcher = Option.getOrUndefined(fromTraceContext(record.traceContext));
    return {
      kind: 'consumer' as const,
      // It would only show this file.
      captureStackTrace: false,
      attributes: processAttributes(queue.name, record.id, attempt, jobName),
      // A root, or it would join the trace of whatever span the worker was started in.
      ...(dispatcher === undefined
        ? { root: true }
        : config.trace === 'parent'
          ? { parent: dispatcher }
          : { root: true, links: [{ span: dispatcher, attributes: {} }] }),
    };
  };

  const runHandler = (job: InFlight, context: JobContext<P['Type'], Store>, restore: Restore) => {
    const startedAt = currentTimeMillis();
    // Suspended, so a handler that throws before returning its Effect fails the attempt like any defect.
    const timeout = attemptTimeout(config.timeout, job.record.options.timeoutMs);
    const untimed = Effect.suspend(() => handler(context));
    const attempt = (
      timeout === undefined ? untimed : withTimeout(untimed, timeout, job, internals.monotonicMillis)
    ).pipe(
      config.captureLogs ? capturingLogs(logOf(internals, job)) : identity,
      Effect.withSpan(name, spanOptions(job.record, context.attempt, job.name)),
    );
    return annotateJobName(job)(
      Effect.flatMap(Effect.exit(restore(attempt)), (exit) => {
        metricsOf(job.name).ran(currentTimeMillis() - startedAt);
        if (job.isLockLost) {
          return Effect.void;
        }
        const settled = settlement.settle(job, exit, context);
        return onSettled === undefined
          ? settled
          : Effect.tap(settled, (state) =>
              Effect.sync(() => onSettled(context, state, Exit.isFailure(exit) ? exit.cause : undefined)).pipe(
                Effect.catchDefect((defect) => Effect.logError('The onSettled function threw', defect)),
              ),
            );
      }),
    );
  };

  return (job) =>
    Effect.uninterruptibleMask((restore) =>
      Effect.flatMap(openJob(job, restore), (context) =>
        context === undefined ? Effect.void : runHandler(job, context, restore),
      ).pipe(Effect.matchEffect({ onSuccess: () => Effect.void, onFailure: (error) => logUnsettled(job, error) })),
    );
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

/** Interrupts the handler when it has run for `timeout`, by a timer that it can stop. */
function withTimeout<A, E, R>(
  handler: Effect.Effect<A, E, R>,
  timeout: Duration.Duration,
  job: InFlight,
  monotonicMillis: () => number,
): Effect.Effect<A, E | JobTimeoutError, R> {
  const overrun = Effect.gen(function* () {
    const timer = startTimer(monotonicMillis);
    job.timer = timer;
    for (;;) {
      const left = Duration.toMillis(timeout) - timer.elapsedMillis();
      if (left <= 0) {
        return yield* new JobTimeoutError({ message: `attempt timed out after ${Duration.format(timeout)}` });
      }
      yield* Effect.sleep(Math.ceil(left));
    }
  });
  // First, so that the handler finds its timer.
  return Effect.raceFirst(overrun, handler);
}

function startTimer(monotonicMillis: () => number): AttemptTimer {
  let startedAt = monotonicMillis();
  let pausedAt: number | undefined;
  return {
    pause: () => {
      pausedAt ??= monotonicMillis();
    },
    resume: () => {
      if (pausedAt !== undefined) {
        startedAt += monotonicMillis() - pausedAt;
        pausedAt = undefined;
      }
    },
    elapsedMillis: () => (pausedAt ?? monotonicMillis()) - startedAt,
  };
}
