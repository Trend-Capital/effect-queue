import { Duration, Effect, Layer } from 'effect';
import type { Schema } from 'effect';
import type { QueueBackend } from '../backend/queue-backend.service.ts';
import { invalidJobId } from '../job/job-id.util.ts';
import type { DispatchOptions } from '../job/job.type.ts';
import { storeCaller } from '../outage.util.ts';
import type { JobProducer } from '../queue/job-queue.definition.ts';
import { nextFireTime } from './job-schedule.util.ts';
import type { JobSchedule } from './job-schedule.util.ts';

export { get, list, pause, remove, resume, sync, trigger, upsert } from './stored-schedule.scheduler.ts';

const ERROR_RETRY_DELAY = Duration.seconds(1);
/** The latest time a Date can hold. */
const MAX_FIRE_TIME = 8.64e15;

export type JobSchedulerOptions<Payload> = JobSchedule & {
  /**
   * Names the scheduler. Each run is dispatched with the job id `<id>:<fire time in epoch ms>`, so schedulers with
   * the same id in any number of processes dispatch each run once.
   */
  readonly id: string;
  /** The payload of every run, or a function from the run's fire time to its payload. */
  readonly payload: Payload | ((firesAt: Date) => Payload);
  /** Options for every run's job. The scheduler sets `jobId` and `delay`. */
  readonly options?: Omit<DispatchOptions, 'jobId' | 'delay' | 'at' | 'deduplication'> | undefined;
};

/**
 * Dispatches a job for every fire time of a cron expression or interval, until interrupted. Each run is dispatched
 * as a delayed job one fire time ahead, so workers pick it up on time and it survives the scheduler's process
 * stopping.
 *
 * Run it in as many processes as you like (next to every worker, say): each run's job id is
 * `<id>:<fire time in epoch ms>`, and dispatching an existing id is a no-op. Fire times are computed from the
 * store's clock, so hosts with skewed clocks agree.
 *
 * A run becomes due at its fire time plus the round trip between reading the store clock and dispatching it,
 * typically a few milliseconds. Fire times that pass while no scheduler is running are skipped, not caught up.
 *
 * With `removeOnComplete: true`, a scheduler that starts within a round trip of a run can dispatch that run again
 * after it finished and was removed. Keep any other retention (the default keeps the newest 1000) when several
 * processes run the scheduler.
 *
 * To schedule one job type of a group, pass `group.producer(type)` as the queue.
 *
 * Throws a RangeError for an invalid schedule or id, before it starts.
 */
export function run<P extends Schema.Constraint, Store = QueueBackend>(
  queue: Pick<JobProducer<P, Schema.Constraint, Schema.Constraint, Store>, 'name' | 'store' | 'payload' | 'dispatch'>,
  options: JobSchedulerOptions<P['Type']>,
): Effect.Effect<never, never, Store | P['EncodingServices']> {
  const next = nextFireTime(options);
  // Checked as the longest job id a run can get, so a bad id fails here and not on every dispatch.
  const invalidId =
    options.id.length === 0 ? 'id must be a non-empty string' : invalidJobId(`${options.id}:${MAX_FIRE_TIME}`);
  if (invalidId !== undefined) {
    throw new RangeError(`JobScheduler: the id cannot make a job id: ${invalidId}`);
  }
  const payloadAt = (firesAt: number): P['Type'] =>
    typeof options.payload === 'function'
      ? (options.payload as (firesAt: Date) => P['Type'])(new Date(firesAt))
      : options.payload;

  return Effect.gen(function* () {
    const backend = yield* Effect.service(queue.store);
    const caller = storeCaller(backend, { isSteady: false });
    const retryLater = (error: unknown) =>
      Effect.andThen(caller.failed('Failed to schedule the next run', error), Effect.sleep(ERROR_RETRY_DELAY));
    // The latest fire time dispatched, so a store clock that reads slightly early never schedules a run twice.
    let lastFiresAt = 0;

    const scheduleNext = Effect.gen(function* () {
      const now = yield* backend.time(queue.name);
      const firesAt = next(Math.max(now, lastFiresAt));
      const delay = Duration.millis(firesAt - now);
      yield* queue.dispatch(payloadAt(firesAt), { ...options.options, jobId: `${options.id}:${firesAt}`, delay });
      lastFiresAt = firesAt;
      yield* caller.worked;
      yield* Effect.logDebug('Scheduled the next run').pipe(Effect.annotateLogs({ firesAt }));
      // Once this run fires, schedule the one after it.
      yield* Effect.sleep(delay);
    }).pipe(
      Effect.catch(retryLater),
      // A payload function or a schema transformation that throws is a defect, which must not end the scheduler either.
      Effect.catchDefect(retryLater),
    );

    return yield* Effect.ensuring(Effect.forever(scheduleNext), Effect.sync(caller.forget));
  }).pipe(Effect.annotateLogs({ queue: queue.name, scheduler: options.id }));
}

/** `run` as a layer: the scheduler starts when the layer is built and stops when it is released. */
export function layer<P extends Schema.Constraint, Store = QueueBackend>(
  queue: Pick<JobProducer<P, Schema.Constraint, Schema.Constraint, Store>, 'name' | 'store' | 'payload' | 'dispatch'>,
  options: JobSchedulerOptions<P['Type']>,
): Layer.Layer<never, never, Store | P['EncodingServices']> {
  return Layer.effectDiscard(Effect.forkScoped(run(queue, options)));
}
