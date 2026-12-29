import { Effect, Random } from 'effect';
import type { DueSchedule, Firing } from '../backend/contract/schedule.type.ts';
import { QueueBackendError } from '../backend/queue-backend.service.ts';
import { count } from '../job/job-metric.util.ts';
import { jobsDispatched } from '../job/job.metric.ts';
import { storeCaller } from '../outage.util.ts';
import { toFiring } from '../scheduler/schedule-timing.util.ts';
import { abandonable, BACKEND_RETRY_DELAY, STORE_GRACE_MS, WITHIN_PROGRAM } from './internal.worker.ts';
import type { WorkerInternals } from './internal.worker.ts';

/** Schedules fired by one call to the store: about a millisecond or two of its time. */
const BATCH_SIZE = 100;
/** The wait after a call in which other workers were first with every schedule. */
const CROWDED_DELAY = '20 millis';
/** How much later than an idle worker's next claim a worker that makes none asks the store. */
const SILENCE_GRACE_MS = 1_000;
const UNREADABLE_LOG_INTERVAL_MS = 60_000;

export type ScheduleRunner = {
  /** What a claim said about the schedules (`ClaimResult.nextScheduleInMs`), which costs no call of its own. */
  readonly note: (nextInMs: number | undefined) => void;
  /** Fires the schedules of the queue as they come due, and never ends. */
  readonly run: Effect.Effect<never>;
};

/**
 * Every worker of a queue fires its schedules, so that none of them has to be alive for a run to happen. They all sleep
 * until the first due time that they know of, and the store lets the first one through for each.
 *
 * A worker hears of due times with each claim. If it makes none for longer than an idle worker would, because its jobs
 * take that long or it is over its rate limit, it asks the store.
 */
export function makeScheduleRunner({ backend, config, monotonicMillis, queue }: WorkerInternals): ScheduleRunner {
  const silenceMs = config.blockTimeoutMs + SILENCE_GRACE_MS;
  let heardAt = monotonicMillis();
  let dueAt = Infinity;
  /** The sleep that is under way: when it ends, and how to end it before. */
  let sleep: { readonly until: number; readonly end: () => void } | undefined;
  let complainedAt = -Infinity;
  const caller = storeCaller(backend, { isSteady: false });
  const retryLater = (error: unknown) =>
    Effect.andThen(caller.failed('Failed to fire schedules', error), Effect.sleep(BACKEND_RETRY_DELAY));

  /** `askedAt` is when the store was asked: what was heard since may be newer than its answer. */
  const hear = (nextInMs: number | undefined, askedAt: number) => {
    const now = monotonicMillis();
    const next = nextInMs === undefined ? Infinity : now + nextInMs;
    dueAt = heardAt > askedAt ? Math.min(dueAt, next) : next;
    heardAt = now;
    // Every claim says the same a little differently, as answers take their time.
    if (sleep !== undefined && dueAt < sleep.until - 1) {
      sleep.end();
    }
  };

  const awaitDue = Effect.gen(function* () {
    for (;;) {
      const until = Math.min(dueAt, heardAt + silenceMs);
      const leftMs = until - monotonicMillis();
      if (leftMs <= 0) {
        return;
      }
      yield* Effect.raceFirst(
        Effect.sleep(Math.ceil(leftMs)),
        Effect.callback<void>((resume) => {
          sleep = { until, end: () => resume(Effect.void) };
        }, WITHIN_PROGRAM),
      );
      sleep = undefined;
    }
  });

  const complain = (unreadable: ReadonlyMap<string, unknown>) =>
    Effect.suspend(() => {
      const now = monotonicMillis();
      if (unreadable.size === 0 || now - complainedAt < UNREADABLE_LOG_INTERVAL_MS) {
        return Effect.void;
      }
      complainedAt = now;
      return Effect.logError(
        'This worker cannot work out when schedules are due next, so it does not run them',
        ...new Set([...unreadable.values()].map(String)),
      ).pipe(Effect.annotateLogs({ schedules: [...unreadable.keys()] }));
    });

  const fireDue = Effect.gen(function* () {
    let spread = 0;
    for (;;) {
      const askedAt = monotonicMillis();
      const page = yield* bound(backend.getDueSchedules(queue, { limit: BATCH_SIZE, spread }));
      if (page.schedules.length === 0) {
        hear(page.nextInMs, askedAt);
        return;
      }
      const { firings, unreadable } = toFirings(page.schedules, page.now);
      yield* complain(unreadable);
      const sentAt = monotonicMillis();
      const { nextInMs, outcomes } =
        firings.length === 0
          ? { nextInMs: page.nextInMs, outcomes: [] }
          : yield* bound(backend.fireSchedules(queue, firings));
      const added = new Set(firings.filter((_, i) => outcomes[i] === 'added').map(({ id }) => id));
      yield* countAdded(
        queue,
        page.schedules.filter(({ id }) => added.has(id)),
      );
      hear(nextInMs, sentAt);
      if (nextInMs !== 0) {
        return;
      }
      const refused = outcomes.filter((outcome) => outcome === 'refused').length;
      const isCrowded = refused + unreadable.size > page.schedules.length / 2;
      // Others are at work on the same ones, so this goes on elsewhere among those that are due.
      spread = isCrowded ? yield* Random.next : 0;
      if (refused === outcomes.length) {
        yield* Effect.sleep(unreadable.size > 0 ? BACKEND_RETRY_DELAY : CROWDED_DELAY);
      }
    }
  }).pipe(
    Effect.andThen(caller.worked),
    Effect.catch(retryLater),
    // One schedule must not keep the worker from firing the others from then on.
    Effect.catchDefect(retryLater),
  );

  return {
    note: (nextInMs) => {
      // Nearly every claim of a queue without schedules.
      if (nextInMs === undefined && dueAt === Infinity) {
        heardAt = monotonicMillis();
        return;
      }
      hear(nextInMs, heardAt);
    },
    run: Effect.ensuring(Effect.forever(Effect.andThen(awaitDue, fireDue)), Effect.sync(caller.forget)),
  };
}

/** Gives up a call that gets no answer. If it was made after all, its schedules are found fired. */
function bound<A>(call: Effect.Effect<A, QueueBackendError>): Effect.Effect<A, QueueBackendError> {
  return Effect.timeoutOrElse(abandonable(call), {
    duration: STORE_GRACE_MS,
    orElse: () => Effect.fail(new QueueBackendError({ message: 'The store did not answer in time' })),
  });
}

function toFirings(schedules: ReadonlyArray<DueSchedule>, now: number) {
  const firings: Array<Firing> = [];
  const unreadable = new Map<string, unknown>();
  for (const schedule of schedules) {
    try {
      firings.push(toFiring(schedule, now));
    } catch (error) {
      unreadable.set(schedule.id, error);
    }
  }
  return { firings, unreadable };
}

function countAdded(queue: string, added: ReadonlyArray<DueSchedule>): Effect.Effect<void> {
  const amounts = new Map<string | undefined, number>();
  for (const { jobName } of added) {
    amounts.set(jobName, (amounts.get(jobName) ?? 0) + 1);
  }
  return Effect.forEach(
    amounts,
    ([job, amount]) => count(jobsDispatched, job === undefined ? { queue } : { queue, job }, amount),
    { discard: true },
  );
}
