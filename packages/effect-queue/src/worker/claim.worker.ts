import { Cause, Duration, Effect, Exit, Fiber, Option } from 'effect';
import type { ClaimResult, QueueBackendError } from '../backend/queue-backend.service.ts';
import type { JobRecord } from '../job/job.type.ts';
import { storeCaller } from '../outage.util.ts';
import {
  BACKEND_RETRY_DELAY,
  interruptJob,
  runBy,
  STORE_GRACE_MS,
  toInFlight,
  WITHIN_PROGRAM,
} from './internal.worker.ts';
import type { InFlight, WorkerInternals } from './internal.worker.ts';
import { awaitRateLimit } from './limits.worker.ts';
import type { SlotPool } from './slot.worker.ts';
import { makeResilientWaiter, passWakeOn } from './waiter.worker.ts';

/** What the store answered to a claim, or undefined if that failed, and the jobs of it that are held. */
export type ClaimAnswer = {
  readonly result: ClaimResult | undefined;
  readonly jobs: ReadonlyArray<JobRecord>;
  /** As in `InFlight`. */
  readonly lapsesAt: number;
};

export const FAILED_CLAIM: ClaimAnswer = { result: undefined, jobs: [], lapsesAt: 0 };

/**
 * Claims up to `count` jobs. Only for uninterruptible regions: a claim that was sent has to be answered for. Returns None
 * if the wait for the answer was given up, and fails if there was none in time.
 */
export function sendClaim(
  { backend, callStore, config, monotonicMillis, queue }: WorkerInternals,
  token: string,
  count: number,
): Effect.Effect<Option.Option<ClaimAnswer>, QueueBackendError> {
  return Effect.suspend(() => {
    const sentAt = monotonicMillis();
    const claim = backend.claim(queue, { token, lockMs: config.lockMs, limiter: config.limiter, count });
    // Their locks may have lapsed by then, or not, if it was only the store that got the claim late.
    const putBack = (jobs: ReadonlyArray<JobRecord>) =>
      Effect.forEach(
        jobs,
        ({ id }) =>
          backend.retry(queue, {
            id,
            token,
            delayMs: 0,
            reason: 'the answer to its claim came too late',
            isAttempt: false,
          }),
        { concurrency: 'unbounded', discard: true },
      ).pipe(Effect.timeoutOption(STORE_GRACE_MS), Effect.ignore);
    const onLate = (result: ClaimResult) => (result._tag === 'Claimed' ? putBack(result.jobs) : Effect.void);
    return Effect.flatMap(callStore(token, claim, { onLate }), (answer) => {
      if (Option.isNone(answer)) {
        return Effect.succeedNone;
      }
      const result = answer.value;
      const jobs = result._tag === 'Claimed' ? result.jobs : [];
      const answeredAt = monotonicMillis();
      const prompt: ClaimAnswer = { result, jobs, lapsesAt: sentAt + config.lockMs };
      if (jobs.length === 0 || answeredAt - sentAt < config.lockMs / 3) {
        return Effect.succeedSome(prompt);
      }
      // After a slow claim the locks may lapse very soon, or seem past when the claim only reached the store late. So
      // they are renewed before the jobs start.
      const locks = jobs.map(({ id }) => ({ id, token }));
      // A job whose lock may have lapsed by now does not start: another worker may have it. That can also be so with an
      // answer to the renewal, if it took as long as the claim.
      const ifHeld = (claimed: ClaimAnswer) =>
        Effect.suspend(() =>
          monotonicMillis() < claimed.lapsesAt
            ? Effect.succeed(claimed)
            : Effect.as(Effect.forkDetach(putBack(claimed.jobs)), { ...claimed, jobs: [] }),
        );
      return callStore(token, backend.extendLocks(queue, locks, config.lockMs), { onLate: () => Effect.void }).pipe(
        Effect.flatMap(
          Option.match({
            onNone: () => ifHeld(prompt),
            onSome: (lostIds) =>
              ifHeld({
                result,
                jobs: jobs.filter(({ id }) => !lostIds.includes(id)),
                lapsesAt: answeredAt + config.lockMs,
              }),
          }),
        ),
        Effect.catchTag('QueueBackendError', (error) =>
          Effect.andThen(Effect.logError('Failed to renew locks', error), ifHeld(prompt)),
        ),
        Effect.asSome,
      );
    });
  });
}

/**
 * The most claims that a worker has under way at once. Jobs seldom end together: with a single claim, a slot that gets free
 * during one waits for its answer first, and then for that of the next.
 */
const MAX_CLAIMS = 4;

/** The claim loop did not claim. */
const NOT_NOW = 'not-now';

export type Claimer = Effect.Success<ReturnType<typeof makeClaimer>>;

/**
 * Makes the claim loop, with what controls it: it waits for a free slot, claims jobs for all that are free and starts
 * them, or waits for work if there is none. `noteSchedule` hears from each claim when the first schedule is due.
 * `forkJob` runs a job in a fiber of its own, which outlives the loop, and `forkReturn` puts one back that is not to run.
 */
export function makeClaimer(
  internals: WorkerInternals,
  slots: SlotPool,
  isStartingPaused: boolean,
  noteSchedule: (nextInMs: number | undefined) => void,
  forkJob: (job: InFlight) => Fiber.Fiber<unknown>,
  forkReturn: (job: InFlight) => Fiber.Fiber<unknown>,
) {
  const { backend, config, inFlight, loseLock, notify, queue, until, workerId } = internals;
  /** Jobs that this worker has claimed again, after their lock lapsed, before their first run ended. */
  const displaced = new Set<InFlight>();
  const noted = storeCaller(backend, { isSteady: true });
  let isPaused = isStartingPaused;
  let isInterrupting = false;

  /** How many claims were sent. The number is that of the latest. */
  let claims = 0;
  /** Claims that have no answer yet. */
  let underWay = 0;
  /** The latest answer had a job for each slot, so there may be more. */
  let hasMore = false;
  /** Fibers that claim beside the loop. */
  let extras = 0;
  /** One of them is about to claim. */
  let isExtraDue = false;
  let isStopped = false;
  /** The latest claim that found nothing to run. */
  let emptyClaim = 0;
  /** The latest claim when the last job ended. */
  let claimsAtLastEnd = 0;
  /**
   * The store counts on this worker: its last claim was told of nothing or of a time to wait for, and the store may tell
   * nobody else of what comes next.
   */
  let isCountedOn = false;
  /** Makes the loop look again whether it is its turn, while it waits for that. */
  let lookAgain: (() => void) | undefined;
  /** Ends the wait for work, for a claim right away. */
  let stopWaiting: (() => void) | undefined;

  const awaitTurn = Effect.callback<void>((resume) => {
    const look = () => {
      if (isPaused) {
        // `resume` looks again. Whoever is next in line may have a use for the slot.
        slots.callNext();
      } else if (slots.hasFree()) {
        lookAgain = undefined;
        // Jobs that finish together leave their slots one by one, so the others get a turn to: one claim can fill them
        // all.
        resume(slots.concurrency() > 1 ? Effect.yieldNow : Effect.void);
      } else {
        slots.line.add(look);
      }
    };
    lookAgain = look;
    look();
    return Effect.sync(() => {
      lookAgain = undefined;
      slots.line.delete(look);
      slots.callNext();
    });
  }, WITHIN_PROGRAM);

  const startJob = (record: JobRecord, token: string, lapsesAt: number) => {
    const job = toInFlight(record, token, lapsesAt);
    const earlier = inFlight.get(job.id);
    if (earlier !== undefined) {
      displaced.add(earlier);
    }
    inFlight.set(job.id, job);
    // An interrupted handler would still run up to its first wait.
    const fiber = isInterrupting ? forkReturn(job) : forkJob(job);
    runBy(job, fiber);
    notify();
    fiber.addObserver(() => {
      if (!displaced.delete(job)) {
        inFlight.delete(job.id);
      }
      claimsAtLastEnd = claims;
      slots.end(job);
      notify();
    });
  };

  /**
   * Claims a job for every free slot, so that one round trip to the store can fill them all. Uninterruptible, so
   * shutdown can never land between claiming a job and tracking it. Returns undefined if the claim failed, and
   * `NOT_NOW` if none was sent, because the worker is paused or has no free slot.
   */
  const claim = Effect.uninterruptible(
    Effect.gen(function* () {
      if (isPaused || isStopped || !slots.hasFree()) {
        return NOT_NOW;
      }
      const count = slots.takeFree();
      const number = ++claims;
      underWay++;
      isCountedOn = false;
      offerExtra();
      const token = `${workerId}:${number}`;
      const answer = yield* sendClaim(internals, token, count).pipe(
        Effect.catchTag('QueueBackendError', (error) =>
          Effect.as(noted.failed('Failed to claim a job', error), Option.some(FAILED_CLAIM)),
        ),
      );
      if (Option.isNone(answer)) {
        yield* Effect.logWarning(
          'Shutting down without an answer from the store on a claim; the stalled sweep will recover what it claimed',
        );
      }
      const { jobs, lapsesAt, result } = Option.getOrElse(answer, () => FAILED_CLAIM);
      if (result !== undefined) {
        if (noted.isFailing()) {
          yield* noted.worked;
        }
        noteSchedule(result.nextScheduleInMs);
      }
      for (const record of jobs) {
        const earlier = inFlight.get(record.id);
        // One that is being settled ends by itself: the store may have settled it, and been given its id again since.
        if (earlier !== undefined && !earlier.isSettling) {
          // The store gave this worker a job it still runs: the earlier claim's lock lapsed, and the renewal that
          // would have said so has not run or could not reach the store. That handler no longer owns the job.
          yield* loseLock(earlier, 'Claimed a job this worker was still running; interrupting the earlier run');
        }
        startJob(record, token, lapsesAt);
      }
      // With something due at once there is a job to run after all.
      if ((result?._tag === 'Empty' && result.nextDelayedInMs !== 0) || result?._tag === 'Paused') {
        emptyClaim = Math.max(emptyClaim, number);
      }
      underWay--;
      hasMore = jobs.length === count;
      if (result?._tag !== 'Claimed') {
        isCountedOn = true;
      }
      offerExtra();
      if (jobs.length < count) {
        slots.release(count - jobs.length);
      }
      notify();
      return result;
    }),
  );

  /** Takes the slots that get free while the loop waits for the answer to its claim, as long as there is much to do. */
  function offerExtra(): void {
    // The loop can claim at any time, so one is kept for it.
    const isFull = extras >= MAX_CLAIMS - 1;
    if (isStopped || underWay === 0 || isFull || !hasMore || isExtraDue || slots.concurrency() === 1) {
      slots.line.delete(claimExtra);
    } else if (slots.line.size === 0) {
      slots.line.add(claimExtra);
      slots.callNext();
    }
  }

  function claimExtra(): void {
    if (isPaused || isStopped) {
      slots.callNext();
      return;
    }
    extras++;
    isExtraDue = true;
    // Its turn comes after that of the others that end now, as for the loop.
    const extra = Effect.andThen(
      Effect.yieldNow,
      Effect.suspend(() => {
        isExtraDue = false;
        return claim;
      }),
    );
    Effect.runForkWith(internals.context)(extra).addObserver(() => {
      extras--;
      offerExtra();
      // It may have found the worker paused.
      slots.callNext();
      notify();
    });
  }

  /** Claims no more. The claims under way are still answered, and their jobs run. */
  function stop(): void {
    isStopped = true;
    slots.line.delete(claimExtra);
    // It may have been called for a slot that it no longer takes.
    slots.callNext();
  }

  /** Lets another worker know of what the store told only this one, if it did. */
  const passOnWake = Effect.suspend(() => {
    if (!isCountedOn) {
      return Effect.void;
    }
    isCountedOn = false;
    return passWakeOn(backend, queue);
  });

  return Effect.map(makeResilientWaiter(backend, queue, noted), (waiter) => {
    const waitForWork = (timeoutMs: number) =>
      Effect.withFiber<void>((caller) =>
        Effect.callback((resume) => {
          // In a fiber of its own, for `stopWaiting` to end the wait and not the loop.
          const wait = Effect.runForkWith(caller.context)(waiter.await(timeoutMs));
          stopWaiting = () => {
            stopWaiting = undefined;
            wait.interruptUnsafe();
          };
          wait.addObserver((exit) => {
            stopWaiting = undefined;
            resume(Exit.isFailure(exit) && !Cause.hasInterruptsOnly(exit.cause) ? exit : Effect.void);
          });
          notify();
          return Fiber.interrupt(wait);
        }, WITHIN_PROGRAM),
      );

    const loop = Effect.gen(function* () {
      const result = yield* claim;
      if (result === NOT_NOW) {
        if (isCountedOn) {
          yield* passOnWake;
          yield* waiter.release;
        }
        return yield* awaitTurn;
      }
      switch (result?._tag) {
        case undefined:
          return yield* Effect.sleep(BACKEND_RETRY_DELAY);
        case 'Claimed':
          return;
        case 'RateLimited':
          return yield* result.isQueueWide === true
            ? awaitRateLimit(waiter.await, result.retryInMs, config.blockTimeoutMs)
            : Effect.sleep(Duration.millis(result.retryInMs));
        case 'Paused':
          return yield* waitForWork(config.blockTimeoutMs);
        case 'AtCapacity':
          // Not a wait that `awaitIdle` ends for another claim: there are ready jobs, so that could go on without end.
          return yield* waiter.await(Math.min(config.blockTimeoutMs, result.nextDelayedInMs ?? Infinity));
        case 'Empty':
          return yield* waitForWork(Math.min(config.blockTimeoutMs, result.nextDelayedInMs ?? Infinity));
      }
    }).pipe(
      // Others who share the slots get a turn after each round. With a single slot the line is fair by itself, and the
      // yield would send every claim one turn of the event loop later.
      Effect.andThen(Effect.suspend(() => (slots.concurrency() > 1 ? Effect.yieldNow : Effect.void))),
      Effect.forever({ disableYield: true }),
      Effect.onExit(() =>
        Effect.sync(stop).pipe(Effect.andThen(until(() => extras === 0)), Effect.andThen(Effect.sync(noted.forget))),
      ),
    );

    return {
      loop,
      stop,
      passOnWake,
      jobs: (): ReadonlyArray<InFlight> => [...inFlight.values(), ...displaced],
      isPaused: () => isPaused,

      pause: Effect.suspend(() => {
        isPaused = true;
        if (lookAgain !== undefined) {
          slots.line.delete(lookAgain);
        }
        notify();
        return until(() => underWay === 0);
      }),

      resume: Effect.sync(() => {
        if (isPaused) {
          isPaused = false;
          notify();
          lookAgain?.();
        }
      }),

      /** Interrupts the jobs, and those of a claim that is only answered later. */
      interruptJobs: (jobs: ReadonlyArray<InFlight>): void => {
        isInterrupting = true;
        for (const job of jobs) {
          interruptJob(job);
        }
      },

      /** See `JobWorker.awaitIdle`. `isEnded` says whether the loop is over. */
      awaitIdle: (isEnded: () => boolean) =>
        Effect.suspend(() => {
          const claimsBefore = claims;
          return until(() => {
            if (underWay > 0 || inFlight.size + displaced.size > 0) {
              return false;
            }
            if (isPaused || isEnded() || emptyClaim > Math.max(claimsBefore, claimsAtLastEnd)) {
              return true;
            }
            stopWaiting?.();
            return false;
          });
        }),
    };
  });
}
