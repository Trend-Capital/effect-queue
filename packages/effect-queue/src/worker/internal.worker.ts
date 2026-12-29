import { Context, Duration, Effect, Exit, Metric, Option } from 'effect';
import type { Fiber } from 'effect';
import type { Clock } from 'effect';
import { QueueBackendError } from '../backend/queue-backend.service.ts';
import type { QueueBackendShape } from '../backend/queue-backend.service.ts';
import { generateJobId } from '../job/job-id.util.ts';
import { jobDuration, jobsSettled, jobWait } from '../job/job.metric.ts';
import type { JobOutcome } from '../job/job.metric.ts';
import type { JobRecord } from '../job/job.type.ts';
import type { JobLog } from './history.worker.ts';
import type { ResolvedOptions } from './worker-options.util.ts';

export const BACKEND_RETRY_DELAY = Duration.seconds(1);
/**
 * How much longer than it should take the worker waits for a store that may have gone silent: a connection can stay
 * open and never answer again. Only where waiting on would hold something up: a shutdown, or an idle worker's wait.
 */
export const STORE_GRACE_MS = 5_000;

/** For the waits that another fiber of the program ends, which a `Supervisor` could not tell from those for I/O otherwise. */
export const WITHIN_PROGRAM = { blockedOn: { waitsFor: 'effect-queue/JobWorker' } } as const;

/** A job that this worker claimed, until its fiber ends. */
export type InFlight = {
  readonly id: string;
  readonly token: string;
  /** The job as it was claimed. */
  readonly record: JobRecord;
  /** When its lock must have lapsed, by the monotonic clock, unless a renewal is confirmed before. */
  lapsesAt: number;
  /** Set when the lock was lost, so the job is abandoned rather than settled. */
  isLockLost: boolean;
  /** The handler is done with it, and the store is being told the outcome. */
  isSettling: boolean;
  /** The store was told the outcome before, without an answer. */
  isAnswerMissing: boolean;
  /** Its slot is free for another job. */
  hasLeftSlot: boolean;
  /** It left its slot before the store confirmed its completion. */
  isUnconfirmed: boolean;
  /** The job type's name, once the payload is read. Undefined for a queue that is not a group. */
  name: string | undefined;
  /** What the handler logged, once it has. */
  log: JobLog | undefined;
  /** What its handler's `timeout` goes by, if it has one. */
  timer: AttemptTimer | undefined;
  /** The worker has heard that it is to be cancelled. However it is settled, the store then has it as cancelled. */
  isCancelled: boolean;
  /** It was taken away from this run. */
  isInterrupted: boolean;
  /** What to interrupt then. For `runBy` and `interruptJob`. */
  fiber: Interruptible | undefined;
};

type Interruptible = Pick<Fiber.Fiber<unknown>, 'interruptUnsafe'>;

/** Measures how long an attempt has run, for its `timeout`. */
export type AttemptTimer = {
  /** Stops it while the handler waits for something that is no work on the job, as for a free sandbox thread. */
  readonly pause: () => void;
  readonly resume: () => void;
  /** Without the time it was stopped for. */
  readonly elapsedMillis: () => number;
};

/** The job whose handler a fiber runs for, also if the handler forked it. */
export const CurrentRun = Context.Reference<InFlight | undefined>('effect-queue/JobWorker/CurrentRun', {
  defaultValue: () => undefined,
});

/** A job that was just claimed. */
export function toInFlight(record: JobRecord, token: string, lapsesAt: number): InFlight {
  return {
    id: record.id,
    token,
    record,
    lapsesAt,
    isLockLost: false,
    isSettling: false,
    isAnswerMissing: false,
    hasLeftSlot: false,
    isUnconfirmed: false,
    name: undefined,
    log: undefined,
    timer: undefined,
    isCancelled: false,
    isInterrupted: false,
    fiber: undefined,
  };
}

/** Takes a job away from its run, also from one that is only about to begin. */
export function interruptJob(job: InFlight): void {
  job.isInterrupted = true;
  job.fiber?.interruptUnsafe();
}

/** Notes what runs a job, which may have been interrupted already: a handler starts before its fiber is known. */
export function runBy(job: InFlight, fiber: Interruptible): void {
  job.fiber = fiber;
  if (job.isInterrupted) {
    fiber.interruptUnsafe();
  }
}

/** The store never answered a call, and the wait for it was ended to try again. It may still be answered. */
export class SilentStoreError extends QueueBackendError {}

/** A call to the store that is not interrupted, only given up. */
type StoreCall = {
  readonly startedAt: number;
  /** Ends the wait for its answer. */
  readonly giveUp: () => void;
  /** Ends the wait with an error, and hands on an answer that comes later. Only what `onLate` was given for. */
  readonly expire: (() => void) | undefined;
  /** Interrupts it, however long that takes. */
  readonly interrupt: () => void;
  /** Gives it up by itself, if there is no answer in `STORE_GRACE_MS` from now. */
  readonly limit: () => void;
};

export type WorkerInternals = ReturnType<typeof makeWorkerInternals>;

/**
 * What the parts of one worker share. What each job needs is called directly, without an Effect around it, which would
 * cost more than the call.
 */
export function makeWorkerInternals(
  backend: QueueBackendShape,
  queue: string,
  config: ResolvedOptions,
  clock: Clock.Clock,
  context: Context.Context<never>,
) {
  /** The jobs of this worker's latest claim of each id. */
  const inFlight = new Map<string, InFlight>();
  /** The claim under way, by its token, and the settlements under way, by their job. */
  const storeCalls = new Map<string | InFlight, StoreCall>();
  /** Those that nobody waits for any more, which may still be answered. */
  const lateCalls = new Set<StoreCall>();
  const monotonicMillis = () => Number(clock.monotonicTimeNanosUnsafe()) / 1e6;
  const watchers = new Set<() => void>();
  let hasStopped = false;

  /** Tells whoever waits with `until` that something changed. Next to nothing if nobody does. */
  function notify(): void {
    if (watchers.size > 0) {
      for (const look of [...watchers]) {
        look();
      }
    }
  }

  /** Waits until `isDone` holds, by looking whenever something changes, not by polling. */
  function until(isDone: () => boolean): Effect.Effect<void> {
    return Effect.callback((resume) => {
      const look = () => {
        if (isDone()) {
          watchers.delete(look);
          resume(Effect.void);
        }
      };
      watchers.add(look);
      look();
      return Effect.sync(() => watchers.delete(look));
    }, WITHIN_PROGRAM);
  }

  /**
   * Runs a call that must not be interrupted, in a fiber of its own so that the wait for it can be given up, which
   * returns None. Only for uninterruptible regions. `onSent` runs once the call is under way.
   *
   * With `onLate`, the wait fails once `giveUpExpired` finds it too long, and `onLate` gets the answer if it comes after that.
   */
  function callStore<A, E, R>(
    key: string | InFlight,
    call: Effect.Effect<A, E, R>,
    {
      onLate,
      onSent,
    }: { readonly onSent?: (() => void) | undefined; readonly onLate?: (answer: A) => Effect.Effect<void> } = {},
  ): Effect.Effect<Option.Option<A>, E | QueueBackendError, R> {
    return Effect.withFiber((caller: Fiber.Fiber<unknown, unknown>) =>
      Effect.callback<Option.Option<A>, E | QueueBackendError>((resume) => {
        const startedAt = monotonicMillis();
        const fiber = Effect.runForkWith(caller.context as Context.Context<R>)(call);
        let isLate = false;
        // Once it is given up, the next call of the same job may have its place, before this one has ended.
        const forget = () => {
          if (storeCalls.get(key) === storeCall) {
            storeCalls.delete(key);
          }
        };
        const storeCall: StoreCall = {
          startedAt,
          giveUp: () => {
            forget();
            resume(Effect.succeedNone);
            fiber.interruptUnsafe();
          },
          expire:
            onLate === undefined
              ? undefined
              : () => {
                  isLate = true;
                  forget();
                  lateCalls.add(storeCall);
                  resume(Effect.fail(new SilentStoreError({ message: 'The store did not answer in time' })));
                },
          interrupt: () => fiber.interruptUnsafe(),
          limit: () => {
            const timer = Effect.runForkWith(context)(Effect.delay(Effect.sync(storeCall.giveUp), STORE_GRACE_MS));
            // It would keep the process running.
            fiber.addObserver(() => timer.interruptUnsafe());
          },
        };
        storeCalls.set(key, storeCall);
        if (hasStopped) {
          storeCall.limit();
        }
        fiber.addObserver((exit) => {
          if (!isLate) {
            forget();
            resume(Exit.map(exit, Option.some));
            return;
          }
          lateCalls.delete(storeCall);
          if (Exit.isSuccess(exit) && onLate !== undefined) {
            Effect.runForkWith(caller.context)(onLate(exit.value));
          }
        });
        onSent?.();
      }, WITHIN_PROGRAM),
    );
  }

  /**
   * Ends the waits that can `expire` and have been too long, for the caller to try again: a connection can stay open and
   * never answer. Interrupts those that expired as long ago, for the client to replace their connection.
   */
  function giveUpExpired(): void {
    const limitMs = Math.max(config.lockMs, STORE_GRACE_MS);
    const now = monotonicMillis();
    for (const call of lateCalls) {
      if (now - call.startedAt >= limitMs * 2) {
        call.interrupt();
      }
    }
    for (const call of [...storeCalls.values()]) {
      if (now - call.startedAt >= limitMs) {
        call.expire?.();
      }
    }
  }

  /**
   * For a worker that has stopped. Only the handler that closed it can still have calls under way, or make any. Nothing
   * else looks after those, and one without an answer would hold the job's slot for good, which other workers may share.
   */
  function stop(): void {
    hasStopped = true;
    for (const call of lateCalls) {
      call.interrupt();
    }
    for (const call of storeCalls.values()) {
      call.limit();
    }
  }

  /**
   * Runs `effect`, which waits for the store, and meanwhile gives up every call that has been without an answer for too
   * long since `since`.
   */
  function withinGrace<A, E, R>(effect: Effect.Effect<A, E, R>, since = monotonicMillis()): Effect.Effect<A, E, R> {
    return Effect.suspend(() => {
      const giveUpOverdue = Effect.sync(() => {
        const now = monotonicMillis();
        for (const call of [...storeCalls.values()]) {
          if (now - Math.max(call.startedAt, since) >= STORE_GRACE_MS) {
            call.giveUp();
          }
        }
      });
      return Effect.raceFirst(effect, giveUpOverdue.pipe(Effect.delay('100 millis'), Effect.forever));
    });
  }

  /** Another worker may own the job by now: interrupts its handler, or stops waiting for its settlement. */
  function loseLock(job: InFlight, message: string): Effect.Effect<void> {
    return Effect.gen(function* () {
      job.isLockLost = true;
      job.log?.close();
      storeCalls.get(job)?.giveUp();
      if (job.isSettling) {
        return;
      }
      yield* Effect.logWarning(message).pipe(Effect.annotateLogs({ jobId: job.id }));
      interruptJob(job);
    });
  }

  // Kept, because a metric looks up its series again for every new set of attributes.
  const metricsOf = memoize((name: string | undefined) => {
    const attributes = name === undefined ? { queue } : { queue, job: name };
    const wait = Metric.withAttributes(jobWait, attributes);
    const duration = Metric.withAttributes(jobDuration, attributes);
    const settled = memoize((outcome: JobOutcome) => Metric.withAttributes(jobsSettled, { ...attributes, outcome }));
    return {
      waited: (millis: number) => wait.updateUnsafe(millis / 1000, context),
      ran: (millis: number) => duration.updateUnsafe(millis / 1000, context),
      settledAs: (outcome: JobOutcome) => settled(outcome).updateUnsafe(1, context),
    };
  });

  return {
    backend,
    queue,
    config,
    context,
    workerId: generateJobId(),
    inFlight,
    currentTimeMillis: () => clock.currentTimeMillisUnsafe(),
    monotonicMillis,
    notify,
    until,
    /** Waits for a job, so that an idle worker need not look after any. */
    awaitJob: until(() => inFlight.size > 0),
    callStore,
    giveUpExpired,
    stop,
    withinGrace,
    loseLock,
    metricsOf,
  };
}

/** Adds the job type's name, if it has one, to what `effect` logs. */
export function annotateJobName(job: InFlight): <A, E, R>(effect: Effect.Effect<A, E, R>) => Effect.Effect<A, E, R> {
  return (effect) => (job.name === undefined ? effect : Effect.annotateLogs(effect, { jobName: job.name }));
}

/**
 * Runs a call to the store in a fiber of its own, so that whoever waits for it can be interrupted at once. Interrupting
 * the call itself can take seconds, because a client may wait for the store there too. That goes on in the background.
 */
export function abandonable<A, E, R>(call: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> {
  return Effect.uninterruptibleMask((restore) =>
    Effect.flatMap(Effect.forkDetach(call, { startImmediately: true }), (fiber) =>
      restore(
        Effect.callback<A, E>((resume) => {
          fiber.addObserver(resume);
          return Effect.sync(() => fiber.interruptUnsafe());
        }, WITHIN_PROGRAM),
      ),
    ),
  );
}

function memoize<Key, Value>(make: (key: Key) => Value): (key: Key) => Value {
  const values = new Map<Key, Value>();
  return (key) => {
    const known = values.get(key);
    if (known !== undefined) {
      return known;
    }
    const value = make(key);
    values.set(key, value);
    return value;
  };
}
