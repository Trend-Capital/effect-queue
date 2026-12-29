import { Clock, Duration, Effect, Semaphore } from 'effect';
import type { TestClock } from 'effect/testing';
import type { FiberWatch } from './fiber-watch.util.ts';
import type { TestStore } from './test-store.util.ts';

/** How long a handler may wait for something outside the program, in real time, before the clock moves on without it. */
const OUTSIDE_WAIT_MS = 1_000;
/** How many jobs may start in one go. Beyond that they will hardly ever come to an end. */
const MAX_STARTS = 10_000;
/** How many turns of the event loop to give the program for nothing before looking whether it is stuck. */
const EAGER_TURNS = 50;
/** How many sleeps in a row may end without anything due that somebody waits for, for an effect that has not ended. */
const MAX_IDLE_STEPS = 10_000;

export type TimeDriver = ReturnType<typeof makeTimeDriver>;

/**
 * Moves the clock of a test, one sleep at a time, and only once every fiber waits for something: so whatever happens at one
 * time is over before the next.
 */
export function makeTimeDriver(clock: TestClock.TestClock, watch: FiberWatch, stores: () => ReadonlyArray<TestStore>) {
  // One at a time: another could move the clock past what the first is about to stop at.
  const turn = Semaphore.makeUnsafe(1);
  const pauseFor = (ms: number) => clock.withLive(Effect.sleep(ms));

  /** Returns once no fiber can get on by itself. With `isBounded`, it gives up on what takes too long outside the program. */
  const settle = (isBounded: () => boolean) =>
    Effect.gen(function* () {
      let waited = 0;
      let resumptions: number | undefined;
      for (let turns = 0; ; turns++) {
        yield* Effect.yieldNow;
        const before = resumptions;
        resumptions = watch.resumptions();
        // What wakes a fiber can be a task of the scheduler, which no fiber shows. It has run after one more turn.
        if (watch.isBusy() || resumptions !== before) {
          if (turns > EAGER_TURNS) {
            yield* pauseFor(0);
          }
          continue;
        }
        const waiting = watch.awaitingOutside();
        if (waiting.length === 0) {
          return;
        }
        if (waited >= OUTSIDE_WAIT_MS && isBounded()) {
          watch.giveUpOn(waiting);
          return;
        }
        const startedAt = performance.now();
        yield* pauseFor(1);
        waited += performance.now() - startedAt;
      }
    });

  /** The first time at which something is due that somebody waits for, if there is one. */
  const nextTarget = (): number | undefined => {
    const { sleeps, timestamp: now } = clock.stateUnsafe();
    const held = watch.heldWaits();
    const tokens = watch.runningTokens();
    const all = stores();
    const times = [
      ...sleeps.filter(([, latch]) => held.has(latch)).map(([at]) => at),
      ...all.flatMap((store) => store.dueTimes(now, tokens)),
      ...(all.some((store) => store.isRetrying(now, tokens)) ? sleeps.slice(0, 1).map(([at]) => at) : []),
    ];
    return times.length === 0 ? undefined : Math.min(...times);
  };

  /** Moves the clock to `time`, or to the first sleep that ends before that. */
  const moveTowards = (time: number) => clock.setTime(Math.min(time, clock.stateUnsafe().sleeps[0]?.[0] ?? Infinity));

  const asDriver = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    Effect.withFiber<A, E, R>((fiber) => {
      watch.drivers.add(fiber);
      return Effect.ensuring(
        // The clock warns that nobody moves it otherwise.
        Effect.andThen(clock.adjust(0), effect),
        Effect.sync(() => watch.drivers.delete(fiber)),
      );
    });

  const startsSoFar = () => stores().reduce((sum, store) => sum + store.starts(), 0);

  /**
   * Moves the clock from one due time to the next, until nothing is due. With an `isDone` it stops once that holds, and does
   * not stop before as long as any fiber sleeps.
   */
  const drive = (isDone?: () => boolean) =>
    asDriver(
      Effect.gen(function* () {
        const startsBefore = startsSoFar();
        let idleSteps = 0;
        for (;;) {
          const isOver = yield* turn.withPermits(1)(
            Effect.gen(function* () {
              yield* settle(() => nextTarget() !== undefined);
              if (isDone?.() === true) {
                return true;
              }
              const target = nextTarget();
              const next = target ?? (isDone !== undefined ? clock.stateUnsafe().sleeps[0]?.[0] : undefined);
              idleSteps = target === undefined ? idleSteps + 1 : 0;
              if (next === undefined || idleSteps > MAX_IDLE_STEPS) {
                return true;
              }
              yield* moveTowards(next);
              return false;
            }),
          );
          if (isOver) {
            return;
          }
          if (startsSoFar() - startsBefore > MAX_STARTS) {
            return yield* Effect.die(
              new Error(
                `TestQueue: more than ${MAX_STARTS} jobs have started and there are still more, as with a job that is always put back, or one that dispatches the next. Use TestQueue.advance to run a part of them`,
              ),
            );
          }
        }
      }),
    );

  /**
   * `drive`s, and then waits a moment in real time for `isEnough` to hold, as something may still come from outside the program.
   * Returns whether it does.
   */
  const driveUntil = (isEnough: Effect.Effect<boolean>, isDone?: () => boolean) =>
    Effect.gen(function* () {
      let startedAt: number | undefined;
      for (;;) {
        yield* drive(isDone);
        if (yield* isEnough) {
          return true;
        }
        startedAt ??= performance.now();
        if (performance.now() - startedAt > OUTSIDE_WAIT_MS) {
          return false;
        }
        yield* pauseFor(5);
      }
    });

  return {
    /** Lets whatever can happen without the clock happen. */
    settle: asDriver(turn.withPermits(1)(settle(() => false))),

    /** Runs all there is to run. */
    awaitIdle: drive(),

    driveUntil,

    /** Moves the clock on by a duration, and stops at every sleep that ends on the way. */
    advance: (duration: Duration.Input) =>
      asDriver(
        Effect.gen(function* () {
          const end = (yield* Clock.currentTimeMillis) + Duration.toMillis(duration);
          for (;;) {
            const isOver = yield* turn.withPermits(1)(
              Effect.gen(function* () {
                yield* settle(() => true);
                if (clock.currentTimeMillisUnsafe() >= end) {
                  return true;
                }
                yield* moveTowards(end);
                return false;
              }),
            );
            if (isOver) {
              return;
            }
          }
        }),
      ),
  };
}
