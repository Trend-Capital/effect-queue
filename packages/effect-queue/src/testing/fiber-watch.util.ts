import { Context } from 'effect';
import type { Fiber, Supervisor } from 'effect';
import { CurrentRun } from '../worker/internal.worker.ts';

type AnyFiber = Fiber.Fiber<unknown, unknown>;

/** Marks the fibers that the clock waits for, besides those of handlers. */
export const IsAwaited = Context.Reference<boolean>('effect-queue/TestQueue/IsAwaited', {
  defaultValue: () => false,
});

export type FiberWatch = ReturnType<typeof makeFiberWatch>;

/** Knows of each fiber of the program whether it can run, and what it waits for otherwise. */
export function makeFiberWatch() {
  const runnable = new Set<AnyFiber>();
  const blocked = new Map<AnyFiber, object | undefined>();
  /** The fibers that move the clock. */
  const drivers = new Set<AnyFiber>();
  /** Those that wait for something outside the program, which has taken too long already. */
  const overdue = new Set<AnyFiber>();
  let resumptions = 0;

  const noteResumption = (fiber: AnyFiber) => {
    if (!drivers.has(fiber)) {
      resumptions += 1;
    }
  };

  const supervisor: Supervisor.Supervisor = {
    onStart: (fiber) => {
      noteResumption(fiber);
      runnable.add(fiber);
    },
    onEnd: (fiber) => {
      runnable.delete(fiber);
    },
    onBlock: (fiber, blockedOn) => {
      runnable.delete(fiber);
      blocked.set(fiber, blockedOn);
    },
    onUnblock: (fiber) => {
      blocked.delete(fiber);
      overdue.delete(fiber);
      noteResumption(fiber);
      runnable.add(fiber);
    },
  };

  /** Whether time must not pass before the fiber gets on: it runs a handler, or what a test waits for. */
  const isHolding = (fiber: AnyFiber) => fiber.getRef(CurrentRun) !== undefined || fiber.getRef(IsAwaited);

  return {
    supervisor,
    drivers,

    /** How often a fiber has started or gone on. As long as that changes, the program is not idle. */
    resumptions: (): number => resumptions,

    /** Whether any fiber can still get on without the clock. */
    isBusy: (): boolean => {
      for (const fiber of runnable) {
        if (!drivers.has(fiber)) {
          return true;
        }
      }
      return false;
    },

    /** The fibers that wait for a promise or the like, which no clock of ours moves. */
    awaitingOutside: (): ReadonlyArray<AnyFiber> =>
      [...blocked].flatMap(([fiber, blockedOn]) =>
        blockedOn === undefined && !overdue.has(fiber) && isHolding(fiber) ? [fiber] : [],
      ),

    /** Lets time pass although these fibers wait. */
    giveUpOn: (fibers: ReadonlyArray<AnyFiber>): void => {
      for (const fiber of fibers) {
        overdue.add(fiber);
      }
    },

    /** What the fibers wait on that hold the clock: the latch of its sleep for one that sleeps. */
    heldWaits: (): ReadonlySet<object | undefined> =>
      new Set([...blocked].flatMap(([fiber, blockedOn]) => (isHolding(fiber) ? [blockedOn] : []))),

    /** The locks of the jobs whose handlers run, or are being settled. */
    runningTokens: (): ReadonlySet<string> =>
      new Set([...runnable, ...blocked.keys()].flatMap((fiber) => fiber.getRef(CurrentRun)?.token ?? [])),
  };
}
