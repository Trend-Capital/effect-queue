import type { InFlight } from './internal.worker.ts';

/** Places for jobs that run at once, for one worker or shared by several. Plain calls: every job goes through them. */
export type SlotPool = ReturnType<typeof makeSlotPool>;

export function makeSlotPool(initial: number) {
  let concurrency = initial;
  /** Below zero while more jobs run than a lowered concurrency allows. */
  let free = initial;
  /** Completed jobs that left their slot before the store confirmed it. */
  let unconfirmed = 0;
  /** Who waits for a slot, first come first served. Whoever is called takes every free slot, or calls `callNext`. */
  const line = new Set<() => void>();
  /** Who wants to hear that the concurrency was changed: each worker that shares it. */
  const watchers = new Set<() => void>();

  function callNext(): void {
    if (free > 0) {
      for (const next of line) {
        line.delete(next);
        next();
        return;
      }
    }
  }

  function release(count: number): void {
    free += count;
    callNext();
  }

  /** Frees the job's slot, once. */
  function leave(job: InFlight): void {
    if (!job.hasLeftSlot) {
      job.hasLeftSlot = true;
      release(1);
    }
  }

  return {
    line,
    watchers,
    callNext,
    release,
    hasFree: (): boolean => free > 0,
    concurrency: (): number => concurrency,

    setConcurrency: (value: number): void => {
      free += value - concurrency;
      concurrency = value;
      callNext();
      for (const watcher of watchers) {
        watcher();
      }
    },

    /** Takes every free slot, and returns how many. */
    takeFree: (): number => {
      const taken = Math.max(0, free);
      free -= taken;
      return taken;
    },

    /**
     * Frees the slot of a completed job whose completion is on its way to the store. The next job need not wait for the
     * answer: a round trip saved per job, and one script on Redis. Not while the store is so slow that every slot has
     * one outstanding.
     */
    leaveUnconfirmed: (job: InFlight): void => {
      if (unconfirmed < concurrency) {
        unconfirmed++;
        job.isUnconfirmed = true;
        leave(job);
      }
    },

    /** For when nothing is left to do for a job. */
    end: (job: InFlight): void => {
      if (job.isUnconfirmed) {
        unconfirmed--;
      }
      leave(job);
    },
  };
}
