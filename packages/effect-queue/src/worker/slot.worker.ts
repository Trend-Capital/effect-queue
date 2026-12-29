import { Effect } from 'effect';
import type { InFlight } from './internal.worker.ts';

export type Slots = ReturnType<typeof makeSlots>;

/** The places for jobs that run at once. Plain calls: every job goes through them. */
export function makeSlots(concurrency: number) {
  let free = concurrency;
  /** Completed jobs that left their slot before the store confirmed it. */
  let unconfirmed = 0;
  let onFree: (() => void) | undefined;

  function release(count: number): void {
    free += count;
    const wake = onFree;
    onFree = undefined;
    wake?.();
  }

  /** Frees the job's slot, once. */
  function leave(job: InFlight): void {
    if (!job.hasLeftSlot) {
      job.hasLeftSlot = true;
      release(1);
    }
  }

  return {
    release,

    awaitFree: Effect.callback<void>((resume) => {
      if (free > 0) {
        resume(Effect.void);
        return;
      }
      // Jobs that finish together leave their slots one by one, so the others get a turn to: one claim can fill them all.
      onFree = () => resume(concurrency > 1 ? Effect.yieldNow : Effect.void);
    }),

    /** Takes every free slot, and returns how many. */
    takeFree: (): number => {
      const taken = free;
      free = 0;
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
