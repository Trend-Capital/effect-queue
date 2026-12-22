import { Effect, Schema } from 'effect';
import * as JobQueue from '../src/queue/job-queue.definition.ts';
import type { JobContext } from '../src/worker/job.worker.ts';

export const StressTask = Schema.Struct({ cpuMs: Schema.Finite });
export const StressResult = Schema.Struct({ spins: Schema.Finite });

/** Keeps every finished job, so the runner can read their timestamps afterwards. */
export function defineStressQueue(name: string) {
  return JobQueue.define({
    name,
    payload: StressTask,
    result: StressResult,
    defaults: { removeOnComplete: false, removeOnFail: false, backoff: { type: 'fixed', delay: 10 } },
  });
}

/** The schemas are what matter to a sandbox; the name is only used by the parent's worker. */
export const STRESS_QUEUE = defineStressQueue('stress-task');

/** Busy-spins for `cpuMs`, so a CPU-bound job blocks whichever thread runs it. */
export function handleStress({ payload }: JobContext<typeof StressTask.Type>) {
  return Effect.sync(() => ({ spins: spin(payload.cpuMs) }));
}

function spin(ms: number): number {
  const end = performance.now() + ms;
  let spins = 0;
  while (performance.now() < end) {
    spins++;
  }
  return spins;
}
