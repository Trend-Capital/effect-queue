import { markMethod } from './method-mark.util.ts';
import type { MethodMarker } from './method-mark.util.ts';

const WORKER_EVENT_KEY = 'effect-queue:worker-event';

/**
 * What a worker does with a job, for `@OnWorkerEvent`:
 *
 * - `active`: a run begins;
 * - `completed`: the processor resolved, and the store has the result;
 * - `retrying`: a run failed, and there will be another;
 * - `failed`: the job failed for good;
 * - `cancelled`: the job was cancelled while it ran.
 */
export type WorkerEvent = 'active' | 'completed' | 'retrying' | 'failed' | 'cancelled';

/**
 * Calls the method for the jobs that this worker runs, with the job and, for `completed`, what the processor resolved to or,
 * for `retrying` and `failed`, what it rejected with. It goes on a method of a `@Processor` class, for the jobs of its type, or
 * of the class in `around`, for all jobs of the worker.
 *
 * ```ts
 * @OnWorkerEvent('failed')
 * public onFailed(job: ProcessorJob<typeof LeadProcess>, error: unknown): void { ... }
 * ```
 *
 * It is for logs, metrics and alerts. Nothing waits for it but the shutdown, and what it throws is logged. If the process dies it
 * is not called, so what must happen belongs in the processor, or in a job of its own.
 */
export function OnWorkerEvent(event: WorkerEvent): MethodMarker<[job: never, detail: never]> {
  return markMethod(WORKER_EVENT_KEY, event);
}

export { WORKER_EVENT_KEY };
