import type { LiveWorker, WorkerReport } from './contract/workers.type.ts';

/** What is stored of a report next to the worker's id. JSON leaves out what is undefined. */
export function packReport({ id: _, ...report }: WorkerReport): string {
  return JSON.stringify(report);
}

export function toLiveWorker(
  queue: string,
  id: string,
  packed: string,
  startedAt: number,
  lastSeenAt: number,
): LiveWorker {
  const { active, concurrency, host, name, processId, status, version } = JSON.parse(packed) as WorkerReport;
  return { queue, id, name, host, processId, version, status, concurrency, active, startedAt, lastSeenAt };
}
