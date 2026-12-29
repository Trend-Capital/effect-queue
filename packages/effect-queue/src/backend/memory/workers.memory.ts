import { Effect } from 'effect';
import type { LiveWorker, WorkerOperations } from '../contract/workers.type.ts';
import type { MemoryInternals, MemoryQueue } from './internal.memory.ts';

export type StoredWorker = LiveWorker & { readonly expiresAt: number };

export function workerOperations({ withQueue }: MemoryInternals): WorkerOperations {
  return {
    reportWorker: (name, report, ttlMs) =>
      withQueue(name, (state, now) => {
        dropDead(state, now);
        const known = state.workers.get(report.id);
        const startedAt = known?.startedAt ?? now;
        state.workers.set(report.id, { ...report, queue: name, startedAt, lastSeenAt: now, expiresAt: now + ttlMs });
        if (known === undefined) {
          state.version = report.version;
        }
      }),
    forgetWorker: (name, id) =>
      withQueue(name, (state) => {
        state.workers.delete(id);
      }),
    getWorkers: (names) =>
      Effect.map(
        Effect.forEach(names, (name) =>
          withQueue(name, (state, now) => {
            dropDead(state, now);
            return [...state.workers.values()]
              .map(({ expiresAt: _, ...worker }) => worker)
              .sort((a, b) => a.startedAt - b.startedAt || (a.id < b.id ? -1 : 1));
          }),
        ),
        (workers) => workers.flat(),
      ),
  };
}

function dropDead({ workers }: MemoryQueue, now: number): void {
  for (const [id, { expiresAt }] of workers) {
    if (expiresAt <= now) {
      workers.delete(id);
    }
  }
}
