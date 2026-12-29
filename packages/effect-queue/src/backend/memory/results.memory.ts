import { Deferred, Effect } from 'effect';
import type { JobEnd, ResultOperations } from '../contract/results.type.ts';
import { addJobs, awaitJob } from './internal.memory.ts';
import type { MemoryInternals, MemoryQueue, ResultWaiter } from './internal.memory.ts';

export function resultOperations({ withQueue }: MemoryInternals): ResultOperations {
  /** Has the end of the job that `f` returns the id of put into a Deferred, for as long as the scope is open. */
  const awaiting = <A extends { readonly id: string }>(name: string, f: (state: MemoryQueue, now: number) => A) =>
    Effect.acquireRelease(
      withQueue(name, (state, now) => {
        const end = Deferred.makeUnsafe<JobEnd>();
        const waiter: ResultWaiter = (value) => {
          Deferred.doneUnsafe(end, Effect.succeed(value));
        };
        const target = f(state, now);
        awaitJob(state, target.id, waiter);
        return { target, end, state, waiter };
      }),
      ({ state, target, waiter }) => Effect.sync(() => forget(state, target.id, waiter)),
    );

  return {
    awaitResult: (name, id) =>
      Effect.scoped(
        Effect.flatMap(
          awaiting(name, () => ({ id })),
          ({ end }) => Deferred.await(end),
        ),
      ),

    addAwaited: (name, job) =>
      Effect.map(
        awaiting(name, (state, now) => addJobs(state, [job], now)[0] ?? { id: job.id, isDuplicate: true }),
        ({ end, target }) => ({ ...target, end: Deferred.await(end) }),
      ),
  };
}

function forget(state: MemoryQueue, id: string, waiter: ResultWaiter): void {
  if (state.jobs.get(id)?.waiters?.delete(waiter) === true) {
    return;
  }
  for (const key of state.keys.values()) {
    key.nextWaiters?.delete(waiter);
  }
}
