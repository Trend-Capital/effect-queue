import { Duration, Effect, Option, Schedule, Semaphore } from 'effect';
import type { Scope } from 'effect';
import type { WorkerReport } from '../backend/contract/workers.type.ts';
import { VERSION } from '../version.util.ts';
import { abandonable, STORE_GRACE_MS } from './internal.worker.ts';
import type { WorkerInternals } from './internal.worker.ts';
import { JobWorkerStatus } from './job-worker.type.ts';
import type { JobWorkerState } from './job-worker.type.ts';

/** A worker that has not said for this many heartbeats that it is alive counts as dead. */
const BEATS_MISSED = 3;
/** Longest a shutdown waits for the store to take the worker off the list. */
const FORGET_TIMEOUT = Duration.seconds(1);

/** What this needs of `process`, which Node, Bun and Deno have, and a browser or an edge runtime may not. */
type ProcessLike = {
  readonly pid?: unknown;
  readonly getBuiltinModule?: ((id: string) => unknown) | undefined;
};

/**
 * Lists the worker in the store for as long as the scope is open, whether or not it has jobs, and takes it off the list then.
 * One that dies without that drops off by itself.
 */
export function stayListed(
  { backend, config, queue, workerId }: WorkerInternals,
  state: () => JobWorkerState,
): Effect.Effect<void, never, Scope.Scope> {
  const { heartbeatInterval } = config;
  if (heartbeatInterval === undefined) {
    return Effect.void;
  }
  const { host, processId } = whereabouts();
  const ttlMs = Duration.toMillis(heartbeatInterval) * BEATS_MISSED;
  // One call at a time: a report that is still under way must not list the worker again after it was forgotten.
  const turn = Semaphore.makeUnsafe(1);
  let isFailing = false;

  const beat = Effect.suspend(() => {
    const { active, concurrency, status } = state();
    const report: WorkerReport = {
      id: workerId,
      name: config.name,
      host,
      processId,
      version: VERSION,
      status: status === JobWorkerStatus.STOPPED ? JobWorkerStatus.STOPPING : status,
      concurrency,
      active,
    };
    return backend.reportWorker(queue, report, ttlMs);
  }).pipe(
    turn.withPermits(1),
    abandonable,
    Effect.timeout(STORE_GRACE_MS),
    Effect.matchEffect({
      onSuccess: () =>
        Effect.sync(() => {
          isFailing = false;
        }),
      // Once per outage: the worker itself logs what matters of it.
      onFailure: (error) => {
        const log = isFailing ? Effect.logDebug : Effect.logWarning;
        isFailing = true;
        return log('Failed to list the worker as alive', error);
      },
    }),
  );
  const forget = backend.forgetWorker(queue, workerId).pipe(
    turn.withPermits(1),
    abandonable,
    Effect.timeoutOption(FORGET_TIMEOUT),
    Effect.map(Option.isSome),
    Effect.orElseSucceed(() => false),
    Effect.flatMap((isForgotten) =>
      isForgotten ? Effect.void : Effect.logDebug('The worker stays listed as alive until it is taken for dead'),
    ),
  );
  return Effect.gen(function* () {
    // Runs after the beat below has stopped.
    yield* Effect.addFinalizer(() => forget);
    yield* Effect.forkScoped(Effect.repeat(beat, Schedule.spaced(heartbeatInterval)));
  });
}

/** Where this process runs, as far as the runtime tells. Without an import, which would tie the library to one of them. */
function whereabouts(): Pick<WorkerReport, 'host' | 'processId'> {
  const { process } = globalThis as { readonly process?: ProcessLike | undefined };
  const processId = typeof process?.pid === 'number' ? process.pid : undefined;
  try {
    const os = process?.getBuiltinModule?.('node:os') as { readonly hostname: () => string } | undefined;
    return { host: os?.hostname(), processId };
  } catch {
    // A runtime with permissions, such as Deno, may refuse it.
    return { host: undefined, processId };
  }
}
