import { Duration, Effect, Fiber } from 'effect';
import type { Scope } from 'effect';
import { noted, noting } from '../outage.util.ts';
import { abandonable } from './internal.worker.ts';
import type { WorkerInternals } from './internal.worker.ts';

/** Keeps the locks of the jobs in flight, and interrupts the handlers of those that lost theirs, until the scope closes. */
export function holdLocks(internals: WorkerInternals): Effect.Effect<void, never, Scope.Scope> {
  return Effect.gen(function* () {
    yield* Effect.addFinalizer(() => Effect.sync(internals.dropLate));
    yield* Effect.forkScoped(renewLocks(internals));
    yield* Effect.forkScoped(watchLapses(internals));
  });
}

function renewLocks({
  backend,
  config,
  giveUpExpired,
  inFlight,
  loseLock,
  monotonicMillis,
  queue,
}: WorkerInternals): Effect.Effect<never> {
  const renewAll = Effect.gen(function* () {
    const held = [...inFlight.values()].filter((job) => !job.isLockLost);
    const sentAt = monotonicMillis();
    const lostIds = new Set(yield* backend.extendLocks(queue, held, config.lockMs));
    for (const job of held) {
      if (!lostIds.has(job.id)) {
        job.lapsesAt = Math.max(job.lapsesAt, sentAt + config.lockMs);
      } else if (!job.isLockLost && !job.isSettling) {
        // A job that is being settled may just have been, which also ends its lock. Its settlement will say.
        yield* loseLock(job, 'Lost the lock on a running job; interrupting it');
      }
    }
  });
  // A renewal that gets no answer does not hold up the next, which may go over another connection. Three at most
  // are under way: after `lockMs` an answer is of no use.
  return noting(backend, { isSteady: true }, (caller) =>
    Effect.gen(function* () {
      const renewal = yield* abandonable(noted(caller, 'Failed to renew locks', renewAll)).pipe(
        Effect.timeoutOption(config.lockMs),
        Effect.forkChild,
      );
      yield* Effect.sleep(config.renewInterval);
      giveUpExpired();
      yield* Fiber.await(renewal).pipe(
        Effect.timeoutOption(Math.max(0, config.lockMs / 3 - Duration.toMillis(config.renewInterval))),
      );
    }).pipe(Effect.forever),
  );
}

/** The store is not needed to know that a lock has lapsed, and may be out of reach when it does. */
function watchLapses({ awaitJob, config, inFlight, loseLock, monotonicMillis }: WorkerInternals): Effect.Effect<never> {
  return Effect.gen(function* () {
    const checkMs = Math.max(1, config.lockMs / 10);
    let notBefore = 0;
    for (;;) {
      yield* awaitJob;
      const now = monotonicMillis();
      let wakeAt = now + checkMs;
      for (const job of [...inFlight.values()].filter((held) => !held.isLockLost)) {
        const lapsesAt = Math.max(job.lapsesAt, notBefore);
        if (lapsesAt > now) {
          wakeAt = Math.min(wakeAt, lapsesAt);
        } else {
          yield* loseLock(job, 'The lock on a running job lapsed without an answer from the store; interrupting it');
        }
      }
      yield* Effect.sleep(Math.ceil(wakeAt - now));
      const wokeAt = monotonicMillis();
      if (wokeAt - wakeAt > checkMs) {
        // The process was held up, so a renewal may have been answered that nobody has read yet.
        notBefore = wokeAt + checkMs;
      }
    }
  });
}
