import { Effect, Exit, Scope } from 'effect';
import { QueueBackendError } from '../backend/queue-backend.service.ts';
import type { QueueBackendShape, Waiter } from '../backend/queue-backend.service.ts';
import { storeCaller } from '../outage.util.ts';
import { abandonable, BACKEND_RETRY_DELAY, STORE_GRACE_MS } from './internal.worker.ts';

/** Waits for work with a waiter of the store, and fails if the store does not end the wait in time. */
export function awaitWork(waiter: Waiter, timeoutMs: number): Effect.Effect<void, QueueBackendError> {
  return Effect.timeoutOrElse(waiter.await(timeoutMs), {
    duration: timeoutMs + STORE_GRACE_MS,
    orElse: () => Effect.fail(new QueueBackendError({ message: 'The store did not end a wait in time' })),
  });
}

/**
 * Lets another worker know of what the store may have told only this one, for a worker that will not claim. Without it,
 * the other finds out for itself by the end of its `blockTimeout`; so this does not wait long, nor fail.
 */
export function passWakeOn(backend: QueueBackendShape, queue: string): Effect.Effect<void> {
  return abandonable(backend.wake(queue)).pipe(Effect.timeoutOption('1 second'), Effect.ignore);
}

export type ResilientWaiter = {
  /** Waits for work, however the store fares. A wait that is interrupted may leave its connection of no use. */
  readonly await: (timeoutMs: number) => Effect.Effect<void>;
  /** Gives up the connection until the next wait. */
  readonly release: Effect.Effect<void>;
};

/** A waiter that reconnects: a dropped blocking connection is replaced instead of stopping the worker. */
export function makeResilientWaiter(
  backend: QueueBackendShape,
  queue: string,
): Effect.Effect<ResilientWaiter, never, Scope.Scope> {
  return Effect.gen(function* () {
    // Its own scope closes at its place among the worker's finalizers, and not before the wait is over.
    const parent = yield* Scope.fork(yield* Effect.scope);
    const caller = storeCaller(backend, { isSteady: true });
    yield* Effect.addFinalizer(() => Effect.sync(caller.forget));
    let current: { readonly waiter: Waiter; readonly scope: Scope.Closeable } | undefined;

    const acquire = Effect.gen(function* () {
      if (current !== undefined) {
        return current.waiter;
      }
      const scope = yield* Scope.fork(parent);
      const waiter = yield* backend.waiter(queue).pipe(
        Scope.provide(scope),
        Effect.onError(() => Scope.close(scope, Exit.void)),
      );
      current = { waiter, scope };
      return waiter;
    });

    const release = Effect.suspend(() => {
      const stale = current;
      current = undefined;
      return stale === undefined ? Effect.void : Scope.close(stale.scope, Exit.void);
    });

    return {
      await: (timeoutMs) =>
        acquire.pipe(
          Effect.flatMap((waiter) => awaitWork(waiter, timeoutMs)),
          Effect.andThen(caller.worked),
          Effect.onInterrupt(() => release),
          Effect.catchTag('QueueBackendError', (error) =>
            caller
              .failed('Waiting for work failed; reconnecting', error)
              .pipe(Effect.andThen(release), Effect.andThen(Effect.sleep(BACKEND_RETRY_DELAY))),
          ),
        ),
      release,
    };
  });
}
