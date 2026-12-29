import { Effect, Exit, Scope } from 'effect';
import { QueueBackendError } from '../backend/queue-backend.service.ts';
import type { QueueBackend, Waiter } from '../backend/queue-backend.service.ts';
import { BACKEND_RETRY_DELAY, STORE_GRACE_MS } from './internal.worker.ts';

/** A waiter that reconnects: a dropped blocking connection is replaced instead of stopping the worker. */
export function makeResilientWaiter(
  backend: QueueBackend['Service'],
  queue: string,
): Effect.Effect<{ readonly await: (timeoutMs: number) => Effect.Effect<void> }, never, Scope.Scope> {
  return Effect.gen(function* () {
    const parent = yield* Effect.scope;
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

    const discard = Effect.suspend(() => {
      const stale = current;
      current = undefined;
      return stale === undefined ? Effect.void : Scope.close(stale.scope, Exit.void);
    });

    return {
      await: (timeoutMs: number) =>
        acquire.pipe(
          Effect.flatMap((waiter) =>
            Effect.timeoutOrElse(waiter.await(timeoutMs), {
              duration: timeoutMs + STORE_GRACE_MS,
              orElse: () => Effect.fail(new QueueBackendError({ message: 'The store did not end a wait in time' })),
            }),
          ),
          Effect.catchTag('QueueBackendError', (error) =>
            Effect.logError('Waiting for work failed; reconnecting', error).pipe(
              Effect.andThen(discard),
              Effect.andThen(Effect.sleep(BACKEND_RETRY_DELAY)),
            ),
          ),
        ),
    };
  });
}
