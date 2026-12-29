import { Cause, Clock, Deferred, Duration, Effect, Fiber } from 'effect';

const FIRST_DELAY_MS = 50;
const LONGEST_DELAY_MS = 2_000;
/** A session that lasted this long was fine, so the next one starts without much delay. */
const STEADY_MS = 10_000;

/**
 * Fails after `timeoutMs`, and leaves the end of `effect` to the background: it can take a client seconds to interrupt a
 * command on a dead connection.
 */
export function timeoutAtOnce<A, E, R>(effect: Effect.Effect<A, E, R>, timeoutMs: number) {
  return Effect.gen(function* () {
    const fiber = yield* Effect.forkScoped(effect);
    return yield* Fiber.join(fiber).pipe(
      Effect.timeout(timeoutMs),
      Effect.onError(() => Effect.forkScoped(Fiber.interrupt(fiber))),
    );
  });
}

/**
 * Runs `session` over and over: at once when it is restarted, and after a delay that grows when it fails. `restart` ends the
 * session that runs now, and does not wait for its connection to close.
 */
export function makeSessions<E, R>(what: string, session: Effect.Effect<void, E, R>) {
  let current = Deferred.makeUnsafe<void>();
  let delayMs = FIRST_DELAY_MS;

  const once = Effect.gen(function* () {
    current = Deferred.makeUnsafe();
    const startedAt = yield* Clock.currentTimeMillis;
    const fiber = yield* Effect.forkScoped(session);
    yield* Effect.raceFirst(Fiber.join(fiber), Deferred.await(current)).pipe(
      Effect.ensuring(Effect.forkScoped(Fiber.interrupt(fiber))),
      Effect.catchCause((cause) =>
        Effect.gen(function* () {
          if (Cause.hasInterruptsOnly(cause)) {
            return yield* Effect.failCause(cause);
          }
          yield* Effect.logWarning(`${what} was interrupted, connecting again`, cause);
          if ((yield* Clock.currentTimeMillis) - startedAt > STEADY_MS) {
            delayMs = FIRST_DELAY_MS;
          }
          yield* Effect.sleep(Duration.millis(delayMs));
          delayMs = Math.min(delayMs * 2, LONGEST_DELAY_MS);
        }),
      ),
    );
  });

  return {
    run: Effect.forever(once),
    restart: Effect.suspend(() => Deferred.succeed(current, undefined)),
  };
}

export function logFailedBeat(cause: Cause.Cause<unknown>): Effect.Effect<void> {
  // Interrupted means that the relay is closing.
  return Cause.hasInterruptsOnly(cause)
    ? Effect.void
    : Effect.logWarning('The relay failed to stay registered, trying again', cause);
}
