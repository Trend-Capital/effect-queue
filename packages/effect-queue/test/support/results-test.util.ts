import { Effect, Fiber } from 'effect';
import type { Duration } from 'effect';
import type { JobEnd } from '../../src/backend/contract/results.type.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';

/** The deduplication modes that keep nothing for later. */
export const HOLDING_MODES = ['until-finished', 'throttle', 'debounce'] as const;

/**
 * Starts to wait for the end of each job. Returns once the store knows of the waits, with an Effect that yields the
 * ends.
 */
export function awaitingEnd(queue: string, ids: ReadonlyArray<string>, timeout: Duration.Input = '3 seconds') {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    const fibers = yield* Effect.forEach(ids, (id) =>
      Effect.forkChild(Effect.timeout(backend.awaitResult(queue, id), timeout), { startImmediately: true }),
    );
    // Registered with them or after them, and answered at once.
    const none: JobEnd = yield* backend.awaitResult(queue, 'nothing-has-this-id');
    if (none.state !== 'not-found') {
      throw new Error(`Expected no such job, got ${none.state}`);
    }
    // oxlint-disable-next-line effecttsgo/return-effect-in-gen -- the caller ends the jobs first, then waits with this
    return Fiber.joinAll(fibers);
  });
}
