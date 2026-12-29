import { Effect, Fiber, Semaphore } from 'effect';
import type { Scope } from 'effect';
import { RefusedError } from './request.util.ts';

/** A result is kept for this many times as long as it took to read, so reading takes at most a tenth of the time. */
const COST_FACTOR = 10;
const MAX_AGE_MS = 60_000;
const MAX_ENTRIES = 100;
const MAX_CONCURRENT = 6;
const TIMEOUT = '20 seconds';

type Entry = {
  readonly fiber: Fiber.Fiber<unknown, unknown>;
  /** Until when it is given out. Infinite while it is being read. */
  freshUntil: number;
};

export type SharedReads = {
  /**
   * The result of `effect`, or that of another request with the same key, if it is being read or was a moment ago. A failure
   * is shared in the same way, so that a store in trouble is not asked by every browser. `effect` must not wait for another
   * shared read: the two could wait for each other, as only a few go at a time.
   */
  readonly read: <A, E>(key: string, effect: Effect.Effect<A, E>) => Effect.Effect<A, E | RefusedError>;
  /** Forgets everything, so that whoever changed something sees it. */
  readonly clear: Effect.Effect<void>;
};

/** Reads each thing once for everyone, at least `minAgeMs` apart, and only a few things at the same time. */
export function makeSharedReads(minAgeMs: number): Effect.Effect<SharedReads, never, Scope.Scope> {
  return Effect.gen(function* () {
    const scope = yield* Effect.scope;
    const permits = yield* Semaphore.make(MAX_CONCURRENT);
    const entries = new Map<string, Entry>();

    /** Runs `effect` and notes in the entry how long its result, or its failure, is good for. */
    const fill = <A, E>(entry: Pick<Entry, 'freshUntil'>, effect: Effect.Effect<A, E>) =>
      Effect.suspend(() => {
        const begunAt = Date.now();
        const settle = Effect.sync(() => {
          const now = Date.now();
          entry.freshUntil = now + Math.min(MAX_AGE_MS, Math.max(minAgeMs, (now - begunAt) * COST_FACTOR));
        });
        return Effect.ensuring(effect, settle);
      }).pipe(
        Semaphore.withPermits(permits, 1),
        Effect.timeoutOrElse({
          duration: TIMEOUT,
          orElse: () => Effect.fail(new RefusedError({ status: 503, message: 'the store takes too long to answer' })),
        }),
      );

    const read = <A, E>(key: string, effect: Effect.Effect<A, E>): Effect.Effect<A, E | RefusedError> =>
      Effect.gen(function* () {
        const now = Date.now();
        const known = entries.get(key);
        if (known !== undefined && known.freshUntil > now) {
          return yield* Fiber.join(known.fiber as Fiber.Fiber<A, E | RefusedError>);
        }
        entries.delete(key);
        for (const [old, { freshUntil }] of entries) {
          // The oldest go first, as a Map is in the order of its insertions.
          if (freshUntil <= now || entries.size >= MAX_ENTRIES) {
            entries.delete(old);
          }
        }
        const entry: { freshUntil: number; fiber?: Fiber.Fiber<A, E | RefusedError> } = { freshUntil: Infinity };
        // In the dashboard's scope: whoever asked first may hang up, and the others still want it.
        const fiber = yield* Effect.forkIn(fill(entry, effect), scope);
        entries.set(key, Object.assign(entry, { fiber }));
        return yield* Fiber.join(fiber);
      });

    return { read, clear: Effect.sync(() => entries.clear()) };
  });
}
