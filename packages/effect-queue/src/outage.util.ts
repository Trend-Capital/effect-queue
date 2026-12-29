import { Clock, Effect } from 'effect';

/** While it lasts, an outage is logged this often. */
const REMINDER_MS = 60_000;
/** Failures this soon after one that was logged are of the same outage, also if nobody calls steadily yet. */
const SAME_OUTAGE_MS = 10_000;

/** Whoever calls the store again and again, whatever comes of it. */
export type StoreCaller = {
  /**
   * Notes that a call failed. It is an error in the log if it is news: as an outage begins, and once a minute while that
   * lasts. The others are only for the `Debug` level.
   */
  readonly failed: (message: string, error: unknown) => Effect.Effect<void>;
  /** Notes that a call was answered. Costs next to nothing while there is no outage. */
  readonly worked: Effect.Effect<void>;
  /** Whether the last call failed. */
  readonly isFailing: () => boolean;
  /** For one that makes no more calls. */
  readonly forget: () => void;
};

type Outage = {
  /** Those whose last call failed. */
  readonly failing: Set<object>;
  /** Of those, the ones that will call again whatever happens. */
  readonly steady: Set<object>;
  since: number;
  loggedAt: number;
  /** Whether what was logged then was only a warning. */
  isOnlyWarned: boolean;
  /** Calls that failed since `loggedAt`, and since the outage began. */
  silent: number;
  failures: number;
};

const outages = new WeakMap<object, Outage>();

/**
 * Makes a caller that shares its log lines with all the others of the same `store`. A process has many of them, and an outage
 * that each logs at every try, once a second, hides everything else in thousands of lines.
 *
 * One that is not `isSteady` calls only if there is something to do. What it finds says nothing about when an outage ends.
 */
export function storeCaller(
  store: object,
  { isSteady, level = 'Error' }: { readonly isSteady: boolean; readonly level?: 'Error' | 'Warn' | undefined },
): StoreCaller {
  const outage = outages.get(store) ?? {
    failing: new Set(),
    steady: new Set(),
    since: 0,
    loggedAt: Number.NEGATIVE_INFINITY,
    isOnlyWarned: false,
    silent: 0,
    failures: 0,
  };
  outages.set(store, outage);
  const { failing, steady } = outage;
  const self = {};

  return {
    failed: (message, error) =>
      Effect.gen(function* () {
        const now = Number(yield* Clock.monotonicTimeNanos) / 1e6;
        // Known from somebody else who failed just now. If that was long ago, it says nothing: some call only once.
        const isKnown =
          failing.size > 0 && now - outage.loggedAt < SAME_OUTAGE_MS && !(outage.isOnlyWarned && level === 'Error');
        const isNews = steady.size === 0 && !failing.has(self) && !isKnown;
        if (steady.size === 0 && isSteady) {
          outage.since = now;
          outage.failures = 0;
        }
        failing.add(self);
        if (isSteady) {
          steady.add(self);
        }
        outage.failures++;
        if (!isNews && now - outage.loggedAt < REMINDER_MS) {
          outage.silent++;
          return yield* Effect.logDebug(message, error);
        }
        const { silent } = outage;
        outage.loggedAt = now;
        outage.isOnlyWarned = level === 'Warn';
        outage.silent = 0;
        const line = Effect.logWithLevel(level)(message, error);
        yield* isNews ? line : Effect.annotateLogs(line, { unlogged: silent });
      }),
    worked: Effect.suspend(() => {
      if (failing.size === 0 || !failing.delete(self)) {
        return Effect.void;
      }
      if (!steady.delete(self) || steady.size > 0) {
        return Effect.void;
      }
      // What the others ran into was a part of it. If it is not over for them, they say so.
      failing.clear();
      const { failures, since } = outage;
      return Effect.flatMap(Clock.monotonicTimeNanos, (now) =>
        Effect.logInfo('The store answers again').pipe(
          Effect.annotateLogs({ failures, afterMs: Math.round(Number(now) / 1e6 - since) }),
        ),
      );
    }),
    isFailing: () => failing.has(self),
    forget: () => {
      failing.delete(self);
      steady.delete(self);
    },
  };
}

/** Runs a loop that notes what comes of its calls, for as long as it goes on. */
export function noting<A, E, R>(
  store: object,
  options: { readonly isSteady: boolean },
  loop: (caller: StoreCaller) => Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> {
  return Effect.suspend(() => {
    const caller = storeCaller(store, options);
    return Effect.ensuring(loop(caller), Effect.sync(caller.forget));
  });
}

/** Notes what comes of `call`, and carries on whatever that is. */
export function noted<A, E, R>(
  caller: StoreCaller,
  message: string,
  call: Effect.Effect<A, E, R>,
): Effect.Effect<void, never, R> {
  return Effect.matchEffect(call, {
    onSuccess: () => caller.worked,
    onFailure: (error) => caller.failed(message, error),
  });
}
