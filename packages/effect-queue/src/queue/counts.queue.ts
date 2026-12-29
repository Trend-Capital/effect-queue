import { Data, Effect, Formatter } from 'effect';
import type { Duration } from 'effect';
import type { EndedCounts, StoredCounts } from '../backend/contract/counts.type.ts';
import { firstToRead, MINUTE_MS, minuteOf, NO_ENDED } from '../backend/counts.util.ts';
import type { QueueBackend, QueueBackendError } from '../backend/queue-backend.service.ts';
import type { QueueStore } from '../backend/queue-store.definition.ts';
import { toMillis } from '../job/job-options.util.ts';

const MAX_KEEP_MS = 366 * 24 * 60 * MINUTE_MS;
const DEFAULT_LAST: Duration.Input = '1 hour';

/** The jobs that ended in one minute. */
export type MinuteCount = EndedCounts & {
  /** The start of the minute, in epoch milliseconds. */
  readonly startsAt: number;
  /** The minute is not over yet, or the counting began in it: it may have fewer jobs than really ended in it. */
  readonly isPartial: boolean;
};

/** How many jobs of a queue ended, by the minute. All times are the store's, in epoch milliseconds. */
export type MinuteCounts = {
  readonly keepFor: number;
  /** When the counting began. */
  readonly since: number;
  /** Every job that ended since then. It only grows, whatever is deleted. */
  readonly total: EndedCounts;
  /**
   * The minutes asked for, oldest first and without gaps: one in which no job ended has zeros. The last is the current one.
   * It begins later than asked for if the store has no counts from before.
   */
  readonly minutes: ReadonlyArray<MinuteCount>;
};

export class InvalidMinuteCountsError extends Data.TaggedError('InvalidMinuteCountsError')<{
  readonly message: string;
}> {}

export type CountMethods<Store = QueueBackend> = {
  /**
   * Counts the jobs that end from now on, by the minute, and keeps each minute for `keepFor`, up to 366 days. `false` stops it
   * and deletes the counts. The store counts in the step that ends a job, whichever process that is, so nothing else needs
   * to be set, and a crash loses or repeats none. A job that is retried by hand and ends again counts twice.
   */
  readonly keepMinuteCounts: (
    keepFor: Duration.Input | false,
  ) => Effect.Effect<void, QueueBackendError | InvalidMinuteCountsError, Store>;
  /** The counts of the `last` hour, or as long as you say. Undefined if the queue keeps none. */
  readonly getMinuteCounts: (options?: {
    readonly last?: Duration.Input | undefined;
  }) => Effect.Effect<MinuteCounts | undefined, QueueBackendError | InvalidMinuteCountsError, Store>;
};

export function countMethods<Store>({
  name: queue,
  store,
}: {
  readonly name: string;
  readonly store: QueueStore<Store>;
}): CountMethods<Store> {
  return {
    keepMinuteCounts: (keepFor) =>
      Effect.gen(function* () {
        const keepMs = keepFor === false ? undefined : yield* resolveDuration('keepFor', keepFor, MINUTE_MS);
        const backend = yield* Effect.service(store);
        yield* backend.keepMinuteCounts(queue, keepMs);
      }),
    getMinuteCounts: ({ last = DEFAULT_LAST } = {}) =>
      Effect.gen(function* () {
        const lastMs = yield* resolveDuration('last', last, 0);
        const backend = yield* Effect.service(store);
        const counts = yield* backend.getMinuteCounts(queue, lastMs);
        return counts === undefined ? undefined : toMinuteCounts(counts, lastMs);
      }),
  };
}

/** Fills the minutes in which no job ended, and marks those that are not whole. */
export function toMinuteCounts(counts: StoredCounts, lastMs: number): MinuteCounts {
  const { completeFrom, keepMs, now, since, total } = counts;
  const first = Math.max(firstToRead(counts, lastMs), minuteOf(completeFrom));
  const current = minuteOf(now);
  const stored = new Map(counts.minutes.map(({ minute, ...ended }) => [minute, ended]));
  return {
    keepFor: keepMs,
    since,
    total,
    minutes: Array.from({ length: Math.max(0, current - first + 1) }, (_, i) => {
      const startsAt = (first + i) * MINUTE_MS;
      return {
        startsAt,
        ...(stored.get(first + i) ?? NO_ENDED),
        isPartial: first + i === current || startsAt < completeFrom,
      };
    }),
  };
}

function resolveDuration(
  name: string,
  input: Duration.Input,
  min: number,
): Effect.Effect<number, InvalidMinuteCountsError> {
  const millis = toMillis(input);
  return millis !== undefined && millis >= min && millis <= MAX_KEEP_MS
    ? Effect.succeed(millis)
    : Effect.fail(
        new InvalidMinuteCountsError({
          message: `${name} must be a duration between ${min / MINUTE_MS} minutes and 366 days, got ${Formatter.format(input)}`,
        }),
      );
}
