import { Data, Effect, Formatter } from 'effect';
import type { Duration } from 'effect';
import type { StoredLimits } from '../backend/contract/limits.type.ts';
import type { QueueBackend, QueueBackendError, QueueBackendShape } from '../backend/queue-backend.service.ts';
import type { QueueStore } from '../backend/queue-store.definition.ts';
import { toMillis } from '../job/job-options.util.ts';

/** A hundred years: what a store can add to the time of day without losing a millisecond. */
export const MAX_RATE_LIMIT_MS = 100 * 365 * 24 * 3_600_000;

/** Limits that are stored with a queue and hold across every worker. What is left out is not limited. */
export type QueueLimits = {
  /** The most jobs of the queue that run at once: those in the state `active`. */
  readonly concurrency?: number | undefined;
  /** At most `max` jobs start in each window of `duration`. A window begins with the first job after the last one. */
  readonly rate?: { readonly max: number; readonly duration: Duration.Input } | undefined;
};

/** `QueueLimits` as they are stored, with `duration` in milliseconds. */
export type StoredQueueLimits = {
  readonly concurrency?: number | undefined;
  readonly rate?: { readonly max: number; readonly duration: number } | undefined;
};

export class InvalidLimitsError extends Data.TaggedError('InvalidLimitsError')<{
  readonly message: string;
}> {}

export type LimitMethods<Store = QueueBackend> = {
  /**
   * Sets how much of the queue may run, on all workers together, from now on. It replaces both limits: `{}` lifts them.
   * Jobs that run already are left alone, and count.
   *
   * They hold next to each worker's own `concurrency` and `limiter`: a job starts when all of them have room.
   */
  readonly setLimits: (limits: QueueLimits) => Effect.Effect<void, QueueBackendError | InvalidLimitsError, Store>;
  readonly getLimits: () => Effect.Effect<StoredQueueLimits, QueueBackendError, Store>;
  /**
   * Lets no worker start a job of this queue for `duration`. Jobs that run already go on. If the queue is stopped for
   * longer, it stays so. A handler does this by failing with `RateLimitedError`.
   */
  readonly rateLimit: (duration: Duration.Input) => Effect.Effect<void, QueueBackendError | InvalidLimitsError, Store>;
  /**
   * Milliseconds until `rateLimit` and the queue's `rate` let a job start: 0 if they do now. A worker's own `limiter` is
   * not in it.
   */
  readonly getRateLimitDelay: () => Effect.Effect<number, QueueBackendError, Store>;
  /** Ends what `rateLimit` or a `RateLimitedError` began, and starts the window of the queue's `rate` afresh. */
  readonly clearRateLimit: () => Effect.Effect<void, QueueBackendError, Store>;
};

export function limitMethods<Store>({
  name: queue,
  store,
}: {
  readonly name: string;
  readonly store: QueueStore<Store>;
}): LimitMethods<Store> {
  const withBackend = <A, E>(f: (backend: QueueBackendShape) => Effect.Effect<A, E>) =>
    Effect.flatMap(Effect.service(store), f);
  return {
    setLimits: (limits) =>
      Effect.flatMap(resolveLimits(limits), (stored) => withBackend((backend) => backend.setLimits(queue, stored))),
    getLimits: () =>
      Effect.map(
        withBackend((backend) => backend.getLimits(queue)),
        toQueueLimits,
      ),
    rateLimit: (duration) =>
      Effect.flatMap(resolveDuration('duration', duration), (durationMs) =>
        withBackend((backend) => backend.rateLimit(queue, durationMs)),
      ),
    getRateLimitDelay: () => withBackend((backend) => backend.getRateLimitDelay(queue)),
    clearRateLimit: () => withBackend((backend) => backend.clearRateLimit(queue)),
  };
}

export function toQueueLimits({ concurrency, rate }: StoredLimits): StoredQueueLimits {
  return {
    ...(concurrency === undefined ? {} : { concurrency }),
    ...(rate === undefined ? {} : { rate: { max: rate.max, duration: rate.durationMs } }),
  };
}

function resolveLimits({ concurrency, rate }: QueueLimits): Effect.Effect<StoredLimits, InvalidLimitsError> {
  return Effect.gen(function* () {
    return {
      ...(concurrency === undefined ? {} : { concurrency: yield* resolveCount('concurrency', concurrency) }),
      ...(rate === undefined
        ? {}
        : {
            rate: {
              max: yield* resolveCount('rate.max', rate.max),
              durationMs: yield* resolveDuration('rate.duration', rate.duration),
            },
          }),
    };
  });
}

function resolveCount(name: string, value: number): Effect.Effect<number, InvalidLimitsError> {
  return Number.isSafeInteger(value) && value >= 1
    ? Effect.succeed(value)
    : Effect.fail(new InvalidLimitsError({ message: `${name} must be an integer of at least 1, got ${value}` }));
}

function resolveDuration(name: string, input: Duration.Input): Effect.Effect<number, InvalidLimitsError> {
  const millis = toMillis(input);
  return millis !== undefined && millis >= 1 && millis <= MAX_RATE_LIMIT_MS
    ? Effect.succeed(millis)
    : Effect.fail(
        new InvalidLimitsError({
          message: `${name} must be a duration between 1ms and 100 years, got ${Formatter.format(input)}`,
        }),
      );
}
