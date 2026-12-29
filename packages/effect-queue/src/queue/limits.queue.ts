import { Data, Effect, Formatter } from 'effect';
import type { Duration } from 'effect';
import type { StoredLaneLimits as LaneLimitsOfStore } from '../backend/contract/lanes.type.ts';
import type { StoredLimits } from '../backend/contract/limits.type.ts';
import type { QueueBackend, QueueBackendError, QueueBackendShape } from '../backend/queue-backend.service.ts';
import type { QueueStore } from '../backend/queue-store.definition.ts';
import { invalidLane, toMillis } from '../job/job-options.util.ts';

/** A hundred years: what a store can add to the time of day without losing a millisecond. */
export const MAX_RATE_LIMIT_MS = 100 * 365 * 24 * 3_600_000;

/** Limits of a queue, or of one lane of it, that hold across every worker. What is left out is not limited. */
export type LaneLimits = {
  /** The most jobs that run at once: those in the state `active`. */
  readonly concurrency?: number | undefined;
  /** At most `max` jobs start in each window of `duration`. A window begins with the first job after the last one. */
  readonly rate?: { readonly max: number; readonly duration: Duration.Input } | undefined;
};

/** Limits that are stored with a queue. */
export type QueueLimits = LaneLimits & {
  /** What each lane may run of its own jobs, next to what the queue may. `setLimits` can give one lane others. */
  readonly perLane?: LaneLimits | undefined;
};

/** `LaneLimits` as they are stored, with `duration` in milliseconds. */
export type StoredLaneLimits = {
  readonly concurrency?: number | undefined;
  readonly rate?: { readonly max: number; readonly duration: number } | undefined;
};

/** `QueueLimits` as they are stored. */
export type StoredQueueLimits = StoredLaneLimits & { readonly perLane?: StoredLaneLimits | undefined };

/** One lane of a queue, for the methods that can be about a lane or about the whole queue. */
export type LaneScope = {
  /** The name that the jobs of the lane were dispatched with. */
  readonly lane: string;
};

export class InvalidLimitsError extends Data.TaggedError('InvalidLimitsError')<{
  readonly message: string;
}> {}

export type LimitMethods<Store = QueueBackend> = {
  /**
   * Sets how much of the queue may run, on all workers together, from now on. It replaces all the limits: `{}` lifts them.
   * Jobs that run already are left alone, and count.
   *
   * They hold next to each worker's own `concurrency` and `limiter`: a job starts when all of them have room.
   *
   * With a `lane` it gives that lane limits of its own, in place of `perLane`, whether it has jobs or not. They stay until
   * undefined takes them away.
   */
  readonly setLimits: {
    (limits: QueueLimits): Effect.Effect<void, QueueBackendError | InvalidLimitsError, Store>;
    (
      limits: LaneLimits | undefined,
      scope: LaneScope,
    ): Effect.Effect<void, QueueBackendError | InvalidLimitsError, Store>;
  };
  readonly getLimits: () => Effect.Effect<StoredQueueLimits, QueueBackendError, Store>;
  /**
   * Lets no worker start a job of this queue, or of one `lane`, for `duration`. Jobs that run already go on. If it is
   * stopped for longer, it stays so. A handler does this by failing with `RateLimitedError`.
   */
  readonly rateLimit: (
    duration: Duration.Input,
    scope?: LaneScope,
  ) => Effect.Effect<void, QueueBackendError | InvalidLimitsError, Store>;
  /**
   * Milliseconds until `rateLimit` and the queue's `rate` let a job start: 0 if they do now. A worker's own `limiter` is
   * not in it. That of a lane is in `getLane`.
   */
  readonly getRateLimitDelay: () => Effect.Effect<number, QueueBackendError, Store>;
  /** Ends what `rateLimit` or a `RateLimitedError` began, and starts the window of the `rate` afresh, of the queue or a lane. */
  readonly clearRateLimit: {
    (): Effect.Effect<void, QueueBackendError, Store>;
    (scope: LaneScope): Effect.Effect<void, QueueBackendError | InvalidLimitsError, Store>;
  };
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

  const setLimits = (limits: QueueLimits | undefined, scope?: LaneScope) =>
    Effect.gen(function* () {
      const { perLane, ...own } = limits ?? {};
      const stored = yield* resolveLimits(own);
      if (scope !== undefined) {
        const lane = yield* checkLane(scope);
        yield* withBackend((backend) => backend.setLaneLimits(queue, lane, limits && stored));
        return;
      }
      const forLanes = perLane && { perLane: yield* resolveLimits(perLane) };
      yield* withBackend((backend) => backend.setLimits(queue, { ...stored, ...forLanes }));
    });

  function clearRateLimit(): Effect.Effect<void, QueueBackendError, Store>;
  function clearRateLimit(scope: LaneScope): Effect.Effect<void, QueueBackendError | InvalidLimitsError, Store>;
  function clearRateLimit(scope?: LaneScope) {
    return scope === undefined
      ? withBackend((backend) => backend.clearRateLimit(queue))
      : Effect.flatMap(checkLane(scope), (lane) => withBackend((backend) => backend.clearLaneRateLimit(queue, lane)));
  }

  return {
    setLimits,
    getLimits: () =>
      Effect.map(
        withBackend((backend) => backend.getLimits(queue)),
        toQueueLimits,
      ),
    rateLimit: (duration, scope) =>
      Effect.gen(function* () {
        const durationMs = yield* resolveDuration('duration', duration);
        const lane = scope && (yield* checkLane(scope));
        yield* withBackend((backend) =>
          lane === undefined ? backend.rateLimit(queue, durationMs) : backend.rateLimitLane(queue, lane, durationMs),
        );
      }),
    getRateLimitDelay: () => withBackend((backend) => backend.getRateLimitDelay(queue)),
    clearRateLimit,
  };
}

/** The name of a lane, if a job can have it. */
export function checkLane({ lane }: LaneScope): Effect.Effect<string, InvalidLimitsError> {
  const message = invalidLane(lane);
  return message === undefined ? Effect.succeed(lane) : Effect.fail(new InvalidLimitsError({ message }));
}

export function toQueueLimits({ perLane, ...own }: StoredLimits): StoredQueueLimits {
  return perLane === undefined ? toLaneLimits(own) : { ...toLaneLimits(own), perLane: toLaneLimits(perLane) };
}

export function toLaneLimits({ concurrency, rate }: LaneLimitsOfStore): StoredLaneLimits {
  return {
    ...(concurrency === undefined ? {} : { concurrency }),
    ...(rate === undefined ? {} : { rate: { max: rate.max, duration: rate.durationMs } }),
  };
}

function resolveLimits({ concurrency, rate }: LaneLimits): Effect.Effect<LaneLimitsOfStore, InvalidLimitsError> {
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
