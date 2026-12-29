import { Clock, Deferred, Duration, Effect, Exit, Option, Schedule, Schema } from 'effect';
import type { Scope } from 'effect';
import { toMillis } from '../job/job-options.util.ts';
import type { Take } from './hub.relay.ts';
import { RelayError } from './relay-store.service.ts';
import type { RelayStoreShape } from './relay-store.service.ts';
import type { Lease, LeaseOptions } from './relay.type.ts';
import { encodeSegment, INTERNAL, invalidPattern } from './topic.util.ts';

const DEFAULT_TTL_MS = 30_000;
/** Below this, one slow answer of the store would lose the lease. */
const MIN_TTL_MS = 100;
const LONGEST_RETRY_MS = 1_000;
/** How long a release may take before it is left to expiry. */
const RELEASE_TIMEOUT = '5 seconds';

/** Someone else has the lease, and still had it when `wait` was over. */
export class LeaseHeldError extends Schema.TaggedError<LeaseHeldError, { readonly brand: unique symbol }>()(
  'LeaseHeldError',
  {
    lease: Schema.String,
    /** The `name` option of the holder's relay. */
    holder: Schema.optional(Schema.String),
    /** When it expires, in milliseconds, if its holder does not renew it. */
    expiresInMs: Schema.Finite,
  },
) {
  public override get message(): string {
    return `The lease ${this.lease} is held by ${this.holder ?? 'another process'}`;
  }
}

/** The lease expired or was taken over, so whatever it protects may have another holder now. */
export class LeaseLostError extends Schema.TaggedError<LeaseLostError, { readonly brand: unique symbol }>()(
  'LeaseLostError',
  { lease: Schema.String, token: Schema.Finite },
) {
  public override get message(): string {
    return `The lease ${this.lease} was lost`;
  }
}

export type LeaseContext = {
  readonly store: RelayStoreShape;
  readonly namespace: string;
  /** The `name` option of the relay. */
  readonly holder: string | undefined;
  /** Where a release that nobody waits for runs. */
  readonly scope: Scope.Scope;
  readonly subscribe: (pattern: string, bufferSize: number) => Effect.Effect<Take, RelayError, Scope.Scope>;
  readonly publish: (topic: string) => Effect.Effect<unknown, RelayError>;
};

/** Gives the function that takes a lease for the scope it is called in. */
export function makeLeases({ holder, namespace, publish, scope, store, subscribe }: LeaseContext) {
  return (name: string, options: LeaseOptions = {}): Effect.Effect<Lease, LeaseHeldError | RelayError, Scope.Scope> =>
    Effect.gen(function* () {
      const ttlMs = options.ttl === undefined ? DEFAULT_TTL_MS : (toMillis(options.ttl) ?? Number.NaN);
      const waitMs = options.wait === undefined ? 0 : Duration.toMillis(Duration.fromInputUnsafe(options.wait));
      const topic = `${INTERNAL}lease.${encodeSegment(name)}`;
      const reason = ttlMs >= MIN_TTL_MS ? invalidPattern(topic) : 'ttl must be a finite duration of at least 100ms';
      if (reason !== undefined) {
        return yield* new RelayError({ message: `Lease ${name}: ${reason}` });
      }
      // Names this one attempt, so that a grant whose answer got lost can be asked for again, or taken back.
      const owner = crypto.randomUUID();
      const lost = yield* Deferred.make<never, LeaseLostError>();
      let hasAsked = false;
      let isLost = false;

      const release = store.releaseLease(namespace, name, owner).pipe(
        // Those who wait for it try again now, and without this once it would have expired.
        Effect.tap((wasHeld) => (wasHeld ? Effect.ignore(publish(topic)) : Effect.void)),
        Effect.timeout(RELEASE_TIMEOUT),
        Effect.catchCause((cause) => Effect.logWarning(`Lease ${name} was not released, and will expire`, cause)),
      );

      const ask = Effect.gen(function* () {
        // From before the store got the question, so that it is over here before it is over there.
        const since = yield* now;
        hasAsked = true;
        const answer = yield* store.acquireLease(namespace, name, { owner, holder, ttlMs });
        hasAsked = answer._tag === 'Granted';
        return { answer, since };
      });

      const wait = Effect.gen(function* () {
        const start = yield* now;
        const first = yield* ask;
        if (first.answer._tag === 'Granted') {
          return { token: first.answer.token, since: first.since };
        }
        let held = first.answer;
        if (waitMs > 0) {
          const released = yield* subscribe(topic, 1);
          while (true) {
            // Also right after subscribing: it may have been released before that.
            const next = yield* ask.pipe(
              Effect.tapError((error) => Effect.logWarning(`Lease ${name}: asking for it failed, trying again`, error)),
              Effect.option,
            );
            if (Option.isSome(next) && next.value.answer._tag === 'Granted') {
              return { token: next.value.answer.token, since: next.value.since };
            }
            const left = waitMs - elapsed(start, yield* now);
            if (left <= 0) {
              break;
            }
            let retryMs = LONGEST_RETRY_MS;
            if (Option.isSome(next) && next.value.answer._tag === 'Held') {
              held = next.value.answer;
              retryMs = Math.max(1, held.expiresInMs);
            }
            yield* released.pipe(
              Effect.timeoutOption(Math.min(left, retryMs)),
              Effect.mapError(() => new RelayError({ message: 'The relay is closed' })),
            );
          }
        }
        return yield* new LeaseHeldError({
          lease: name,
          expiresInMs: held.expiresInMs,
          ...(held.holder === undefined ? {} : { holder: held.holder }),
        });
      });

      const { since, token } = yield* Effect.uninterruptibleMask((restore) =>
        restore(Effect.scoped(wait)).pipe(
          Effect.onExit((exit) => {
            if (Exit.isSuccess(exit)) {
              return Effect.addFinalizer(() => (isLost ? Effect.forkIn(release, scope) : release));
            }
            return hasAsked ? Effect.forkIn(release, scope) : Effect.void;
          }),
        ),
      );

      // A tenth early, so that whoever holds it has stopped by the time that the store gives it to another.
      const usableMs = ttlMs * 0.9;
      let renewed = since;

      const lose = Effect.suspend(() => {
        isLost = true;
        return Deferred.fail(lost, new LeaseLostError({ lease: name, token }));
      });

      /** Renews it, and answers whether it is still held. */
      const renew = Effect.gen(function* () {
        const asked = yield* now;
        const isHeld = !isLost && (yield* store.renewLease(namespace, name, owner, ttlMs));
        if (!isHeld) {
          yield* lose;
          return false;
        }
        renewed = asked;
        return true;
      });

      const keepRenewing = Effect.gen(function* () {
        yield* Effect.sleep(ttlMs / 3);
        let failures = 0;
        return yield* renew.pipe(
          Effect.tapError((error) => {
            failures++;
            return failures === 1
              ? Effect.logWarning(`Lease ${name} was not renewed, trying again`, error)
              : Effect.void;
          }),
          Effect.retry(Schedule.spaced(Math.min(LONGEST_RETRY_MS, ttlMs / 20))),
        );
      }).pipe(Effect.repeat({ while: (isHeld) => isHeld }));

      const watchDeadline = Effect.gen(function* () {
        let left = usableMs - elapsed(renewed, yield* now);
        while (left > 0) {
          yield* Effect.sleep(left);
          left = usableMs - elapsed(renewed, yield* now);
        }
        yield* lose;
      });

      yield* Effect.forkScoped(Effect.raceFirst(keepRenewing, watchDeadline));

      return {
        name,
        token,
        lost: Deferred.await(lost),
        check: Effect.gen(function* () {
          if (elapsed(renewed, yield* now) >= usableMs) {
            yield* lose;
          }
          if (!(yield* renew)) {
            return yield* new LeaseLostError({ lease: name, token });
          }
        }),
      };
    });
}

type Moment = { readonly wall: number; readonly monotonic: bigint };

const now: Effect.Effect<Moment> = Effect.zipWith(
  Clock.currentTimeMillis,
  Clock.monotonicTimeNanos,
  (wall, monotonic) => ({ wall, monotonic }),
);

/**
 * Milliseconds from one moment to another, by the clock that says more. The wall clock can be set back, and the monotonic one
 * stands still while the machine sleeps.
 */
function elapsed(from: Moment, to: Moment): number {
  return Math.max(to.wall - from.wall, Number(to.monotonic - from.monotonic) / 1e6);
}
