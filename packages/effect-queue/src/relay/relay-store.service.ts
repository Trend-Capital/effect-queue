import { Context, Schema } from 'effect';
import type { Effect, Scope } from 'effect';

/** The store could not do it, or was asked for something it cannot do. A publish that fails may have gone out. */
export class RelayError extends Schema.TaggedError<RelayError, { readonly brand: unique symbol }>()('RelayError', {
  message: Schema.String,
  cause: Schema.optional(Schema.Defect()),
}) {}

/** A message as the store has it. */
export type RelayRecord = {
  /** Increases with every message of the namespace, in the order that every process gets them. */
  readonly id: number;
  /** The store's time when it was published, in epoch milliseconds. */
  readonly at: number;
  readonly topic: string;
  /** The payload as JSON, opaque to the store. */
  readonly data: string;
  /** Whether it was published as the topic's retained value. */
  readonly isRetained: boolean;
};

export type NewRelayMessage = {
  readonly topic: string;
  readonly data: string;
  /** The size of `data` in UTF-8. */
  readonly bytes: number;
  /** How long it is the topic's retained value; 0 for not at all. */
  readonly retainMs: number;
};

/**
 * What a connection tells its process, in this order:
 *
 * - `Message`: by increasing id, each at most once.
 * - `Subscribed`: a pattern is registered from `asOf` on, and these were its retained values at that moment. It comes after
 *   every message up to `asOf`. Some later ones may have come before it, and `replaced` has the last id of each topic of those.
 * - `Lost`: messages may be missing between the last one and the next. Every pattern has to be subscribed to again, also the
 *   ones that were not answered yet.
 */
export type RelayInbound =
  | { readonly _tag: 'Message'; readonly record: RelayRecord }
  | {
      readonly _tag: 'Subscribed';
      readonly token: number;
      readonly asOf: number;
      readonly retained: ReadonlyArray<RelayRecord>;
      readonly replaced?: ReadonlyMap<string, number> | undefined;
    }
  | { readonly _tag: 'Lost' };

export type RelayChange =
  /** `token` comes back with the `Subscribed` that answers it. A pattern may be subscribed to again for a new answer. */
  | { readonly type: 'subscribe'; readonly pattern: string; readonly token: number }
  | { readonly type: 'unsubscribe'; readonly pattern: string };

export type RelayConnectOptions = {
  readonly name: string | undefined;
  /** How long the store keeps messages for this process while it is away. */
  readonly resumeMs: number;
  /** Called with every inbound event, from a fiber of the connection. It must not throw. */
  readonly onEvent: (event: RelayInbound) => void;
};

export type RelayConnection = {
  /** Applies the changes in order. A connection that is lost by then drops them, and says `Lost`. */
  readonly change: (changes: ReadonlyArray<RelayChange>) => Effect.Effect<void, RelayError>;
};

/** A process that is subscribed to something. */
export type RelayNode = {
  readonly id: string;
  /** The `name` option of its relay. */
  readonly name: string | undefined;
  readonly connectedAt: number;
  /** The patterns it listens to: `jobs.*.progress` for the topic `jobs.{id}.progress`. */
  readonly patterns: ReadonlyArray<string>;
};

export type RelayLeaseRecord = {
  readonly name: string;
  readonly token: number;
  /** The `name` option of the holder's relay. */
  readonly holder: string | undefined;
  readonly expiresAt: number;
};

export type LeaseAnswer =
  | { readonly _tag: 'Granted'; readonly token: number }
  | { readonly _tag: 'Held'; readonly expiresInMs: number; readonly holder: string | undefined };

/**
 * The contract of a store for the relay. Every operation is one atomic step on the store, by the store's clock.
 * `test/relay` has the suite that every store passes.
 */
export type RelayStoreShape = {
  /**
   * Publishes the messages in order, and stores the retained ones. A store bounds what it keeps for processes that are
   * away to about `maxBacklog` messages, the newest ones.
   */
  readonly publish: (
    namespace: string,
    messages: ReadonlyArray<NewRelayMessage>,
    maxBacklog: number,
  ) => Effect.Effect<ReadonlyArray<number>, RelayError>;
  /**
   * Opens this process's one connection for messages. It fails only if the store cannot be reached now. From then on it
   * recovers by itself, and says `Lost` if that took too long. Closing the scope removes all trace of it.
   */
  readonly connect: (
    namespace: string,
    options: RelayConnectOptions,
  ) => Effect.Effect<RelayConnection, RelayError, Scope.Scope>;
  /** The retained values of the topics that match, by topic. */
  readonly getRetained: (namespace: string, pattern: string) => Effect.Effect<ReadonlyArray<RelayRecord>, RelayError>;
  /** Whether there was one. */
  readonly deleteRetained: (namespace: string, topic: string) => Effect.Effect<boolean, RelayError>;
  readonly getNodes: (namespace: string) => Effect.Effect<ReadonlyArray<RelayNode>, RelayError>;
  /**
   * Grants a free or expired lease, with a token higher than any that the name had before. Whoever already has it under the
   * same `owner` gets the same token, for `ttlMs` from now.
   */
  readonly acquireLease: (
    namespace: string,
    name: string,
    options: { readonly owner: string; readonly holder: string | undefined; readonly ttlMs: number },
  ) => Effect.Effect<LeaseAnswer, RelayError>;
  /** False if `owner` does not have it any more. */
  readonly renewLease: (
    namespace: string,
    name: string,
    owner: string,
    ttlMs: number,
  ) => Effect.Effect<boolean, RelayError>;
  readonly releaseLease: (namespace: string, name: string, owner: string) => Effect.Effect<boolean, RelayError>;
  readonly getLeases: (namespace: string) => Effect.Effect<ReadonlyArray<RelayLeaseRecord>, RelayError>;
};

/** Where a relay keeps its messages. Provided by `MemoryRelay`, `RedisRelay` or `PostgresRelay`. */
export class RelayStore extends Context.Service<RelayStore, RelayStoreShape>()('effect-queue/RelayStore') {}
