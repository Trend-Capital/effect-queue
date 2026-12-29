import type { Duration, Effect, Schema, Stream } from 'effect';
import type { LeaseLostError } from './lease.relay.ts';
import type { GapReason } from './relay-buffer.util.ts';
import type { RelayError } from './relay-store.service.ts';

export type RelayMessage<Params, Payload> = {
  readonly _tag: 'Message';
  /** Increases with every message of the namespace. */
  readonly id: number;
  /** The topic it was published to, its parameters encoded: `jobs.42.progress`. */
  readonly topic: string;
  readonly params: Params;
  readonly payload: Payload;
  /** The store's time, in epoch milliseconds. */
  readonly publishedAt: number;
  /**
   * Whether this is the topic's current value, read when the subscription began or after a gap, and not a message that was
   * just published.
   */
  readonly isRetained: boolean;
};

/** Messages may be missing between the event before this one and the next. */
export type RelayGap = {
  readonly _tag: 'Gap';
  /**
   * `overflow`: this subscriber was too slow, and the oldest messages in its buffer were dropped. `interrupted`: the process
   * had no contact with the store for longer than the store keeps messages for it.
   */
  readonly reason: GapReason;
  /** How many messages of this subscription were dropped, for an `overflow`. */
  readonly dropped: number | undefined;
};

/** A message that the topic's schema cannot decode, from a publisher that has another version of it. */
export type RelayUnreadable = {
  readonly _tag: 'Unreadable';
  readonly id: number;
  readonly topic: string;
  readonly error: Schema.SchemaError;
};

export type RelayEvent<Params, Payload> = RelayMessage<Params, Payload> | RelayGap | RelayUnreadable;

export type RelayStream<Params, Payload> = Stream.Stream<RelayEvent<Params, Payload>>;

export type SubscribeOptions = {
  /** How many messages wait for a slow subscriber before the oldest are dropped. Defaults to 1,000. */
  readonly bufferSize?: number | undefined;
};

export type LeaseOptions = {
  /**
   * How long the lease outlives a holder that crashes. The holder renews it every third of this, and gives it up a tenth of
   * this before it would expire. Defaults to 30 seconds.
   */
  readonly ttl?: Duration.Input | undefined;
  /** How long to wait for a lease that someone else has. By default not at all; `Duration.infinity` for as long as it takes. */
  readonly wait?: Duration.Input | undefined;
};

export type Lease = {
  readonly name: string;
  /**
   * The fencing token: higher than that of every earlier holder. Send it along with what the lease protects, and have that
   * refuse a token lower than the highest it has seen. Only that stops a holder which was frozen and does not know yet.
   */
  readonly token: number;
  /** Fails once the lease is lost, and never ends otherwise. */
  readonly lost: Effect.Effect<never, LeaseLostError>;
  /** Asks the store whether the lease is still held, and renews it if so. */
  readonly check: Effect.Effect<void, LeaseLostError | RelayError>;
};
