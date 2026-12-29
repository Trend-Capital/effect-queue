import type { Effect, Stream } from 'effect';

/** Something that tells methods of the app what happens: the events of a queue, or the messages of a topic. */
export type EventSource<Event> = {
  /** For the log. */
  readonly name: string;
  /** Once this ends, no event is missed. Of services it can need the stores of the app, and a scope. */
  readonly open: Effect.Effect<Stream.Stream<Event, unknown, unknown>, unknown, unknown>;
  /** What `open` leaves to do once the stream runs, for no event to be missed. */
  readonly settle?: Effect.Effect<unknown, unknown, unknown>;
  readonly listeners: ReadonlyArray<{
    /** For the log. */
    readonly description: string;
    readonly accepts: (event: Event) => boolean;
    readonly call: (event: Event) => unknown;
  }>;
  /** Runs before the listeners get the event. */
  readonly onEvent?: (event: Event) => Effect.Effect<void>;
};
