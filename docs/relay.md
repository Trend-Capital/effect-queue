# Relay: messages and leases between processes

A job is for one worker, and is kept until it is done. A relay message is for every process that listens right now: a
progress bar on another host, a cache that has to forget something, a setting that changed. A lease lets one process of
the fleet do something at a time.

```ts
import { BunRedis } from '@effect/platform-bun';
import { Effect, Layer, Schema, Stream } from 'effect';
import { RedisRelay } from '@trendcapital/effect-queue/redis';
import { Relay, Topic } from '@trendcapital/effect-queue/relay';

const Progress = Topic.make('jobs.{id}.progress', { payload: Schema.Number });
const Mode = Topic.make('settings.mode', { payload: Schema.Literals(['on', 'off']), retain: '30 days' });

const RelayLive = Relay.layer({ name: 'api-1' }).pipe(
  Layer.provide(RedisRelay.layer()), // or PostgresRelay.layer(), or MemoryRelay.layer in tests
  Layer.provide(BunRedis.layer({ url: 'redis://localhost:6379' })),
);

const program = Effect.gen(function* () {
  const relay = yield* Relay;
  yield* relay.publish(Progress.with({ id: 42 }), 0.5); // to one topic

  const events = yield* relay.subscribe(Progress); // to every job's: `id` is open
  yield* Stream.runForEach(events, (event) =>
    event._tag === 'Message' ? Effect.log(`${event.params.id}: ${event.payload}`) : Effect.log(event),
  );
}).pipe(Effect.scoped, Effect.provide(RelayLive));
```

- **Topics** are dot-separated, with `{parameters}` that take any text. A last `{path+}` stands for one or more segments.
  You publish to a topic with all its parameters given; one that is left open in a subscription matches everything.
- **`subscribe`** lasts as long as its scope, and is active once it returns. `stream` is the same as one `Stream`.
- **`retain`** keeps a topic's last message for that long. A new subscriber gets it first, with `isRetained: true`, and
  then what is published after it. `getRetained` reads the current values, `deleteRetained` takes one away.
- **`nodes`** lists the processes with subscriptions, and what they listen to; `leases` the leases that are held.
- Relays with the same `namespace` hear each other. All subscriptions of a process share one connection.

## What a subscriber can rely on

- Messages of one topic arrive in the order in which the store got them, and **each at most once**.
- **What may be missing is announced** by a `Gap` event at that place in the stream:
  - `overflow`: the subscriber was too slow. Up to `bufferSize` (1,000) messages wait for it; after that the oldest are
    dropped, and `dropped` says how many.
  - `interrupted`: the process had no contact with the store for longer than `resumeWindow` (30 s), more than
    `maxBacklog` (10,000) messages came in the meantime, or the store lost its data. A shorter interruption loses nothing.
    It comes once messages arrive again, so what you read from elsewhere after it misses nothing.
- **After a gap, the retained values that were missed follow.** So whoever listens to retained topics always ends with
  their current values, and has nothing to do about a gap.
- `publish` ends when the store has the message, not when somebody has read it. If it fails, the message may have gone
  out; it is not retried for you, since that could deliver it twice.
- An `Unreadable` event is a message that this process's schema cannot decode, from another version of the publisher.

A message that must be handled even if nobody is there is a job.

## Leases

<!-- check run
const relay = yield* Relay;
const writeReport = (_: { readonly fence: number }) => Effect.void;
-->

```ts
yield* relay.withLease('nightly-report', { ttl: '30 seconds', wait: '1 minute' }, (lease) =>
  writeReport({ fence: lease.token }),
);
```

One process has a lease at a time. The others fail with `LeaseHeldError`, or wait up to `wait`; those who wait hear at once
when it is released. It is renewed every third of `ttl`, and expires on its own if the process dies. `lease` holds one
for the lifetime of a scope instead of around an effect.

A holder can lose its lease while it runs, if it was frozen or cut off. `withLease` then interrupts the work and fails
with `LeaseLostError`: on the next renewal if someone took it, and otherwise a tenth of `ttl` before it can expire. **A
process that is frozen cannot stop itself in time**, so what must never have two writers has to check `lease.token`: it is
higher for every new holder, and the resource refuses one lower than the highest it has seen.
