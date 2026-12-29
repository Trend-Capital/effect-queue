import { Context, Effect, Formatter, Layer, Result, Stream } from 'effect';
import type { Duration, Schema, Scope } from 'effect';
import { isReadonlyArrayNonEmpty } from 'effect/Array';
import { toMillis } from '../job/job-options.util.ts';
import { makeHub } from './hub.relay.ts';
import type { Incoming } from './hub.relay.ts';
import { makeLeases } from './lease.relay.ts';
import type { LeaseHeldError, LeaseLostError } from './lease.relay.ts';
import { makePublisher } from './publish.relay.ts';
import type { Taken } from './relay-buffer.util.ts';
import { RelayError, RelayStore } from './relay-store.service.ts';
import type { RelayLeaseRecord, RelayNode, RelayRecord } from './relay-store.service.ts';
import type { Lease, LeaseOptions, RelayEvent, RelayMessage, RelayStream, SubscribeOptions } from './relay.type.ts';
import type { Topic, TopicSchema } from './topic.definition.ts';
import { INTERNAL, invalidPattern, utf8Length } from './topic.util.ts';

const DEFAULT_BUFFER = 1_000;
const NAMESPACE = /^[A-Za-z0-9_-]{1,32}$/;

export type RelayOptions = {
  /** Relays of one namespace hear each other. Up to 32 letters, digits, "_" and "-". Defaults to `default`. */
  readonly namespace?: string | undefined;
  /** What this process is called in `nodes` and `leases`. */
  readonly name?: string | undefined;
  /**
   * How long this process may be out of touch with the store and still get every message afterwards. After that its
   * subscriptions get a `Gap`. Defaults to 30 seconds.
   */
  readonly resumeWindow?: Duration.Input | undefined;
  /**
   * How many messages the store keeps for a process that is out of touch; beyond that it drops the oldest. Give every process
   * the same number. Defaults to 10,000.
   */
  readonly maxBacklog?: number | undefined;
  /** The largest payload, in bytes of JSON. Defaults to 512 KiB. */
  readonly maxMessageBytes?: number | undefined;
};

export type RelayShape = {
  /**
   * Sends a message to every subscriber of the topic, in every process. It ends when the store has it, and answers its id.
   * Messages of one topic arrive in the order in which the store got them, and those of one process in the order of the
   * calls. If it fails, the message may have gone out. It is no part of a transaction that it is called in.
   */
  readonly publish: <Params, P extends TopicSchema>(
    topic: Topic<Params, P, never>,
    payload: P['Type'],
  ) => Effect.Effect<number, RelayError | Schema.SchemaError>;
  /**
   * Subscribes for the lifetime of the scope. Once this ends the subscription is active: the stream gives the retained values
   * of the topic, and then every message published after them. It never fails; whatever may be missing is announced by a
   * `Gap`. A stream that is run by several fibers divides the messages among them.
   */
  readonly subscribe: <Params, P extends TopicSchema, Open extends keyof Params>(
    topic: Topic<Params, P, Open>,
    options?: SubscribeOptions,
  ) => Effect.Effect<RelayStream<Params, P['Type']>, RelayError, Scope.Scope>;
  /** The same as one stream, which is subscribed while it runs. */
  readonly stream: <Params, P extends TopicSchema, Open extends keyof Params>(
    topic: Topic<Params, P, Open>,
    options?: SubscribeOptions,
  ) => Stream.Stream<RelayEvent<Params, P['Type']>, RelayError>;
  /** The current values of the topics that match, ordered by topic. Those that the schema cannot decode are left out. */
  readonly getRetained: <Params, P extends TopicSchema, Open extends keyof Params>(
    topic: Topic<Params, P, Open>,
  ) => Effect.Effect<ReadonlyArray<RelayMessage<Params, P['Type']>>, RelayError>;
  /** Deletes the topic's retained value, and answers whether it had one. Subscribers are not told. */
  readonly deleteRetained: <Params, P extends TopicSchema>(
    topic: Topic<Params, P, never>,
  ) => Effect.Effect<boolean, RelayError>;
  /**
   * Takes a lease for the lifetime of the scope: of all processes, only one has it at a time. It is released with the scope,
   * and expires if the process dies. Watch `lost` or use `withLease`: a lease can be lost while its holder still runs.
   */
  readonly lease: (
    name: string,
    options?: LeaseOptions,
  ) => Effect.Effect<Lease, LeaseHeldError | RelayError, Scope.Scope>;
  /** Runs `use` with a lease. If the lease is lost, it interrupts `use` and fails with `LeaseLostError`. */
  readonly withLease: <A, E, R>(
    name: string,
    options: LeaseOptions,
    use: (lease: Lease) => Effect.Effect<A, E, R>,
  ) => Effect.Effect<A, E | LeaseHeldError | LeaseLostError | RelayError, R>;
  /** The processes that have subscriptions now, or had a moment ago. */
  readonly nodes: Effect.Effect<ReadonlyArray<RelayNode>, RelayError>;
  /** The leases that are held now. */
  readonly leases: Effect.Effect<ReadonlyArray<RelayLeaseRecord>, RelayError>;
};

/**
 * Publish and subscribe between all processes that share a store, with typed topics, retained values and leases.
 *
 * A message is for those who are subscribed when it is published. What has to be done even if nobody is there is a job.
 */
export class Relay extends Context.Service<Relay, RelayShape>()('effect-queue/Relay') {
  /** Connects when the first subscription needs it, and uses one connection for all of them. */
  public static layer(options: RelayOptions = {}): Layer.Layer<Relay, never, RelayStore> {
    return Layer.effect(Relay, makeRelay(settingsOf(options)));
  }
}

function settingsOf(options: RelayOptions): Settings {
  const { maxBacklog = 10_000, maxMessageBytes = 512 * 1024, name, namespace = 'default' } = options;
  const resumeMs = options.resumeWindow === undefined ? 30_000 : (toMillis(options.resumeWindow) ?? Number.NaN);
  const reason = !NAMESPACE.test(namespace)
    ? `namespace must be 1 to 32 letters, digits, "_" or "-", got ${Formatter.format(namespace)}`
    : !(resumeMs >= 1_000)
      ? 'resumeWindow must be a finite duration of at least 1 second'
      : !isPositive(maxBacklog)
        ? `maxBacklog must be a positive integer, got ${maxBacklog}`
        : !isPositive(maxMessageBytes)
          ? `maxMessageBytes must be a positive integer, got ${maxMessageBytes}`
          : undefined;
  if (reason !== undefined) {
    throw new RangeError(`Relay: ${reason}`);
  }
  return { namespace, name, resumeMs, maxBacklog, maxMessageBytes };
}

type Settings = {
  readonly namespace: string;
  readonly name: string | undefined;
  readonly resumeMs: number;
  readonly maxBacklog: number;
  readonly maxMessageBytes: number;
};

function makeRelay({ maxBacklog, maxMessageBytes, name, namespace, resumeMs }: Settings) {
  return Effect.gen(function* () {
    const store = yield* RelayStore;
    const scope = yield* Effect.scope;
    const send = yield* makePublisher(store, namespace, maxBacklog);
    const open = yield* makeHub(store, namespace, { name, resumeMs });
    const lease = makeLeases({
      store,
      namespace,
      holder: name,
      scope,
      subscribe: open,
      publish: (topic) => send({ topic, data: 'null', bytes: 4, retainMs: 0 }),
    });

    const subscribe: RelayShape['subscribe'] = (topic, { bufferSize = DEFAULT_BUFFER } = {}) =>
      Effect.gen(function* () {
        yield* valid(topic);
        if (!isPositive(bufferSize)) {
          return yield* new RelayError({ message: `bufferSize must be a positive integer, got ${bufferSize}` });
        }
        const take = yield* open(topic.pattern, bufferSize);
        return Stream.fromPull(
          Effect.succeed(
            Effect.map(take, (batch) => {
              const events = batch.map((taken) => toEvent(topic, taken));
              return isReadonlyArrayNonEmpty(events) ? events : [toEvent(topic, batch[0])];
            }),
          ),
        );
      });

    const shape: RelayShape = {
      publish: (topic, payload) =>
        Effect.gen(function* () {
          yield* valid(topic);
          const data = yield* Effect.fromResult(topic.encode(payload));
          const bytes = utf8Length(data);
          if (bytes > maxMessageBytes) {
            return yield* new RelayError({
              message: `A message for ${topic.pattern} has ${bytes} bytes, more than the ${maxMessageBytes} of maxMessageBytes`,
            });
          }
          return yield* send({ topic: topic.pattern, data, bytes, retainMs: topic.retainMs });
        }),
      subscribe,
      stream: (topic, subscribeOptions) => Stream.unwrap(subscribe(topic, subscribeOptions)),
      getRetained: (topic) =>
        Effect.andThen(
          valid(topic),
          Effect.map(store.getRetained(namespace, topic.pattern), (records) =>
            records.flatMap((record) => {
              const event = toEvent(topic, { _tag: 'Item', item: record, isRetained: true });
              return event._tag === 'Message' ? [event] : [];
            }),
          ),
        ),
      deleteRetained: (topic) => Effect.andThen(valid(topic), store.deleteRetained(namespace, topic.pattern)),
      lease,
      withLease: (leaseName, leaseOptions, use) =>
        Effect.scoped(Effect.flatMap(lease(leaseName, leaseOptions), (held) => Effect.raceFirst(use(held), held.lost))),
      nodes: Effect.map(store.getNodes(namespace), (nodes) =>
        nodes.map((node) => ({
          ...node,
          patterns: node.patterns.filter((pattern) => !pattern.startsWith(INTERNAL)).toSorted(),
        })),
      ),
      leases: store.getLeases(namespace),
    };
    return shape;
  });
}

function valid(topic: { readonly pattern: string }): Effect.Effect<void, RelayError> {
  const reason = invalidPattern(topic.pattern);
  return reason === undefined ? Effect.void : Effect.fail(new RelayError({ message: `Invalid topic: ${reason}` }));
}

function toEvent<Params, P extends TopicSchema, Open extends keyof Params>(
  topic: Topic<Params, P, Open>,
  taken: Taken<Incoming>,
): RelayEvent<Params, P['Type']> {
  if (taken._tag === 'Gap') {
    return taken;
  }
  const { item, isRetained } = taken;
  const { at, id } = item;
  const decoded = decode(topic, item);
  return Result.isSuccess(decoded)
    ? {
        _tag: 'Message',
        id,
        topic: item.topic,
        params: topic.paramsOf(item.topic),
        payload: decoded.success,
        publishedAt: at,
        isRetained,
      }
    : { _tag: 'Unreadable', id, topic: item.topic, error: decoded.failure };
}

/** Decodes a message once for all subscribers with the same schema. */
function decode<Params, P extends TopicSchema, Open extends keyof Params>(
  topic: Topic<Params, P, Open>,
  message: Incoming & RelayRecord,
): Result.Result<P['Type'], Schema.SchemaError> {
  if (message.decoded?.schema === topic.payload) {
    return message.decoded.result;
  }
  const result = topic.decode(message.data);
  message.decoded = { schema: topic.payload, result };
  return result;
}

function isPositive(value: number): boolean {
  return Number.isSafeInteger(value) && value > 0;
}
