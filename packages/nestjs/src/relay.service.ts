import { Effect, Stream } from 'effect';
import type { Scope } from 'effect';
import { Relay } from 'effect-queue/relay';
import type {
  Lease,
  LeaseOptions,
  RelayEvent,
  RelayLeaseRecord,
  RelayMessage,
  RelayNode,
  SubscribeOptions,
  Topic,
  TopicSchema,
} from 'effect-queue/relay';
import { Observable } from 'rxjs';
import type { QueueRuntime } from './queue-runtime.service.ts';

type WithSignal = { readonly signal?: AbortSignal | undefined };

/** A lease that this process holds. */
export type PromiseRelayLease = Pick<Lease, 'name' | 'token'> & {
  /** Aborted with a `LeaseLostError` once the lease is lost. Pass it on to whatever the lease protects. */
  readonly signal: AbortSignal;
  /** Asks the store whether the lease is still held, and renews it if so. Rejects with `LeaseLostError` if not. */
  readonly check: () => Promise<void>;
};

/** A lease to let go of by hand, or with `await using`. */
export type HeldRelayLease = PromiseRelayLease & AsyncDisposable & { readonly release: () => Promise<void> };

/** The messages of a topic, from when it was subscribed to. End it with `close`, `await using` or its `signal`. */
export type RelaySubscription<Params, Payload> = AsyncIterable<RelayEvent<Params, Payload>> &
  AsyncDisposable & { readonly close: () => Promise<void> };

/** `Relay` with promises. `RelayModule.forRoot` makes it injectable everywhere. */
export class RelayService {
  constructor(private readonly runtime: QueueRuntime) {}

  /**
   * Sends a message to every subscriber of the topic, in every process. Resolves to its id once the store has it. A message
   * is for those who are subscribed when it is published: what has to be done even if nobody is there is a job.
   */
  public async publish<Params, P extends TopicSchema>(
    topic: Topic.Topic<Params, P, never>,
    payload: P['Type'],
  ): Promise<number> {
    return await this.runtime.run(Relay.use((relay) => relay.publish(topic, payload)));
  }

  /**
   * Subscribes. Once this resolves the subscription is active: it gives the retained values of the topic, and then every
   * message published after them. A `Gap` says that messages may be missing.
   *
   * ```ts
   * await using progress = await relay.subscribe(Progress.with({ id }), { signal });
   * for await (const event of progress) { ... }
   * ```
   */
  public async subscribe<Params, P extends TopicSchema, Open extends keyof Params>(
    topic: Topic.Topic<Params, P, Open>,
    { signal, ...options }: SubscribeOptions & WithSignal = {},
  ): Promise<RelaySubscription<Params, P['Type']>> {
    const { close, value: stream } = await this.runtime.open(
      Relay.use((relay) => relay.subscribe(topic, options)),
      signal,
    );
    const ended = Promise.withResolvers<void>();
    const end = async () => {
      signal?.removeEventListener('abort', onAbort);
      ended.resolve();
      await close();
    };
    const onAbort = () => {
      Effect.runFork(Effect.promise(end));
    };
    signal?.addEventListener('abort', onAbort, { once: true });
    const iterable = this.runtime.iterate(
      Stream.interruptWhen(
        stream,
        Effect.promise(async () => await ended.promise),
      ),
    );
    return { [Symbol.asyncIterator]: () => iterable[Symbol.asyncIterator](), close: end, [Symbol.asyncDispose]: end };
  }

  /**
   * The same as an `Observable`, which subscribes to the topic whenever it is subscribed to. It fits a method with `@Sse()` or a
   * gateway.
   */
  public observe<Params, P extends TopicSchema, Open extends keyof Params>(
    topic: Topic.Topic<Params, P, Open>,
    options: SubscribeOptions = {},
  ): Observable<RelayEvent<Params, P['Type']>> {
    return new Observable((subscriber) => {
      const events = this.runtime
        .iterate(Stream.unwrap(Relay.use((relay) => relay.subscribe(topic, options))))
        [Symbol.asyncIterator]();
      const pump = async () => {
        for (let next = await events.next(); next.done !== true; next = await events.next()) {
          subscriber.next(next.value);
        }
      };
      // Nothing is heard by a subscriber that has left.
      pump().then(
        () => subscriber.complete(),
        (error: unknown) => subscriber.error(error),
      );
      return () => {
        Effect.runFork(Effect.promise(async () => await events.return?.()));
      };
    });
  }

  /** The current values of the topics that match, for a topic that is defined with `retain`. */
  public async getRetained<Params, P extends TopicSchema, Open extends keyof Params>(
    topic: Topic.Topic<Params, P, Open>,
  ): Promise<ReadonlyArray<RelayMessage<Params, P['Type']>>> {
    return await this.runtime.run(Relay.use((relay) => relay.getRetained(topic)));
  }

  /** Deletes the topic's retained value, and resolves to whether it had one. Subscribers are not told. */
  public async deleteRetained<Params, P extends TopicSchema>(topic: Topic.Topic<Params, P, never>): Promise<boolean> {
    return await this.runtime.run(Relay.use((relay) => relay.deleteRetained(topic)));
  }

  /**
   * Takes a lease: of all processes, only one has it at a time. Rejects with `LeaseHeldError` if someone else has it for longer
   * than `wait`. It is held until `release`, and expires if the process dies.
   *
   * ```ts
   * await using lease = await relay.lease('nightly-report', { wait: '10 seconds' });
   * await report({ signal: lease.signal });
   * ```
   */
  public async lease(name: string, { signal, ...options }: LeaseOptions & WithSignal = {}): Promise<HeldRelayLease> {
    const { close: release, value } = await this.runtime.open(
      Effect.gen(function* () {
        const relay = yield* Relay;
        return yield* withLossSignal(yield* relay.lease(name, options));
      }),
      signal,
    );
    return { ...this.toPromiseLease(value), release, [Symbol.asyncDispose]: release };
  }

  /**
   * Runs `use` with a lease, and releases it. If the lease is lost, or `signal` aborts, the `signal` of the lease aborts and
   * this rejects at once, whether or not `use` has ended.
   */
  public async withLease<Result>(
    name: string,
    { signal, ...options }: LeaseOptions & WithSignal,
    use: (lease: PromiseRelayLease) => Promise<Result>,
  ): Promise<Result> {
    const work = Relay.use((relay) =>
      relay.withLease(name, options, (lease) =>
        Effect.gen({ self: this }, function* () {
          const held = this.toPromiseLease(yield* withLossSignal(lease));
          // What `use` rejects with is what this rejects with.
          // oxlint-disable-next-line effecttsgo/unknown-in-effect-catch
          return yield* Effect.tryPromise({ try: async () => await use(held), catch: (error) => error });
        }).pipe(Effect.scoped),
      ),
    );
    return await this.runtime.run(work, signal);
  }

  /** The processes that have subscriptions now, or had a moment ago. */
  public async getNodes(): Promise<ReadonlyArray<RelayNode>> {
    return await this.runtime.run(Relay.use(({ nodes }) => nodes));
  }

  /** The leases that are held now. */
  public async getLeases(): Promise<ReadonlyArray<RelayLeaseRecord>> {
    return await this.runtime.run(Relay.use(({ leases }) => leases));
  }

  private toPromiseLease({ lease, signal }: SignalledLease): PromiseRelayLease {
    const { check, name, token } = lease;
    return { name, token, signal, check: async () => await this.runtime.run(check) };
  }
}

type SignalledLease = { readonly lease: Lease; readonly signal: AbortSignal };

/** The lease with a signal that aborts once it is lost, and when the scope closes. */
function withLossSignal(lease: Lease): Effect.Effect<SignalledLease, never, Scope.Scope> {
  return Effect.gen(function* () {
    // oxlint-disable-next-line effecttsgo/abort-controller-in-effect -- aborts with the reason, and the caller keeps the signal
    const controller = new AbortController();
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => controller.abort(new Error(`The lease ${lease.name} was released`))),
    );
    yield* Effect.forkScoped(
      Effect.catch(lease.lost, (error) => Effect.sync(() => controller.abort(error))),
      { startImmediately: true },
    );
    return { lease, signal: controller.signal };
  });
}
