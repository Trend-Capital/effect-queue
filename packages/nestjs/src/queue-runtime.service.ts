import { Logger as NestLogger } from '@nestjs/common';
import type { OnApplicationShutdown } from '@nestjs/common';
import { Cause, Context, Effect, Exit, Fiber, Layer, Logger, References, Scope, Stream } from 'effect';
import { QueueBackendError, QueueStore } from 'effect-queue';
import type { QueueBackend } from 'effect-queue';
import { describeStore } from './token.util.ts';

/** The library's logs through Nest's logger, so they end up wherever the app's own do. */
const nestLogger = Logger.make<unknown, void>(({ cause, fiber, logLevel, message }) => {
  const logger = new NestLogger('EffectQueue');
  const parts = (Array.isArray(message) ? message : [message]).map((part: unknown) =>
    typeof part === 'string' ? part : part instanceof Error ? Cause.pretty(Cause.fail(part)) : JSON.stringify(part),
  );
  const annotations = Object.entries(fiber.getRef(References.CurrentLogAnnotations)).map(
    ([key, value]) => `${key}=${typeof value === 'string' ? value : JSON.stringify(value)}`,
  );
  const reason = cause.reasons.length === 0 ? [] : [Cause.pretty(cause)];
  const text = [...parts, ...annotations, ...reason].join(' ');
  switch (logLevel) {
    case 'Fatal':
      return logger.fatal(text);
    case 'Error':
      return logger.error(text);
    case 'Warn':
      return logger.warn(text);
    case 'Debug':
      return logger.debug(text);
    case 'Trace':
      return logger.verbose(text);
    default:
      return logger.log(text);
  }
});

/** What went wrong. When a connection is refused the error has no message of its own, only a code in one that it wraps. */
function reasonOf(error: unknown): string {
  if (!(error instanceof Error)) {
    return String(error);
  }
  const { cause, code, originalError }: { cause?: unknown; code?: unknown; originalError?: unknown } = error;
  const inner = originalError ?? cause;
  return (
    [error.message, code].find((text): text is string => typeof text === 'string' && text !== '') ??
    (inner === undefined ? error.name : reasonOf(inner))
  );
}

function closedError(): QueueBackendError {
  return new QueueBackendError({ message: 'the app has closed its connection to the queues' });
}

/**
 * The stores of an app, each connected once and shared by its queues and workers. It is the way from promises to Effect: `run`
 * takes any Effect of the library that needs no more than the stores.
 */
export class QueueRuntime implements OnApplicationShutdown {
  /** The backends of the stores that are connected, and whatever else their layers provide. */
  private context: Context.Context<never> = Context.empty();
  private readonly connections = new Map<string, Scope.Closeable>();
  /** What is in progress, for closing to end it. */
  private readonly fibers = new Set<Fiber.Fiber<unknown, unknown>>();
  /** What `open` left open. */
  private readonly scopes = new Set<Scope.Closeable>();
  private readonly iterators = new Set<AsyncIterator<unknown>>();
  private closing: Promise<void> | undefined;
  private isClosed = false;

  /** Connects to a store. Rejects, which stops the app from starting, if it cannot. */
  public async connect<Id>(
    store: QueueStore.QueueStore<Id>,
    backend: Layer.Layer<QueueBackend, unknown>,
  ): Promise<void> {
    try {
      await this.connectOnce(store, backend);
    } catch (error) {
      // Nobody gets an app that they could close, so the stores that did connect are let go here.
      await this.close();
      throw error;
    }
  }

  /** The names of the stores that are connected. */
  public get stores(): ReadonlyArray<string> {
    return [...this.connections.keys()];
  }

  /** Throws if the app has no store of this name. Where a queue is injected Nest says so, and elsewhere this does. */
  public requireStore(name: string): void {
    if (!this.isClosed && !this.connections.has(name)) {
      throw new Error(`This app has no ${describeStore(name)}, and what is asked for is in that store`);
    }
  }

  /**
   * Runs an effect that needs no other services than the app's stores, and interrupts it when `signal` aborts. This then
   * rejects with the signal's reason.
   */
  public async run<A, E, R>(effect: Effect.Effect<A, E, R>, signal?: AbortSignal): Promise<A> {
    if (this.isClosed) {
      throw closedError();
    }
    signal?.throwIfAborted();
    const exit = await this.exitOf(effect, signal);
    if (Exit.isSuccess(exit)) {
      return exit.value;
    }
    if (signal?.aborted === true && Cause.hasInterruptsOnly(exit.cause)) {
      throw signal.reason;
    }
    // Set while the effect ran: closing interrupts whatever is still in progress.
    const { isClosed } = this;
    throw isClosed && Cause.hasInterruptsOnly(exit.cause) ? closedError() : Cause.squash(exit.cause);
  }

  /** `stream` as an async iterable, which ends when the app closes. */
  public iterate<A, E, R>(stream: Stream.Stream<A, E, R>): AsyncIterable<A> {
    return {
      [Symbol.asyncIterator]: () => {
        const tracked: Stream.Stream<A, E | QueueBackendError, R> = this.isClosed
          ? Stream.fail(closedError())
          : Stream.ensuring(
              stream,
              Effect.sync(() => this.iterators.delete(iterator)),
            );
        const iterator: AsyncIterator<A> = Stream.toAsyncIterableWith(tracked, this.contextFor<R>())[
          Symbol.asyncIterator
        ]();
        this.iterators.add(iterator);
        return iterator;
      },
    };
  }

  /** Runs `effect` in a scope that stays open until `close` of the result, or of the app. */
  public async open<A, E, R>(
    effect: Effect.Effect<A, E, R>,
  ): Promise<{ readonly value: A; readonly close: () => Promise<void> }> {
    if (this.isClosed) {
      throw closedError();
    }
    const scope = Scope.makeUnsafe();
    const close = async () => {
      this.scopes.delete(scope);
      await closeScope(scope);
    };
    const exit = await this.exitOf(Effect.provideService(effect, Scope.Scope, scope));
    if (Exit.isSuccess(exit)) {
      this.scopes.add(scope);
      return { value: exit.value, close };
    }
    await close();
    throw Cause.hasInterruptsOnly(exit.cause) ? closedError() : Cause.squash(exit.cause);
  }

  /** Ends what still uses the stores, then disconnects from them. */
  public async close(): Promise<void> {
    this.closing ??= (async () => {
      this.isClosed = true;
      await Promise.allSettled([...this.iterators].map(async (iterator) => await iterator.return?.()));
      await Effect.runPromise(Fiber.interruptAll(this.fibers));
      // Jobs that were taken by hand and not settled go back.
      await Promise.all([...this.scopes].map(closeScope));
      await Promise.all([...this.connections.values()].map(closeScope));
    })();
    await this.closing;
  }

  /** The last of Nest's shutdown hooks: until then, services that are being destroyed can still dispatch. */
  public async onApplicationShutdown(): Promise<void> {
    await this.close();
  }

  private async connectOnce<Id>(
    store: QueueStore.QueueStore<Id>,
    backend: Layer.Layer<QueueBackend, unknown>,
  ): Promise<void> {
    if (this.isClosed) {
      throw closedError();
    }
    const name = QueueStore.nameOf(store);
    if (this.connections.has(name)) {
      throw new Error(`${describeStore(name)} is imported twice. Give the second one a \`store\` of its own`);
    }
    const scope = Scope.makeUnsafe();
    this.connections.set(name, scope);
    // The default one as it is, so that what its layer provides besides the backend is there too.
    const named: Layer.Layer<never, unknown> = name === 'default' ? backend : QueueStore.layer(store, backend);
    const layer = Layer.provideMerge(named, Logger.layer([nestLogger]));
    const exit = await this.exitOf(Layer.buildWithScope(layer, scope));
    if (Exit.isFailure(exit)) {
      const cause = Cause.squash(exit.cause);
      throw new QueueBackendError({ message: `${describeStore(name)} cannot connect: ${reasonOf(cause)}`, cause });
    }
    this.context = Context.merge(this.context, exit.value);
  }

  private async exitOf<A, E, R>(effect: Effect.Effect<A, E, R>, signal?: AbortSignal): Promise<Exit.Exit<A, E>> {
    const fiber = Effect.runForkWith(this.contextFor<R>())(effect, { signal });
    this.fibers.add(fiber);
    return await new Promise((resolve) => {
      fiber.addObserver((exit) => {
        this.fibers.delete(fiber);
        resolve(exit);
      });
    });
  }

  /** What an effect gets. Whether it has the stores that `R` asks for only shows when it runs: see `requireStore`. */
  private contextFor<R>(): Context.Context<R> {
    return this.context as Context.Context<R>;
  }
}

async function closeScope(scope: Scope.Closeable): Promise<void> {
  await Effect.runPromise(Scope.close(scope, Exit.void));
}
