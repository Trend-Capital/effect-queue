import { Logger as NestLogger } from '@nestjs/common';
import type { OnApplicationShutdown } from '@nestjs/common';
import { Cause, Effect, Exit, Fiber, Layer, Logger, ManagedRuntime, References, Scope, Stream } from 'effect';
import type { Context } from 'effect';
import { QueueBackendError } from 'effect-queue';
import type { JobWorker, QueueBackend } from 'effect-queue';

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

function closedError(): QueueBackendError {
  return new QueueBackendError({ message: 'the app has closed its connection to the queues' });
}

/** The queue's storage, connected once per app and shared by its queues and workers. */
export class QueueRuntime implements OnApplicationShutdown {
  private readonly workers: Array<() => Promise<void>> = [];
  /** What `open` has yet to finish, and the scopes that it left open. */
  private readonly opening = new Set<Fiber.Fiber<unknown, unknown>>();
  private readonly scopes = new Set<Scope.Closeable>();
  private readonly iterators = new Set<AsyncIterator<unknown>>();
  private stopping: Promise<void> | undefined;
  private isClosed = false;

  private constructor(
    private readonly runtime: ManagedRuntime.ManagedRuntime<QueueBackend, unknown>,
    private readonly context: Context.Context<QueueBackend>,
  ) {}

  /** Connects to the store. Rejects, which stops the app from starting, if it cannot. */
  public static async make(backend: Layer.Layer<QueueBackend, unknown>): Promise<QueueRuntime> {
    const runtime = ManagedRuntime.make(Layer.provideMerge(backend, Logger.layer([nestLogger])));
    try {
      return new QueueRuntime(runtime, await runtime.context());
    } catch (error) {
      await runtime.dispose();
      throw error;
    }
  }

  /** Runs an effect, and interrupts it when `signal` aborts. This then rejects with the signal's reason. */
  public async run<A, E>(effect: Effect.Effect<A, E, QueueBackend>, signal?: AbortSignal): Promise<A> {
    if (this.isClosed) {
      throw closedError();
    }
    signal?.throwIfAborted();
    const exit = await this.runtime.runPromiseExit(effect, { signal });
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
  public iterate<A, E>(stream: Stream.Stream<A, E, QueueBackend>): AsyncIterable<A> {
    return {
      [Symbol.asyncIterator]: () => {
        const tracked: Stream.Stream<A, E | QueueBackendError, QueueBackend> = this.isClosed
          ? Stream.fail(closedError())
          : Stream.ensuring(
              stream,
              Effect.sync(() => this.iterators.delete(iterator)),
            );
        const iterator: AsyncIterator<A> = Stream.toAsyncIterableWith(tracked, this.context)[Symbol.asyncIterator]();
        this.iterators.add(iterator);
        return iterator;
      },
    };
  }

  /** Runs `effect` in a scope that stays open until `close` of the result, or of the app. */
  public async open<A, E>(
    effect: Effect.Effect<A, E, QueueBackend | Scope.Scope>,
  ): Promise<{ readonly value: A; readonly close: () => Promise<void> }> {
    if (this.isClosed) {
      throw closedError();
    }
    const scope = Scope.makeUnsafe();
    const close = async () => {
      this.scopes.delete(scope);
      await Effect.runPromise(Scope.close(scope, Exit.void));
    };
    const fiber = this.runtime.runFork(Scope.provide(effect, scope));
    this.opening.add(fiber);
    const exit = await Effect.runPromise(Fiber.await(fiber));
    this.opening.delete(fiber);
    if (Exit.isSuccess(exit)) {
      this.scopes.add(scope);
      return { value: exit.value, close };
    }
    await close();
    throw Cause.hasInterruptsOnly(exit.cause) ? closedError() : Cause.squash(exit.cause);
  }

  /** Starts a worker, which runs until `stopWorkers`. */
  public async startWorker(
    worker: Effect.Effect<JobWorker.JobWorker, never, QueueBackend | Scope.Scope>,
  ): Promise<JobWorker.JobWorker> {
    const { close, value } = await this.open(worker);
    this.workers.push(close);
    return value;
  }

  /**
   * Stops every worker of the app at once, and waits up to their `shutdownTimeout` for the jobs in progress. Nest
   * destroys one module at a time, so stopping only its own would leave the other workers claiming jobs meanwhile.
   */
  public async stopWorkers(): Promise<void> {
    // Every worker's module calls this, and Nest 11 calls each again for a second `close()`.
    this.stopping ??= Promise.all(this.workers.map(async (stop) => await stop())).then(() => undefined);
    await this.stopping;
  }

  /** Ends what still reads from the store, then disconnects from it. */
  public async close(): Promise<void> {
    await this.stopWorkers();
    this.isClosed = true;
    await Promise.allSettled([...this.iterators].map(async (iterator) => await iterator.return?.()));
    // Jobs that were taken by hand and not settled go back.
    await Effect.runPromise(Fiber.interruptAll(this.opening));
    await Promise.all([...this.scopes].map(async (scope) => await Effect.runPromise(Scope.close(scope, Exit.void))));
    await this.runtime.dispose();
  }

  /** The last of Nest's shutdown hooks: until then, services that are being destroyed can still dispatch. */
  public async onApplicationShutdown(): Promise<void> {
    await this.close();
  }
}
