import { Logger as NestLogger } from '@nestjs/common';
import type { OnApplicationShutdown } from '@nestjs/common';
import { Cause, Effect, Exit, Fiber, Layer, Logger, ManagedRuntime, References, Stream } from 'effect';
import type { Context } from 'effect';
import { QueueBackendError } from 'effect-queue';
import type { QueueBackend } from 'effect-queue';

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
  private readonly workers: Array<Fiber.Fiber<never, unknown>> = [];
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

  public async run<A, E>(effect: Effect.Effect<A, E, QueueBackend>): Promise<A> {
    if (this.isClosed) {
      throw closedError();
    }
    const exit = await this.runtime.runPromiseExit(effect);
    if (Exit.isSuccess(exit)) {
      return exit.value;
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

  /** Runs a worker until `stopWorkers`. Only a bug can end it sooner, and nobody waits for it, so that is logged. */
  public startWorker(queue: string, worker: Effect.Effect<never, never, QueueBackend>): void {
    const logged = worker.pipe(
      Effect.onError((cause) =>
        Cause.hasInterruptsOnly(cause)
          ? Effect.void
          : Effect.logFatal('The worker stopped, and processes no more jobs until the app restarts', cause),
      ),
      Effect.annotateLogs({ queue }),
    );
    this.workers.push(this.runtime.runFork(logged));
  }

  /**
   * Stops every worker of the app at once, and waits up to their `shutdownTimeout` for the jobs in progress. Nest
   * destroys one module at a time, so stopping only its own would leave the other workers claiming jobs meanwhile.
   */
  public async stopWorkers(): Promise<void> {
    // Every worker's module calls this, and Nest 11 calls each again for a second `close()`.
    this.stopping ??= Effect.runPromise(Fiber.interruptAll(this.workers));
    await this.stopping;
  }

  /** Ends what still reads from the store, then disconnects from it. */
  public async close(): Promise<void> {
    await this.stopWorkers();
    this.isClosed = true;
    await Promise.allSettled([...this.iterators].map(async (iterator) => await iterator.return?.()));
    await this.runtime.dispose();
  }

  /** The last of Nest's shutdown hooks: until then, services that are being destroyed can still dispatch. */
  public async onApplicationShutdown(): Promise<void> {
    await this.close();
  }
}
