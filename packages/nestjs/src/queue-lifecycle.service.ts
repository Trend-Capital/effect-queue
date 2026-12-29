import { Logger } from '@nestjs/common';
import type { OnApplicationBootstrap, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { Effect, Stream } from 'effect';
import type { Scope } from 'effect';
import { QueueStore } from 'effect-queue';
import type { JobWorker, JobWorkerState, QueueBackendError, QueueEvent } from 'effect-queue';
import type { ProviderLookup } from './provider-lookup.service.ts';
import { QUEUE_EVENT_KEY } from './queue-event.decorator.ts';
import type { QueueEventMark } from './queue-event.decorator.ts';
import type { QueueRuntime } from './queue-runtime.service.ts';
import { getQueueToken, storeNameOf } from './token.util.ts';

/** How long a shutdown waits for the methods that were called for an event. */
const LISTENER_TIMEOUT_MS = 10_000;

/** A worker of the app, for the lifecycle to start. */
export type ManagedWorker = {
  readonly queue: string;
  readonly name: string | undefined;
  /** Throws if it is misconfigured. */
  readonly prepare: () => void;
  readonly start: () => Effect.Effect<JobWorker.JobWorker, never, Scope.Scope>;
  readonly onStarted: (worker: JobWorker.JobWorker) => void;
};

/** What a worker of the app is doing. `starting` until the app has started. */
export type WorkerReport = Omit<JobWorkerState, 'status'> & {
  readonly queue: string;
  readonly name: string | undefined;
  readonly status: `${JobWorkerState['status']}` | 'starting';
};

type RunningWorker = { readonly worker: JobWorker.JobWorker; readonly close: () => Promise<void> };

/**
 * Starts what the app does with its queues after everything else, and stops it first. Its module is given distance 0 for that,
 * see `EffectQueueLifecycleModule`.
 */
export class QueueLifecycle implements OnModuleInit, OnApplicationBootstrap, OnModuleDestroy {
  private readonly logger = new Logger('EffectQueue');
  private readonly workers: Array<ManagedWorker> = [];
  private readonly running = new Map<ManagedWorker, RunningWorker>();
  private readonly listeners: Array<() => Promise<void>> = [];
  /** The methods that were called for an event and are not done yet. */
  private readonly errands = new Set<Promise<void>>();
  private stopping: Promise<void> | undefined;

  constructor(
    private readonly runtime: QueueRuntime,
    private readonly providers: ProviderLookup,
  ) {}

  public addWorker(worker: ManagedWorker): void {
    this.workers.push(worker);
  }

  /**
   * Rejects, which stops the app from starting, if a worker is misconfigured. That is before any worker starts, and
   * disconnects from the stores: `NestFactory.createApplicationContext` leaves its caller no app to close.
   */
  public async onModuleInit(): Promise<void> {
    try {
      for (const worker of this.workers) {
        worker.prepare();
      }
    } catch (error) {
      await this.runtime.close();
      throw error;
    }
  }

  public async onApplicationBootstrap(): Promise<void> {
    try {
      // First, so that they hear of the jobs that the workers find.
      await this.startListeners();
    } catch (error) {
      await this.runtime.close();
      throw error;
    }
    for (const managed of this.workers) {
      const { close, value: worker } = await this.runtime.open(managed.start());
      if (this.stopping !== undefined) {
        // The app was closed meanwhile.
        await close();
        return;
      }
      this.running.set(managed, { worker, close });
      managed.onStarted(worker);
    }
  }

  /**
   * Stops every worker of the app at once, and waits up to their `shutdownTimeout` for the jobs in progress. Nest
   * destroys one module at a time, so stopping each with its own would leave the others claiming jobs meanwhile.
   */
  public async onModuleDestroy(): Promise<void> {
    // Nest 11 calls this again for a second `close()`.
    this.stopping ??= (async () => {
      await Promise.all([...this.running.values()].map(async ({ close }) => await close()));
      await Promise.all(this.listeners.map(async (stop) => await stop()));
      await this.awaitErrands();
    })();
    await this.stopping;
  }

  /** What each worker of the app is doing. */
  public async reportWorkers(): Promise<ReadonlyArray<WorkerReport>> {
    return await Promise.all(
      this.workers.map(async (managed) => {
        const running = this.running.get(managed);
        const state: Omit<WorkerReport, 'queue' | 'name'> =
          running === undefined
            ? { status: 'starting', active: 0, concurrency: 0 }
            : await Effect.runPromise(running.worker.state);
        return { queue: managed.queue, name: managed.name, ...state };
      }),
    );
  }

  /** Calls a method of the app for something that happened. Logs what it throws, and has the shutdown wait for it. */
  public notify(description: string, call: () => unknown): void {
    this.track(this.attempt(description, call));
  }

  /** Has the shutdown wait for `work`, which must not reject. */
  private track(work: Promise<unknown>): void {
    const errand = work.then(() => {
      this.errands.delete(errand);
    });
    this.errands.add(errand);
  }

  private async attempt(description: string, call: () => unknown): Promise<void> {
    try {
      await call();
    } catch (error) {
      this.logger.error(`${description} failed`, error instanceof Error ? error.stack : String(error));
    }
  }

  private async awaitErrands(): Promise<void> {
    if (this.errands.size === 0) {
      return;
    }
    let timer: ReturnType<typeof setTimeout> | undefined;
    const isTooLate = new Promise<true>((resolve) => {
      timer = setTimeout(resolve, LISTENER_TIMEOUT_MS, true);
    });
    if ((await Promise.race([Promise.all(this.errands), isTooLate])) === true) {
      this.logger.warn(
        `${this.errands.size} method(s) that were called for an event are still not done; closing anyway`,
      );
    }
    clearTimeout(timer);
  }

  private async startListeners(): Promise<void> {
    const queues = new Map<string, { readonly mark: QueueEventMark; readonly listeners: Array<Listener> }>();
    for (const { instance, methods } of this.providers.markedInstances<QueueEventMark>(QUEUE_EVENT_KEY)) {
      for (const { mark, method, name } of methods) {
        const key = getQueueToken(mark.group);
        const queue = queues.get(key) ?? { mark, listeners: [] };
        queues.set(key, queue);
        queue.listeners.push({
          type: mark.type,
          description: `@OnQueueEvent ${instance.constructor.name}.${name}`,
          call: (event) => Reflect.apply(method, instance, [event]) as unknown,
        });
      }
    }
    for (const { listeners, mark } of queues.values()) {
      this.runtime.requireStore(storeNameOf(mark.group));
      const { close } = await this.runtime.open(Effect.forkScoped(this.listen(mark.group, listeners)));
      this.listeners.push(close);
    }
  }

  private listen(
    { name, store }: QueueEventMark['group'],
    listeners: ReadonlyArray<Listener>,
  ): Effect.Effect<void, QueueBackendError, unknown> {
    const tell = async (event: QueueEvent) => {
      await Promise.all(
        listeners
          .filter(({ type }) => type === event.type)
          .map(async ({ call, description }) => await this.attempt(description, () => call(event))),
      );
    };
    const backend = Effect.service(QueueStore.storeOf<unknown>({ store }));
    const events = Stream.unwrap(Effect.map(backend, ({ events }) => events(name)));
    // The stream waits for the methods, and stopping it does not end them, so the shutdown waits for them too.
    return Stream.runForEach(events, (event) =>
      Effect.promise(async () => {
        const told = tell(event);
        this.track(told);
        await told;
      }),
    );
  }
}

type Listener = {
  readonly type: QueueEventMark['type'];
  /** For the log. */
  readonly description: string;
  readonly call: (event: QueueEvent) => unknown;
};
