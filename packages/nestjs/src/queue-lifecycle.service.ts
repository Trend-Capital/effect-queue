import { Logger } from '@nestjs/common';
import type { OnApplicationBootstrap, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { Cause, Effect, Stream } from 'effect';
import type { Scope } from 'effect';
import type { JobWorker, JobWorkerState } from 'effect-queue';
import type { EventSource } from './event-source.type.ts';
import type { AnyJobType } from './job-processor.type.ts';
import { processedType } from './processor.decorator.ts';
import type { ProviderLookup } from './provider-lookup.service.ts';
import type { QueueRuntime } from './queue-runtime.service.ts';

/** Provided as true in the app of a sandbox thread. */
export const SERVES_SANDBOX = Symbol('effect-queue:serves-sandbox');

/** How long a shutdown waits for the methods that were called for an event. */
const LISTENER_TIMEOUT_MS = 10_000;

/** A worker of the app, for the lifecycle to start. */
export type ManagedWorker = {
  readonly queue: string;
  readonly name: string | undefined;
  readonly types: ReadonlyArray<AnyJobType>;
  /** Whether it takes no jobs until someone resumes it. */
  readonly startsPaused: boolean;
  /** Throws if it is misconfigured. */
  readonly prepare: () => void;
  /** Starts it, paused. */
  readonly start: () => Effect.Effect<JobWorker.JobWorker, unknown, Scope.Scope>;
  readonly onStarted: (worker: JobWorker.JobWorker) => void;
};

/** What a worker of the app is doing. `starting` until the app has started. */
export type WorkerHealth = Omit<JobWorkerState, 'status'> & {
  readonly queue: string;
  readonly name: string | undefined;
  readonly status: `${JobWorkerState['status']}` | 'starting';
};

/** Subscribes, and calls methods of the app until its scope closes. */
type Listening = Effect.Effect<unknown, unknown, unknown>;

type RunningWorker = { readonly worker: JobWorker.JobWorker; readonly close: () => Promise<void> };

/**
 * Starts what the app does with its queues after everything else, and stops it first. Its module is given distance 0 for that,
 * see `QueueLifecycleModule`.
 */
export class QueueLifecycle implements OnModuleInit, OnApplicationBootstrap, OnModuleDestroy {
  private readonly logger = new Logger('EffectQueue');
  private readonly workers: Array<ManagedWorker> = [];
  private readonly running = new Map<ManagedWorker, RunningWorker>();
  private readonly sources: Array<() => ReadonlyArray<Listening>> = [];
  /** Stops what `sources` tell of. */
  private readonly listeners: Array<() => Promise<void>> = [];
  /** The methods that were called for an event and are not done yet. */
  private readonly errands = new Set<Promise<void>>();
  private starting: Promise<void> | undefined;
  private isStopping = false;
  private stopping: Promise<void> | undefined;

  constructor(
    private readonly runtime: QueueRuntime,
    private readonly providers: ProviderLookup,
    /** Whether this app only lends its processors to a sandbox. */
    private readonly servesSandbox = false,
  ) {}

  public addWorker(worker: ManagedWorker): void {
    this.workers.push(worker);
  }

  /** `sources` is asked once every module is initialised. */
  public addSources<Event>(sources: () => ReadonlyArray<EventSource<Event>>): void {
    this.sources.push(() => sources().map((source) => this.listen(source)));
  }

  /**
   * Rejects, which stops the app from starting, if a worker is misconfigured. That is before any worker starts, and
   * disconnects from the stores: `NestFactory.createApplicationContext` leaves its caller no app to close.
   */
  public async onModuleInit(): Promise<void> {
    if (this.servesSandbox) {
      return;
    }
    try {
      for (const worker of this.workers) {
        worker.prepare();
      }
    } catch (error) {
      await this.runtime.close();
      throw error;
    }
  }

  /** Rejects, with nothing left running, if a sandbox does not start. */
  public async onApplicationBootstrap(): Promise<void> {
    if (this.servesSandbox) {
      return;
    }
    this.starting = this.start();
    await this.starting;
  }

  private async start(): Promise<void> {
    try {
      // First, so that they hear of the jobs that the workers find.
      await this.startListeners();
      await this.startWorkers();
      this.tellOfIdleProcessors();
    } catch (error) {
      await this.stop();
      await this.runtime.close();
      throw error;
    }
  }

  /**
   * Stops every worker of the app at once, and waits up to their `shutdownTimeout` for the jobs in progress. Nest
   * destroys one module at a time, so stopping each with its own would leave the others claiming jobs meanwhile.
   */
  public async onModuleDestroy(): Promise<void> {
    this.isStopping = true;
    // Whatever is being connected or started is there to be stopped once this is done.
    await Promise.allSettled([this.starting]);
    await this.stop();
  }

  private async stop(): Promise<void> {
    // Nest 11 calls this again for a second `close()`.
    this.stopping ??= (async () => {
      await Promise.all([...this.running.values()].map(async ({ close }) => await close()));
      await Promise.all(this.listeners.map(async (stop) => await stop()));
      await this.awaitErrands();
    })();
    await this.stopping;
  }

  /** What each worker of the app is doing. */
  public async reportWorkers(): Promise<ReadonlyArray<WorkerHealth>> {
    return await Promise.all(
      this.workers.map(async (managed) => {
        const running = this.running.get(managed);
        const state: Omit<WorkerHealth, 'queue' | 'name'> =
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

  /** None takes a job before all are there: if one cannot start, the app does not, and nothing has been done. */
  private async startWorkers(): Promise<void> {
    for (const managed of this.workers) {
      if (this.isStopping) {
        return;
      }
      const { close, value: worker } = await this.runtime.open(managed.start());
      this.running.set(managed, { worker, close });
    }
    if (this.isStopping) {
      return;
    }
    for (const [{ onStarted, startsPaused }, { worker }] of this.running) {
      onStarted(worker);
      if (!startsPaused) {
        await Effect.runPromise(worker.resume);
      }
    }
  }

  /** An app may well have processors that only run elsewhere. One that forgot its worker does nothing, without a word. */
  private tellOfIdleProcessors(): void {
    const served = new Set(this.workers.flatMap(({ types }) => types));
    const isIdle = (type: AnyJobType | undefined) => type !== undefined && !served.has(type);
    for (const { className } of this.providers.find((target) => isIdle(processedType(target)))) {
      this.logger.debug(`${className} gets no jobs: no EffectQueueModule.worker() of this app has its job type`);
    }
  }

  private async startListeners(): Promise<void> {
    for (const listening of this.sources.flatMap((sources) => sources())) {
      if (this.isStopping) {
        return;
      }
      const { close } = await this.runtime.open(listening);
      this.listeners.push(close);
    }
  }

  private listen<Event>(source: EventSource<Event>): Listening {
    const { listeners, name, onEvent = () => Effect.void, settle = Effect.void } = source;
    const tell = async (event: Event) => {
      await Promise.all(
        listeners
          .filter(({ accepts }) => accepts(event))
          .map(async ({ call, description }) => await this.attempt(description, () => call(event))),
      );
    };
    // The stream waits for the methods, and stopping it does not end them, so the shutdown waits for them too.
    const listen = (events: Stream.Stream<Event, unknown, unknown>) =>
      Stream.runForEach(events, (event) =>
        Effect.andThen(
          onEvent(event),
          Effect.promise(async () => {
            const told = tell(event);
            this.track(told);
            await told;
          }),
        ),
      ).pipe(
        Effect.catchCause((cause) =>
          Cause.hasInterruptsOnly(cause) ? Effect.void : Effect.logError(`Nothing listens to ${name} any more`, cause),
        ),
      );
    return Effect.flatMap(source.open, (events) =>
      Effect.andThen(Effect.forkScoped(listen(events), { startImmediately: true }), settle),
    );
  }
}
