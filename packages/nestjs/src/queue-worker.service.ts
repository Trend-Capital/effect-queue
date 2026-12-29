import {
  JobState,
  JobWorker,
  RateLimitedError,
  RetryLaterError,
  WaitForChildrenError,
} from '@trendcapital/effect-queue';
import type { GroupHandlers, JobQueueGroup } from '@trendcapital/effect-queue';
import { Cause, Effect } from 'effect';
import type { Scope } from 'effect';
import type { AnyJobType, WorkerOptions } from './job-processor.type.ts';
import { ProcessorHandlers } from './processor-handler.util.ts';
import type { AnyHandler, ProcessorChoice, Run } from './processor-handler.util.ts';
import { makePromiseWorker } from './promise-worker.service.ts';
import type { PromiseWorker } from './promise-worker.service.ts';
import { prototypeOf } from './provider-lookup.service.ts';
import type { MarkedMethod, ProviderLookup } from './provider-lookup.service.ts';
import type { QueueLifecycle } from './queue-lifecycle.service.ts';
import type { QueueRuntime } from './queue-runtime.service.ts';
import { getWorkerToken } from './token.util.ts';
import { WORKER_EVENT_KEY } from './worker-event.decorator.ts';
import type { WorkerEvent } from './worker-event.decorator.ts';
import type { WorkerSandbox } from './worker-sandbox.type.ts';

/** What every worker of an app can have by default. */
export type SharedWorkerOptions = Omit<WorkerOptions, 'name'> & Pick<ProcessorChoice, 'around'>;

export type QueueWorkerConfig = SharedWorkerOptions &
  ProcessorChoice & {
    /**
     * Runs jobs in threads or processes of their own: `sandbox({ entry, size })` from `@trendcapital/effect-queue-nestjs/sandbox`. Their
     * processors, and `around`, are those of the entry file.
     */
    readonly sandbox?: WorkerSandbox | undefined;
  };

/** What a worker needs of the app. */
export type WorkerHost = {
  readonly runtime: QueueRuntime;
  readonly providers: ProviderLookup;
  readonly lifecycle: QueueLifecycle;
};

type WorkerEffect = Effect.Effect<JobWorker.JobWorker, unknown, Scope.Scope>;

/** A worker of the app for one group, with its jobs in the `@Processor` classes of the app. */
export class QueueWorker<T extends AnyJobType, Store> {
  /** For whoever injects this worker. */
  public readonly handle: PromiseWorker;
  private worker: WorkerEffect | undefined;
  private started: JobWorker.JobWorker | undefined;
  private readonly listeners = new WeakMap<object, ReadonlyArray<MarkedMethod<WorkerEvent>>>();

  constructor(
    private readonly group: JobQueueGroup<T, never, never, Store>,
    private readonly name: string | undefined,
    private readonly config: QueueWorkerConfig,
    private readonly host: WorkerHost,
  ) {
    const started = () => {
      if (this.started === undefined) {
        throw new Error(`${this.describe()} only starts once the app has; use its option startPaused to hold it back`);
      }
      return this.started;
    };
    this.handle = makePromiseWorker({ name, queue: group.name }, started, host.runtime);
    host.lifecycle.addWorker({
      queue: group.name,
      name,
      types: group.jobs,
      startsPaused: config.startPaused ?? false,
      prepare: () => {
        this.worker = this.make();
      },
      start: () => this.worker ?? Effect.die(new Error(`${this.describe()} was not prepared`)),
      onStarted: (worker) => {
        this.started = worker;
      },
    });
  }

  /** Throws if the processors do not cover the group's job types exactly, or an option is invalid. */
  private make(): WorkerEffect {
    const { around, processors, sandbox, ...options } = this.config;
    const sandboxed = sandbox === undefined ? [] : (sandbox.types ?? this.group.jobs);
    const inline = this.group.jobs.filter((type) => !sandboxed.some(({ name }) => name === type.name));
    const own = new ProcessorHandlers(this.describe(), inline, { around, processors }, this.host, (run) =>
      this.notify(run, 'active', undefined),
    );
    const handlers = inline.map((type) => [type.name, own.handlerOf(type)] as const);
    const workerWith = (all: ReadonlyArray<readonly [string, Partial<AnyHandler>]>, size: number | undefined) =>
      // `never`: that every job type has its handler is only known at runtime here, and `makeGroup` checks it.
      JobWorker.makeGroup<T, GroupHandlers<T, Store>, Store>(this.group, Object.fromEntries(all) as never, {
        ...options,
        name: this.name,
        // The lifecycle lets it go on, unless it is to stay so.
        startPaused: true,
        concurrency: options.concurrency ?? size,
        onSettled: (job, state, cause) => {
          const run = own.runOf(job.record);
          if (run !== undefined) {
            this.announce(run, state, cause);
          }
        },
      });
    const worker =
      sandbox === undefined
        ? workerWith(handlers, undefined)
        : Effect.flatMap(sandbox.start(this.group), (threads) =>
            workerWith(
              [...handlers, ...sandboxed.map(({ name }) => [name, threads[name] ?? {}] as const)],
              // The size of the sandbox is how many jobs it can take.
              inline.length === 0 ? sandbox.size : undefined,
            ),
          );
    // The handlers need no services, and neither do an `AnyJobType`'s schemas. The runtime has the store.
    // oxlint-disable-next-line effecttsgo/unsafe-effect-type-assertion
    return worker as WorkerEffect;
  }

  /** Tells the listeners what became of a run, once the store has it. */
  private announce(run: Run, state: JobState, cause: Cause.Cause<unknown> | undefined): void {
    const error = cause === undefined ? undefined : Cause.squash(cause);
    switch (state) {
      case JobState.COMPLETED:
        return this.notify(run, 'completed', run.result);
      case JobState.CANCELLED:
        return this.notify(run, 'cancelled', undefined);
      case JobState.FAILED:
        return this.notify(run, 'failed', error);
      default:
        // What puts a job back is no failure.
        return cause === undefined || Cause.hasInterruptsOnly(cause) || isRelease(error)
          ? undefined
          : this.notify(run, 'retrying', error);
    }
  }

  private notify({ instances, job }: Run, event: WorkerEvent, detail: unknown): void {
    for (const instance of instances) {
      for (const { mark, method, name } of this.listenersOf(instance)) {
        if (mark === event) {
          this.host.lifecycle.notify(
            `@OnWorkerEvent('${event}') ${instance.constructor.name}.${name}`,
            () => Reflect.apply(method, instance, [job, detail]) as unknown,
          );
        }
      }
    }
  }

  /** Looked up once for each class. */
  private listenersOf(instance: object): ReadonlyArray<MarkedMethod<WorkerEvent>> {
    const prototype = prototypeOf(instance);
    const known =
      this.listeners.get(prototype) ?? this.host.providers.methodsOf<WorkerEvent>(WORKER_EVENT_KEY, prototype);
    this.listeners.set(prototype, known);
    return known;
  }

  private describe(): string {
    return getWorkerToken(this.group, this.name);
  }
}

function isRelease(error: unknown): boolean {
  return error instanceof RetryLaterError || error instanceof RateLimitedError || error instanceof WaitForChildrenError;
}
