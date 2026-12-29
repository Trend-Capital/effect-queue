import type { Type } from '@nestjs/common';
import { Cause, Effect } from 'effect';
import type { Scope } from 'effect';
import { JobState, JobWorker, RateLimitedError, RetryLaterError, WaitForChildrenError } from 'effect-queue';
import type { GroupHandler, GroupHandlers, GroupJobContext, JobGroupWorkerOptions, JobQueueGroup } from 'effect-queue';
import type {
  AnyJobType,
  AnyProcessor,
  JobProcessor,
  JobWrapper,
  ProcessorJob,
  WorkerOptions,
} from './job-processor.type.ts';
import { processedType } from './processor.decorator.ts';
import { makePromiseWorker } from './promise-worker.service.ts';
import type { PromiseWorker } from './promise-worker.service.ts';
import { describeClass } from './provider-lookup.service.ts';
import type { JobScope, ProviderLookup, Supplier } from './provider-lookup.service.ts';
import type { ManagedWorker, QueueLifecycle } from './queue-lifecycle.service.ts';
import type { QueueRuntime } from './queue-runtime.service.ts';
import { getWorkerToken } from './token.util.ts';
import { WORKER_EVENT_KEY } from './worker-event.decorator.ts';
import type { WorkerEvent } from './worker-event.decorator.ts';

/** What every worker of an app can have by default. */
export type SharedWorkerOptions = Omit<WorkerOptions, 'name'> & {
  /** An injectable class that wraps every job of the worker. It must be a provider of some module of the app. */
  readonly around?: Type<JobWrapper> | undefined;
};

export type QueueWorkerConfig = SharedWorkerOptions & {
  /**
   * The `@Processor` classes to use. By default those that the modules of the app provide for the job types of the group, so it
   * is only for an app that has several for one type.
   */
  readonly processors?: ReadonlyArray<Type<AnyProcessor>> | undefined;
};

/** What a worker needs of the app. */
export type WorkerHost = {
  readonly runtime: QueueRuntime;
  readonly providers: ProviderLookup;
  readonly lifecycle: QueueLifecycle;
};

/** What one run of a job is done with. */
type Run = {
  /** The processor, and the wrapper if there is one: whoever may listen. */
  readonly listeners: ReadonlyArray<object>;
  readonly job: ProcessorJob<AnyJobType>;
  result: unknown;
};

type Handler = GroupHandler<AnyJobType, unknown, never, never>;

/** A worker of the app for one group, with its jobs in the `@Processor` classes of the app. */
export class QueueWorker<T extends AnyJobType, Store> {
  /** For whoever injects this worker. */
  public readonly handle: PromiseWorker;
  private worker: Effect.Effect<JobWorker.JobWorker, never, Scope.Scope> | undefined;
  private started: JobWorker.JobWorker | undefined;
  /** The runs that are under way, by the record of their job. */
  private readonly runs = new WeakMap<object, Run>();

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
    const managed: ManagedWorker = {
      queue: group.name,
      name,
      prepare: () => {
        this.worker = this.make();
      },
      start: () => this.worker ?? Effect.die(new Error(`${this.describe()} was not prepared`)),
      onStarted: (worker) => {
        this.started = worker;
      },
    };
    host.lifecycle.addWorker(managed);
  }

  /** Throws if the processors do not cover the group's job types exactly, or an option is invalid. */
  private make(): Effect.Effect<JobWorker.JobWorker, never, Scope.Scope> {
    const { around, processors, ...options } = this.config;
    const wrapper = around === undefined ? undefined : this.supplierOf(around);
    const found = processors === undefined ? this.findProcessors() : this.takeProcessors(processors);
    const handlers = this.group.jobs.map(({ name }) => {
      const processor = found.get(name);
      if (processor === undefined) {
        throw new Error(
          `${this.describe()}: no processor for ${name}. Decorate a class with @Processor and this job type, and list it in the \`providers\` of a module`,
        );
      }
      return [name, this.toHandler(processor, wrapper)] as const;
    });
    // `never`: that every job type has its handler is only known at runtime here, and `makeGroup` checks it.
    const byName = Object.fromEntries(handlers) as never;
    const settled: JobGroupWorkerOptions<T>['onSettled'] = (job, state, cause) => {
      this.announce(job.record, state, cause);
    };
    const worker = JobWorker.makeGroup<T, GroupHandlers<T, Store>, Store>(this.group, byName, {
      ...options,
      name: this.name,
      onSettled: settled,
    });
    // The handlers above need no services, and neither do an `AnyJobType`'s schemas. The runtime has the store.
    // oxlint-disable-next-line effecttsgo/unsafe-effect-type-assertion
    return worker as Effect.Effect<JobWorker.JobWorker, never, Scope.Scope>;
  }

  /** The processors that the app provides for the types of the group, by the name of the type. */
  private findProcessors(): ReadonlyMap<string, Supplier<JobProcessor<AnyJobType>>> {
    const found = new Map<string, Supplier<JobProcessor<AnyJobType>>>();
    for (const type of this.group.jobs) {
      const [first, second] = this.host.providers.find<JobProcessor<AnyJobType>>(
        (target) => processedType(target) === type,
      );
      if (first !== undefined && second !== undefined) {
        throw new Error(
          `${this.describe()}: the app provides both ${first.className} and ${second.className} for ${type.name}. Choose with the option \`processors\``,
        );
      }
      if (first !== undefined) {
        found.set(type.name, first);
      }
    }
    return found;
  }

  private takeProcessors(
    processors: ReadonlyArray<Type<AnyProcessor>>,
  ): ReadonlyMap<string, Supplier<JobProcessor<AnyJobType>>> {
    const found = new Map<string, Supplier<JobProcessor<AnyJobType>>>();
    for (const target of processors) {
      const type = processedType(target);
      const className = describeClass(target);
      if (type === undefined) {
        throw new Error(`${this.describe()}: ${className} has no @Processor decorator`);
      }
      if (!this.group.jobs.some((job) => job === type)) {
        throw new Error(`${this.describe()}: ${className} is for ${type.name}, which is not a job type of the group`);
      }
      if (found.has(type.name)) {
        throw new Error(`${this.describe()}: ${className} is a second processor for ${type.name}`);
      }
      // The group hands each processor only the jobs of its own type.
      found.set(type.name, this.supplierOf(target as Type<JobProcessor<AnyJobType>>));
    }
    return found;
  }

  private supplierOf<Injectable>(target: Type<Injectable>): Supplier<Injectable> {
    const supplier = this.host.providers.get(target);
    if (supplier === undefined) {
      throw new Error(
        `${this.describe()}: ${describeClass(target)} is not in the \`providers\` of any module of the app`,
      );
    }
    return supplier;
  }

  private toHandler(processor: Supplier<JobProcessor<AnyJobType>>, wrapper: Supplier<JobWrapper> | undefined): Handler {
    const { providers } = this.host;
    const isPerJob = processor.instance === undefined || (wrapper !== undefined && wrapper.instance === undefined);
    const instanceOf = async <I>(supplier: Supplier<I>, scope: JobScope | undefined): Promise<I> =>
      supplier.instance ?? (await supplier.forJob(scope ?? providers.scopeOf({})));
    return {
      handler: (context) =>
        // The job fails with exactly what the processor threw, which `backoff` is then given.
        // oxlint-disable-next-line effecttsgo/unknown-in-effect-catch
        Effect.tryPromise({
          try: async (signal) => {
            const job = this.toProcessorJob(context, signal);
            const scope = isPerJob ? providers.scopeOf(job) : undefined;
            const own = processor.instance ?? (await instanceOf(processor, scope));
            const outer = wrapper && (wrapper.instance ?? (await instanceOf(wrapper, scope)));
            const run: Run = { listeners: outer === undefined ? [own] : [own, outer], job, result: undefined };
            this.runs.set(context.record, run);
            this.notify(run, 'active', undefined);
            const next = async () => await own.process(job);
            run.result = await (outer === undefined ? next() : outer.around(job, next));
            return run.result;
          },
          catch: (error) => error,
        }),
      backoff: (context, error) => {
        const run = this.runs.get(context.record);
        const own = (processor.instance ?? run?.listeners[0]) as JobProcessor<AnyJobType> | undefined;
        return own?.backoff?.(run?.job ?? this.toProcessorJob(context, AbortSignal.abort()), error);
      },
    };
  }

  /** Tells the listeners what became of a run, once the store has it. */
  private announce(record: object, state: JobState, cause: Cause.Cause<unknown> | undefined): void {
    const run = this.runs.get(record);
    if (run === undefined) {
      return;
    }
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

  private notify({ job, listeners }: Run, event: WorkerEvent, detail: unknown): void {
    for (const listener of listeners) {
      for (const { mark, method, name } of this.listenersOf(listener)) {
        if (mark === event) {
          this.host.lifecycle.notify(
            `@OnWorkerEvent('${event}') ${listener.constructor.name}.${name}`,
            () => Reflect.apply(method, listener, [job, detail]) as unknown,
          );
        }
      }
    }
  }

  /** Looked up once for each class. */
  private listenersOf(instance: object): ReturnType<ProviderLookup['methodsOf']> {
    const prototype = Object.getPrototypeOf(instance) as object;
    const known = this.methods.get(prototype) ?? this.host.providers.methodsOf<WorkerEvent>(WORKER_EVENT_KEY, instance);
    this.methods.set(prototype, known);
    return known;
  }

  private readonly methods = new WeakMap<object, ReturnType<ProviderLookup['methodsOf']>>();

  private toProcessorJob(
    context: Omit<GroupJobContext<AnyJobType>, 'store'>,
    signal: AbortSignal,
  ): ProcessorJob<AnyJobType> {
    return {
      ...context,
      signal,
      updateProgress: async (progress) => await this.host.runtime.run(context.updateProgress(progress)),
      log: (line) => Effect.runSync(context.log(line)),
    };
  }

  private describe(): string {
    return getWorkerToken(this.group, this.name);
  }
}

function isRelease(error: unknown): boolean {
  return error instanceof RetryLaterError || error instanceof RateLimitedError || error instanceof WaitForChildrenError;
}
