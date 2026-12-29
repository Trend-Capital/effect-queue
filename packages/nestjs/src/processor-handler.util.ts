import type { Type } from '@nestjs/common';
import type { GroupHandler, GroupJobContext } from '@trendcapital/effect-queue';
import { Effect } from 'effect';
import type { AnyJobType, AnyProcessor, JobProcessor, JobWrapper, ProcessorJob } from './job-processor.type.ts';
import { processedType } from './processor.decorator.ts';
import { describeClass } from './provider-lookup.service.ts';
import type { JobScope, ProviderLookup, Supplier } from './provider-lookup.service.ts';
import type { QueueRuntime } from './queue-runtime.service.ts';
import { WORKER_EVENT_KEY } from './worker-event.decorator.ts';

/** Which providers of an app process jobs. */
export type ProcessorChoice = {
  /**
   * The `@Processor` classes to use. By default those that the modules of the app provide for the job types of the group, so it
   * is only for an app that has several for one type.
   */
  readonly processors?: ReadonlyArray<Type<AnyProcessor>> | undefined;
  /** An injectable class that wraps every job. It must be a provider of some module of the app. */
  readonly around?: Type<JobWrapper> | undefined;
};

/** One run of a job. */
export type Run = {
  /** The processor, and the wrapper if there is one. */
  readonly instances: ReadonlyArray<object>;
  readonly job: ProcessorJob<AnyJobType>;
  result: unknown;
};

export type AnyHandler = GroupHandler<AnyJobType, unknown, never, never>;

type AnySupplier = Supplier<JobProcessor<AnyJobType>>;

/** Handlers for job types that are done by the `@Processor` classes of an app. */
export class ProcessorHandlers {
  private readonly wrapper: Supplier<JobWrapper> | undefined;
  private readonly found: ReadonlyMap<string, AnySupplier>;
  /** The runs that are under way, by the record of their job. */
  private readonly runs = new WeakMap<object, Run>();

  /** Throws if a class that is asked for cannot be used, or if there are two for a type. `label` begins its messages. */
  constructor(
    private readonly label: string,
    private readonly types: ReadonlyArray<AnyJobType>,
    { around, processors }: ProcessorChoice,
    private readonly host: { readonly runtime: QueueRuntime; readonly providers: ProviderLookup },
    private readonly onStart: (run: Run) => void = () => {},
  ) {
    this.wrapper = around === undefined ? undefined : this.supplierOf(around);
    this.found = processors === undefined ? this.find() : this.take(processors);
  }

  /** The run of a job that is under way or was just settled. */
  public runOf(record: object): Run | undefined {
    return this.runs.get(record);
  }

  /** The handler for a type. Throws if there is no processor for it. */
  public handlerOf({ name }: AnyJobType): AnyHandler {
    const processor = this.found.get(name);
    if (processor === undefined) {
      throw new Error(
        `${this.label}: no processor for ${name}. Decorate a class with @Processor and this job type, and list it in the \`providers\` of a module`,
      );
    }
    const { providers } = this.host;
    const { wrapper } = this;
    const isPerJob = processor.instance === undefined || (wrapper !== undefined && wrapper.instance === undefined);
    return {
      handler: (context) =>
        // The job fails with exactly what the processor threw, which `backoff` is then given.
        // oxlint-disable-next-line effecttsgo/unknown-in-effect-catch
        Effect.tryPromise({
          try: async (signal) => {
            const job = this.toProcessorJob(context, signal);
            const scope = isPerJob ? providers.scopeOf(job) : undefined;
            const own = await instanceOf(processor, scope);
            const outer = wrapper && (await instanceOf(wrapper, scope));
            const run: Run = { instances: outer === undefined ? [own] : [own, outer], job, result: undefined };
            this.runs.set(context.record, run);
            this.onStart(run);
            const next = async () => await own.process(job);
            run.result = await (outer === undefined ? next() : outer.around(job, next));
            return run.result;
          },
          catch: (error) => error,
        }),
      backoff: (context, error) => {
        const run = this.runs.get(context.record);
        const own = (processor.instance ?? run?.instances[0]) as JobProcessor<AnyJobType> | undefined;
        return own?.backoff?.(run?.job ?? this.toProcessorJob(context, AbortSignal.abort()), error);
      },
    };
  }

  /** What the processors and the wrapper have that only works where the worker is, for a message: `Resizer.backoff`. */
  public get workerMethods(): ReadonlyArray<string> {
    return [this.wrapper, ...this.found.values()].flatMap((supplier) => {
      if (supplier === undefined) {
        return [];
      }
      const { className, prototype } = supplier;
      const marked = this.host.providers.methodsOf(WORKER_EVENT_KEY, prototype).map(({ name }) => name);
      return ['backoff' in prototype ? 'backoff' : [], marked].flat().map((name) => `${className}.${name}`);
    });
  }

  /** The processors that the app provides for the types, by the name of the type. */
  private find(): ReadonlyMap<string, AnySupplier> {
    const found = new Map<string, AnySupplier>();
    for (const type of this.types) {
      const [first, second] = this.host.providers.find<JobProcessor<AnyJobType>>(
        (target) => processedType(target) === type,
      );
      if (first !== undefined && second !== undefined) {
        throw new Error(
          `${this.label}: the app provides both ${first.className} and ${second.className} for ${type.name}. Choose with the option \`processors\``,
        );
      }
      if (first !== undefined) {
        found.set(type.name, first);
      }
    }
    return found;
  }

  private take(processors: ReadonlyArray<Type<AnyProcessor>>): ReadonlyMap<string, AnySupplier> {
    const found = new Map<string, AnySupplier>();
    for (const target of processors) {
      const type = processedType(target);
      const className = describeClass(target);
      if (type === undefined) {
        throw new Error(`${this.label}: ${className} has no @Processor decorator`);
      }
      if (!this.types.includes(type)) {
        throw new Error(`${this.label}: ${className} is for ${type.name}, which is not a job type of the group`);
      }
      if (found.has(type.name)) {
        throw new Error(`${this.label}: ${className} is a second processor for ${type.name}`);
      }
      // The group hands each processor only the jobs of its own type.
      found.set(type.name, this.supplierOf(target as Type<JobProcessor<AnyJobType>>));
    }
    return found;
  }

  private supplierOf<Injectable>(target: Type<Injectable>): Supplier<Injectable> {
    const supplier = this.host.providers.get(target);
    if (supplier === undefined) {
      throw new Error(`${this.label}: ${describeClass(target)} is not in the \`providers\` of any module of the app`);
    }
    return supplier;
  }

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
}

async function instanceOf<Injectable>(
  supplier: Supplier<Injectable>,
  scope: JobScope | undefined,
): Promise<Injectable> {
  if (supplier.instance !== undefined || scope === undefined) {
    return supplier.instance as Injectable;
  }
  return await supplier.forJob(scope);
}
