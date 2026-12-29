import type { Type } from '@nestjs/common';
import { ContextIdFactory } from '@nestjs/core';
import type { DiscoveryService, MetadataScanner, ModuleRef } from '@nestjs/core';
import { marksOf } from './method-mark.util.ts';

type Wrapper = ReturnType<DiscoveryService['getProviders']>[number];
type Method = (...args: never) => unknown;

/** What the providers for one job share: one instance of each request-scoped class. */
export type JobScope = ReturnType<typeof ContextIdFactory.create>;

/** A provider that is found by its class, and how to get its instance. */
export type Supplier<T> = {
  readonly className: string;
  /** What its instances have in common, to look for methods. */
  readonly prototype: object;
  /** The one instance. Undefined for a class that is request-scoped, or depends on one that is, and for a transient one. */
  readonly instance: T | undefined;
  /** The instance for a job. */
  readonly forJob: (scope: JobScope) => Promise<T>;
};

/** A method of a provider with one of the marks that it has. */
export type MarkedMethod<Mark> = { readonly mark: Mark; readonly name: string; readonly method: Method };

/** A marked method of an instance in the app. */
export type BoundMethod<Mark> = {
  readonly mark: Mark;
  /** `Audit.onCompleted`, for the log. */
  readonly name: string;
  readonly call: (event: unknown) => unknown;
};

/** Finds providers by what their classes are decorated with, and gets instances of them. */
export class ProviderLookup {
  constructor(
    private readonly discovery: DiscoveryService,
    private readonly moduleRef: ModuleRef,
    private readonly scanner: MetadataScanner,
  ) {}

  /**
   * The providers of the app with a class that `matches`. Of several with one class there is only the first, as when two
   * modules list it.
   */
  public find<T>(matches: (target: Type) => boolean): ReadonlyArray<Supplier<T>> {
    const found = new Map<Type, Supplier<T>>();
    for (const wrapper of this.discovery.getProviders()) {
      const target = wrapper.isAlias ? undefined : classesOf(wrapper).find(matches);
      if (target !== undefined && !found.has(target)) {
        found.set(target, this.supplierOf<T>(target, wrapper));
      }
    }
    return [...found.values()];
  }

  /** The provider with this class, if any module has it. */
  public get<T>(target: Type<T>): Supplier<T> | undefined {
    return this.find<T>((candidate) => candidate === target)[0];
  }

  /** What request-scoped providers are made for: injecting `REQUEST` gives them the job. */
  public scopeOf(job: object): JobScope {
    const scope = ContextIdFactory.getByRequest(job);
    this.moduleRef.registerRequestByContextId(job, scope);
    return scope;
  }

  /** The methods of a class that are marked under `key`. */
  public methodsOf<Mark>(key: string, prototype: object): ReadonlyArray<MarkedMethod<Mark>> {
    return this.scanner.getAllMethodNames(prototype).flatMap((name) => {
      const method: unknown = Reflect.get(prototype, name);
      return typeof method === 'function'
        ? marksOf<Mark>(key, method as Method).map((mark) => ({ mark, name, method: method as Method }))
        : [];
    });
  }

  /**
   * The methods that are marked under `key`, of every instance in the app that there is only one of. Throws for one that is
   * request-scoped: nothing makes an instance of it for an event.
   */
  public markedMethods<Mark>(key: string): ReadonlyArray<BoundMethod<Mark>> {
    const instances = new Set<object>();
    for (const wrapper of [...this.discovery.getProviders(), ...this.discovery.getControllers()]) {
      const instance: unknown = wrapper.isAlias ? undefined : wrapper.instance;
      if (typeof instance !== 'object' || instance === null || instances.has(instance)) {
        continue;
      }
      if (this.methodsOf(key, prototypeOf(instance)).length > 0) {
        if (!isSingle(wrapper)) {
          throw new Error(
            `${describeClass(instance.constructor)} listens to events, so it must be a singleton: it is request-scoped or transient, or depends on what is`,
          );
        }
        instances.add(instance);
      }
    }
    return [...instances].flatMap((instance) =>
      this.methodsOf<Mark>(key, prototypeOf(instance)).map(({ mark, method, name }) => ({
        mark,
        name: `${describeClass(instance.constructor)}.${name}`,
        call: (event) => Reflect.apply(method, instance, [event]) as unknown,
      })),
    );
  }

  private supplierOf<T>(target: Type, wrapper: Wrapper): Supplier<T> {
    const { token } = wrapper;
    return {
      className: describeClass(target),
      prototype: target.prototype as object,
      instance: isSingle(wrapper) ? (wrapper.instance as T) : undefined,
      forJob: async (scope) => await this.moduleRef.resolve<T>(token as Type<T>, scope, { strict: false }),
    };
  }
}

export function prototypeOf(instance: object): object {
  return (Object.getPrototypeOf(instance) as object | null) ?? {};
}

function isSingle(wrapper: Wrapper): boolean {
  return wrapper.isDependencyTreeStatic() && !wrapper.isTransient;
}

/** The classes that a provider goes by: its token, also if another class or a stub takes its place, and its own. */
function classesOf({ inject, instance, metatype, token }: Wrapper): ReadonlyArray<Type> {
  // The `metatype` of a factory is that function.
  const own: unknown = metatype === null || inject != null ? (instance as object | undefined)?.constructor : metatype;
  return [token, own].filter((candidate): candidate is Type => typeof candidate === 'function');
}

export function describeClass(target: { readonly name: string }): string {
  return target.name === '' ? 'an unnamed class' : target.name;
}
