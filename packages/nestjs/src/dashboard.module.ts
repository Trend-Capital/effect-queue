import { All, Controller, Inject, Module, Req, Res, SetMetadata, UseGuards, VERSION_NEUTRAL } from '@nestjs/common';
import type { CanActivate, DynamicModule, ModuleMetadata, Provider, Type } from '@nestjs/common';
import { HttpAdapterHost } from '@nestjs/core';
import type { AbstractHttpAdapter } from '@nestjs/core';
import { QueueBackend, QueueStore } from '@trendcapital/effect-queue';
import { Dashboard } from '@trendcapital/effect-queue-dashboard';
import type { AuthorizeResult, DashboardHandler, DashboardOptions } from '@trendcapital/effect-queue-dashboard';
import { toNodeHandler } from '@trendcapital/effect-queue-dashboard/node';
import { Effect } from 'effect';
import type { IncomingMessage, ServerResponse } from 'node:http';
import type { Factory } from './module-options.type.ts';
import { EffectQueueCoreModule } from './queue-core.module.ts';
import { QueueRuntime } from './queue-runtime.service.ts';
import { describeStore, storeNameOf } from './token.util.ts';

const DEFAULT_PATH = 'queues';

/** What `@nestjs/swagger` leaves a controller out of its document for. */
const SWAGGER_EXCLUDE = 'swagger/apiExcludeController';

export type DashboardModuleOptions<NativeRequest = IncomingMessage> = Omit<DashboardOptions, 'authorize'> & {
  /**
   * What whoever got past the `guards` may see and do: see `DashboardOptions.authorize`. `request` is that of Express or
   * Fastify, with what guards and middleware put there, such as `request.user`. By default they may do everything.
   *
   * It is required without `guards`. `'allow-anyone'` leaves the dashboard open to whoever can reach it.
   */
  readonly authorize?:
    | 'allow-anyone'
    | ((request: NativeRequest) => AuthorizeResult | Promise<AuthorizeResult>)
    | undefined;
};

type DashboardRoute = {
  /** Where it is, after the global prefix of the app. Defaults to `queues`. */
  readonly path?: string | undefined;
  /** Guards for all of it, as in `@UseGuards(...)`. Those that are global apply as well. */
  readonly guards?: ReadonlyArray<Type<CanActivate> | CanActivate> | undefined;
  /** Modules that export what the guards inject. */
  readonly imports?: ModuleMetadata['imports'] | undefined;
  /** The store that it shows. The default one unless it says otherwise. */
  readonly store?: QueueStore.QueueStore<unknown> | undefined;
};

/**
 * The web page of `@trendcapital/effect-queue-dashboard` at a path of the app, on Express or Fastify. It uses the connection of the app and is
 * a controller like any other, so guards decide who gets there.
 */
export class DashboardModule {
  /** Throws without `guards` or `authorize`, so that no dashboard is open by mistake. Import it once for each store. */
  public static forRoot<NativeRequest = IncomingMessage>({
    guards,
    imports,
    path,
    store,
    ...options
  }: DashboardRoute & DashboardModuleOptions<NativeRequest>): DynamicModule {
    requireDecision(guards, options.authorize);
    return DashboardModule.forRootAsync({
      guards,
      path,
      store,
      ...(imports && { imports }),
      useFactory: () => options,
    });
  }

  /** `forRoot` with options from a factory. The path, the guards and the store are fixed. */
  public static forRootAsync<NativeRequest = IncomingMessage>({
    guards = [],
    imports = [],
    inject = [],
    path = DEFAULT_PATH,
    store,
    useFactory,
  }: Omit<DashboardRoute, 'imports'> & Factory<DashboardModuleOptions<NativeRequest>>): DynamicModule {
    // Copied: these are the ones that decide, whatever becomes of the array.
    const decidingGuards = [...guards];
    requireNames(decidingGuards);
    const optionsToken = `DashboardModule.forRoot({ path: '${path}' }) options`;
    const controller = makeController(path, decidingGuards);
    const host: Provider = {
      provide: DashboardHost,
      inject: [QueueRuntime, optionsToken, HttpAdapterHost, describeStore(storeNameOf({ store }))],
      useFactory: async (
        runtime: QueueRuntime,
        options: DashboardModuleOptions<object>,
        { httpAdapter }: HttpAdapterHost,
      ) =>
        await runtime.startUp(async () => {
          routeAll(controller, httpAdapter);
          requireDecision(decidingGuards, options.authorize);
          const requests = new WeakMap<Request, object>();
          const { authorize = () => true } = options;
          const made = Dashboard.make({
            ...options,
            authorize:
              authorize === 'allow-anyone'
                ? authorize
                : async (request) => {
                    const native = requests.get(request);
                    return native !== undefined && (await authorize(native));
                  },
          });
          const { value: dashboard } = await runtime.open(
            Effect.provideServiceEffect(
              made,
              QueueBackend,
              Effect.service(QueueStore.storeOf<QueueBackend>({ store: store as never })),
            ),
          );
          return new DashboardHost(dashboard, requests);
        }),
    };
    return {
      module: DashboardModule,
      imports: [...imports, EffectQueueCoreModule],
      providers: [{ provide: optionsToken, inject, useFactory }, host],
      controllers: [controller],
    };
  }
}
Module({})(DashboardModule);

type FastifyParts = { readonly raw: IncomingMessage; readonly body?: unknown };
type FastifyReply = {
  readonly raw: ServerResponse;
  readonly hijack: () => void;
  readonly getHeaders: () => Record<string, number | string | Array<string> | undefined>;
};

/** Passes requests of Express and Fastify on to the dashboard. */
class DashboardHost {
  constructor(
    private readonly dashboard: DashboardHandler,
    /** What each request of the web was made from, for `authorize`. */
    private readonly requests: WeakMap<Request, object>,
  ) {}

  public handle(request: IncomingMessage | FastifyParts, response: ServerResponse | FastifyReply): void {
    const answer = toNodeHandler(async (webRequest) => {
      this.requests.set(webRequest, request);
      return await this.dashboard.fetch(webRequest);
    });
    if (!('raw' in request) || !('raw' in response)) {
      answer(request as IncomingMessage, response as ServerResponse);
      return;
    }
    // Fastify has read the body, and keeps the headers that its plugins set until it answers, which it will not.
    response.hijack();
    for (const [name, value] of Object.entries(response.getHeaders())) {
      if (value !== undefined) {
        response.raw.setHeader(name, value);
      }
    }
    answer(Object.assign(request.raw, { body: request.body }), response.raw);
  }
}

/** A controller of its own for each dashboard, since a class has one path. */
function makeController(path: string, guards: ReadonlyArray<Type<CanActivate> | CanActivate>): Type {
  class DashboardController {
    constructor(private readonly host: DashboardHost) {}

    public handle(request: IncomingMessage, response: ServerResponse): void {
      this.host.handle(request, response);
    }
  }
  const { prototype } = DashboardController;
  Controller({ path, version: VERSION_NEUTRAL })(DashboardController);
  UseGuards(...guards)(DashboardController);
  SetMetadata(SWAGGER_EXCLUDE, [true])(DashboardController);
  Inject(DashboardHost)(DashboardController, undefined, 0);
  Req()(prototype, 'handle', 0);
  Res()(prototype, 'handle', 1);
  return DashboardController;
}

/** Routes everything under its path to a controller. How that is written differs, and Nest does not read it before it starts. */
function routeAll({ prototype }: Type, adapter: AbstractHttpAdapter | undefined): void {
  const everything = adapter?.getType() === 'fastify' ? '*' : '{*path}';
  const method: PropertyDescriptor = Object.getOwnPropertyDescriptor(prototype, 'handle') ?? {};
  All(['', everything])(prototype as object, 'handle', method);
}

/** Early versions of Nest 11 and 12 leave out a guard whose class has no name, as in `guards: [class { ... }]`, without a word. */
function requireNames(guards: NonNullable<DashboardRoute['guards']>): void {
  if (guards.some((guard) => typeof guard === 'function' && guard.name === '')) {
    throw new TypeError('DashboardModule: give the class of the guard a name, as Nest does not use it otherwise');
  }
}

function requireDecision(guards: DashboardRoute['guards'] = [], authorize: unknown): void {
  if (guards.length === 0 && authorize === undefined) {
    throw new TypeError(
      "DashboardModule: say who may see it, with `guards` or `authorize`, or let everyone in with authorize: 'allow-anyone'",
    );
  }
}
