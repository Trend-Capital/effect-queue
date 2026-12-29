import { QueueBackend, QueueBackendError } from '@trendcapital/effect-queue';
import { Cause, Duration, Effect, Exit, Layer, ManagedRuntime, Scope } from 'effect';
import { HttpEffect, HttpRouter } from 'effect/http';
import { makeAct, mistakeIn } from './action.api.ts';
import type { Act } from './action.api.ts';
import type { DashboardAccess, DashboardOptions } from './dashboard-options.type.ts';
import { PAGE } from './page.asset.ts';
import { READS } from './read.api.ts';
import { makeRedact } from './redaction.util.ts';
import { apiName, crossOriginReason, queryOf, readJson, RefusedError } from './request.util.ts';
import { errorResponse, jsonResponse, pageResponse } from './response.util.ts';
import { makeSharedReads } from './shared-read.util.ts';
import type { SharedReads } from './shared-read.util.ts';

const DEFAULT_REFRESH: Duration.Input = '2 seconds';
const MIN_REFRESH_MS = 250;
/** A store that is down fails every read. It is logged this often. */
const LOG_INTERVAL_MS = 30_000;

export type Dashboard = {
  /** Answers a request to the dashboard, under any path. It never rejects. */
  readonly fetch: (request: Request) => Promise<Response>;
};

export type OpenDashboard = Dashboard & {
  /** Ends what is still going and closes the connection to the store. */
  readonly close: () => Promise<void>;
};

/**
 * A dashboard of every queue in the store, as a web handler. It lives as long as the scope, and reads the store only while
 * somebody looks.
 *
 * Throws a TypeError without an `authorize`, so that no dashboard is open by mistake.
 */
export function make<R = never>(
  options: DashboardOptions<R>,
): Effect.Effect<Dashboard, never, QueueBackend | R | Scope.Scope> {
  const { authorize, origins, readOnly = false, redact, refreshInterval = DEFAULT_REFRESH, title = 'Queues' } = options;
  // Untyped code can leave it out, and must not get an open dashboard for it.
  if (typeof authorize !== 'function' && (authorize as unknown) !== 'allow-anyone') {
    throw new TypeError(
      "Dashboard: `authorize` must be a function that decides about each request, or 'allow-anyone' to let everyone in",
    );
  }
  const refreshMs = Math.max(MIN_REFRESH_MS, Duration.toMillis(refreshInterval));
  const shared = { origins, readOnly, redact: makeRedact(redact), refreshMs, title };

  return Effect.gen(function* () {
    const context = yield* Effect.context<QueueBackend | R>();
    const backend = yield* QueueBackend;
    const reads = yield* makeSharedReads(refreshMs);
    const act = yield* makeAct;
    const logFailure = makeFailureLog();

    const handle = (request: Request) =>
      Effect.gen(function* () {
        const access = yield* accessOf(request, authorize);
        if (access instanceof Response) {
          return access;
        }
        const { pathname, searchParams } = new URL(request.url);
        const name = apiName(pathname);
        if (name === 'action') {
          return yield* answerAction(request, access, { ...shared, act, backend, reads });
        }
        if (request.method !== 'GET' && request.method !== 'HEAD') {
          return yield* new RefusedError({ status: 405, message: 'only GET is allowed here' });
        }
        if (name === undefined) {
          return pageResponse(PAGE, request);
        }
        const read = Object.hasOwn(READS, name) ? READS[name] : undefined;
        if (read === undefined) {
          return yield* new RefusedError({ status: 404, message: 'there is nothing here' });
        }
        return yield* read({
          ...shared,
          access: readOnly ? { ...access, actions: [] } : access,
          backend,
          reads,
          query: queryOf(searchParams),
          parameters: searchParams,
        });
      });

    const fetch = async (request: Request) =>
      await Effect.runPromiseWith(context)(
        Effect.catchCause(handle(request), (cause) => {
          const error = Cause.squash(cause);
          if (error instanceof RefusedError) {
            return Effect.succeed(errorResponse(error.status, error.message));
          }
          const mistake = mistakeIn(error);
          if (mistake !== undefined) {
            return Effect.succeed(errorResponse(400, mistake));
          }
          const isStore = error instanceof QueueBackendError;
          // The cause stays in the log: it can have addresses, queries and data in it.
          const message = isStore ? error.message : 'the dashboard failed; its log says why';
          return Effect.as(logFailure(cause), errorResponse(isStore ? 503 : 500, message));
        }),
      );
    return { fetch };
  });
}

/**
 * The dashboard as routes of an Effect `HttpRouter`, under `path`. `authorize` can use the services of the layer.
 *
 * ```ts
 * const Routes = Dashboard.layer({ path: '/queues', authorize: isAdmin });
 * ```
 */
export function layer<R = never>(
  options: DashboardOptions<R> & { readonly path: `/${string}` },
): Layer.Layer<never, never, HttpRouter.HttpRouter | QueueBackend | R> {
  const path = options.path.replace(/\/+$/, '');
  const made = make(options);
  return Layer.unwrap(
    Effect.map(made, ({ fetch }) => {
      const handler = Effect.orDie(HttpEffect.fromWebHandler(fetch));
      return Layer.mergeAll(
        HttpRouter.add('*', path === '' ? '/' : (path as `/${string}`), handler),
        HttpRouter.add('*', `${path}/*` as `/${string}`, handler),
      );
    }),
  );
}

/**
 * The dashboard for an app that does not run on Effect. It connects to the store, and rejects if it cannot.
 *
 * ```ts
 * const dashboard = await Dashboard.open(Store, { authorize: (request) => isAdmin(request) });
 * Bun.serve({ routes: { '/queues/*': dashboard.fetch } });
 * ```
 */
export async function open(
  backend: Layer.Layer<QueueBackend, unknown>,
  options: DashboardOptions,
): Promise<OpenDashboard> {
  const made = make(options);
  const runtime = ManagedRuntime.make(backend);
  const scope = Scope.makeUnsafe();
  const close = async () => {
    await Effect.runPromise(Scope.close(scope, Exit.void));
    await runtime.dispose();
  };
  try {
    const { fetch } = await runtime.runPromise(Scope.provide(made, scope));
    return { fetch, close };
  } catch (error) {
    await close();
    throw error;
  }
}

/** Who asks, or what to answer them. It fails for one who may not see the dashboard, and if there is any doubt. */
function accessOf<R>(
  request: Request,
  authorize: DashboardOptions<R>['authorize'],
): Effect.Effect<DashboardAccess | Response, RefusedError, R> {
  if (authorize === 'allow-anyone') {
    return Effect.succeed({});
  }
  return Effect.suspend(() => {
    const result = authorize(request);
    return Effect.isEffect(result) ? result : Effect.promise(async () => await result);
  }).pipe(
    Effect.catchCause((cause) =>
      Effect.andThen(
        Effect.logError('`authorize` of the dashboard failed, so the request is refused', cause),
        Effect.fail(new RefusedError({ status: 500, message: 'the request could not be authorized' })),
      ),
    ),
    Effect.flatMap((result: unknown) => {
      if (result === true) {
        return Effect.succeed({});
      }
      // Not only `false`: a function that forgets to return lets nobody in.
      const refused = Effect.fail(new RefusedError({ status: 403, message: 'you may not see this' }));
      if (typeof result !== 'object' || result === null) {
        return refused;
      }
      return result instanceof Response || isAccess(result)
        ? Effect.succeed(result)
        : Effect.andThen(
            Effect.logWarning('`authorize` of the dashboard returned an object that is no `DashboardAccess`'),
            refused,
          );
    }),
  );
}

const ACCESS_FIELDS: { readonly [Field in keyof DashboardAccess]-?: (value: unknown) => boolean } = {
  actions: Array.isArray,
  canAccessQueue: (value) => typeof value === 'function',
  user: (value) => typeof value === 'string',
};

/**
 * Whether a value is what lets somebody in. All its fields are optional, so a session, such as `{ user: { id } }`, an
 * `Option` or a promise in a promise could pass for one.
 */
function isAccess(value: object): value is DashboardAccess {
  const prototype: unknown = Object.getPrototypeOf(value);
  return (
    (prototype === Object.prototype || prototype === null) &&
    Object.entries(value).every(
      ([field, item]) =>
        Object.hasOwn(ACCESS_FIELDS, field) &&
        (item === undefined || ACCESS_FIELDS[field as keyof DashboardAccess](item)),
    )
  );
}

function answerAction(
  request: Request,
  access: DashboardAccess,
  options: {
    readonly act: Act;
    readonly backend: QueueBackend['Service'];
    readonly reads: SharedReads;
    readonly readOnly: boolean;
    readonly origins: ReadonlyArray<string> | undefined;
  },
): Effect.Effect<Response, unknown> {
  const { act, backend, origins, readOnly, reads } = options;
  return Effect.gen(function* () {
    if (request.method !== 'POST') {
      return yield* new RefusedError({ status: 405, message: 'an action is a POST' });
    }
    const reason = crossOriginReason(request, origins);
    if (reason !== undefined) {
      return yield* new RefusedError({ status: 403, message: reason });
    }
    if (readOnly) {
      return yield* new RefusedError({ status: 403, message: 'this dashboard is read-only' });
    }
    const body = yield* Effect.tryPromise({
      try: async () => await readJson(request),
      catch: (error) =>
        error instanceof RefusedError ? error : new RefusedError({ status: 400, message: 'the body cannot be read' }),
    });
    const answer = yield* act(body, access).pipe(Effect.provideService(QueueBackend, backend));
    const { user } = access;
    yield* Effect.logInfo('An action from the dashboard', answer).pipe(
      Effect.annotateLogs({ ...(body as object), ...(user === undefined ? {} : { user }) }),
    );
    yield* reads.clear;
    return jsonResponse(answer);
  });
}

/** Logs a failure, unless it just did. */
function makeFailureLog() {
  let quietUntil = 0;
  return (cause: Cause.Cause<unknown>) =>
    Effect.suspend(() => {
      const now = Date.now();
      if (now < quietUntil) {
        return Effect.void;
      }
      quietUntil = now + LOG_INTERVAL_MS;
      return Effect.logError('The dashboard could not answer a request', cause);
    });
}
