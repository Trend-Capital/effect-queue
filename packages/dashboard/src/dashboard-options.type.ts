import type { Duration, Effect } from 'effect';
import type { DashboardAction } from './action.definition.ts';

/** What someone may see and do. What is left out is not restricted. */
export type DashboardAccess = {
  /** The actions they may take. With `[]` they can only look. */
  readonly actions?: ReadonlyArray<DashboardAction> | undefined;
  /**
   * Whether they may see a queue, and act on it. With this, nobody cancels or removes a job together with the jobs below
   * it, which can be on any queue. Anything but `true` is a no.
   */
  readonly canAccessQueue?: ((queue: string) => boolean) | undefined;
  /** Who they are. It is logged with every action. */
  readonly user?: string | undefined;
};

/**
 * - `true` lets a request do everything, and `false` nothing: it is answered with a 403.
 * - A `Response` is sent as it is: a redirect to a login, or a 401 that asks for a password.
 * - A `DashboardAccess` lets it see and do a part.
 */
export type AuthorizeResult = boolean | Response | DashboardAccess;

/** Which part of a job, or of a schedule, a value is. */
export type RedactedPart = 'payload' | 'result' | 'error' | 'progress' | 'reason' | 'stack' | 'log' | 'metadata';

/**
 * Changes a value before it is sent. `payload`, `result`, `error` and `progress` are decoded JSON, `metadata` is an object
 * of strings, and the others are texts. Return `undefined` to leave the value out.
 */
export type Redact = (
  value: unknown,
  context: { readonly queue: string; readonly part: RedactedPart; readonly name: string | undefined },
) => unknown;

export type DashboardOptions<R = never> = {
  /**
   * Decides about every request, the page included. The dashboard has no login of its own, so use the session, the token or
   * the network that the rest of your app goes by. If it fails or throws, the request is refused.
   *
   * `'allow-anyone'` leaves the dashboard open to whoever can reach it: only for a machine or a network of your own.
   */
  readonly authorize:
    | 'allow-anyone'
    | ((request: Request) => AuthorizeResult | Promise<AuthorizeResult> | Effect.Effect<AuthorizeResult, unknown, R>);
  /** Refuses every action, whatever `authorize` says. */
  readonly readOnly?: boolean | undefined;
  /**
   * What to hide in the values that are shown. A list has names of fields, at any depth and in any case, whose value is
   * shown as `[redacted]`; it does not search texts, such as logs and reasons. A function gets every value. `false` shows
   * everything. Defaults to `DEFAULT_REDACTED_FIELDS`.
   */
  readonly redact?: ReadonlyArray<string> | Redact | false | undefined;
  /**
   * The origins that the page is opened from, such as `https://ops.example.com`. Changes are only taken from these.
   * By default it is the one that the request was sent to, as the browser or the `Host` header has it. Set it if a proxy
   * changes that header and the page is served without TLS.
   */
  readonly origins?: ReadonlyArray<string> | undefined;
  /** The heading of the page. Defaults to `Queues`. */
  readonly title?: string | undefined;
  /**
   * The least time between two reads of the same thing from the store, however many browsers are open. Reads that take long
   * are made less often. Defaults to 2 seconds.
   */
  readonly refreshInterval?: Duration.Input | undefined;
};

/** Whether whoever has `access` may see a queue. Only `true` is a yes, not the promise of an async function. */
export function canSee(access: DashboardAccess, queue: string): boolean {
  return access.canAccessQueue === undefined || access.canAccessQueue(queue) === true;
}
