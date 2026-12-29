import { Data } from 'effect';

/** The most that the body of an action may take. The longest one has a reason of 1,000 characters. */
const MAX_BODY_BYTES = 64_000;

/** What the dashboard answers a request with that it does not carry out. */
export class RefusedError extends Data.TaggedError('RefusedError')<{
  readonly status: 400 | 403 | 404 | 405 | 409 | 413 | 415 | 500 | 503;
  readonly message: string;
}> {}

/**
 * The name after the last `/queue-api/` of a path, or undefined for the page. The page asks for everything relative to its own
 * address, and names of queues and jobs are never in the path. So the dashboard works under any path, whether or not what
 * it is mounted in takes that path off, and there is nothing to configure.
 */
export function apiName(pathname: string): string | undefined {
  return /(?:^|\/)queue-api\/([\w-]*)\/?$/.exec(pathname)?.[1];
}

/**
 * Why a request that changes something may have been made by another site, or undefined if it was not. A page of another
 * site can have the browser send a request with the user's cookies, but it cannot choose these headers.
 */
export function crossOriginReason(request: Request, origins: ReadonlyArray<string> | undefined): string | undefined {
  const origin = request.headers.get('origin');
  if (origins !== undefined) {
    return origin !== null && origins.includes(origin)
      ? undefined
      : `the origin ${origin ?? '(none)'} is not one of the dashboard's origins`;
  }
  // Browsers send this one over TLS and to localhost, and it holds whatever a proxy does to the Host.
  const site = request.headers.get('sec-fetch-site');
  if (site !== null) {
    return site === 'same-origin' ? undefined : 'the request comes from another site';
  }
  if (origin === null) {
    return 'the request has no Origin header';
  }
  const host = request.headers.get('host') ?? new URL(request.url).host;
  return hostOf(origin) === host.toLowerCase()
    ? undefined
    : `the request comes from ${origin} and not from ${host}; if a proxy changes the Host header, set \`origins\``;
}

function hostOf(origin: string): string | undefined {
  return URL.canParse(origin) ? new URL(origin).host : undefined;
}

/** Reads a JSON body, and no more of it than an action can take. */
export async function readJson(request: Request): Promise<unknown> {
  if (request.headers.get('content-type')?.split(';')[0]?.trim().toLowerCase() !== 'application/json') {
    throw new RefusedError({ status: 415, message: 'the body must be application/json' });
  }
  const decoder = new TextDecoder();
  let text = '';
  let bytes = 0;
  const reader = request.body?.getReader();
  for (let part = await reader?.read(); part?.done === false; part = await reader?.read()) {
    const chunk = part.value as Uint8Array;
    bytes += chunk.byteLength;
    if (bytes > MAX_BODY_BYTES) {
      await reader?.cancel();
      throw new RefusedError({ status: 413, message: `the body must be at most ${MAX_BODY_BYTES} bytes` });
    }
    text += decoder.decode(chunk, { stream: true });
  }
  try {
    return JSON.parse(text + decoder.decode()) as unknown;
  } catch {
    throw new RefusedError({ status: 400, message: 'the body must be JSON' });
  }
}

/** Reads the query of a request, and refuses what does not fit. */
export type Query = ReturnType<typeof queryOf>;

export function queryOf(params: URLSearchParams) {
  const text = (name: string): string | undefined => params.get(name) ?? undefined;
  const refuse = (message: string) => new RefusedError({ status: 400, message });
  return {
    text,
    required: (name: string): string => {
      const value = text(name);
      if (value === undefined || value === '') {
        throw refuse(`${name} is missing`);
      }
      return value;
    },
    /** An integer from 0 up to `max`. A larger one becomes `max`. */
    integer: <A extends number | undefined>(name: string, fallback: A, max: number): number | A => {
      const value = text(name);
      if (value === undefined || value === '') {
        return fallback;
      }
      if (!/^\d{1,16}$/.test(value)) {
        throw refuse(`${name} must be a whole number`);
      }
      return Math.min(max, Number(value));
    },
    oneOf: <A extends string>(name: string, values: ReadonlyArray<A>): A | undefined => {
      const value = text(name);
      const found = values.find((each) => each === value);
      if (value !== undefined && value !== '' && found === undefined) {
        throw refuse(`${name} must be one of ${values.join(', ')}`);
      }
      return found;
    },
  };
}
