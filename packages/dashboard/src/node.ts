// `@trendcapital/effect-queue-dashboard/node`: the dashboard in a server that hands out Node's requests and responses, such as
// `node:http`, Express, Connect and NestJS.
import type { IncomingMessage, ServerResponse } from 'node:http';
import { errorResponse } from './response.util.ts';

/** The most that is read of a body, which the dashboard then refuses. */
const MAX_BODY_BYTES = 100_000;

/**
 * Turns a web handler into one of Node's: `http.createServer(toNodeHandler(dashboard.fetch))`, or
 * `app.use('/queues', toNodeHandler(dashboard.fetch))`. A body that Express or NestJS has parsed already is taken as it is.
 */
export function toNodeHandler(
  fetch: (request: Request) => Promise<Response>,
): (incoming: IncomingMessage, outgoing: ServerResponse) => void {
  return (incoming, outgoing) => {
    answer(fetch, incoming, outgoing).catch(() => {
      if (!outgoing.headersSent) {
        outgoing.statusCode = 500;
      }
      outgoing.end();
    });
  };
}

async function answer(
  fetch: (request: Request) => Promise<Response>,
  incoming: IncomingMessage,
  outgoing: ServerResponse,
): Promise<void> {
  const request = await toRequest(incoming);
  const response = request === undefined ? errorResponse(400, 'this is not a request') : await fetch(request);
  outgoing.statusCode = response.status;
  for (const [name, value] of response.headers) {
    if (name !== 'set-cookie') {
      outgoing.setHeader(name, value);
    }
  }
  const cookies = response.headers.getSetCookie();
  if (cookies.length > 0) {
    outgoing.setHeader('set-cookie', cookies);
  }
  outgoing.end(Buffer.from(await response.arrayBuffer()));
}

async function toRequest(incoming: IncomingMessage): Promise<Request | undefined> {
  const { method = 'GET' } = incoming;
  // A path of `//example.com` would be taken for a host.
  const path = (incoming.url ?? '/').replace(/^\/*/, '/');
  const isEncrypted = Reflect.get(incoming.socket, 'encrypted') === true;
  const url = `${isEncrypted ? 'https' : 'http'}://${incoming.headers.host ?? 'localhost'}${path}`;
  const headers = new Headers();
  for (const [name, value] of Object.entries(incoming.headers)) {
    for (const item of Array.isArray(value) ? value : [value ?? '']) {
      headers.append(name, item);
    }
  }
  if (!URL.canParse(url)) {
    return undefined;
  }
  return method === 'GET' || method === 'HEAD'
    ? new Request(url, { method, headers })
    : new Request(url, { method, headers, body: await bodyOf(incoming) });
}

async function bodyOf(incoming: IncomingMessage): Promise<string | Uint8Array<ArrayBuffer>> {
  const parsed: unknown = Reflect.get(incoming, 'body');
  if (incoming.readableEnded && parsed !== undefined) {
    return typeof parsed === 'string' ? parsed : JSON.stringify(parsed);
  }
  const chunks: Array<Uint8Array> = [];
  let bytes = 0;
  for await (const chunk of incoming as AsyncIterable<Uint8Array>) {
    chunks.push(chunk);
    bytes += chunk.byteLength;
    if (bytes > MAX_BODY_BYTES) {
      break;
    }
  }
  return new Uint8Array(Buffer.concat(chunks));
}
