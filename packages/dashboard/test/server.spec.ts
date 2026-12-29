import { BunHttpServer } from '@effect/platform-bun';
import { afterAll, beforeAll, describe, expect, it } from '@effect/vitest';
import { JobQueue, MemoryBackend } from '@trendcapital/effect-queue';
import { Context, Effect, Layer, ManagedRuntime, References, Schema } from 'effect';
import { HttpRouter, HttpServer } from 'effect/http';
import { Hono } from 'hono';
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import type { ActionResponse, OverviewResponse } from '../src/api.type.ts';
import { Dashboard } from '../src/index.ts';
import type { OpenDashboard } from '../src/index.ts';
import { toNodeHandler } from '../src/node.ts';

type Running = { readonly url: string; readonly stop: () => Promise<void> };
type Start = () => Promise<Running>;

const Mail = JobQueue.define({ name: 'mail', payload: Schema.String });
const Store = Layer.effectDiscard(Mail.dispatch('hello').pipe(Effect.orDie)).pipe(
  Layer.provideMerge(MemoryBackend.layer),
);
const Quiet = Layer.succeed(References.MinimumLogLevel, 'None');

const open = async (): Promise<OpenDashboard> =>
  await Dashboard.open(Layer.merge(Store, Quiet), {
    authorize: (request) => request.headers.get('cookie') === 'session=ann',
  });

function node(listener: (dashboard: OpenDashboard) => http.RequestListener): Start {
  return async () => {
    const dashboard = await open();
    const server = http.createServer(listener(dashboard));
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    return {
      url: `http://127.0.0.1:${(server.address() as AddressInfo).port}/ops/queues`,
      stop: async () => {
        await new Promise((resolve) => server.close(resolve));
        await dashboard.close();
      },
    };
  };
}

/** What Express does with a router: it takes off the path, and a body parser before it reads the body. */
function likeExpress(handler: http.RequestListener): http.RequestListener {
  return (incoming, outgoing) => {
    const chunks: Array<Uint8Array> = [];
    incoming.on('data', (chunk: Uint8Array) => chunks.push(chunk));
    incoming.on('end', () => {
      const text = Buffer.concat(chunks).toString();
      const url = (incoming.url ?? '').replace(/^\/ops\/queues/, '') || '/';
      setImmediate(() =>
        handler(Object.assign(incoming, { url, body: text === '' ? {} : (JSON.parse(text) as unknown) }), outgoing),
      );
    });
  };
}

class Sessions extends Context.Service<Sessions, { readonly current: string }>()('test/Sessions') {}

const SERVERS: Readonly<Record<string, Start>> = {
  'Bun.serve': async () => {
    const dashboard = await open();
    const server = Bun.serve({
      port: 0,
      routes: { '/ops/queues': dashboard.fetch, '/ops/queues/*': dashboard.fetch },
      fetch: () => new Response('the app', { status: 404 }),
    });
    return {
      url: `http://localhost:${server.port}/ops/queues`,
      stop: async () => {
        await server.stop(true);
        await dashboard.close();
      },
    };
  },
  'node:http': node((dashboard) => toNodeHandler(dashboard.fetch)),
  'a router that takes off the path and parses the body': node((dashboard) =>
    likeExpress(toNodeHandler(dashboard.fetch)),
  ),
  Hono: async () => {
    const dashboard = await open();
    const app = new Hono();
    app.all('/ops/queues/*', async (context) => await dashboard.fetch(context.req.raw));
    const server = Bun.serve({ port: 0, fetch: app.fetch });
    return {
      url: `http://localhost:${server.port}/ops/queues`,
      stop: async () => {
        await server.stop(true);
        await dashboard.close();
      },
    };
  },
  'an Effect HttpRouter': async () => {
    const Routes = Dashboard.layer({
      path: '/ops/queues',
      authorize: (request) => Effect.map(Sessions, ({ current }) => request.headers.get('cookie') === current),
    });
    const App = HttpRouter.serve(Routes, { disableLogger: true, disableListenLog: true }).pipe(
      Layer.provide(Layer.succeed(Sessions, { current: 'session=ann' })),
      Layer.provideMerge(BunHttpServer.layer({ port: 0, gracefulShutdownTimeout: 100 })),
      Layer.provide(Store),
      Layer.provideMerge(Quiet),
    );
    const runtime = ManagedRuntime.make(App);
    const address = await runtime.runPromise(HttpServer.addressFormattedWith(Effect.succeed));
    const url = new URL(address);
    return { url: `http://localhost:${url.port}/ops/queues`, stop: async () => await runtime.dispose() };
  },
};

const COOKIE = { cookie: 'session=ann' };

for (const [name, start] of Object.entries(SERVERS)) {
  describe(`the dashboard in ${name}`, () => {
    let running: Running;
    beforeAll(async () => {
      running = await start();
    });
    afterAll(async () => {
      await running.stop();
    });

    const act = async (body: object, headers: Record<string, string>) =>
      await fetch(`${running.url}/queue-api/action`, {
        method: 'POST',
        headers: { ...COOKIE, 'content-type': 'application/json', ...headers },
        body: JSON.stringify(body),
      });

    it('serves the page, with or without a slash at the end', async () => {
      for (const path of ['', '/']) {
        const response = await fetch(`${running.url}${path}`, { headers: COOKIE });
        expect(response.status).toBe(200);
        expect(response.headers.get('content-type')).toBe('text/html; charset=utf-8');
        expect(response.headers.get('content-security-policy')).toContain("default-src 'none'");
        expect(await response.text()).toMatch(/^<!doctype html>.*<\/html>$/s);
      }
      const head = await fetch(running.url, { headers: COOKIE, method: 'HEAD' });
      expect([head.status, await head.text()]).toEqual([200, '']);
    });

    it('asks `authorize` with what the browser sent', async () => {
      expect((await fetch(running.url)).status).toBe(403);
      expect((await fetch(`${running.url}/queue-api/overview`)).status).toBe(403);
    });

    it('answers the API', async () => {
      const response = await fetch(`${running.url}/queue-api/overview?filter=ma`, { headers: COOKIE });
      const { queues } = (await response.json()) as OverviewResponse;
      expect(queues).toMatchObject([{ name: 'mail', counts: { waiting: 1 } }]);
      expect((await fetch(`${running.url}/queue-api/nope`, { headers: COOKIE })).status).toBe(404);
    });

    it('takes a change from its own page, and from no other', async () => {
      const pause = { action: 'pause', queue: 'mail' };
      expect((await act(pause, { origin: 'http://evil.example' })).status).toBe(403);
      expect((await act(pause, {})).status).toBe(403);
      const answer = await act(pause, { origin: new URL(running.url).origin });
      expect((await answer.json()) as ActionResponse).toEqual({ result: 'done' });
      const big = await act({ ...pause, reason: 'x'.repeat(200_000) }, { origin: new URL(running.url).origin });
      expect(big.status).toBe(413);
    });
  });
}

describe('opening a dashboard', () => {
  it('fails if the store does', async () => {
    const store = Layer.effectDiscard(Effect.fail(new Error('no store'))).pipe(Layer.provideMerge(MemoryBackend.layer));
    await expect(Dashboard.open(store, { authorize: 'allow-anyone' })).rejects.toThrow('no store');
  });

  it('fails without `authorize`, before it connects', async () => {
    let isConnected = false;
    const store = Layer.effectDiscard(
      Effect.sync(() => {
        isConnected = true;
      }),
    ).pipe(Layer.provideMerge(MemoryBackend.layer));
    await expect(Dashboard.open(store, {} as Parameters<typeof Dashboard.open>[1])).rejects.toThrow(TypeError);
    expect(isConnected).toBe(false);
  });
});
