import { Effect } from 'effect';
import type { Scope } from 'effect';
import { connect, createServer } from 'node:net';
import type { AddressInfo, Socket } from 'node:net';

export type CutProxy = {
  /** The store's URL, through the proxy. */
  readonly url: string;
  /** Drops every connection, and any new one, until `restore`. */
  readonly cut: () => void;
  readonly restore: () => void;
  /** Makes the connections that are open now go silent for good without closing them, or only the one opened last. */
  readonly freeze: (which: 'all' | 'last') => void;
  /** How many connections are open. */
  readonly count: () => number;
};

/** A TCP proxy in front of the store at `url`, for tests of a process that loses its connections. */
export function cutProxy(url: string): Effect.Effect<CutProxy, never, Scope.Scope> {
  return Effect.acquireRelease(
    Effect.promise(async () => await listen(new URL(url))),
    ({ close }) => Effect.sync(close),
  );
}

async function listen(target: URL): Promise<CutProxy & { readonly close: () => void }> {
  const clients = new Map<Socket, Socket>();
  let isCut = false;
  const server = createServer((client) => {
    client.on('error', () => client.destroy());
    if (isCut) {
      client.destroy();
      return;
    }
    const store = connect(Number(target.port), target.hostname);
    clients.set(client, store);
    client.pipe(store);
    store.pipe(client);
    store.on('error', () => client.destroy());
    store.on('close', () => client.destroy());
    client.on('close', () => {
      clients.delete(client);
      store.destroy();
    });
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const proxied = new URL(target);
  proxied.hostname = '127.0.0.1';
  proxied.port = String((server.address() as AddressInfo).port);

  function dropAll(): void {
    for (const client of clients.keys()) {
      client.destroy();
    }
  }

  return {
    url: proxied.href,
    cut: () => {
      isCut = true;
      dropAll();
    },
    restore: () => {
      isCut = false;
    },
    freeze: (which) => {
      for (const [client, store] of [...clients].slice(which === 'last' ? -1 : 0)) {
        client.unpipe(store);
        store.unpipe(client);
        client.resume();
        store.resume();
      }
    },
    count: () => clients.size,
    close: () => {
      server.close();
      dropAll();
    },
  };
}
