import { Effect } from 'effect';
import type { Scope } from 'effect';
import { connect, createServer } from 'node:net';
import type { AddressInfo, Socket } from 'node:net';

export type SilentProxy = {
  /** The store's URL, through the proxy. */
  readonly url: string;
  /** Stops forwarding, both ways, while every socket stays open: what a client sees when packets are dropped. */
  readonly silence: () => void;
  /** Forwards again, first what was held back, as TCP does when it retransmits. */
  readonly restore: () => void;
};

/** A TCP proxy in front of the store at `url`, for tests of a store that stops answering without closing anything. */
export function silentProxy(url: string): Effect.Effect<SilentProxy, never, Scope.Scope> {
  return Effect.acquireRelease(
    Effect.promise(async () => await listen(new URL(url))),
    ({ close }) => Effect.sync(close),
  );
}

async function listen(target: URL): Promise<SilentProxy & { readonly close: () => void }> {
  const sockets = new Set<Socket>();
  let isSilent = false;

  /** Paused sockets keep what they receive, so nothing is lost while the proxy is silent. */
  function forward(from: Socket, to: Socket): void {
    sockets.add(from);
    from.on('data', (chunk) => to.write(chunk));
    from.on('error', () => {});
    from.on('close', () => {
      sockets.delete(from);
      to.destroy();
    });
    if (isSilent) {
      from.pause();
    }
  }

  const server = createServer((client) => {
    const store = connect(Number(target.port), target.hostname);
    forward(client, store);
    forward(store, client);
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const proxied = new URL(target);
  proxied.hostname = '127.0.0.1';
  proxied.port = String((server.address() as AddressInfo).port);

  return {
    url: proxied.href,
    silence: () => {
      isSilent = true;
      for (const socket of sockets) {
        socket.pause();
      }
    },
    restore: () => {
      isSilent = false;
      for (const socket of sockets) {
        socket.resume();
      }
    },
    close: () => {
      server.close();
      for (const socket of sockets) {
        socket.destroy();
      }
    },
  };
}
