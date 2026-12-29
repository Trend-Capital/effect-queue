import { PgClient } from '@effect/sql-pg';
import { Deferred, Effect, Layer, Redacted } from 'effect';
import Net from 'node:net';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';

export const POSTGRES_URL = process.env['POSTGRES_URL'] ?? 'postgres://postgres:postgres@localhost:56391/postgres';

/** A pooled client. It provides both `PgClient` and the generic `SqlClient`, as the same object. */
export const POSTGRES_CLIENT = PgClient.layer({ url: Redacted.make(POSTGRES_URL) });

export const POSTGRES_BACKENDS = {
  postgres: PostgresBackend.layer().pipe(Layer.provide(POSTGRES_CLIENT)),
} as const;

/**
 * A pooled client whose connections carry `applicationName`, so a test that terminates connections can pick out
 * its own in `pg_stat_activity`.
 */
export function namedPostgresClient(applicationName: string, url = POSTGRES_URL) {
  return PgClient.layer({ url: Redacted.make(url), applicationName });
}

/**
 * A TCP proxy in front of the test server that stands for a host that freezes. Once a client sends `statement`, the
 * proxy passes nothing on, in either direction, until `thaw`, while the server still sees an open connection.
 */
export function freezingProxy(statement: string) {
  return Effect.gen(function* () {
    const target = new URL(POSTGRES_URL);
    const frozen = yield* Deferred.make<void>();
    const sockets = new Set<Net.Socket>();
    const held: Array<() => void> = [];
    let isArmed = true;
    let isFrozen = false;
    const pass = (from: Net.Socket, to: Net.Socket, onChunk: (chunk: Buffer | string) => void) => {
      const deliver = (action: () => void) => {
        if (isFrozen) {
          held.push(action);
        } else {
          action();
        }
      };
      sockets.add(from);
      from.on('data', (chunk) => {
        onChunk(chunk);
        deliver(() => to.write(chunk));
      });
      from.on('error', () => undefined);
      from.on('close', () => deliver(() => to.destroy()));
    };
    const server = Net.createServer((client) => {
      const upstream = Net.connect(Number(target.port), target.hostname);
      pass(client, upstream, (chunk) => {
        if (isArmed && chunk.includes(statement)) {
          isArmed = false;
          isFrozen = true;
          Deferred.doneUnsafe(frozen, Effect.void);
        }
      });
      pass(upstream, client, () => undefined);
    });
    yield* Effect.acquireRelease(
      Effect.callback<void>((resume) => {
        server.listen(0, '127.0.0.1', () => resume(Effect.void));
      }),
      () =>
        Effect.sync(() => {
          sockets.forEach((socket) => socket.destroy());
          server.close();
        }),
    );
    const { port } = server.address() as Net.AddressInfo;
    const url = new URL(POSTGRES_URL);
    url.hostname = '127.0.0.1';
    url.port = String(port);
    return {
      client: PgClient.layer({ url: Redacted.make(url.href) }),
      frozen: Deferred.await(frozen),
      thaw: Effect.sync(() => {
        isFrozen = false;
        held.splice(0).forEach((action) => action());
      }),
    };
  });
}
