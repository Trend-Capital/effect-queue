import { Clock, Duration, Effect, Exit, Option, Queue, Scope, Semaphore } from 'effect';
import type { SqlClient } from 'effect/sql';

/** How long a `LISTEN` may take before the connection counts as dead, and those who come later get another one. */
const LISTEN_TIMEOUT_MS = 5_000;
/** How long a notification to oneself may take. */
const TEST_TIMEOUT_MS = 2_000;
/** How long a client that hears nothing is taken to stay like that. */
const DEAF_MS = 300_000;
const DEAF_WARNING =
  'Postgres notifications do not arrive on this connection, as behind PgBouncer in transaction mode. Workers poll instead. ' +
  'Give the backend a client that connects to the server directly to have them start jobs at once.';

type Channel = Effect.Effect<Queue.Dequeue<unknown, unknown>, unknown, Scope.Scope>;

/** Listens on a channel for as long as the scope is open. Undefined if the client hears nothing, so that one has to poll. */
export type Listen = (
  channel: string,
) => Effect.Effect<Queue.Dequeue<unknown, unknown> | undefined, unknown, Scope.Scope>;

type Listenable = { readonly listen: (channel: string) => Channel };

type Shared = { readonly connection: Listenable; readonly scope: Scope.Closeable; users: number };

/** By client, so that queues, results and relays in one process share a connection, whatever layers they are in. */
const listens = new WeakMap<SqlClient.SqlClient, Listen>();

/**
 * How to listen with a client. All channels of a client are on one pooled connection, which is
 * taken with the first of them and given back with the last. One for each channel, as `PgClient.listen` has it, would let the
 * idle workers of a program with many queues take the whole pool, and then nothing could go on.
 */
export function makeListen(client: SqlClient.SqlClient): Effect.Effect<Listen> {
  return Effect.gen(function* () {
    if (!isListenable(client) || (yield* poolSizeOf(client)) < 2) {
      return () => Effect.undefined;
    }
    const listen = listens.get(client) ?? shareConnection(client);
    listens.set(client, listen);
    return listen;
  });
}

function shareConnection(client: SqlClient.SqlClient & Listenable): Listen {
  const turn = Semaphore.makeUnsafe(1);
  let current: Shared | undefined;
  let deafUntil = 0;

  const open = Effect.gen(function* () {
    const scope = yield* Scope.make();
    const connection = yield* Effect.map(client.reserve, connectionOf).pipe(
      Scope.provide(scope),
      Effect.onError((cause) => Scope.close(scope, Exit.failCause(cause))),
    );
    if (connection === undefined) {
      // There is no way to put several channels on it, so each gets one of its own, from the client.
      yield* Scope.close(scope, Exit.void);
    }
    return { connection: connection ?? client, scope, users: 1 };
  });

  const leave = (shared: Shared) =>
    Effect.suspend(() => {
      shared.users--;
      if (shared.users > 0) {
        return Effect.void;
      }
      if (current === shared) {
        current = undefined;
      }
      return Scope.close(shared.scope, Exit.void);
    });

  /** Takes part in the connection, which is opened and tested by the first. Only what may take long can be interrupted. */
  const join = Effect.uninterruptibleMask((restore) =>
    Effect.gen(function* () {
      if ((yield* Clock.currentTimeMillis) < deafUntil) {
        return undefined;
      }
      if (current !== undefined) {
        current.users++;
        return current;
      }
      const shared: Shared = yield* restore(open);
      const canHear = yield* restore(hearsItself(client, shared.connection)).pipe(Effect.onError(() => leave(shared)));
      if (canHear) {
        current = shared;
        return shared;
      }
      yield* leave(shared);
      deafUntil = (yield* Clock.currentTimeMillis) + DEAF_MS;
      yield* Effect.logWarning(DEAF_WARNING);
      return undefined;
    }),
  );

  return (channel) =>
    Effect.gen(function* () {
      const shared = yield* Effect.acquireRelease(
        turn.withPermit(join),
        (joined) => (joined === undefined ? Effect.void : leave(joined)),
        { interruptible: true },
      );
      if (shared === undefined) {
        return undefined;
      }
      return yield* shared.connection.listen(channel).pipe(
        Effect.timeout(LISTEN_TIMEOUT_MS),
        Effect.onError(() =>
          Effect.sync(() => {
            // It may be dead. Those who still have it hear of that by themselves.
            current = current === shared ? undefined : current;
          }),
        ),
      );
    });
}

/**
 * Whether what one connection notifies gets to the one that listens. Behind a pooler that gives a connection to the server
 * out for a transaction at a time, `LISTEN` works and nothing ever comes.
 */
function hearsItself(client: SqlClient.SqlClient, connection: Listenable): Effect.Effect<boolean, unknown> {
  return Effect.gen(function* () {
    const channel = `eq_test_${crypto.randomUUID()}`;
    const heard = yield* connection.listen(channel);
    const isSent = yield* client`SELECT pg_notify(${channel}, '')`.pipe(Effect.timeoutOption(TEST_TIMEOUT_MS));
    if (Option.isNone(isSent)) {
      // The rest of the pool is busy, which says nothing about this.
      return true;
    }
    return Option.isSome(yield* Queue.take(heard).pipe(Effect.timeoutOption(Duration.millis(TEST_TIMEOUT_MS))));
  }).pipe(Effect.scoped);
}

/** The connection of `PgClient` under the one that the portable client knows. It can listen on several channels. */
function connectionOf(reserved: unknown): Listenable | undefined {
  const connection: unknown = Reflect.get(reserved as object, 'connection');
  return isListenable(connection) ? connection : undefined;
}

/** `PgClient` has `listen`; the generic `SqlClient` does not, so it is found by duck typing. */
function isListenable<A>(value: A): value is A & Listenable {
  return (
    value !== null &&
    (typeof value === 'object' || typeof value === 'function') &&
    typeof (Reflect.get(value, 'listen') as unknown) === 'function'
  );
}

/** How many connections a client may have, if it says so. */
function poolSizeOf(client: SqlClient.SqlClient): Effect.Effect<number> {
  const stats: unknown = Reflect.get(client, 'poolStats');
  return Effect.isEffect(stats)
    ? // oxlint-disable-next-line effecttsgo/unsafe-effect-type-assertion -- What PgClient declares it as.
      Effect.map(stats as Effect.Effect<{ readonly max?: number }>, ({ max }) => max ?? Infinity)
    : Effect.succeed(Infinity);
}
