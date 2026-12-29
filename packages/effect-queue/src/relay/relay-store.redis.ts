import { Clock, Effect, Layer } from 'effect';
import { Redis } from 'effect/persistence';
import { reserveConnection } from '../redis/reserve.util.ts';
import { logFailedBeat, makeSessions, timeoutAtOnce } from './relay-session.util.ts';
import { RelayError, RelayStore } from './relay-store.service.ts';
import type {
  LeaseAnswer,
  RelayChange,
  RelayConnectOptions,
  RelayRecord,
  RelayStoreShape,
} from './relay-store.service.ts';
import * as Lua from './relay.lua.ts';
import { literalPrefix, shapeOf } from './topic.util.ts';

const READ_BATCH = 1_000;
/** The longest time between two signs of life, on the connection that reads as on the one for commands. */
const LONGEST_BEAT_MS = 5_000;
/** How many entries are read before they are deleted. Those of a quiet inbox go with the next heartbeat. */
const TRIM_EVERY = 1_000;

export type RedisRelayOptions = {
  /** Prepended to every key. Defaults to `eq`. */
  readonly prefix?: string | undefined;
};

/**
 * A `RelayStore` on Effect's portable `Redis` service, for Redis 7 or later. Each process has an inbox there, a stream that
 * gets the messages it is subscribed to. A process with subscriptions holds one connection from `Redis.reserve`, so size the
 * client's `maxConnections` (default 10) to cover it.
 */
export function layer(options: RedisRelayOptions = {}): Layer.Layer<RelayStore, never, Redis.Redis> {
  return Layer.effect(
    RelayStore,
    Effect.map(Effect.service(Redis.Redis), (redis) => makeRedisStore(redis, options.prefix ?? 'eq')),
  );
}

function makeRedisStore(redis: Redis.Redis['Service'], rootPrefix: string): RelayStoreShape {
  // The braces form a hash tag, so the keys of a namespace share a slot on a cluster.
  const prefixOf = (namespace: string) => `${rootPrefix}:relay:{${namespace}}:`;
  const publish = redis.eval(Lua.publish);
  const register = redis.eval(Lua.register);
  const heartbeat = redis.eval(Lua.heartbeat);
  const unregister = redis.eval(Lua.unregister);
  const change = redis.eval(Lua.change);
  const getRetained = redis.eval(Lua.getRetained);
  const deleteRetained = redis.eval(Lua.deleteRetained);
  const getNodes = redis.eval(Lua.getNodes);
  const acquireLease = redis.eval(Lua.acquireLease);
  const updateLease = redis.eval(Lua.updateLease);
  const getLeases = redis.eval(Lua.getLeases);

  function connect(namespace: string, { name = '', onEvent, resumeMs }: RelayConnectOptions) {
    return Effect.gen(function* () {
      const prefix = prefixOf(namespace);
      // Twice this fits in the window, so a connection that goes silent is replaced before anything is lost.
      const beatMs = Math.min(resumeMs / 3, LONGEST_BEAT_MS);
      const blockMs = Math.floor(beatMs);
      let node = yield* run(register(prefix, resumeMs, name), 'register');
      /** The last entry of the inbox that was read, and the last that was deleted. */
      let last = 1;
      let trimmed = 0;
      let isRegistered = true;
      let isFirst = true;
      let readingSince: number | undefined;
      /** The retained values that have come for a subscription, until its answer is complete. */
      const retained = new Map<string, Array<RelayRecord>>();

      const trim = Effect.suspend(() => {
        trimmed = last;
        return run(redis.send('XTRIM', `${prefix}inbox:${node}`, 'MINID', `0-${last + 1}`), 'trim its inbox');
      });

      const beat = Effect.gen(function* () {
        const seen = last;
        const beating = node;
        const isAlive = (yield* run(heartbeat(prefix, resumeMs, node, `0-${seen + 1}`), 'stay registered')) === 1;
        if (beating !== node) {
          // It registered anew in the meantime.
          return true;
        }
        trimmed = Math.max(trimmed, seen);
        isRegistered &&= isAlive;
        return isAlive;
      });

      function readEntry([entryId, field, text]: Entry): void {
        const entry = Number(entryId.slice(2));
        if (entry !== last + 1) {
          retained.clear();
          onEvent({ _tag: 'Lost' });
        }
        last = entry;
        if (field === 'm') {
          onEvent({ _tag: 'Message', record: parseRecord(text) });
          return;
        }
        const bar = text.indexOf('|');
        const token = text.slice(0, bar);
        const rest = text.slice(bar + 1);
        if (field === 'r') {
          const values = retained.get(token) ?? [];
          values.push(parseRecord(rest));
          retained.set(token, values);
        } else if (field === 's') {
          const values = retained.get(token) ?? [];
          retained.delete(token);
          onEvent({ _tag: 'Subscribed', token: Number(token), asOf: Number(rest), retained: values });
        }
      }

      const session = Effect.gen(function* () {
        if (!isFirst && isRegistered) {
          // The server may have lost the inbox, and a read would wait for ever on one that is not there.
          yield* beat;
        }
        isFirst = false;
        if (!isRegistered) {
          node = yield* run(register(prefix, resumeMs, name), 'register');
          last = 1;
          trimmed = 0;
          isRegistered = true;
          retained.clear();
          onEvent({ _tag: 'Lost' });
        }
        const connection = yield* run(reserveConnection(redis), 'reserve a connection');
        const inbox = `${prefix}inbox:${node}`;
        while (true) {
          readingSince = yield* Clock.currentTimeMillis;
          const reply = yield* run(
            connection.send(
              'XREAD',
              'COUNT',
              String(READ_BATCH),
              'BLOCK',
              String(blockMs),
              'STREAMS',
              inbox,
              `0-${last}`,
            ),
            'read its inbox',
          );
          for (const entry of parseEntries(reply)) {
            readEntry(entry);
          }
          if (last - trimmed >= TRIM_EVERY) {
            yield* trim;
          }
        }
      }).pipe(
        Effect.scoped,
        Effect.ensuring(
          Effect.sync(() => {
            readingSince = undefined;
          }),
        ),
      );

      const sessions = makeSessions(`The relay's connection`, session);

      const watch = Effect.gen(function* () {
        yield* Effect.sleep(beatMs);
        const isAlive = yield* timeoutAtOnce(beat, beatMs).pipe(
          Effect.catchCause((cause) => Effect.as(logFailedBeat(cause), true)),
        );
        const isStuck =
          readingSince !== undefined && (yield* Clock.currentTimeMillis) - readingSince > blockMs + beatMs / 2;
        if (!isAlive || isStuck) {
          yield* sessions.restart;
        }
      });

      yield* Effect.addFinalizer(() =>
        run(unregister(prefix, node), 'unregister').pipe(Effect.timeout(LONGEST_BEAT_MS), Effect.ignoreCause),
      );
      yield* Effect.forkScoped(sessions.run);
      yield* Effect.forkScoped(Effect.forever(watch));

      return {
        change: (changes: ReadonlyArray<RelayChange>) =>
          Effect.gen(function* () {
            const changing = node;
            const isAlive = yield* run(change(prefix, resumeMs, node, changes.flatMap(changeArgs)), 'subscribe');
            if (isAlive === 0 && changing === node) {
              isRegistered = false;
              yield* sessions.restart;
            }
          }),
      };
    });
  }

  return {
    publish: (namespace, messages, maxBacklog) =>
      run(
        publish(
          prefixOf(namespace),
          maxBacklog,
          messages.flatMap(({ data, retainMs, topic }) => [topic, retainMs, data]),
        ),
        'publish',
      ).pipe(Effect.map((first) => messages.map((_, i) => Number(first) + i))),

    connect,

    getRetained: (namespace, pattern) =>
      run(getRetained(prefixOf(namespace), ...startAndMatch(pattern)), 'read the retained values').pipe(
        Effect.map((messages) => messages.map(parseRecord)),
      ),
    deleteRetained: (namespace, topic) =>
      Effect.map(run(deleteRetained(prefixOf(namespace), topic), 'delete a retained value'), (count) => count === 1),

    getNodes: (namespace) =>
      Effect.map(run(getNodes(prefixOf(namespace)), 'list the processes'), (nodes) =>
        nodes.map(([id, [name, at], fields]) => ({
          id,
          name: name == null || name === '' ? undefined : name,
          connectedAt: Number(at),
          patterns: fields.flatMap((field) => (field.startsWith('p:') ? [field.slice(2)] : [])),
        })),
      ),

    acquireLease: (namespace, name, { holder = '', owner, ttlMs }) =>
      run(acquireLease(prefixOf(namespace), name, owner, ttlMs, holder), 'acquire a lease').pipe(
        Effect.map(([token, left, current]): LeaseAnswer => {
          return token === ''
            ? { _tag: 'Held', expiresInMs: Number(left), holder: current === '' ? undefined : String(current) }
            : { _tag: 'Granted', token: Number(token) };
        }),
      ),
    renewLease: (namespace, name, owner, ttlMs) =>
      Effect.map(run(updateLease(prefixOf(namespace), name, owner, ttlMs), 'renew a lease'), (count) => count === 1),
    releaseLease: (namespace, name, owner) =>
      Effect.map(run(updateLease(prefixOf(namespace), name, owner, 0), 'release a lease'), (count) => count === 1),
    getLeases: (namespace) =>
      Effect.map(run(getLeases(prefixOf(namespace)), 'list the leases'), (leases) =>
        leases.map(([name, expiresAt, value]) => {
          const [, token, holder] = /^[^|]*\|([^|]*)\|(.*)$/s.exec(value) ?? [];
          return { name, token: Number(token), holder: holder || undefined, expiresAt: Number(expiresAt) };
        }),
      ),
  };
}

function run<A, R>(effect: Effect.Effect<A, Redis.RedisError, R>, action: string): Effect.Effect<A, RelayError, R> {
  return Effect.mapError(
    effect,
    (error) => new RelayError({ message: `The relay failed to ${action} on Redis`, cause: error.cause }),
  );
}

function changeArgs(change: RelayChange): ReadonlyArray<string | number> {
  return change.type === 'subscribe'
    ? [change.pattern, change.token, ...startAndMatch(change.pattern)]
    : [change.pattern, '', '', ''];
}

/** What the topics of a pattern start with, and a Lua pattern that they match if it has wildcards. */
function startAndMatch(pattern: string): readonly [string, string] {
  if (shapeOf(pattern) === undefined) {
    return [pattern, ''];
  }
  const segments = pattern
    .split('.')
    .map((segment) =>
      segment === '*'
        ? '[^.]+'
        : segment === '>'
          ? '.+'
          : segment.replace(/[^A-Za-z0-9]/g, (character) => `%${character}`),
    );
  return [literalPrefix(pattern), `^${segments.join('%.')}$`];
}

/** `id|flag|topic|data`. The id has the server's time in microseconds. */
function parseRecord(text: string): RelayRecord {
  const first = text.indexOf('|');
  const third = text.indexOf('|', first + 3);
  const id = Number(text.slice(0, first));
  return {
    id,
    at: Math.floor(id / 1000),
    topic: text.slice(first + 3, third),
    data: text.slice(third + 1),
    isRetained: text[first + 1] === '1',
  };
}

/** An entry's id and its one field with its value. */
type Entry = readonly [string, string, string];

/**
 * Parses an XREAD reply of one stream. RESP2 clients return `[[key, entries]]`; Bun speaks RESP3 and returns
 * `{ key: entries }`. Each entry is `[id, [field, value]]` in both.
 */
function parseEntries(reply: unknown): ReadonlyArray<Entry> {
  if (reply == null || typeof reply !== 'object') {
    return [];
  }
  const [stream] = (Array.isArray(reply) ? reply : Object.entries(reply)) as ReadonlyArray<unknown>;
  const entries: unknown = Array.isArray(stream) ? stream[1] : undefined;
  return Array.isArray(entries)
    ? entries.map((entry: readonly [string, ReadonlyArray<string>]): Entry => [
        entry[0],
        entry[1][0] ?? '',
        entry[1][1] ?? '',
      ])
    : [];
}
