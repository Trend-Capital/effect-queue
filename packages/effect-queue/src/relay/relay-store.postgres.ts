import { Context, Effect, Formatter, Latch, Layer, Queue } from 'effect';
import type { Duration, Scope } from 'effect';
import { SqlClient } from 'effect/sql';
import type { SqlError, Statement } from 'effect/sql';
import { findSchemaProblem, migrateSchema, schemaScript } from '../backend/postgres/migration.postgres.ts';
import type { PostgresSchema } from '../backend/postgres/migration.postgres.ts';
import { quoteIdentifier } from '../backend/postgres/sql-text.util.ts';
import { toMillis } from '../job/job-options.util.ts';
import { logFailedBeat, makeSessions, timeoutAtOnce } from './relay-session.util.ts';
import { RelayError, RelayStore } from './relay-store.service.ts';
import type {
  LeaseAnswer,
  NewRelayMessage,
  RelayChange,
  RelayConnectOptions,
  RelayRecord,
  RelayStoreShape,
} from './relay-store.service.ts';
import { literalPrefix, patternRegex, shapeOf } from './topic.util.ts';

const DEFAULT_PREFIX = 'eq_';
const DEFAULT_POLL_MS = 500;
/** Postgres takes less than 8,000 bytes in a notification. This leaves room for the numbers in front. */
const NOTIFY_BYTES = 7_900;
/** Messages between two rounds of deleting those that nobody comes back for. A process begins with one. */
const TRIM_EVERY = 2_000;
/** Packs read at once to catch up. Each has up to 8 kB, or one message. */
const CATCH_UP_BATCH = 100;
const LONGEST_BEAT_MS = 5_000;
/** How long a change of the subscriptions waits for others before other processes can see it in `getNodes`. */
const NODE_DELAY = '200 millis';

const NOW_MS = 'floor(extract(epoch from clock_timestamp()) * 1000)::bigint';
const NOW_MICROS = 'floor(extract(epoch from clock_timestamp()) * 1000000)::bigint';

export type PostgresRelayOptions = {
  /** Prepended to every table, sequence and notification channel. Defaults to `eq_`. */
  readonly prefix?: string | undefined;
  /** How often a process polls for messages when the client cannot `LISTEN`. Defaults to 500 milliseconds. */
  readonly pollInterval?: Duration.Input | undefined;
  /**
   * Whether to create the tables, and to bring them up to date, when the layer is built. Defaults to true. With false, the
   * layer never changes the schema, and fails to build if that is missing or too old. Run `schemaSql()` as a migration.
   */
  readonly migrate?: boolean | undefined;
};

/** The version of the tables that this release needs, as `PostgresBackend.schemaVersion`. */
export const schemaVersion: number = 1;

/** The tables as SQL, as `PostgresBackend.schemaSql`. */
export function schemaSql(options: Pick<PostgresRelayOptions, 'prefix'> = {}): string {
  return schemaScript(relaySchema(tableNames(options.prefix ?? DEFAULT_PREFIX)));
}

type Int = string | number | bigint;
type Listen = (channel: string) => Effect.Effect<Queue.Dequeue<unknown, unknown>, unknown, Scope.Scope>;

/** Messages that travel and are stored together: their ids follow each other from `first`. */
type Pack = { readonly first: number; readonly size: number; readonly at: number; readonly body: string };
type PackRow = { readonly first_id: Int; readonly size: number; readonly at: Int; readonly body: string };
type RecordRow = { readonly topic: string; readonly id: Int; readonly at: Int; readonly data: string };

/**
 * A `RelayStore` on Effect's portable `SqlClient`, for **Postgres only**. Provide `PgClient.layer` from `@effect/sql-pg`.
 * Tables are created at layer build when missing.
 *
 * Every process that is subscribed to anything hears every message of its namespace in a notification, and picks its own. With
 * a client that can `listen` (`PgClient` can) it holds one pooled connection for that; otherwise it polls. Messages are also
 * kept for a while in a table that is not written to the log of the server, for processes that lost their connection.
 *
 * Nothing here takes part in a transaction of the caller.
 */
export function layer(options: PostgresRelayOptions = {}): Layer.Layer<RelayStore, RelayError, SqlClient.SqlClient> {
  const pollMs = options.pollInterval === undefined ? DEFAULT_POLL_MS : (toMillis(options.pollInterval) ?? Number.NaN);
  if (!(pollMs >= 1)) {
    throw new RangeError(
      `PostgresRelay: pollInterval must be a finite duration of at least 1ms, got ${Formatter.format(options.pollInterval)}`,
    );
  }
  return Layer.effect(
    RelayStore,
    Effect.gen(function* () {
      const client = yield* SqlClient.SqlClient;
      const names = tableNames(options.prefix ?? DEFAULT_PREFIX);
      const sql = client.withoutTransforms();
      const scope = yield* Effect.scope;
      const schema = relaySchema(names);
      if (options.migrate === false) {
        const problem = yield* run(sql, findSchemaProblem(sql, schema), 'read its schema');
        if (problem !== undefined) {
          return yield* new RelayError({
            message: `The relay cannot use Postgres: ${problem}. Run the SQL of PostgresRelay.schemaSql() as a migration, or do without migrate: false.`,
          });
        }
      } else {
        yield* run(sql, migrateSchema(sql, schema), 'create its tables');
      }
      return makePostgresStore(sql, names, listenOf(client), pollMs, scope);
    }),
  );
}

function makePostgresStore(
  sql: SqlClient.SqlClient,
  names: Names,
  listen: Listen | undefined,
  pollMs: number,
  storeScope: Scope.Scope,
): RelayStoreShape {
  const counterTable = sql(names.counter);
  const messageTable = sql(names.message);
  const retainedTable = sql(names.retained);
  const nodeTable = sql(names.node);
  const leaseTable = sql(names.lease);
  const now = sql.literal(NOW_MS);
  const micros = sql.literal(NOW_MICROS);
  const attempt = <A>(effect: Effect.Effect<A, SqlError.SqlError>, action: string) => run(sql, effect, action);
  /** Messages published since the last trim, by namespace. */
  const sinceTrim = new Map<string, number>();
  const trimming = new Set<string>();

  /**
   * One statement, so it is one transaction. It locks the namespace's counter first, so publishes to a namespace commit one
   * after the other, and ids are in the order of the commits, which is also the order of the notifications.
   */
  function publish(namespace: string, messages: ReadonlyArray<NewRelayMessage>) {
    const packs = packMessages(messages);
    const [only] = packs;
    const packed =
      packs.length === 1 && only !== undefined
        ? sql`SELECT 1 AS start, ${only.size}::integer AS size, ${only.body}::text AS body`
        : sql`SELECT * FROM json_to_recordset(${JSON.stringify(packs)}::json) AS p(start integer, size integer, body text)`;
    // The last one of each topic: one statement cannot write a row twice.
    const kept = new Map(
      messages.flatMap(({ data, retainMs, topic }, i) =>
        retainMs > 0 ? [[topic, { place: i + 1, topic, data, ttl: retainMs }] as const] : [],
      ),
    );
    return sql<{ readonly base: Int }>`
      WITH counted AS (
        INSERT INTO ${counterTable} AS c (namespace, last_id) VALUES (${namespace}, ${micros} + ${messages.length}::integer)
        ON CONFLICT (namespace) DO UPDATE SET last_id = c.last_id + ${messages.length}::integer
        RETURNING last_id - ${messages.length}::integer AS base, ${now} AS at
      ),
      pack AS (SELECT p.*, counted.base, counted.at FROM counted CROSS JOIN (${packed}) AS p),
      stored AS (
        INSERT INTO ${messageTable} (namespace, first_id, size, at, body)
        SELECT ${namespace}, base + start, size, at, body FROM pack
      )
      ${
        kept.size === 0
          ? sql``
          : sql`, kept AS (
              INSERT INTO ${retainedTable} (namespace, topic, id, at, expires_at, data)
              SELECT ${namespace}, k.topic, counted.base + k.place, counted.at, counted.at + k.ttl, k.data
              FROM counted CROSS JOIN json_to_recordset(${JSON.stringify([...kept.values()])}::json)
                AS k(place integer, topic text, data text, ttl bigint)
              ON CONFLICT (namespace, topic) DO UPDATE
              SET id = EXCLUDED.id, at = EXCLUDED.at, expires_at = EXCLUDED.expires_at, data = EXCLUDED.data
            )`
      }
      SELECT base, (
        SELECT count(pg_notify(${channelOf(names.prefix, namespace)}, (base + start) || '|' || size || '|' || at
          || CASE WHEN octet_length(body) <= ${NOTIFY_BYTES}::integer THEN '|' || body ELSE '' END))
        FROM (SELECT * FROM pack ORDER BY start) AS ordered
      ) AS notified
      FROM counted
    `.pipe(
      Effect.map(([row]) => {
        const base = Number(row?.base);
        return messages.map((_, i) => base + i + 1);
      }),
    );
  }

  /** Deletes what is older than any process may be away for, what is beyond `maxBacklog`, and what expired. */
  function trim(namespace: string, maxBacklog: number) {
    return Effect.gen(function* () {
      yield* sql`
        DELETE FROM ${messageTable} WHERE namespace = ${namespace} AND (
          first_id + size <= (SELECT last_id FROM ${counterTable} WHERE namespace = ${namespace}) - ${maxBacklog}::bigint
          OR at < ${now} - coalesce((SELECT max(resume_ms) FROM ${nodeTable} WHERE namespace = ${namespace}), 0)
        )
      `;
      yield* sql`
        DELETE FROM ${retainedTable} WHERE namespace = ${namespace} AND topic IN (
          SELECT topic FROM ${retainedTable} WHERE namespace = ${namespace} AND expires_at <= ${now}
          LIMIT 1000 FOR UPDATE SKIP LOCKED
        )
      `;
      yield* sql`
        DELETE FROM ${leaseTable} WHERE namespace = ${namespace} AND name IN (
          SELECT name FROM ${leaseTable} WHERE namespace = ${namespace} AND expires_at <= ${now}
          LIMIT 1000 FOR UPDATE SKIP LOCKED
        )
      `;
    });
  }

  function retainedOf(namespace: string, pattern: string): Statement.Fragment {
    const { above, below, regex } = rangeOf(pattern);
    return sql`namespace = ${namespace} AND topic >= ${above} AND topic < ${below} AND topic ~ ${regex}
      AND expires_at > ${now}`;
  }

  function connect(namespace: string, { name, onEvent, resumeMs }: RelayConnectOptions) {
    return Effect.gen(function* () {
      const node = crypto.randomUUID();
      const beatMs = Math.min(resumeMs / 3, LONGEST_BEAT_MS);
      const patterns = new Set<string>();
      const hasNewPatterns = Latch.makeUnsafe();
      /** The last message that was passed on. */
      let cursor = 0;
      /** Answers that wait for the messages that were published before them. */
      let answers: Array<{ token: number; asOf: number; retained: ReadonlyArray<RelayRecord>; newer: Newer }> = [];
      /** For each question to the store that is not answered, the topics that messages came for since. */
      const asking = new Set<Newer>();

      const readCounter = Effect.gen(function* () {
        const [row] = yield* sql<{ readonly last_id: Int }>`
          SELECT last_id FROM ${counterTable} WHERE namespace = ${namespace}
        `;
        if (row !== undefined) {
          return Number(row.last_id);
        }
        // The first process here, or the server crashed and lost the tables without a log. The new ids are higher.
        const [added] = yield* sql<{ readonly last_id: Int }>`
          INSERT INTO ${counterTable} AS c (namespace, last_id) VALUES (${namespace}, ${micros})
          ON CONFLICT (namespace) DO UPDATE SET last_id = c.last_id
          RETURNING last_id
        `;
        return Number(added?.last_id);
      });

      function giveAnswers(): void {
        const due = answers.filter(({ asOf }) => asOf <= cursor);
        if (due.length === 0) {
          return;
        }
        answers = answers.filter(({ asOf }) => asOf > cursor);
        for (const { asOf, newer, retained, token } of due) {
          asking.delete(newer);
          onEvent({
            _tag: 'Subscribed',
            token,
            asOf,
            retained,
            replaced: newer,
          });
        }
      }

      function lose(position: number): void {
        cursor = position;
        for (const { newer } of answers) {
          asking.delete(newer);
        }
        answers = [];
        onEvent({ _tag: 'Lost' });
      }

      function read({ at, body, first, size }: Pack): void {
        if (first > cursor + 1) {
          lose(first - 1);
        }
        for (const [i, line] of body.split('\n').entries()) {
          const id = first + i;
          if (id <= cursor) {
            continue;
          }
          const record = parseMessage(id, at, line);
          for (const newer of asking) {
            newer.set(record.topic, id);
          }
          onEvent({ _tag: 'Message', record });
        }
        cursor = Math.max(cursor, first + size - 1);
        giveAnswers();
      }

      /** Reads the messages after `cursor` from the table: after a time without a connection, and those too big to be sent. */
      const catchUp = Effect.gen(function* () {
        while (true) {
          // The position is read first: every message up to it is in the table by then, or was deleted.
          const position = yield* readCounter;
          const rows = yield* sql<PackRow>`
            SELECT first_id, size, at, body FROM ${messageTable} WHERE namespace = ${namespace} AND first_id > ${cursor}
            ORDER BY first_id LIMIT ${CATCH_UP_BATCH}
          `;
          for (const row of rows) {
            read({ first: Number(row.first_id), size: row.size, at: Number(row.at), body: row.body });
          }
          if (rows.length < CATCH_UP_BATCH) {
            if (cursor < position) {
              lose(position);
            }
            return;
          }
        }
      });

      const session = Effect.gen(function* () {
        if (listen === undefined) {
          while (true) {
            yield* attempt(catchUp, 'read messages');
            yield* Effect.sleep(pollMs);
          }
        }
        const notifications = yield* attemptAny(listen(channelOf(names.prefix, namespace)), 'listen for messages');
        yield* attempt(catchUp, 'read messages');
        while (true) {
          const batch = yield* attemptAny(Queue.takeAll(notifications), 'listen for messages');
          for (const notification of batch) {
            const pack = parsePack(payloadOf(notification));
            if (pack.first + pack.size - 1 <= cursor) {
              continue;
            }
            if (pack.body === undefined || pack.first !== cursor + 1) {
              yield* attempt(catchUp, 'read messages');
            } else {
              read({ ...pack, body: pack.body });
            }
          }
        }
      }).pipe(Effect.scoped);

      const sessions = makeSessions(`The relay's connection`, session);

      const saveNode = Effect.suspend(() => {
        hasNewPatterns.closeUnsafe();
        const listed = JSON.stringify([...patterns]);
        return sql`
          INSERT INTO ${nodeTable} (namespace, id, name, connected_at, resume_ms, seen_until, patterns)
          VALUES (${namespace}, ${node}, ${name ?? null}, ${now}, ${Math.ceil(resumeMs)}::bigint,
            ${now} + ${Math.ceil(resumeMs)}::bigint, ${listed})
          ON CONFLICT (namespace, id) DO UPDATE SET seen_until = EXCLUDED.seen_until, patterns = EXCLUDED.patterns
        `;
      });

      let seenPosition = 0;
      const beat = Effect.gen(function* () {
        const hasStalled = cursor < seenPosition;
        seenPosition = yield* readCounter;
        if (hasStalled) {
          // It has not come to where the store was a beat ago, so the connection is dead and nobody noticed.
          yield* sessions.restart;
        }
        yield* saveNode;
        yield* sql`DELETE FROM ${nodeTable} WHERE namespace = ${namespace} AND seen_until < ${now}`;
      });

      const saveSoon = Effect.gen(function* () {
        yield* hasNewPatterns.await;
        yield* Effect.sleep(NODE_DELAY);
        yield* attempt(saveNode, 'stay registered').pipe(Effect.ignore);
      });

      const watch = Effect.andThen(
        Effect.sleep(beatMs),
        timeoutAtOnce(attempt(beat, 'stay registered'), beatMs).pipe(
          // The connection that listens may be as dead as this one was. Listening anew loses nothing.
          Effect.catchCause((cause) => Effect.andThen(logFailedBeat(cause), sessions.restart)),
        ),
      );

      cursor = yield* attempt(readCounter, 'connect');
      yield* attempt(saveNode, 'connect');
      yield* Effect.addFinalizer(() =>
        attempt(sql`DELETE FROM ${nodeTable} WHERE namespace = ${namespace} AND id = ${node}`, 'unregister').pipe(
          Effect.timeout(LONGEST_BEAT_MS),
          Effect.ignoreCause,
        ),
      );
      yield* Effect.forkScoped(sessions.run);
      yield* Effect.forkScoped(Effect.forever(watch));
      yield* Effect.forkScoped(Effect.forever(saveSoon));

      return {
        change: (changes: ReadonlyArray<RelayChange>) => {
          const wanted = changes.flatMap((change) => (change.type === 'subscribe' ? [change] : []));
          for (const { pattern, type } of changes) {
            if (type === 'unsubscribe') {
              patterns.delete(pattern);
              hasNewPatterns.openUnsafe();
            } else if (!patterns.has(pattern)) {
              patterns.add(pattern);
              hasNewPatterns.openUnsafe();
            }
          }
          if (wanted.length === 0) {
            return Effect.void;
          }
          const newer: Newer = new Map();
          return Effect.gen(function* () {
            asking.add(newer);
            // One statement, so the position and the values are from the same moment.
            const rows = yield* sql<{ readonly last_id: Int | null; readonly place: number } & Partial<RecordRow>>`
              SELECT c.last_id, w.place, r.topic, r.id, r.at, r.data
              FROM json_to_recordset(${JSON.stringify(
                wanted.map(({ pattern }, place) => ({ place, ...rangeOf(pattern) })),
              )}::json) AS w(place integer, above text, below text, regex text)
              LEFT JOIN ${counterTable} AS c ON c.namespace = ${namespace}
              LEFT JOIN LATERAL (
                SELECT * FROM ${retainedTable}
                WHERE namespace = ${namespace} AND topic >= w.above AND topic < w.below AND topic ~ w.regex
                  AND expires_at > ${now}
                OFFSET 0
              ) AS r ON true
              ORDER BY w.place, r.topic
            `;
            const position = rows[0]?.last_id;
            if (position == null) {
              // The server crashed and lost the counter. Catching up makes a new one, and says what that means.
              asking.delete(newer);
              yield* sessions.restart;
              return;
            }
            const retained = Map.groupBy(rows, ({ place }) => place);
            for (const [place, { token }] of wanted.entries()) {
              answers.push({
                token,
                asOf: Number(position),
                retained: (retained.get(place) ?? []).flatMap((row) =>
                  row.topic == null ? [] : [toRecord(row as RecordRow)],
                ),
                newer,
              });
            }
            giveAnswers();
          }).pipe(
            (effect) => attempt(effect, 'subscribe'),
            Effect.onError(() =>
              Effect.sync(() => {
                asking.delete(newer);
              }),
            ),
          );
        },
      };
    });
  }

  return {
    publish: (namespace, messages, maxBacklog) =>
      Effect.tap(attempt(publish(namespace, messages), 'publish'), () => {
        const count = (sinceTrim.get(namespace) ?? TRIM_EVERY) + messages.length;
        const isDue = count >= TRIM_EVERY && !trimming.has(namespace);
        sinceTrim.set(namespace, isDue ? 0 : count);
        if (!isDue) {
          return Effect.void;
        }
        trimming.add(namespace);
        return attempt(trim(namespace, maxBacklog), 'delete old messages').pipe(
          Effect.catchCause((cause) => Effect.logWarning('The relay failed to delete old messages', cause)),
          Effect.ensuring(Effect.sync(() => trimming.delete(namespace))),
          Effect.forkIn(storeScope),
        );
      }),

    connect,

    getRetained: (namespace, pattern) =>
      attempt(
        sql<RecordRow>`
          SELECT topic, id, at, data FROM ${retainedTable} WHERE ${retainedOf(namespace, pattern)} ORDER BY topic
        `,
        'read the retained values',
      ).pipe(Effect.map((rows) => rows.map(toRecord))),
    deleteRetained: (namespace, topic) =>
      attempt(
        sql<{ readonly is_live: boolean }>`
          DELETE FROM ${retainedTable} WHERE namespace = ${namespace} AND topic = ${topic}
          RETURNING expires_at > ${now} AS is_live
        `,
        'delete a retained value',
      ).pipe(Effect.map(([row]) => row?.is_live === true)),

    getNodes: (namespace) =>
      attempt(
        sql<{
          readonly id: string;
          readonly name: string | null;
          readonly connected_at: Int;
          readonly patterns: string;
        }>`
          SELECT id, name, connected_at, patterns FROM ${nodeTable}
          WHERE namespace = ${namespace} AND seen_until > ${now}
          ORDER BY connected_at, id
        `,
        'list the processes',
      ).pipe(
        Effect.map((rows) =>
          rows.map((row) => ({
            id: row.id,
            name: row.name ?? undefined,
            connectedAt: Number(row.connected_at),
            patterns: JSON.parse(row.patterns) as ReadonlyArray<string>,
          })),
        ),
      ),

    acquireLease: (namespace, name, { holder, owner, ttlMs }) =>
      attempt(
        Effect.gen(function* (): Effect.fn.Return<LeaseAnswer, SqlError.SqlError> {
          // Those who ask take turns, and get a token when it is theirs. Otherwise one that waited for a release could insert
          // the token it got before the wait, lower than that of a holder who came and went in the meantime. The clock is
          // read again once a row that another process has locked is free, so an expired lease is seen as one.
          const [granted] = yield* sql<{ readonly token: Int }>`
            WITH turn AS MATERIALIZED (
              SELECT pg_advisory_xact_lock(hashtextextended(${`${names.lease}|${namespace}|${name}`}, 0))
            )
            INSERT INTO ${leaseTable} AS l (namespace, name, token, owner, holder, expires_at)
            SELECT ${namespace}, ${name}, nextval(${names.token}::regclass), ${owner}, ${holder ?? null},
              ${now} + ${Math.ceil(ttlMs)}::bigint
            FROM turn
            ON CONFLICT (namespace, name) DO UPDATE
            SET token = CASE WHEN l.owner = EXCLUDED.owner THEN l.token ELSE nextval(${names.token}::regclass) END,
              owner = EXCLUDED.owner, holder = EXCLUDED.holder, expires_at = ${now} + ${Math.ceil(ttlMs)}::bigint
            WHERE l.owner = EXCLUDED.owner OR l.expires_at <= ${now}
            RETURNING token
          `;
          if (granted !== undefined) {
            return { _tag: 'Granted', token: Number(granted.token) };
          }
          const [held] = yield* sql<{ readonly left: Int; readonly holder: string | null }>`
            SELECT greatest(expires_at - ${now}, 0) AS left, holder FROM ${leaseTable}
            WHERE namespace = ${namespace} AND name = ${name}
          `;
          return { _tag: 'Held', expiresInMs: Number(held?.left ?? 0), holder: held?.holder ?? undefined };
        }),
        'acquire a lease',
      ),
    renewLease: (namespace, name, owner, ttlMs) =>
      attempt(
        sql`
          UPDATE ${leaseTable} SET expires_at = ${now} + ${Math.ceil(ttlMs)}::bigint
          WHERE namespace = ${namespace} AND name = ${name} AND owner = ${owner} AND expires_at > ${now}
          RETURNING 1
        `,
        'renew a lease',
      ).pipe(Effect.map((rows) => rows.length === 1)),
    releaseLease: (namespace, name, owner) =>
      attempt(
        sql`
          DELETE FROM ${leaseTable} WHERE namespace = ${namespace} AND name = ${name} AND owner = ${owner} RETURNING 1
        `,
        'release a lease',
      ).pipe(Effect.map((rows) => rows.length === 1)),
    getLeases: (namespace) =>
      attempt(
        sql<{ readonly name: string; readonly token: Int; readonly holder: string | null; readonly expires_at: Int }>`
          SELECT name, token, holder, expires_at FROM ${leaseTable}
          WHERE namespace = ${namespace} AND expires_at > ${now}
          ORDER BY expires_at
        `,
        'list the leases',
      ).pipe(
        Effect.map((rows) =>
          rows.map((row) => ({
            name: row.name,
            token: Number(row.token),
            holder: row.holder ?? undefined,
            expiresAt: Number(row.expires_at),
          })),
        ),
      ),
  };
}

/** The newest message of each topic that came while the store was being asked for retained values. */
type Newer = Map<string, number>;

type Names = {
  readonly prefix: string;
  readonly counter: string;
  readonly message: string;
  readonly retained: string;
  readonly node: string;
  readonly lease: string;
  readonly token: string;
};

function tableNames(prefix: string): Names {
  return {
    prefix,
    counter: `${prefix}relay_counter`,
    message: `${prefix}relay_message`,
    retained: `${prefix}relay_retained`,
    node: `${prefix}relay_node`,
    lease: `${prefix}relay_lease`,
    token: `${prefix}relay_token`,
  };
}

/** Channel names are capped at 63 bytes. A namespace has at most 32. */
function channelOf(prefix: string, namespace: string): string {
  const safe = prefix.replace(/[^A-Za-z0-9_]/g, '_');
  const short = safe === prefix && prefix.length <= 20 ? prefix : `${safe.slice(0, 12)}${hash(prefix)}`;
  return `${short}relay_${namespace}`;
}

function hash(text: string): string {
  let value = 0x811c9dc5;
  for (let i = 0; i < text.length; i++) {
    value = Math.imul(value ^ text.charCodeAt(i), 0x01000193);
  }
  return (value >>> 0).toString(16).padStart(8, '0');
}

/** The tables without a log are empty after a crash of the server, which costs the processes a `Gap` and saves the disk. */
function relaySchema(names: Names): PostgresSchema {
  const { prefix, token, ...tables } = names;
  return {
    kind: 'effect-queue-relay',
    prefix,
    version: schemaVersion,
    versionTable: names.counter,
    tables: Object.values(tables),
    relations: [token],
    columns: [],
    statements: [
      `CREATE SEQUENCE IF NOT EXISTS ${quoteIdentifier(token)}`,
      `CREATE UNLOGGED TABLE IF NOT EXISTS ${quoteIdentifier(names.counter)} (
  namespace text PRIMARY KEY,
  last_id bigint NOT NULL
)`,
      `CREATE UNLOGGED TABLE IF NOT EXISTS ${quoteIdentifier(names.message)} (
  namespace text NOT NULL,
  first_id bigint NOT NULL,
  size integer NOT NULL,
  at bigint NOT NULL,
  body text NOT NULL,
  PRIMARY KEY (namespace, first_id)
)`,
      `CREATE TABLE IF NOT EXISTS ${quoteIdentifier(names.retained)} (
  namespace text NOT NULL,
  topic text COLLATE "C" NOT NULL,
  id bigint NOT NULL,
  at bigint NOT NULL,
  expires_at bigint NOT NULL,
  data text NOT NULL,
  PRIMARY KEY (namespace, topic)
)`,
      `CREATE UNLOGGED TABLE IF NOT EXISTS ${quoteIdentifier(names.node)} (
  namespace text NOT NULL,
  id text NOT NULL,
  name text,
  connected_at bigint NOT NULL,
  resume_ms bigint NOT NULL,
  seen_until bigint NOT NULL,
  patterns text NOT NULL,
  PRIMARY KEY (namespace, id)
)`,
      `CREATE TABLE IF NOT EXISTS ${quoteIdentifier(names.lease)} (
  namespace text NOT NULL,
  name text NOT NULL,
  token bigint NOT NULL,
  owner text NOT NULL,
  holder text,
  expires_at bigint NOT NULL,
  PRIMARY KEY (namespace, name)
)`,
    ],
  };
}

/** Runs outside of any transaction that the caller is in: what the relay does is there for others at once. */
function run<A>(
  sql: SqlClient.SqlClient,
  effect: Effect.Effect<A, SqlError.SqlError>,
  action: string,
): Effect.Effect<A, RelayError> {
  return effect.pipe(
    Effect.updateContext((context: Context.Context<never>) => Context.omit(sql.transactionService)(context) as never),
    (outside) => attemptAny(outside, action),
  );
}

function attemptAny<A, R>(effect: Effect.Effect<A, unknown, R>, action: string): Effect.Effect<A, RelayError, R> {
  return Effect.mapError(
    effect,
    (cause) => new RelayError({ message: `The relay failed to ${action} on Postgres`, cause }),
  );
}

/** `PgClient` has `listen`; the generic `SqlClient` does not, so it is found by duck typing. */
function listenOf(client: SqlClient.SqlClient): Listen | undefined {
  const listen: unknown = Reflect.get(client, 'listen');
  return typeof listen === 'function' ? (channel) => listen.call(client, channel) as ReturnType<Listen> : undefined;
}

/** Puts messages together as long as they fit into one notification. A message is `flag|topic|data`, one on each line. */
function packMessages(
  messages: ReadonlyArray<NewRelayMessage>,
): ReadonlyArray<{ readonly start: number; readonly size: number; readonly body: string }> {
  const packs: Array<{ start: number; size: number; body: string }> = [];
  let bytes = Infinity;
  for (const [i, message] of messages.entries()) {
    const line = `${message.retainMs > 0 ? 1 : 0}|${message.topic}|${message.data}`;
    // A topic is ASCII, and JSON has no line breaks of its own.
    const lineBytes = message.bytes + message.topic.length + 4;
    const last = packs.at(-1);
    if (last !== undefined && bytes + lineBytes <= NOTIFY_BYTES) {
      last.size++;
      last.body += `\n${line}`;
      bytes += lineBytes;
    } else {
      packs.push({ start: i + 1, size: 1, body: line });
      bytes = lineBytes;
    }
  }
  return packs;
}

function payloadOf(notification: unknown): string {
  return String((notification as { readonly payload?: unknown }).payload);
}

/** `first|size|at|body`, or without the body if it is too big for a notification. */
function parsePack(payload: string): Omit<Pack, 'body'> & { readonly body: string | undefined } {
  const [, first, size, at, body] = /^(\d+)\|(\d+)\|(\d+)(?:\|(.*))?$/s.exec(payload) ?? [];
  return { first: Number(first), size: Number(size), at: Number(at), body };
}

function parseMessage(id: number, at: number, line: string): RelayRecord {
  const bar = line.indexOf('|', 2);
  return { id, at, topic: line.slice(2, bar), data: line.slice(bar + 1), isRetained: line.startsWith('1') };
}

function toRecord({ at, data, id, topic }: RecordRow): RelayRecord {
  return { id: Number(id), at: Number(at), topic, data, isRetained: true };
}

/** Where the topics of a pattern are in the order of bytes, and what they match. "!" is below, "~" above all they can have. */
function rangeOf(pattern: string): { readonly above: string; readonly below: string; readonly regex: string } {
  const start = literalPrefix(pattern);
  return {
    above: start,
    below: shapeOf(pattern) === undefined ? `${start}!` : `${start}~`,
    regex: patternRegex(pattern),
  };
}
