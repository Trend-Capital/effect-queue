# Effect `Redis` service, `BunRedis`, and the persistence layer beneath them (effect 4.0.5, Bun 1.4.x)

> **Version note (added 2026-11-10):** this describes 4.0.5. In 4.0.7+ the `Redis` service gained `reserve` (dedicated pooled connections for blocking commands) and `BunRedis.layer` takes pool options, which closes the "blocking pops need Bun's raw client" gap below. The PersistedQueue lock-key scoping issue is also fixed upstream. See `effect-4.0.5-vs-4.1.3.md`.

Scope: the Redis abstraction (`effect/persistence/Redis`), its Bun binding (`@effect/platform-bun/BunRedis`), the `Persistence`/`BackingPersistence` model and its Redis backend, and what Bun's native `RedisClient` can and cannot do for a BullMQ-style queue. PersistedQueue/DurableQueue semantics are covered in `research/effect-durable-queue.md`; here they only appear as Redis consumers.

Repos and versions:
- **E** = `~/reference-repos/Effect-TS/effect-4.0.5` (`git describe` -> `@effect/ai-anthropic@4.0.5`, the same release commit as `effect@4.0.5`). The project lock pins `effect@4.0.5` (`bun.lock:65`, `node_modules/effect/package.json` version 4.0.5).
- **B** = `~/reference-repos/oven-sh/bun`, checked out at `bun-v1.4.2`. **Version mismatch:** the local runtime is `bun --version` = **1.4.4**, and `node_modules/bun-types` is **1.4.3**. `git diff bun-v1.4.2 bun-v1.4.4` over `src/runtime/valkey_jsc`, `src/valkey` and `redis.d.ts` shows visibility refactors, TLS SNI/`serverName` handling (`4a9c3418a2`, `effdc9a17c`, ...) and crash hardening. No change to pipelining, reconnect, subscriber or duplicate semantics, so the 1.4.2 citations below hold for 1.4.4. The runtime probes further down ran on 1.4.4.

"(inference)" marks claims not read directly from source. "(measured)" marks results from a throwaway probe against a disposable `redis:7-alpine` container on Bun 1.4.4 (details in section 7).

---

## 1. TL;DR

- `Redis` is a **3-method service** (`send`, `subscribe`, `eval`) plus a `make` constructor, a `RedisError`, and a typed Lua `Script` descriptor (E `packages/effect/src/persistence/Redis.ts:46-66, 80-140, 152-163, 180-245`). It has no client of its own. Platform packages supply one.
- `BunRedis.layer(options)` / `layerConfig(options)` build **one** Bun `RedisClient` and provide both `Redis.Redis` and `BunRedis` (`{ client, use }`) (E `packages/platform/bun/src/BunRedis.ts:30-33, 110-128`). All `send`/`eval` traffic shares that one auto-pipelined connection. Each `subscribe(channel)` opens a **new** connection with `autoReconnect: false` (BunRedis.ts:63-66).
- The Node equivalent is **`NodeRedis` on node-redis (`redis` >=5 <7), not ioredis** (E `packages/platform/node/src/NodeRedis.ts:21`, `packages/platform/node/package.json:74`). Deno has `DenoRedis` on `@db/redis` (E `packages/platform/deno/src/DenoRedis.ts:13`).
- In-tree consumers of `Redis`: `Persistence.layerBackingRedis` (GET/MGET/SET PX/DEL/KEYS + one Lua), `PersistedQueue.layerStoreRedis` (10 Lua scripts plus RPUSH/ZADD/SCAN/ZREMRANGEBYSCORE, **polling and no blocking pops**), and `RateLimiter.layerStoreRedis` (4 Lua scripts). Nothing in effect uses `subscribe`, blocking commands, MULTI, or streams.
- What a BullMQ-style queue needs:
  - Atomic Lua: available through `Redis.eval`.
  - Pub/sub on a channel: available through `Redis.subscribe`.
  - Blocking pops (BZPOPMIN/BLMOVE/XREAD BLOCK) and connection duplication: **not** available through the service. Use `BunRedis.client.duplicate()` and give each blocker its own connection. A blocking command on the shared client stalls every other command for its whole timeout (measured).
- Install: `bun add @effect/platform-bun@4.0.5`. Pin it exactly: npm `latest` is 4.1.3, which would drift from the 4.0.5 source studied here.

---

## 2. Modules in `packages/effect/src/persistence` (E)

Import as `import { Redis, Persistence, ... } from "effect/persistence"` (barrel, E `packages/effect/package.json:46`, published `dist` at :90). Deep imports such as `"effect/persistence/Redis"` also resolve through the `"./*"` export (:56 / :100). Both forms were verified to resolve to the same module in this project with `bun -e`.

| Module | Summary |
|---|---|
| `KeyValueStore.ts` (904 lines) | String/bytes KV service (`get/set/remove/clear/size/...`). Layers: `layerMemory` :328, `layerFileSystem` :366, `layerSql` :509, `layerStorage` (Web Storage) :842. `prefix` :307 and `toSchemaStore` :784. **There is no Redis KeyValueStore layer.** |
| `Persistable.ts` (269) | `Persistable.Class` :155 for request types that carry success/error schemas and a `PrimaryKey`. `serializeExit`/`deserializeExit` :243/:259 encode an `Exit` to JSON. This is the value format Persistence stores. |
| `PersistedCache.ts` (114) | `make` :60: a two-tier cache, an in-memory `Cache` in front of a `Persistence` store with `storeId` and `timeToLive` (`PersistedCache.ts:88-104`). |
| `PersistedQueue.ts` (2144) | At-least-once named queues with retries and a dead-letter list. Store service `PersistedQueueStore` :498 with memory :553, **Redis :703/:1345** and SQL :1374/:2133 stores. `layer` :317, `layerCleanup` :341. |
| `Persistence.ts` (1207) | `Persistence` (typed Exit stores) over `BackingPersistence` (raw JSON object stores). Backings: memory, SQL multi-table, SQL single table, **Redis :880**, KVS :1048. See section 5. |
| `RateLimiter.ts` (1416) | Fixed-window, token-bucket and adaptive (429/Retry-After learning) limiter. Store service `RateLimiterStore` :638, memory :723, **Redis :944/:1394/:1410**. |
| `Redis.ts` (245) | The `Redis` service, `make`, `RedisError` and `script`. See section 3. |
| `index.ts` (48) | Auto-generated barrel re-exporting the seven modules above. |

Every export is `@stability unstable`. The 4.0 changelog says APIs exposing third-party deps (`BunRedis`, `NodeRedis`, `DenoRedis`) are unstable because those dependencies can change them (E `packages/platform/bun/CHANGELOG.md:78`).

---

## 3. `effect/persistence/Redis`: complete public API (E `packages/effect/src/persistence/Redis.ts`)

```ts
interface RedisMessage { readonly channel: string; readonly message: string }            // :33-36

class Redis extends Context.Service<Redis, {                                            // :46-66, key "effect/persistence/Redis"
  send: <A = unknown>(command: string, ...args: ReadonlyArray<string>) => Effect<A, RedisError>
  subscribe: (channel: string) => Effect<Queue.Dequeue<RedisMessage, RedisError>, never, Scope>
  eval: <Config extends { params: ReadonlyArray<unknown>; result: unknown }>(script: Script<Config>)
        => (...params: Config["params"]) => Effect<Config["result"], RedisError>
}>

const make: (options: {                                                                 // :80-140
  send: <A>(command: string, ...args: ReadonlyArray<string>) => Effect<A, RedisError>
  subscribe: (channel: string, onMessage: (m: RedisMessage) => void)
             => Effect<Effect<void, RedisError> /* "listen": completes/fails when the subscription dies */, RedisError, Scope>
}) => Effect<Redis["Service"], never, never>   // fnUntraced generator; uses Cache internally

class RedisError extends Schema.Error(...)({ _tag: "RedisError", cause: Schema.Defect() })  // :152-163

interface Script<Config> { lua: string; params(...p): ReadonlyArray<unknown>;             // :180-201
                           numberOfKeys(...p): number; withReturnType<R>(): Script<{params; result: R}> }
const script: <Params extends ReadonlyArray<any>>(f: (...p: Params) => ReadonlyArray<unknown>,
  options: { lua: string; numberOfKeys: number | ((...p: Params) => number) })
  => Script<{ params: Params; result: void }>                                           // :231-245
```

Mechanics:
- **`send`** is passed straight through from the platform (:136). Arguments are `string` only, and the result type `A` is an unchecked cast. Binary payloads cannot go through the service; Bun's `client.send` accepts buffers (inference from B `src/runtime/valkey_jsc/js_valkey_functions.rs:456-464`, `from_js` accepts "string or buffer").
- **`eval`** loads each script once via `SCRIPT LOAD` into a `Cache` with infinite capacity. A successful load is kept forever and a failed one gets TTL 0, so transient load failures are retried (:89-95; test E `packages/effect/test/persistence/Redis.test.ts:76-112`). It then runs `EVALSHA sha numKeys ...params.map(String)` (:106-112). If the error's `String(cause)` contains `"NOSCRIPT"`, it refreshes the cache entry and retries once (:115-118; test :114-151). The `params` function returns the KEYS first and then the ARGV, and `numberOfKeys` splits them. `String(undefined)` becomes `"undefined"`. RateLimiter relies on Lua `tonumber("undefined") == nil` for an optional `limit` (inference from RateLimiter.ts:1052-1060).
  - Script identity: `Equal` is reference equality and `Hash` is random per object (:211-216). **Define scripts once at module level.** A script built inside a function is a new cache key, causing a new `SCRIPT LOAD` each time (inference).
  - (measured) Running `Redis.make` over a raw Bun `RedisClient`, `eval` returned the right result, and after a manual `SCRIPT FLUSH` the NOSCRIPT path recovered transparently.
- **`subscribe`** creates an **unbounded** `Queue`, shuts it down when the scope closes, and forks the platform's listen effect into the scope. Setup or listener failures become `Queue.failCause` (:122-133; tests :153-219). Messages go in with `Queue.offerUnsafe`, so **there is no backpressure** (:127). Per the service docstring, Node/Deno subscribers reconnect and re-subscribe, with gaps during recovery, while **Bun subscribers do not reconnect**: the dequeue fails and the caller must subscribe again (:49-55).
- There is **no** `publish` (use `send("PUBLISH", ch, msg)`), no `psubscribe`/`ssubscribe`, no transaction API, and no way to get a dedicated connection.

---

## 4. Platform bindings

### 4.1 `@effect/platform-bun/BunRedis` (E `packages/platform/bun/src/BunRedis.ts`)

Exports: `BunRedis` service, `layer`, `layerConfig`. `make` is not exported.

```ts
class BunRedis extends Context.Service<BunRedis, {                                   // :30-33, key "@effect/platform-bun/BunRedis"
  readonly client: RedisClient                                                       // the raw shared Bun client
  readonly use: <A>(f: (client: RedisClient) => Promise<A>) => Effect<A, Redis.RedisError>
}>
const layer: (options?: ({ readonly url?: string } & RedisOptions) | undefined)
  => Layer<Redis.Redis | BunRedis>                                                   // :110-112 (no error channel)
const layerConfig: (options: Config.Wrap<{ readonly url?: string } & RedisOptions>)
  => Layer<Redis.Redis | BunRedis, Config.ConfigError>                               // :121-128
```

How it wraps Bun:
- `RedisClient` is imported lazily with `await import("bun")` so the barrel can load under Node (:40; commit `464d0b3e5`). The client is built as `new RedisClient(options?.url, options)` (:43). A missing `url` means Bun uses `VALKEY_URL`, then `REDIS_URL`, then `valkey://localhost:6379` (B `packages/bun-types/redis.d.ts:60-72`). A finalizer calls `client.close()` when the layer scope ends (:42). `Layer.effectContext` makes the layer scoped (:112).
- **No eager connect.** Building the layer never touches the network, so a bad URL or a down server only shows up as a `RedisError` on the first command. Bun dials lazily on the first command (B `src/runtime/valkey_jsc/js_valkey.rs:1535-1557` `ensure_dialing`). NodeRedis differs: it `connect()`s in the layer and has `RedisError` in its error type (E NodeRedis.ts:77-80, :179).
- `send` is `Effect.tryPromise(() => client.send(command, args))`. Any rejection becomes `RedisError({ cause })` (:52-56). The cause is Bun's error, with `.code` such as `ERR_REDIS_CONNECTION_CLOSED` or `ERR_REDIS_SERVER_ERROR` (B `docs/runtime/redis.mdx:461-486`).
- `subscribe(channel, onMessage)` (:57-91):
  - Each call creates a **fresh** `new RedisClient(url, { ...options, autoReconnect: false })`. It does not use `duplicate()`.
  - It sets `onclose` to complete a terminal `Deferred` with `RedisError`, then calls `await subscriber.subscribe(channel, (message, channel) => onMessage(...))`.
  - On setup failure it nulls `onclose` and closes the client. On scope release it nulls `onclose` before `close()`, so a deliberate close does not surface as an error.
  - The returned "listen" effect is `Deferred.await(terminal)`.
  - Consequence: every `Redis.subscribe` costs one TCP connection, and a dropped subscriber connection fails the `Dequeue` permanently.
  - (measured) A subscriber with `autoReconnect: false` gets `onclose` with `ERR_REDIS_CONNECTION_CLOSED` when the server restarts.
- The main client keeps Bun's defaults (`autoReconnect: true`, `maxRetries: 20`, offline queue on). BunRedis installs **no** `onclose`/`onconnect` on it.
- `use(f)` is `tryPromise` with `RedisError` mapping (:45-49). It is the escape hatch for typed Bun methods (`client.bzpopmin`, `client.duplicate`, ...).
- There is **no Bun-specific test** for BunRedis in E: `packages/platform/bun/test/` has no Redis file. Integration coverage exists only for NodeRedis and DenoRedis (`packages/platform/node/test/NodeRedis.integration.test.ts`, which runs the shared PersistedCache, PersistedQueue and RateLimiter suites against a testcontainer).

### 4.2 `@effect/platform-node/NodeRedis` (for comparison; E `packages/platform/node/src/NodeRedis.ts`)

- It uses **node-redis** `createClient` (:21) with peer `redis: ">=5.0.0 <7.0.0"` (`package.json:74`). It does not use ioredis, and **no ioredis binding exists in the tree** (`find packages -iname '*redis*'`).
- Its default `reconnectStrategy` fails the initial connect, then uses exponential backoff `min(2^n*50, 2000)` plus jitter, and stops on `SocketTimeoutError` (:49-58).
- It logs `error` events so they don't crash the process (:69-75).
- Subscribers use `client.duplicate()` with the same strategy, and the terminal Deferred fails only when the socket is not open (:101-125).
- Its `close()` waits for in-flight commands, **including blocking ones**, which can delay scope close (:170-171).
- Protocol: it stays on node-redis's default RESP2 (test "uses the node-redis protocol default", NodeRedis.integration.test.ts:151-155). Bun is always RESP3 (section 6). Reply shapes differ across platforms.

---

## 5. `Persistence` / `BackingPersistence` and the Redis backend (E `packages/effect/src/persistence/Persistence.ts`)

Model:
- `Persistence.make({ storeId, timeToLive? }) : Effect<PersistenceStore, never, Scope>` (:62-67). `PersistenceStore` has `get/getMany/set/setMany/remove/clear`, keyed by `Persistable` requests and storing `Exit` values (:76-102).
- `BackingPersistence.make(storeId) : Effect<BackingPersistenceStore, never, Scope>` (:111-113). `BackingPersistenceStore` has `get(key) -> object|undefined`, `getMany(NonEmptyArray<string>)`, `set(key, object, ttl: Duration|undefined)`, `setMany`, `remove`, `clear` (:123-138).
- `Persistence.layer` (:152-241) turns the one into the other:
  - Each key is `PrimaryKey.value(request)`.
  - The value is `Persistable.serializeExit`, a JSON-able object.
  - TTL comes from `timeToLive(exit, key)`, default `Duration.infinity`. A **zero or negative TTL skips the write**; an infinite TTL is passed as `undefined`.
  - In `getMany`, entries that fail to decode are removed in a forked fiber (:184-198).
- Layers: `layerBackingMemory` :253, `layerBackingSqlMultiTable` :308, `layerBackingSql` :532, `layerBackingRedis` :880, `layerBackingKvs` :1048. Convenience layers: `layerKvs` :1146, `layerMemory` :1157, **`layerRedis: Layer<Persistence, never, Redis>` :1168**, `layerSqlMultiTable` :1179, `layerSql` :1190. Helper: `unsafeTtlToExpires` :1206.

Redis backend (`layerBackingRedis`, :880-998):

| Operation | Redis | Notes |
|---|---|---|
| key layout | `${storeId}:${key}` (:891) | No global namespace prefix: the storeId *is* the prefix. Values are `JSON.stringify(object)`. |
| `get` | `GET` (:911) | JSON parse failure -> `PersistenceError` (:893-904). |
| `getMany` | `mget` (lower case) (:923) | Unparseable entries become `undefined` silently (`// TODO: remove bad entries?` :933). |
| `set` | `SET k v` or `SET k v PX ceil(ms)` (:946-952) | TTL rounded up to whole ms (test Redis.test.ts:39-74; changelog `0a45ef3`). A plain `SET` clears any previous TTL (Redis semantics). |
| `setMany` | Lua `setManyRedis` (:1000-1033): `SET` each, then `PEXPIRE` the ones with TTL | Atomic. KEYS = the set keys plus the expire keys; ARGV = counts, values, ms. |
| `remove` | `DEL` (:983) | |
| `clear` | **`KEYS ${storeId}:*`** then `DEL ...keys` (:986-987) | `KEYS` is O(N) and blocks the server. The empty case is guarded (test Redis.test.ts:18-37). |

Errors are all mapped to `PersistenceError({ message, cause })` (:40-52), so `RedisError` does not leak through `Persistence`.

### Other Redis consumers: commands each one needs

| Consumer | Plain commands via `send` | Lua (via `eval`, so `SCRIPT LOAD` + `EVALSHA`) | Uses `subscribe`? | Blocking? |
|---|---|---|---|---|
| `Persistence.layerBackingRedis` | GET, MGET, SET [PX], DEL, KEYS | `setManyRedis` (SET, PEXPIRE) | no | no |
| `PersistedQueue.makeStoreRedis` (E PersistedQueue.ts:703-1033) | RPUSH (offer without custom id) :906, ZADD (delayed offer without custom id) :911, SCAN MATCH COUNT :884-891, ZREMRANGEBYSCORE (cleanup) :1014 | `offerRedis` :1041 (ZADD NX, RPUSH); `offerDelayedRedis` :1061; `resetQueueRedis` :1080 (HGETALL, EXISTS, HGET, RPUSH, HDEL, ZADD XX); `requeueRedis` :1133 (DEL, HDEL, HINCRBY, RPUSH); `completeRedis` :1158 (DEL, HDEL, ZADD XX); `retryRedis` :1179 (DEL, HDEL, ZADD); `failedRedis` :1200 (DEL, HDEL, RPUSH, ZADD XX); `takeRedis` :1234 (ZRANGEBYSCORE LIMIT, RPUSH, ZREM, **LPOP with count**, SET PX, HSET, HINCRBY, `cjson.decode`); `expireAllRedis` :1290 (PEXPIRE); `trimFailedRedis` :1305 (LINDEX, LPOP, ZREM, `cjson`) | no | **no**: polls every `pollInterval` (default 1 s; :714, :831), with a process-local "nudge" latch on offer |
| `RateLimiter.makeStoreRedis` (E RateLimiter.ts:944-1050) | none | `fixedWindowScript` :1052 (GET, SET PX, PTTL); `tokenBucketScript` :1082 (GET×2, SET PX×2); `adaptiveConsumeScript` :1135 / `adaptiveFeedbackScript` :1229 (TIME, HGET, HSET, PEXPIRE) | no | no |

PersistedQueue Redis key layout (prefix default `"effectq:"`, :730, with **no separator** before the name):
- `{p}{name}`: LIST, the ready payloads `{"id","element"}`.
- `{p}{name}:pending`: HASH id→payload, for in-flight items.
- `{p}{name}:delayed`: ZSET payload scored by visibleAt ms. Shared by retries and delayed offers.
- `{p}{name}:attempts`: HASH id→count.
- `{p}{name}:failed`: LIST, the dead letters.
- `{p}{name}:ids`: ZSET for custom-id dedup. Score is `+inf` while live and the completion time once done.
- `{p}{id}:lock`: STRING workerId with PX `lockExpiration` (default 90 s, :727). Refreshed every `lockRefreshInterval` (default 30 s, :721) by `expireAll` over `activeLockKeys` (:863-870).

A per-queue `resetQueue` fiber requeues pending items whose lock has expired (crash recovery). Timestamps come from the client clock (`clock.currentTimeMillisUnsafe()`), so clock skew between hosts shifts delayed delivery (docstring :91-94, :694-697).

---

## 6. Bun's `RedisClient` (B, bun-v1.4.2; runtime 1.4.4)

Implementation: Rust, RESP3 only, with automatic reconnect and pipelining (B `docs/runtime/redis.mdx:568-570`). Sentinel and Cluster are **unsupported**, and MULTI/EXEC "require raw commands" (:572-580).

**Options** (B `packages/bun-types/redis.d.ts:2-47`):

| Option | Default | Behaviour |
|---|---|---|
| `connectionTimeout` | 10000 | |
| `idleTimeout` | 0 | Counted from the last data the server sent. When it fires, Bun closes the client and runs `onclose`, and does **not** reconnect even with `autoReconnect`. |
| `autoReconnect` | true | |
| `maxRetries` | 20 | |
| `enableOfflineQueue` | true | |
| `tls` | | `boolean \| TLSOptions` |
| `enableAutoPipelining` | true | |

**Class surface:** `connected`, `bufferedAmount`, `onconnect`, `onclose`, `connect()`, `close()`, `send(command, args: string[])` (:72-127). There are about 400 typed methods, among them `eval/evalsha/script` :3555-3586, `publish` :2705, `subscribe/unsubscribe` :2730-2803, `duplicate(): Promise<RedisClient>` :2811, and blocking `blpop/brpop/blmove/blmpop/brpoplpush` :957-1068 and `bzpopmin/bzpopmax` :1582-1598. `psubscribe/punsubscribe` exist at runtime (B `src/runtime/valkey_jsc/valkey.classes.ts:579-581`) but are **missing from `redis.d.ts`**. Buffer pub/sub listeners are not implemented (:53-54). The module also exports a default client, `export const redis` (:3994).

**Reply conversion** (redis.d.ts:112-126, docs :336-352):
- RESP3 map → plain null-prototype object, set → array, big number → bigint, error → rejection with code `ERR_REDIS_SERVER_ERROR`.
- Typed `exists`/`sismember` return booleans, but raw `send("EXISTS")` returns a number. (measured: `send("EXISTS")` → `1`, `send("HGETALL")` → `{a:"1"}`.)
- Inside Lua the reply is RESP2-style: `EVAL "return redis.call('HGETALL',...)"` → `["a","1"]` (measured). The effect stores do their HGETALL inside Lua, so they are shape-stable.

**Pipelining:**
- Every command is auto-pipelined by default (B `src/runtime/valkey_jsc/ValkeyCommand.rs:126-130`), except AUTH, EXEC, INFO, QUIT, MULTI, WATCH, **SCRIPT**, SELECT, CLUSTER, DISCARD, UNWATCH, PIPELINE, (P)SUBSCRIBE and (P)UNSUBSCRIBE (:135-150; docs :356-372).
- A non-pipelineable command at the head of the queue waits until *nothing is in flight*, then goes alone (B `src/runtime/valkey_jsc/valkey.rs:714-745`). So `Redis.eval`'s first `SCRIPT LOAD` is a barrier on the shared connection. It happens once per script per process.
- Blocking commands (`B*`, `XREAD BLOCK`) are **not special-cased**: they are pipelineable and sit in the same in-flight FIFO.
  - (measured) With `BLMOVE src dst LEFT RIGHT 1` in flight on a client, a `PING` sent right after it resolved only after **1064 ms**.
  - (measured) The same BLMOVE on a `duplicate()` connection let `PING` on the original resolve in **0 ms**.

**MULTI/EXEC on a shared client:** (measured) Sending `MULTI`, then a `SET k2` from "another fiber", then `SET k1`, then `EXEC` gave `["OK","QUEUED","QUEUED",["OK","OK"]]`. The other fiber's SET was **captured into the transaction**. Never use MULTI through the shared `Redis.send`; use Lua.

**Reconnect** (B `valkey.rs:660-711`, docs :416-427):
- Backoff starts at 50 ms, doubles, and caps at 2000 ms (`get_reconnect_delay` :456).
- On each reconnect attempt, **in-flight commands are rejected** with `ConnectionClosed` (:706). Queued commands wait if the offline queue is enabled.
- After `maxRetries` the client is marked failed. From then on **every** `send` rejects immediately with "Connection has failed" (`send_rejection` B `valkey.rs:1471-1479`) until someone calls `connect()` (redis.d.ts:12-13).
- BunRedis never calls `connect()`, so after about 20 failed attempts (around 35 s at the 2 s cap) the layer's `Redis` stays dead until the layer is rebuilt (inference).
- (measured) During a server restart, a BLMOVE in flight was rejected with `ERR_REDIS_CONNECTION_CLOSED "Connection closed"`. A PING afterwards succeeded and `onconnect` fired twice. `onclose` did **not** fire during an auto-reconnect; it fires on a terminal close, including a manual `close()`.
- The `Reconnections` test in Bun's own suite is `test.skip` (B `test/js/valkey/valkey.test.ts:6628`).
- No re-subscribe-on-reconnect logic was found in B `src/runtime/valkey_jsc` (grep for resubscribe found nothing). Effect avoids the question by setting `autoReconnect: false` on subscribers.

**`close()` as cancellation:** a manual close rejects all in-flight and queued commands (B `valkey.rs:665-670`, `disconnect` :1493). (measured) `BLMOVE ... 0` on a duplicate was rejected with `ERR_REDIS_CONNECTION_CLOSED` 100 ms after `close()`. This is the only way to abort a blocking pop from JS: `client.send` has no AbortSignal, and Effect's `tryPromise` interruption just abandons the promise (inference).

**`duplicate()`** (B `src/runtime/valkey_jsc/js_valkey_functions.rs:2076-2101`; `js_valkey.rs:826-840`):
- Clones URL, auth, TLS, db, `autoReconnect`, `maxRetries` and timeouts. If the source is a subscriber, it restores the source's original pipelining and offline-queue flags.
- If the source is connected, it dials and resolves once connected; otherwise it returns an unconnected client.
- Docs recommend it as the way to get a second connection when one is subscribed (docs :229-244).

**Subscriber mode:**
- `subscribe` disables auto-pipelining and puts the client in subscriber state (redis.d.ts:2708-2717; `add_subscription` js_valkey.rs:858-882).
- Typed non-pubsub methods then throw synchronously with `ERR_REDIS_INVALID_STATE` (`require_not_subscriber` js_valkey_functions.rs:28-42; test valkey.test.ts:6673-6683).
- **Raw `send()` is not guarded** (`js_send` :442-484 has no state check). (measured) `send("GET")` on a subscribed client never settled in more than 60 s.
- A server error reply in subscriber mode fails the whole connection (B `valkey.rs:1156-1164`; docs :486).
- **Do not share a subscribed connection** for commands. A single subscriber connection *can* carry many channels (`subscribe(string[])`, :2746), but Effect's `Redis.subscribe` uses one connection per channel.

---

## 7. Capability table: what a BullMQ-style queue needs

"Service" means the portable `Redis.Redis`. "Bun direct" means `BunRedis.client` / `use` or a client you construct yourself.

| Need | Via `Redis` service? | Via Bun directly? | Notes |
|---|---|---|---|
| Atomic multi-key state transitions (Lua) | **Yes**: `Redis.script` + `eval`, with SHA cache and NOSCRIPT retry | `client.eval/evalsha/script` | Declare every key in KEYS. Effect's own PersistedQueue builds lock keys inside Lua (`prefix .. id .. ":lock"`, PersistedQueue.ts takeRedis), which is not Cluster-safe; Bun has no Cluster support anyway. |
| MULTI/EXEC | **No, unsafe**: interleaves with other fibers on the shared connection (measured) | Only on a dedicated `duplicate()` | Prefer Lua. |
| Plain commands, auto-pipelined | Yes (`send`, string args) | Yes, and buffers allowed | |
| Blocking pop (BZPOPMIN/BLMOVE/BRPOPLPUSH/BLMPOP) | **No**: it works but stalls *all* shared traffic for the timeout (measured) | **Yes**, on a dedicated `await client.duplicate()` per concurrent blocker | Cancel with `close()`. Use finite timeouts so a reconnect or interrupt doesn't leave a command parked. Alternative: poll the way PersistedQueue does. |
| Event fan-out via pub/sub | **Yes**: `subscribe(channel)` → `Dequeue`; publish with `send("PUBLISH", ...)` | `subscribe(channels[])`, untyped `psubscribe` | Bun subscribers don't reconnect: re-subscribe on `Dequeue` failure in a retry loop. One connection per `subscribe` call. Unbounded buffer. |
| Pattern / keyspace-notification subscribe | No | `psubscribe` (runtime only, not in `.d.ts`) | |
| Streams (XADD/XREADGROUP/XACK/XAUTOCLAIM/XTRIM), non-blocking | Yes via `send` | Yes | Bun returns RESP3 shapes (maps → objects) that differ from NodeRedis RESP2. XADD+XTRIM inside Lua are shape-stable. |
| Streams with `BLOCK` | No (same stall as blocking pops) | Dedicated connection | |
| Connection duplication | **No** | `BunRedis.client.duplicate()` | |
| Server time for delays/locks | Yes: `TIME` inside Lua (RateLimiter adaptive scripts do this) | Yes | Avoids PersistedQueue's client-clock skew. |
| Lock renewal / PEXPIRE batches | Yes (`eval`, as in `expireAllRedis`) | Yes | |
| Connection health (`onconnect`/`onclose`, `connected`) | No | Yes, but BunRedis installs no handlers on the main client | Needed to detect the "failed after maxRetries" state and call `connect()`. |
| Cluster / Sentinel | No | **Unsupported** by Bun (docs :578-580) | |
| Redis server version | LPOP with count and BLMOVE need Redis ≥ 6.2; RESP3/HELLO needs ≥ 6 (Redis docs, not in these repos: inference) | | Tested here against redis:7. |

---

## 8. Minimal layer wiring for Bun

Every identifier and signature here was checked against E source: `BunRedis.layerConfig` BunRedis.ts:121; `BunRuntime` index.ts:102 / `runMain` BunRuntime.ts:40; `Config.String` Config.ts:974; `Config.Wrap` is homomorphic, so optional keys stay optional (Config.ts:571-575); `Persistence.layerRedis` :1168; `PersistedQueue.layer`/`layerStoreRedis`/`make` :317/:1345/:177; `RateLimiter.layerStoreRedis` :1394. **It has not been compiled**, because `@effect/platform-bun` is not installed in this project.

```ts
import { BunRedis, BunRuntime } from "@effect/platform-bun"
import { Config, Effect, Layer, Schema } from "effect"
import { PersistedQueue, Persistence, RateLimiter, Redis } from "effect/persistence"

// One shared, auto-pipelined Bun RedisClient; provides Redis.Redis + BunRedis.BunRedis.
const RedisLive = BunRedis.layerConfig({ url: Config.String("REDIS_URL") })

const QueueLive = PersistedQueue.layer.pipe(
  Layer.provide(PersistedQueue.layerStoreRedis({ prefix: "myq:", pollInterval: "250 millis" }))
)
const AppLive = Layer.mergeAll(QueueLive, Persistence.layerRedis, RateLimiter.layerStoreRedis()).pipe(
  Layer.provideMerge(RedisLive) // keep Redis/BunRedis visible to app code too
)

// Dedicated blocking connection: the Redis service cannot give you one.
const blockingClient = Effect.gen(function*() {
  const { client } = yield* BunRedis.BunRedis
  return yield* Effect.acquireRelease(
    Effect.tryPromise({ try: () => client.duplicate(), catch: (cause) => new Redis.RedisError({ cause }) }),
    (c) => Effect.sync(() => c.close()) // close() also aborts an in-flight BZPOPMIN
  )
})

const program = Effect.gen(function*() {
  const q = yield* PersistedQueue.make({ name: "emails", schema: Schema.Struct({ to: Schema.String }) })
  yield* q.offer({ to: "a@b.c" })
  const redis = yield* Redis.Redis
  yield* redis.send("PUBLISH", "myq:events", "offered")
  const blk = yield* blockingClient
  const popped = yield* Effect.promise(() => blk.send("BZPOPMIN", ["myq:wait", "5"]))
  yield* Effect.log(popped)
})

BunRuntime.runMain(program.pipe(Effect.scoped, Effect.provide(AppLive)))
```

To use the effect modules without the platform package, build the service yourself with `Redis.make({ send, subscribe })` over `new RedisClient(...)`. That is exactly what BunRedis.ts:51-91 does, and the `send`/`eval` half of it was exercised here (measured).

## 9. Packages to install

- `bun add @effect/platform-bun@4.0.5`. Its published manifest has `peerDependencies: { effect: "^4.0.5" }` and `dependencies: { "@effect/platform-node-shared": "^4.0.5" }` (from `npm view`). `latest` is 4.1.3, so pin exactly to stay aligned with `effect@4.0.5` and with this research.
- No Redis npm client is needed on Bun: `RedisClient` is built into the runtime. `@types/bun` (1.4.3) is already a devDependency. `redis` (node-redis) is only needed for `NodeRedis`.
- A Redis/Valkey server ≥ 6.2 is needed. `redis:7-alpine` and `valkey/valkey:9.x` images are already pulled locally.

## 10. Recent history (E `git log -- packages/effect/src/persistence packages/platform/bun/src/BunRedis.ts`)

- `48ed32f84` 2026-10-09: `delay` option on `PersistedQueue.offer`. Redis delayed offers share the `:delayed` ZSET.
- `2c552f220` 2026-09-30 / `32baabcf8` 2026-09-23: stability-tag migration.
- `1b4461ec3` 2026-09-22: "Move unstable Effect modules to top-level paths". The import path changed from `effect/unstable/persistence` to `effect/persistence`, so older snippets are stale.
- `464d0b3e5` 2026-09-02: BunRedis loads `RedisClient` lazily so the barrel imports under Node.
- `5f37f351b` 2026-08-19: "Add Redis subscribe API".
- `c7fa11044` 2026-08-10: platform packages moved.
- Earlier changelog entries (E `packages/effect/CHANGELOG.md`): SCRIPT LOAD failures no longer cached (:3305); NOSCRIPT retry (:4015); TTLs rounded up to ms (:2622); empty `clear` fixed (:2670); PersistedQueue reliability overhaul with dead-lettering and Redis dedup growth fix (:1671); default push switched LPUSH→RPUSH (:3783).

---

## Open questions / gotchas

1. **Blocking commands on the shared client stall everything.** Measured: 1 s BLMOVE → 1064 ms PING latency. The `Redis` service offers no dedicated connection, so blocking workers need `BunRedis.client.duplicate()` (one per concurrent blocker) or polling.
2. **MULTI/EXEC through `Redis.send` is unsafe.** Another fiber's command was captured into the transaction (measured). Use Lua only.
3. **The main BunRedis client can die permanently.** After `maxRetries` (default 20) Bun marks it failed and every `send` rejects until `connect()` is called. BunRedis neither installs `onclose` nor reconnects (inference from B `valkey.rs:686-694, 1471-1479`). Consider raising `maxRetries`, or adding a supervisor that watches `client.connected` / `onclose` and calls `client.connect()`. Need to verify whether `connect()` clears `flags.failed`; this was not read.
4. **In-flight commands are rejected on every reconnect** (B `valkey.rs:706`, measured). Non-idempotent `send`/`eval` calls retried by the caller can double-apply. Make Lua scripts idempotent, for example by keying on job id.
5. **Bun subscribers never reconnect.** The `Dequeue` fails and the caller must re-subscribe; messages published in the gap are lost (Redis.ts:49-55). Each `subscribe` opens its own connection, and the queue is unbounded with no backpressure (Redis.ts:123-127). For durable events prefer Streams.
6. **Raw `send` on a subscribed Bun client hangs forever** (measured, >60 s). Typed methods throw `ERR_REDIS_INVALID_STATE` instead. Never reuse a subscriber connection for commands.
7. **RESP3 vs RESP2 shapes:** Bun returns objects for HGETALL/XREADGROUP/CONFIG GET and so on, while NodeRedis returns flat arrays. Code written against `Redis.send` is not portable across platforms unless the shaping happens in Lua.
8. **No Bun integration test for BunRedis exists in Effect** (only Node and Deno). PersistedQueue, RateLimiter and Persistence over Bun's RESP3 client are effectively untested upstream. The `Redis.make`+`eval` path was verified here; the full PersistedQueue store over Bun was not.
9. `Persistence.layerBackingRedis.clear` uses `KEYS prefix:*`, which is O(N) and blocks the server. The key prefix is just `storeId`, with no app namespace, so collisions between apps sharing a DB are possible.
10. PersistedQueue lock keys are `{prefix}{id}:lock` and are **not scoped by queue name** (PersistedQueue.ts:731). Two queues under the same prefix that use the same custom id would share a lock (inference). Use distinct prefixes or globally unique ids.
11. PersistedQueue Redis delays use client clocks (docstring :91-94), and Lua builds keys dynamically, which is not Cluster-safe. Bun doesn't support Cluster or Sentinel at all.
12. BunRedis registers its `close()` finalizer *before* `const client = new RedisClient(...)` (BunRedis.ts:42-43). If the constructor throws (bad URL), the finalizer reads `client` in its TDZ and becomes a defect instead of a clean `RedisError` (inference, not tested).
13. `layer` has error type `never`. Connection errors surface lazily as `RedisError` on the first command, not at startup. Add a startup `PING` if fail-fast is wanted.
14. Version drift: the reference tree is bun-v1.4.2, while the runtime is 1.4.4 and bun-types 1.4.3. The Redis-relevant diff is TLS-only, but re-check if Bun is upgraded. `psubscribe` exists at runtime but not in the types.
15. Open: whether Effect `tryPromise` interruption of a `send` leaves the command in Bun's in-flight queue. Inferred yes, since nothing aborts it; only `close()` frees a blocked connection. Not measured inside Effect.
