# Effect `PersistedQueue` (effect 4.0.5)

> **Version note (added 2026-11-10):** this describes 4.0.5. Later releases fix two double-processing races (Redis claim ownership, including the same custom id across queues, which is the lock-key issue flagged below; and SQL settlement fencing) and a Redis data-loss bug. They also add `offer({ deduplicate: "untilExecuted" })` and `isDeadLetterCause`. See `effect-4.0.5-vs-4.1.3.md`.

Source of truth: `~/reference-repos/Effect-TS/effect-4.0.5`, a worktree at commit `7f524e25c`, which carries the `effect@4.0.5` release tags. All `path:line` citations are relative to that root. Unless a path is given, line numbers refer to `packages/effect/src/persistence/PersistedQueue.ts` (2144 lines; I read all of it). The project installs `effect` 4.0.5 (`node_modules/effect/package.json`).

The module is `@stability unstable` (`:14`). It was rewritten as recently as rc.113 (§11). For how `DurableQueue` builds on it, see `research/effect-durable-queue.md`; that topic is not repeated here.

---

## 1. TL;DR

- **What it is:** a named, schema-typed, persistent work queue. `offer(value, { id?, delay? })` returns an id. `take(handler)` claims **one** element, runs the handler, and settles the element from the handler's `Exit`:
  - success → completed;
  - failure → retried with backoff, or dead-lettered after the last attempt;
  - interrupt → released.

  Sources: `:75-131`, `:472-497`.
- **Delivery is at-least-once, so handlers must be idempotent** (`:11-12`, `:68-69`).
- **Locks are leases with a heartbeat.** The lock is refreshed every 30 s. It expires after 90 s on Redis and 2 min on SQL, and the element is then redelivered.
  - A process crash consumes an attempt (`:117-119`).
  - Interruption does not consume one (`:491-492`).
- **Three stores:**
  - `layerStoreMemory`: volatile; for dev and tests.
  - `layerStoreRedis`: Lua scripts over a list, hashes and sorted sets.
  - `layerStoreSql`: one table, self-migrating; pg, mysql, mssql and sqlite.
- **Built-in:**
  - dedupe by custom id;
  - first-delivery `delay` (new in 4.0.3);
  - per-queue `maxAttempts` (default 10) and `retrySchedule` (default exponential from 1 s, capped at 5 min);
  - poison-message dead-lettering;
  - retention cleanup.
- **Not built-in:** priorities, cron or repeat, rate limits, progress, events, a job-status query, cancel or remove, pause, flows, a DLQ admin API, and global concurrency.
- **Verified:** I ran an in-memory example on Bun 1.4.4 with effect 4.0.5 and it worked (§9).

---

## 2. Import paths

- `import { PersistedQueue, Redis } from "effect/persistence"`.
  - The `"./persistence"` export is at `packages/effect/package.json:46` (source) and `:90` (dist).
  - The barrel is `packages/effect/src/persistence/index.ts:30`.
- The SQL store needs a `SqlClient` from `effect/sql`. Concrete drivers are separate packages (`@effect/sql-pg`, `@effect/sql-sqlite-bun`, …), and none of them is installed in this project.
- The Redis store needs a `Redis.Redis` service. On Bun, `@effect/platform-bun`'s `BunRedis.layer(...)` provides it (`packages/platform/bun/src/BunRedis.ts:99`, `:110-112`); that package is not installed either.

---

## 3. Public API (every export)

| Export | Kind | Signature / notes |
| --- | --- | --- |
| `TypeId` | const + type | `"~effect/persistence/PersistedQueue"` (`:47`, `:56`) |
| `PersistedQueue<A, R = never>` | interface | `offer`, `take` (see below; `:75-131`) |
| `PersistedQueueFactory` | `Context.Service` | `{ make<S extends Schema.Constraint>({ name, schema, maxAttempts?, retrySchedule? }): Effect<PersistedQueue<S["Type"], S["EncodingServices"] \| S["DecodingServices"]>> }` (`:140-150`) |
| `make(options)` | accessor | Same options as above; requires `PersistedQueueFactory` (`:177-186`) |
| `makeFactory` | `Effect<PersistedQueueFactory["Service"], never, PersistedQueueStore>` | Builds the factory over the current store (`:229-308`). Tests use it to put two stores in one process (`packages/sql/pg/test/Persistence.integration.test.ts:122-129`) |
| `layer` | `Layer<PersistedQueueFactory, never, PersistedQueueStore>` | (`:317-321`) |
| `layerCleanup(opts?)` | `Layer<never, never, PersistedQueueStore>` | `{ interval? = 1h, timeToLive? = 30d, failedTimeToLive? = undefined (keep forever) }`. Forks a repeating `store.cleanup`; failures are logged as warnings (`:341-364`) |
| `ErrorTypeId` | const + type | (`:373`, `:382`) |
| `PersistedQueueError` | `Schema.Error` class | `{ _tag: "PersistedQueueError", message, cause? }` (`:391-405`) |
| `PersistedQueueStore` | `Context.Service` | SPI: `offer({ name, id, element, isCustomId, delay? })`, `take({ name, maxAttempts, retryDelay })` → scoped `{ id, attempts, element }`, `cleanup({ timeToLive, failedTimeToLive })` (`:498-535`) |
| `layerStoreMemory` | `Layer<PersistedQueueStore>` | (`:553-685`) |
| `makeStoreRedis(opts?)` | `Effect<Store, never, Redis \| Scope>` | `{ prefix? = "effectq:", pollInterval? = 1s, lockRefreshInterval? = 30s, lockExpiration? = 90s }` (`:703-739`) |
| `layerStoreRedis(opts?)` | `Layer<PersistedQueueStore, never, Redis.Redis>` | (`:1345-1356`) |
| `makeStoreSql(opts?)` | `Effect<Store, SqlError, SqlClient \| Scope>` | `{ tableName? = "effect_queue", pollInterval? = 1s, lockRefreshInterval? = 30s, lockExpiration? = 2min }`. Every interval is clamped to at least 1 ms (`:1374-1400`) |
| `layerStoreSql(opts?)` | `Layer<PersistedQueueStore, SqlError, SqlClient>` | (`:2133-2144`) |

### 3.1 `offer` (`:102-105`, doc `:78-101`, implementation `:251-272`)

```ts
offer(value: A, options?: { id?: string; delay?: Duration.Input })
  : Effect<string, PersistedQueueError | Schema.SchemaError, R>
```

- **id:** when omitted, `id = crypto.randomUUID()` (`:253`). `isCustomId` tells the store whether to dedupe (`:266`).
- **delay:**
  - A zero, negative or omitted delay means immediate (`positiveDelay`, `:457-461`).
  - An **infinite delay is a silent no-op.** The id is returned, but nothing is stored and no dedupe record is written (`:98-100`, `:255-257`).
- **Encoding:** the value is encoded with `Schema.toCodecJson(schema)` before it reaches the store (`:239-241`, `:259`).

### 3.2 `take` (`:125-130`, doc `:107-124`, implementation `:273-304`)

```ts
take<XA, XE, XR>(f: (value: A, meta: { id: string; attempts: number }) => Effect<XA, XE, XR>)
  : Effect<XA, XE | PersistedQueueError, R | XR>
```

- **One element per call.** A worker is `take(f).pipe(Effect.ignore /* or catch */, Effect.forever)`, as the test suite does at `packages/effect/test/persistence/PersistedQueueTest.ts:419-436`. Concurrency is the number of such fibers.
- **The handler's failure is re-raised from `take`** after the retry has been scheduled; I verified this at runtime. An unguarded `Effect.forever` loop therefore dies on the first handler error.
- **Structure:** `store.take` runs in a scope (`Effect.scopedWith`). The handler runs inside that scope, and the store's finalizer settles the element from the scope's exit (`:279-292`). Acknowledgement completes before `take` returns.
- **Decode failures:** if the stored payload fails to decode, the error is wrapped in an internal `DeadLetter` (`:284-288`, `:445-454`). The store marks the element failed right away, regardless of attempts left, and `take` loops on to the next element (`:294-297`). Decode errors never surface (`:121-123`).

---

## 4. Data model

- **Element:**
  - user-facing: `{ id, value: A }`, plus metadata `attempts`, which is 1-based and counted **at claim** (`:117-119`, `:488-489`);
  - stored: `element` is the JSON-codec-encoded value.
- **States:**
  - Memory: `pending | processing | completed | failed` (`:563`).
  - SQL: `state ∈ {pending, completed, failed}` (`:1451-1452`, `:1513`, `:1523`). "Processing" is not a state; it is `state='pending'` with a fresh `acquired_at`/`acquired_by` lock.
  - Redis: membership-based (§7.2).
- **Retention:**
  - Completed elements are kept so that dedupe survives replays, then removed after `timeToLive` (30 d by default) by `layerCleanup`.
  - Failed elements are the dead-letter record and are kept forever unless `failedTimeToLive` is set (`:328-331`).
  - **Cleanup spans every queue in the store** (the whole SQL table, `:1725-1771`; every `${prefix}*:ids` key in Redis, `:1010`). It is not per queue.

---

## 5. Delivery semantics

### 5.1 Outcomes (store contract `:485-492`)

| Handler exit | Effect on element | Attempt counted? |
| --- | --- | --- |
| Success | completed (Memory `:635-638`, Redis `:964-966`, SQL `:1850-1852`) | yes (at claim) |
| Fail or die, attempts < max | made visible again after `retryDelay(attempts)` (Memory `:653`, Redis `:993-1001`, SQL `:1863-1866`) | yes |
| Fail or die, attempts ≥ max | `failed`, with `Cause.pretty` stored as `last_failure`/`lastFailure` (SQL `:1519-1530`, Redis `:968-983`) | yes |
| Interrupt only (`Cause.hasInterruptsOnly`) | released and re-queued immediately (Memory `:646-647` attempts -= 1; Redis `requeueRedis` `HINCRBY -1` `:1148`; SQL `attempts = attempts - 1` `:1547`) | **no** |
| Decode failure or unparsable JSON | `failed` immediately (`:640-645`, `:967`/`:984-986`, SQL `:1840-1847`) | yes |
| Process crash or lost lock | redelivered after the lock expires; failed if exhausted | **yes** (`:117-119`) |

- A cause that mixes interrupt and failure counts as a failure (`hasInterruptsOnly`).
- I verified the interrupt row on the memory store: a `take(() => Effect.never)` fiber was interrupted, and the next take saw `attempts === 1`.

### 5.2 Retry delay (`:158-171`, `:188-214`)

- The `retrySchedule: Schedule<any, number>` takes the **attempt number** as its input.
- The persisted attempt count is the schedule's state. On every failure, a fresh schedule is replayed `attempts` times, with simulated time equal to the sum of the delays (`:197-214`). Backoff therefore keeps progressing across processes. Test: `packages/effect/test/persistence/PersistedQueue.test.ts:16-48`, which sees delays of 1 s then 2 s.
- When the schedule is done, its last delay keeps being used (`:205-208`). **The schedule cannot stop retries.** Only `maxAttempts` does.
- `Schedule.upTo({ duration })` caps the *summed delays*, not wall time (`:170-171`).

### 5.3 Leases, heartbeat and stuck elements

- **Redis** (defaults: refresh every 30 s, expiry 90 s; `:718-729`):
  - Claim sets `SET {prefix}{id}:lock workerId PX lockExpiration` (`:1276-1277`).
  - A per-store fiber `PEXPIRE`s every lock in `activeLockKeys` every `lockRefreshInterval` (`:863-877`).
  - **Recovery** is `resetQueueRedis`, which runs every `lockRefreshInterval` per queue mailbox (`:792-807`, `:1080-1131`). For each `:pending` hash entry whose lock key is gone, it does one of two things:
    - re-`RPUSH`es the entry to the queue;
    - if `attempts ≥ maxAttempts`, writes a failed record with `"Lock expired after final attempt"`.
- **SQL** (defaults: refresh every 30 s, expiry 2 min; `:1393-1400`):
  - Claim sets `acquired_at = now`, `acquired_by = workerId` and `attempts + 1`.
  - `refreshLocks` bumps `acquired_at` for every sequence this store holds (`:1485-1494`, `:1554-1564`). That includes elements prefetched into the local buffer (`:1707`).
  - **Recovery is built into the poll predicate:** `acquired_at IS NULL OR acquired_at < now - lockExpiration` (`:1620`).
  - A separate sweep runs every `lockRefreshInterval` and flips exhausted rows with expired locks to `failed` (`:1590-1606`).
  - Tests: `packages/sql/pg/test/Persistence.integration.test.ts:30-72` (refresh), `:153-174` (crash recovery: attempts 1 → 2), `:176-213` (final-attempt crash → failed).
- **Memory:** there is no lease. A crash loses everything.
- **Ack durability:**
  - complete, retry and fail are retried with exponential backoff (200 ms × 1.5, capped at 5 s) for up to `lockExpiration` (`:436-440`). After that the failure becomes a **defect** (`Effect.orDie`, `:955-960`, `:1495-1508`).
  - SQL acks are fenced by `acquired_by = workerId` (`:1515`, `:1527`, `:1539`, `:1549`). If another worker re-claimed the row after the lock expired, the stale ack is a silent no-op.
- **Heartbeat caveat (inference):** the heartbeat is a fiber in the same process. If the event loop is blocked longer than `lockExpiration`, or the process pauses (GC, SIGSTOP), another worker re-claims the element and it runs twice.

### 5.4 Delay (`:88-101`, changeset in `packages/effect/CHANGELOG.md:219`, under 4.0.3)

- The element is never delivered before the delay elapses. It is typically delivered within `pollInterval` afterwards.
- **The delay does not count an attempt.** Test: `PersistedQueueTest.ts:146-165`.
- **The delay of a duplicate offer is ignored.** Test: `PersistedQueueTest.ts:202-219`.
- **SQL:**
  - Uses the database clock and rounds **up** to whole seconds (`:1367-1368`, `:1432-1445`).
  - On mysql and sqlite it adds +1 s to cover sub-second truncation (`:1443`).
  - On pg it uses `clock_timestamp()`, so a delay offered inside a long transaction is measured from the offer, not from the start of the transaction (`:1434-1441`).
  - **Retry delays are also rounded up to whole seconds** (`secondsFromNow`, `:1433`, `:1536`).
- **Redis:** `visibleAt` uses the *offering* process's clock (`:908`) and is compared against the *polling* worker's clock (`:820`), so clock skew shifts delivery (`:695-697`).

---

## 6. Ordering, concurrency, dedupe

### Ordering (none of this is documented as a guarantee; read from the code)

- **Memory:**
  - FIFO by insertion. The scan iterates a `Set` in insertion order (`:613-620`).
  - Retried and interrupted elements are re-added at the tail (`:656`).
  - Verified with a single taker: offering 1 to 5 delivered `["1","2","3","4","5"]`.
- **Redis:**
  - FIFO list (`RPUSH` / `LPOP`; `:906`, `:1268`).
  - Due delayed and retry entries are appended to the tail when they become due, at most 100 per poll (`:1260-1266`).
  - Interrupt requeue goes to the tail (`:1152`).
- **SQL:** `ORDER BY visible_at ASC, sequence ASC` (`:1621`). Immediate offers use `visible_at = NOW()`. On pg that is the transaction start time (`:1417`, `:1452`).
- **With more than one taker, ordering is only per claim batch.** No per-key or group ordering exists.

### Concurrency

- **Taking:**
  - Each store keeps one poller fiber per queue name (an `RcMap` mailbox, idle TTL 30 s; `:765-861`, `:1573-1723`).
  - The poller claims a batch of size `takers.current`, the number of fibers blocked in `take` in this process (`:829`, `:1699`), and hands it out through a local `Queue`.
  - It waits on `takenLatch` until the buffer drains before polling again (`:847`, `:1710`).
  - An empty poll sleeps `pollInterval` or until the local nudge latch opens. A local `offer` opens that latch (`:407-434`, `:922`, `:1802`).
  - **Cross-process offers are seen only at the next poll** (1 s by default).
- **Multiple processes:**
  - Redis: Lua scripts are atomic.
  - pg: `FOR UPDATE SKIP LOCKED` (`:1622`).
  - mysql: `SELECT … FOR UPDATE SKIP LOCKED` followed by an `UPDATE`, in one transaction (`:1630-1657`).
  - sqlite: a single writer (`:1676-1691`).
  - mssql: a CTE `UPDATE … OUTPUT` with **no `READPAST`/`UPDLOCK` hints** (`:1658-1674`). Inference: under contention this blocks rather than skips.
  - Test: two pg stores × 2 workers process 20 elements exactly once (`packages/sql/pg/test/Persistence.integration.test.ts:115-151`).
- **Global concurrency:** there is no global or per-queue concurrency limit across processes, and no rate limit.

### Ids and dedupe

- **Dedupe is per queue name** (#7006). Test: `PersistedQueueTest.ts:240-250`.
- **Memory:** dedupes on every id (`:592`).
- **SQL:** a unique index on `(id, queue_name)` plus `ON CONFLICT DO NOTHING` / `INSERT IGNORE` / `MERGE` / `INSERT OR IGNORE` (`:1448-1475`, `:1961-1971`).
- **Redis:** only **custom** ids get a dedupe record. `ZADD :ids NX +inf id` gates the push (`:1041-1078`). Generated ids are plain `RPUSH`/`ZADD` (`:906`, `:911`).
  - On completion the score becomes `now`, which makes it trimmable by `timeToLive` (`:1173`).
  - Failed ids stay at `+inf` until `failedTimeToLive` trims the failed list (`:1121`, `:1228`, `:1305-1336`).
- **Dedupe lifetime:**
  - Completed: until cleanup removes the record. That only happens if `layerCleanup` (or `store.cleanup`) runs; **without it, completed records accumulate forever.**
  - Pending: never expires (`PersistedQueueTest.ts:377-398`).
  - Failed: until `failedTimeToLive`.
- **There is no "replace" or "update payload" on a duplicate.** The first offer wins.

### Schema and serialization

- `schema: S extends Schema.Constraint` (`packages/effect/src/Schema.ts:807`). Values pass through `Schema.toCodecJson(schema)` (`:239`). Non-JSON types such as `BigInt` and `Date` therefore work: tests use `Schema.BigInt` (`PersistedQueueTest.ts:7-9`), and my example used `Schema.Date`.
- **Schema services:** the schema's encoding and decoding services become the queue's `R` (`:148`).
- **Schema evolution:** a payload stored under an older schema that fails to decode is **dead-lettered immediately** (§5.1), not retried. Plan migrations accordingly.
- **Payload size limits:**
  - SQL `element`: `TEXT` on pg and sqlite, `MEDIUMTEXT` on mysql (`:2031`), `NVARCHAR(MAX)` on mssql.
  - SQL `id` and `queue_name`: `VARCHAR(255)` after migration 0002 (`:2019-2020`).

---

## 7. Store implementations

### 7.1 Memory (`:553-685`)

- **Structures:** `Map<name, { latch, entries: Map<id, Entry>, pending: Set<Entry> }>` (`:567-573`).
- **take:** closes the latch, scans `pending` (skipping entries with `attempts ≥ maxAttempts`), and claims the first entry with `visibleAt ≤ now`. When nothing is due, it waits on the latch, racing a sleep until the next `visibleAt` (`:607-626`). Every take loop scans **all** pending entries, so it is not meant for large delayed backlogs (`:546-547`).
- **Clock:** uses `Clock`, so it works with `TestClock`.

### 7.2 Redis (`:703-1336`)

**Key layout** (`:730-739`), with default prefix `effectq:`:

| Key | Type | Contents |
| --- | --- | --- |
| `{p}{name}` | list | ready payloads `{"id","element"}` as JSON |
| `{p}{name}:pending` | hash | id → payload, for in-flight elements |
| `{p}{name}:delayed` | zset | payload scored by `visibleAt` ms; holds both delayed offers and retries |
| `{p}{name}:attempts` | hash | id → attempt count |
| `{p}{name}:ids` | zset | custom-id dedupe; score `+inf` while live or failed, completion ms once done |
| `{p}{name}:failed` | list | DLQ records `{id, element, attempts, lastFailure, failedAt}` |
| `{p}{id}:lock` | string, PX TTL | holder `workerId`. **Not namespaced by queue name** (`:731`) |

**Lua scripts** (all run through `Redis.script` and `redis.eval`, `:752-761`):

| Script | Lines | What it does |
| --- | --- | --- |
| `offerRedis` | `:1041-1059` | `ZADD ids NX +inf`, then `RPUSH` if new |
| `offerDelayedRedis` | `:1061-1078` | Same, but `ZADD delayed` |
| `takeRedis` | `:1234-1288` | Move ≤ 100 due delayed entries to the list, `LPOP queue n`; for each: `cjson.decode(payload).id`, `SET lock PX`, `HSET pending`, `HINCRBY attempts` |
| `completeRedis` | `:1158-1177` | `DEL lock`, `HDEL pending/attempts`, `ZADD ids XX now` |
| `retryRedis` | `:1179-1198` | `DEL lock`, `HDEL pending`, `ZADD delayed visibleAt` |
| `failedRedis` | `:1200-1232` | `DEL lock`, `HDEL pending/attempts`, `RPUSH failed`, `ZADD ids XX +inf` |
| `requeueRedis` | `:1133-1156` | Interrupt or shutdown: `DEL lock`, `HDEL pending`, `HINCRBY attempts -1`, `RPUSH queue` |
| `resetQueueRedis` | `:1080-1131` | Stuck-element recovery (§5.3) |
| `expireAllRedis` | `:1290-1301` | Lock heartbeat (`PEXPIRE`) |
| `trimFailedRedis` | `:1303-1336` | Pops failed-list heads older than the cutoff, 1000 per call, and `ZREM`s their ids |

Other Redis behaviour:

- **Cleanup** uses `SCAN MATCH {p}*:ids` / `{p}*:failed` with `ZREMRANGEBYSCORE` (`:1007-1037`).
- **Mailbox finalizer:** when the mailbox goes idle (30 s without a take), elements still in the local buffer are re-queued (`:774-790`).
- **The attempt count survives retries** in the `:attempts` hash. It is deleted on complete or fail.

### 7.3 SQL (`:1374-2124`)

- **Migrations:** run automatically through `Migrator` into the table `{tableName}_migrations` (`:1405-1410`).
  - `0001_create_table` (`:1896-2001`).
  - `0002_upgrade_schema` (`:2002-2123`): replaces the `completed` boolean with `state` and adds `visible_at`. sqlite and mssql rebuild the table.
  - Test: pglite runs it idempotently (`packages/sql/pglite/test/PersistedQueue.test.ts:12-37`).
- **Final pg columns:** `sequence BIGINT PK, id VARCHAR(255), queue_name VARCHAR(255), element TEXT, state VARCHAR(10), attempts INT, last_failure TEXT, visible_at, acquired_at, acquired_by UUID, created_at, updated_at`.
- **Indexes:**
  - `idx_{t}_id` UNIQUE `(id, queue_name)`;
  - `idx_{t}_update` `(sequence, acquired_by)`;
  - `idx_{t}_take` `(queue_name, visible_at) WHERE state='pending'`. This is a partial index; on mysql it is `(queue_name, state, visible_at)` instead (`:2110-2122`).
- **Claim queries, per dialect** (`:1608-1692`): every dialect selects `state='pending' AND attempts < maxAttempts AND visible_at <= now AND lock free-or-expired`, orders by `(visible_at, sequence)`, limits to the number of takers, and sets the lock while incrementing `attempts`.
- **Single table for all queues:** one table holds every queue, keyed by `queue_name`. `tableName` is the only isolation knob.
- **Transactional offer:** `offer` uses the ambient `SqlClient`, so it can run inside a user transaction. `PersistedQueueSqlTest.ts:44-58` offers inside `sql.withTransaction`. Inference: this gives you a transactional outbox for free, because the job becomes visible only when the transaction commits. That is a real advantage over Redis-only job queues.

---

## 8. What is NOT supported, compared with a full job queue

| Feature | Status |
| --- | --- |
| Delayed jobs | **Yes**, `offer({ delay })`, since 4.0.3 (first delivery only) |
| Retries, backoff, attempts | **Yes**, but per queue only. There is no per-job override, and `retrySchedule` cannot stop retrying early |
| Dedupe or idempotency key | **Yes**, custom `id`, per queue; no TTL-based debounce |
| DLQ | Partial. `failed` state rows or the Redis `:failed` list. There is **no API** to list, inspect, retry or requeue failed jobs; you edit the store by hand |
| Priorities | No |
| Repeat or cron | No (`effect/cluster` has `ClusterCron` separately) |
| Rate limiting or global concurrency | No. Concurrency is the number of fibers per process (`effect/persistence` `RateLimiter` is a separate module) |
| Progress, logs, return values | No. The handler's return value goes only to the `take` caller and is not persisted |
| Events (completed, failed, …) or queue events stream | No |
| Job status query, getJob, counts, metrics | No |
| Cancel or remove a job, pause or resume a queue, drain | No. Interrupting a handler re-queues the element |
| Flows, parent-child, batches | No (see `DurableQueue` or workflows) |
| Stalled-job detection | Yes, implicitly, through lock expiry (§5.3) |
| Retention | `layerCleanup` (completed 30 d, failed kept forever) |

---

## 9. Minimal working example (Bun 1.4.4 + effect 4.0.5, in-memory). Ran successfully

I ran this as `bun pq.ts` from a scratch directory in this repo. It also type-checked with the project's `tsc` 7.0.2 (`--strict --noUncheckedIndexedAccess`, bundler resolution, no errors). The scratch dir has been deleted.

```ts
import { Effect, Layer, Schedule, Schema } from "effect"
import { PersistedQueue } from "effect/persistence"

const Job = Schema.Struct({ to: Schema.String, n: Schema.BigInt, at: Schema.Date })

const program = Effect.gen(function*() {
  const queue = yield* PersistedQueue.make({
    name: "emails",
    schema: Job,
    maxAttempts: 3,
    retrySchedule: Schedule.spaced("50 millis")
  })
  const log: Array<string> = []
  const t0 = Date.now()

  // one take = one element; loop it, swallow handler errors, N fibers = concurrency
  const worker = (w: number) =>
    queue.take((job, { id, attempts }) =>
      Effect.gen(function*() {
        log.push(`w${w} ${id} n=${job.n} attempt=${attempts} +${Date.now() - t0}ms`)
        if (job.to === "flaky" && attempts < 2) return yield* Effect.fail("transient")
        if (job.to === "poison") return yield* Effect.fail("always")
      })
    ).pipe(Effect.ignore, Effect.forever)
  yield* Effect.forkScoped(worker(1))
  yield* Effect.forkScoped(worker(2))

  const a = yield* queue.offer({ to: "a", n: 1n, at: new Date() }, { id: "job-a" })
  const dup = yield* queue.offer({ to: "a", n: 999n, at: new Date() }, { id: "job-a" }) // ignored
  yield* queue.offer({ to: "flaky", n: 2n, at: new Date() }, { id: "job-flaky" })
  yield* queue.offer({ to: "poison", n: 3n, at: new Date() }, { id: "job-poison" })
  yield* queue.offer({ to: "later", n: 4n, at: new Date() }, { id: "job-delayed", delay: "200 millis" })
  yield* Effect.sleep("600 millis")
  return { a, dup, log }
})

const Live = PersistedQueue.layer.pipe(Layer.provideMerge(PersistedQueue.layerStoreMemory))
// durable alternatives:
//   PersistedQueue.layerStoreSql().pipe(Layer.provide(<SqlClient layer>))
//   PersistedQueue.layerStoreRedis().pipe(Layer.provide(BunRedis.layer({...})))
// plus, in one instance: PersistedQueue.layerCleanup()
Effect.runPromise(program.pipe(Effect.scoped, Effect.provide(Live))).then((r) => console.log(JSON.stringify(r, null, 2)))
```

Output:

```
"a": "job-a", "dup": "job-a",
w1 job-a n=1 attempt=1 +3ms
w2 job-flaky n=2 attempt=1 +4ms
w1 job-poison n=3 attempt=1 +4ms
w1 job-poison n=3 attempt=2 +56ms
w2 job-flaky n=2 attempt=2 +56ms        <- succeeded on retry
w1 job-poison n=3 attempt=3 +106ms      <- exhausted (maxAttempts 3), now failed, never redelivered
w1 job-delayed n=4 attempt=1 +202ms     <- delay honoured, attempt not consumed
```

What the output shows:

- The duplicate `job-a` offer (n=999) was never delivered.
- **A second script also ran:**
  - An interrupted handler was redelivered with `attempts: 1`.
  - Single-taker order was FIFO.
  - `take(() => Effect.fail("boom"))` failed with `"boom"`.

The SQL and Redis stores were **not** run: no driver or Redis server is set up in this project.

---

## 10. Wiring notes

- The store layers are scoped. They fork their pollers, heartbeats and sweeps (`:792-807`, `:865-877`, `:1554-1564`). Keep the layer alive for the life of the worker process.
- The SQL store runs migrations when the layer is built. A migration failure becomes a defect (`Effect.orDie`, `:1405`).
- `layerCleanup` should run in **one** instance. Racing instances are harmless (`:333-335`).
- Producer-only processes can use the same store layer. They create no pollers until something calls `take` (mailboxes are created lazily, `:930`, `:1817`).

---

## 11. Recent history (`git log --oneline -- packages/effect/src/persistence/PersistedQueue.ts`)

- `48ed32f84` (#8907, shipped in 4.0.3): `offer({ delay })` for all three stores.
- `32baabcf8` and `1b4461ec3`: stability-annotation and path moves (from `effect/unstable/persistence` to `effect/persistence`).
- `9b517ad28` (#7547, rc.113; `packages/effect/CHANGELOG.md:1671`), a **major rework**:
  - retry policy moved onto `make()`;
  - attempts are counted on claim;
  - retries follow a `Schedule`;
  - dead-lettering of exhausted and undecodable elements;
  - retention cleanup;
  - ack retries;
  - storage schema fixes (migration 0002);
  - local poll wake-ups;
  - a memory take race fixed;
  - a Redis dedupe growth fix.
- Earlier changes: `f99c508a0` (SQLite delivery fix), `26db404a3` (SQL migrations), `32e4a69b3` (per-queue custom-id dedupe), `884905232` (decode failures count as attempts), `c15e16ad1` (Redis script fixes), `2b7ce2b51` (SQL lock refresh for acquired elements).
- Test-only commits after #8907: `788eced01`, `8b097ac4b`.

The examples repo (`~/reference-repos/Effect-TS/examples`) has **no** PersistedQueue usage (grep was empty). The only in-repo consumer is `DurableQueue` (`packages/effect/src/workflow/DurableQueue.ts`).

---

## Open questions / gotchas

1. **`take` re-raises handler errors.** Unless you add `Effect.ignore`/`catch` before `Effect.forever`, one failing job kills the worker loop. Ack failures that outlast `lockExpiration` surface as **defects** from `take`.
2. **The Redis lock key is `{prefix}{id}:lock`, with no queue name in it** (`:731`), yet custom-id dedupe is per queue.
   - Inference, untested: if the same custom id is in flight in two queues, completing one `DEL`s the other's lock. `resetQueueRedis` then re-queues the second element while it is still running, so it runs twice.
   - Avoid it by putting the queue name in custom ids, or by using a separate `prefix` per queue.
3. **Redis prefetch versus the heartbeat (inference).**
   - Elements claimed into a process's local buffer get Redis locks at claim, but they join `activeLockKeys` only when a taker receives them (`:954`).
   - If they sit in the buffer longer than `lockExpiration` (90 s), they can be re-queued and delivered twice.
   - SQL does not have this problem: it refreshes buffered sequences (`:1707`).
4. **Redis recovery only runs where some process has an active mailbox** for that queue, meaning a `take` within the last 30 s. A queue with no consumers never recovers stuck elements, but nothing would consume them anyway.
5. **Redis `LPOP key count`** requires Redis 6.2 or later (inference from the Redis command docs; the code does not check). Delayed promotion is capped at 100 per poll (`:1260`), so a burst of due delayed jobs drains at about 100 per `pollInterval` per queue.
6. **`maxAttempts` is read per process and per mailbox.**
   - SQL captures it when the mailbox is created (`:1576`).
   - Redis's reset pass reads the last value set by `take` (`:929`).
   - Calling `make` twice with the same name and different `maxAttempts` in one process, or across processes, is inconsistent. Inference.
7. **SQL granularity is whole seconds** for delays and retries: `Schedule.spaced("200 millis")` becomes 1 s, and mysql and sqlite delays get +1 s. Pickup latency across processes is up to `pollInterval` (1 s).
8. **Cleanup is opt-in and store-wide.** Without `layerCleanup`, completed rows and Redis `:ids` entries grow forever. With it, the dedupe window is `timeToLive`: a re-offer after 30 d runs the job again.
9. **Schema changes:** an old payload that fails to decode is dead-lettered on its first take, with no retry, so deploy decoders that are backward-compatible.
10. **No admin surface.** Requeue a failed job by hand. In SQL: `UPDATE … SET state='pending', attempts=0, visible_at=NOW()`. In Redis: move the record from `:failed` back to the list as `{"id","element"}`, and reset `:attempts` and `:ids`. Both are inferences from the queries above and untested.
11. **The pg `NOW()` used for immediate `visible_at`** is the transaction start time, so jobs offered inside a long transaction sort earlier than their commit order. Visibility still waits for the commit.
12. **For a full job queue project:** the SQL store plus the transactional offer, the leases and the Schedule-based retries are a solid core. Priorities, cron, rate limits, events, progress, job introspection and DLQ tooling all have to be built on top, or as a custom `PersistedQueueStore`. The SPI is small (`:498-535`), but it carries no hooks for priority or job introspection.
