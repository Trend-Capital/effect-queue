# effect 4.0.5 (pinned) vs 4.1.3 (latest): changes relevant to a queue

The project's lockfile pins `effect@4.0.5`, released 2026-10-15. The latest release
is `4.1.3`, published 2026-11-10, and that is the version the effect.website API
pages document (see `effect-website-notes.md`). The source-based files in this
directory (`effect-persisted-queue.md`, `effect-redis.md`, `effect-workers.md`,
`effect-durable-queue.md`) describe 4.0.5.

Source: `git log effect@4.0.5..effect@4.1.3` in `~/reference-repos/Effect-TS/effect`,
filtered to `packages/effect/src/{persistence,workflow,workers}` and
`packages/platform/bun/src/{BunRedis,BunWorker*}.ts`. The notes quote each commit's changeset.

**Done 2026-11-10: the project now installs 4.1.3.** Reason for upgrading before building on PersistedQueue's Redis or
SQL stores.** Of the fixes below, two (Redis claim ownership and SQL settlement
fencing) close double-processing races, and one (lone-surrogate payloads) fixes
silent data loss. All three are in the stores a production queue would use.

## Correctness fixes in PersistedQueue stores

| Commit | Change | Impact on 4.0.5 |
|---|---|---|
| `4f0fad1c9` (#9229) | Redis store: settlements and lock refreshes are fenced by a per-acquisition lock. A stale handler can no longer release another live claim, **including one with the same custom id in another queue**. | 4.0.5 can double-process. A handler whose lock lapsed can settle or refresh someone else's claim. This explains the "lock key lacks queue name" issue flagged in `effect-persisted-queue.md`. **The lock format is incompatible with older workers on the same prefix**: stop every old worker and let its locks expire before starting upgraded ones. |
| `9c960111d` (#9235) | Redis store no longer drops entries whose payload or custom id contains a lone UTF-16 surrogate. | Silent data loss on 4.0.5 for such payloads. |
| `d9e2d1221` (#9606) | SQL store: settlements and lock refreshes are fenced by acquisition. A handler whose lock lapsed can no longer complete, fail, retry or release a row after the store re-claims it. | Same race as the Redis store, on SQL. |
| `7e94505ed` (#9715) | Fix SQL Server deadlocks in offers and claims. | MSSQL only. |
| `c0be8f6c9` (#10318) | Preserve SQLite retry precision. | SQLite only. |

## New features

| Commit | Feature |
|---|---|
| `251e9c91b` (#10316) | `offer(..., { deduplicate: "untilExecuted" })`: a custom id can be offered again once its element completed or failed its final attempt. The default (`"untilRemoved"`) keeps the id reserved until cleanup removes the record. This allows "at most one in flight per key" semantics, the BullMQ `jobId` and simple-dedup pattern. |
| `45c467a10` (#9828) | `Redis.reserve`: leases a **dedicated pooled connection** (`Redis.Connection` with `send`/`eval`), so blocking commands (`BLPOP`, `BZPOPMIN`, `XREAD BLOCK`) don't stall the shared connection. `BunRedis.layer` accepts `maxConnections` (10), `minConnections` (0), `idleTimeout` (60 s) and `acquireTimeout`. **Breaking:** `Redis.make` requires `connect`, and hand-written `Redis` services need `reserve`. This is the main missing piece for a BullMQ-style worker loop on Effect's `Redis` service. On 4.0.5 you would drop to the raw Bun client for blocking commands. |
| (4.1.3) | `PersistedQueue.isDeadLetterCause`: lets custom stores mark payloads that can't be decoded as failed immediately. |

## Persistence key-layout change (`f97711f43`, #9223)

`Persistence` stores on the KeyValueStore and Redis backings are now isolated:
entries are stored as `<storeId>:<key>`. For `layerRedis`, keys are unchanged unless the store
id contains `%` or `:`. For `layerKvs`, all existing entries become unreachable. This doesn't
affect PersistedQueue, but it matters if you also use `PersistedCache`.

## Workflow (DurableQueue's engine)

Several fixes to the in-memory workflow engine and interruption handling:

- `188c2b014`: cleanup ordering on early interruption.
- `6a5d86c47`: replay finalizers after a defect.
- `33d30883a`: resume parent workflows when a suspended child is interrupted.
- `137757ad9`: replay a raced workflow when runner shutdown interrupts its activity.
- `0386f8829`: duplicate compensations after replay.
- `425cedb58`, `403298ac4`: memory-engine interruption on completion.

If you go the DurableQueue route, use 4.1.3.

## Workers / BunWorker

No changes to `effect/workers`, `BunWorker` or `BunWorkerRunner` between 4.0.5 and
4.1.3, so `effect-workers.md` applies unchanged.

## Other persistence changes (FYI)

These are RateLimiter fixes. They matter if you build queue rate limiting on
`effect/persistence/RateLimiter`.

- `ef81e9dbd`: isolate RateLimiter Redis keys.
- `0d338bb6f`: keep capped fixed-window limits open for the full window.
- `03255832d`: honor zero limits.
- `c3983f4db`: fix fractional Redis fixed-window limits.

Separately, `785577e86` added `effect/persistence/CircuitBreaker` (since 4.0.7).
