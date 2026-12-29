# Research: building a job queue on Effect 4 + Bun

Written 2026-10-15 to 2026-11-10. Each file below was written from the library
source at a pinned version, with `path:line` citations. Where a file says
"Observed" or "ran", the code was actually executed (Bun 1.4.4). Everything
else was read from source, not run.

| File | What it covers | Version |
|---|---|---|
| [effect-persisted-queue.md](effect-persisted-queue.md) | `PersistedQueue`: API, delivery semantics, memory/Redis/SQL store internals (keys, Lua, SQL tables), gaps compared with a full job queue. Example ran. | effect 4.0.5 |
| [effect-durable-queue.md](effect-durable-queue.md) | `DurableQueue`: workflow-side queue that suspends a workflow until a worker completes the item. Engine requirements. Example ran (in-memory). | effect 4.0.5 |
| [effect-redis.md](effect-redis.md) | `Redis` service, `BunRedis`, `Persistence` backing, and Bun's `RedisClient`, with a capability table for a job queue. Probed against a real Redis 7. | effect 4.0.5, Bun 1.4.4 |
| [effect-workers.md](effect-workers.md) | `Worker` / `WorkerRunner`, `BunWorker`, and typed RPC over workers (the v4 replacement for `SerializedWorker`). Crash and pool behaviour. Example ran. | effect 4.0.5 |
| [effect-website-notes.md](effect-website-notes.md) | What the effect.website blog post and the 6 API pages say. **They document 4.1.3.** | effect 4.1.3 |
| [effect-circuit-breaker.md](effect-circuit-breaker.md) | `CircuitBreaker`: keyed circuits, trip policies, memory/Redis stores, HTTP integration, **how it interacts with PersistedQueue attempts** (ran) | effect 4.1.3 |
| [effect-4.0.5-vs-4.1.3.md](effect-4.0.5-vs-4.1.3.md) | Queue-relevant changes between the version first researched and the current one | — |
| [effect-4.1.5-vs-4.2.0.md](effect-4.1.5-vs-4.2.0.md) | Queue-relevant changes in the move to 4.2.0, and the TypeScript 7 inference error that was not 4.2's | — |

**The project now installs `effect@4.2.0`** (4.0.5 → 4.1.3 on 2026-11-10, → 4.1.5 on 2026-11-24, → 4.2.0 on
2026-12-02; see `effect-4.1.5-vs-4.2.0.md`). The PersistedQueue,
DurableQueue, Redis and Workers files were written against 4.0.5. Read them together
with `effect-4.0.5-vs-4.1.3.md`. Their architecture descriptions still hold, but
several bugs they describe are fixed, and `Redis.reserve` / `deduplicate` now exist.

Source trees: checkouts of the libraries on the machine these files were written on, one per version, under
`~/reference-repos`. A cited path is relative to the repository named by its folder. They were `~/reference-repos/Effect-TS/effect-4.2.0` (current), `~/reference-repos/Effect-TS/effect-4.1.5`,
`~/reference-repos/Effect-TS/effect-4.1.3` (what the 4.1.3 files cite),
`~/reference-repos/Effect-TS/effect-4.0.5`, `~/reference-repos/oven-sh/bun`.

---

## Headline findings

### 1. Effect was upgraded from 4.0.5 to 4.1.3 (done 2026-11-10)

Between 4.0.5 and 4.1.3, upstream fixed:

- two **double-processing races**: a stale handler could settle another worker's
  claim (Redis and SQL), including when the same custom id was in flight in two
  queues;
- a **silent data-loss bug** in the Redis store.

Upstream also added:

- `Redis.reserve`: dedicated pooled connections, so blocking commands no longer stall shared traffic;
- `offer({ deduplicate: "untilExecuted" })`.

The 4.0.5 analyses still describe the architecture correctly. The version file lists
what changed.

### 2. Effect already ships a durable, at-least-once work queue: `PersistedQueue`

`effect/persistence` → `PersistedQueue.make({ name, schema, maxAttempts?, retrySchedule? })`.

**What it does:**

- `offer(value, { id?, delay? })` adds an element.
- `take(handler)` claims one element under a lock that is refreshed while the
  handler runs. Success completes it, failure retries it with the backoff schedule,
  and interruption releases it without spending an attempt.
- A crash is recovered when the lock expires: refreshed every 30 s, expiring after
  90 s on Redis and after 2 min on SQL.
- Stores: memory (tests), Redis (10 Lua scripts), SQL (pg/mysql claim with `SKIP LOCKED`).
- A SQL `offer` joins the caller's transaction, which gives a transactional outbox
  for free.

**What it lacks compared with a full job queue** (see the table in `effect-persisted-queue.md` §8):

- priorities, cron/repeat, rate limiting, progress, logs, events;
- job lookup and counts, cancel/pause;
- flows;
- any API to list or retry failed jobs.

**What doesn't fit a production worker as-is:**

- Concurrency is just "run N fibers calling `take`".
- Pickup is by **polling** (1 s default), not a blocking wake-up.

**Gotcha:** `take` re-raises the handler's error. A
`take(...).pipe(Effect.forever)` loop dies on the first failed job unless you add
`Effect.ignore` or `catch` before `forever`.

### 3. `DurableQueue` is for workflows, not a general job queue

It's a thin layer over `PersistedQueue` plus `DurableDeferred`: a workflow offers
an item and suspends until a worker finishes it.

**Durable deployments needed `effect/cluster`** (sharding plus SQL message storage) when this was written.
The in-memory engine isn't durable even with a SQL queue store. Since 2026-12-03 the library has an engine of
its own, `@trendcapital/effect-queue/workflow`, on the queue's backends: see `docs/design.md`.

**Exhausting an item's attempts parks the workflow forever:** the deferred never
resolves.

Use it only if you're adopting Effect workflows anyway.

### 4. Bun-specific sharp edges

**Redis** (`effect-redis.md`):

- `BunRedis.layer` uses **one auto-pipelined connection** for everything.
  - A blocking command on it stalls all other traffic. Measured: a 1 s `BLMOVE`
    delayed a `PING` by 1064 ms.
  - `MULTI/EXEC` on it interleaves with other fibers' commands.
  - On 4.0.5, use `BunRedis.client.duplicate()` for blockers; on 4.1.x, use `Redis.reserve`.
- Bun subscribers **don't reconnect**: a dropped connection fails the `Dequeue`,
  so wrap `subscribe` in a retry loop.
- After `maxRetries` (default 20) Bun's client rejects everything until
  `connect()` is called, and `BunRedis` never calls it. Read from source, not
  reproduced.
- No Redis Cluster or Sentinel support in Bun.
- Effect has **no Bun integration test** for Redis-backed persistence; only Node
  and Deno have one.

**Workers** (`effect-workers.md`):

- `RpcClient.layerProtocolWorker` with `BunWorker.layer` gives a typed, pooled
  worker RPC. Streams, typed errors and timeout → interrupt all work.
- **But Bun doesn't detect a worker that exited:** after `process.exit` in a worker,
  calls hang and the worker is never respawned. Node handles this.
- Uncaught throws are handled: the worker respawns after 1 s, but **every**
  in-flight call on that worker fails.
- Set `disableFatalDefects: true` on the worker-side `RpcServer.layer`. Otherwise
  one `Effect.die` fails every in-flight call on the client.
- Use `concurrency: 1, size: N` to get one job per worker (processor isolation).
- This is a worker-threads sandbox, not a process boundary.

---

### 5. A `CircuitBreaker` rejection inside a job uses up an attempt (`effect-circuit-breaker.md` §7)

A `CircuitOpen` rejection inside a `PersistedQueue.take` handler counts as a failed
attempt. In a test (Bun, memory stores), both jobs were dead-lettered on
rejections alone, even though the dependency had already recovered. The fix that
worked: catch `CircuitOpen`, sleep `retryAfter`, then `Effect.interrupt`.
Interruption releases the job without spending an attempt. The worker loop must use `Effect.exit`
rather than `Effect.ignore`, so it survives the self-interrupt. The breaker's Redis store uses
Redis `TIME`, so it isn't affected by clock skew.

## Options

| | Approach | When it fits | Cost |
|---|---|---|---|
| A | **Use `PersistedQueue` as-is** (now on 4.1.3; Redis or SQL store; N fibers per process; `layerCleanup`) | You need durable background jobs with retries, delays and dedup, and can live without priorities, cron, events, a dashboard or flows | Near zero. Polling latency of about 1 s, with no admin API for failed jobs |
| B | **`PersistedQueue` + thin extensions**: cron via `effect/cluster` `ClusterCron` or a scheduler with deterministic ids, progress/events in your own table or stream, an admin API over the store's tables/keys | You need a couple of features beyond it | Moderate. You'd be coupling to the store's internal schema, which is `unstable` and has changed recently |
| C | **Own queue on Effect**. Define an Effect-native backend interface (Schema-typed, not Redis tuples). Implement Postgres (`SKIP LOCKED` + `LISTEN/NOTIFY`) and/or Redis (Lua + marker `BZPOPMIN` on a reserved connection) | The goal is a full-featured job queue library (which "effect-queue" suggests) | High. The core (claim/finish/lock renewal/stalled sweep/retry) is the bulk of the correctness work; flows and schedulers come on top |

If you choose C, start by reading `PersistedQueue.ts`'s Redis and SQL stores.
They already solve claim, lock refresh, retry-with-schedule-replay and
dead-lettering in Effect idiom, and they are the natural seed for the core. Use `CircuitBreaker` for per-dependency protection inside handlers. Then add
what they lack, in this order:

1. a blocking wake-up instead of polling;
2. server-side time for delays, instead of the client clock (avoids skew);
3. priority;
4. events;
5. dedup modes;
6. flows.

## Not verified

- The Redis and SQL `PersistedQueue` stores were analysed from source, not run.
  Only the memory store was executed.
- None of the DurableQueue durable (SQL/cluster) wiring was run.
- The `@effect/platform-bun` examples ran in throwaway directories at 4.0.5.
  The project itself still has only `effect` installed.
