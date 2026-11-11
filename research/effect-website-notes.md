# effect.website pages: what they say (and which version they describe)

Read 2026-11-10. **The API pages document `effect@4.1.3`**, not the `4.0.5` this
project pins. Anything marked "Since v4.0.7" or later, or added after 4.0.5,
does not exist in the installed version. See `effect-4.0.5-vs-4.1.3.md` for what
changed. The source-based files in this directory describe 4.0.5.

Pages:

1. Blog post: https://effect.website/blog/module-of-the-week/persisted-queue (Maxwell Brown, updated 2026-09-16)
2. https://effect.website/docs/v4/api/effect/persistence/PersistedQueue (part of this page was summarised by the fetcher, not quoted; those items are marked [S])
3. https://effect.website/docs/v4/api/effect/workflow/DurableQueue
4. https://effect.website/docs/v4/api/effect/workers/Worker
5. https://effect.website/docs/v4/api/platform-bun/BunWorker
6. https://effect.website/docs/v4/api/effect/persistence/Redis
7. https://effect.website/docs/v4/api/platform-bun/BunRedis

All of these modules are marked **unstable**.

---

## 1. Blog: "Module of the Week: PersistedQueue"

**Why it exists.** Background jobs should survive API and worker restarts: a job
stays persisted until a worker acknowledges it. Producers and consumers scale
independently. The post came out of a conversation about `effect-mq`, an
Effect-native BullMQ alternative from Warp, whose author did not know this module
existed.

**Recommended patterns**

- Define one named queue with a schema. Share it across processes through the
  same store: Redis in production, memory in tests. Swap layers, not code.
- Give jobs a stable id (`{ id: "deslop:041" }`) so a resubmitted job is deduplicated.
- Worker = `queue.take(handler)` + `Effect.catchTag` for expected errors + `Effect.forever`.
- Retries: `maxAttempts` + `retrySchedule` on `PersistedQueue.make`.
- Redis store: tune `lockRefreshInterval` / `lockExpiration`.
- Handlers must be safe to re-run. The example handler overwrites any previous result.

**Stated semantics**

- `take` acquires a lock. While the handler runs, the lock is refreshed periodically.
  If the worker crashes, refreshes stop, the lock expires, and another worker can
  claim the job.
- On handler failure, the lock is released and a retry is scheduled.
- `maxAttempts: 3` = 1 attempt + up to 2 retries. After that the job is marked
  failed and no longer offered.
- Default lock settings: refresh every 30 s, expire after 90 s.
- Trade-off: a shorter expiration lets a dead worker's job be picked up sooner,
  but a brief network blip can make a live worker lose its lock mid-job. Keep the
  refresh interval well under the expiration.

**Code (verbatim; note it uses `@effect/platform-node`, swap in `BunRedis` / `BunServices` for Bun)**

```ts
// queue.ts
import { Context, Layer, Schema } from "effect"
import { PersistedQueue } from "effect/persistence"
import { NodeRedis } from "@effect/platform-node"

export const PostJob = Schema.Struct({
  postId: Schema.NonEmptyString,
  text: Schema.NonEmptyString,
})

export class PostsQueue extends Context.Service<PostsQueue>()("PostsQueue", {
  make: PersistedQueue.make({
    name: "posts",
    schema: PostJob,
  }),
}) {}

export const QueueLayer = Layer.effect(PostsQueue, PostsQueue.make).pipe(
  Layer.provide(PersistedQueue.layer),
  Layer.provide(PersistedQueue.layerStoreRedis()),
  Layer.provide(NodeRedis.layer({ url: "redis://redis:6379" })),
)

export const QueueLayerTest = Layer.effect(PostsQueue, PostsQueue.make).pipe(
  Layer.provide(PersistedQueue.layer),
  Layer.provide(PersistedQueue.layerStoreMemory),
)
```

```ts
// api.ts
const api = Effect.gen(function* () {
  const queue = yield* PostsQueue
  yield* queue.offer({ postId: "041", text: "..." }, { id: "deslop:041" })
})
api.pipe(Effect.provide(QueueLayer), Effect.runPromise)
```

```ts
// worker.ts
const worker = Effect.gen(function* () {
  const queue = yield* PostsQueue
  const deslopper = yield* Deslopper
  yield* queue
    .take((job) => deslopper.process(job))
    .pipe(
      Effect.catchTag("DeslopError", Effect.logError),
      Effect.forever, // Continue taking work from the queue forever
    )
})
const WorkerLayer = Layer.merge(QueueLayer, Deslopper.layer).pipe(
  Layer.provide(NodeServices.layer),
)
worker.pipe(Effect.provide(WorkerLayer), Effect.runPromise)
```

```ts
// retries
PersistedQueue.make({
  name: "posts",
  schema: PostJob,
  maxAttempts: 3,
  retrySchedule: Schedule.spaced("5 seconds"),
})

// locks
PersistedQueue.layerStoreRedis({
  lockRefreshInterval: "10 seconds", // default is 30 seconds
  lockExpiration: "30 seconds", // default is 90 seconds
})
```

The post does not mention concurrency (one `take` processes one element; run
several fibers for parallelism), delayed jobs, deduplication modes, or cleanup.

---

## 2. PersistedQueue API page (4.1.3)

- **Delivery: at-least-once.** If the process crashes between handler success and
  the ack, the element is redelivered.
- `make({ name, schema, maxAttempts?, retrySchedule? })`. Defaults:
  - `maxAttempts`: **10**.
  - `retrySchedule`: exponential, starting at 1 s and capped at 5 min.
  - The retry schedule is *replayed* up to the persisted attempt count, so the
    delays progress correctly across processes. Its input is the attempt number.
  - Because replay sums the computed delays, `Schedule.upTo` caps that sum, not
    wall-clock time.
- `PersistedQueue<A, R>` interface:
  - `offer(value, { id?, delay?, deduplicate? })` → `Effect<string /* id */, SchemaError | PersistedQueueError, R>`.
    `deduplicate` is **4.1.x only**.
  - `take(f: (value, { attempts, id }) => Effect)`. One value per `take`.
    - Success → complete.
    - Failure → retry, or fail at `maxAttempts`.
    - Interruption → release without counting an attempt.
- **Deduplication** (4.1.x):
  - By default, offering a duplicate id is ignored.
  - With `deduplicate: "untilExecuted"`, the id can be reused once the element
    has completed or failed for the last time.
  - `undefined` = `"untilRemoved"`.
- Stores:
  - `layerStoreMemory`: process-local; scans delayed elements on every take; dev and tests only.
  - `layerStoreRedis({ lockExpiration?, lockRefreshInterval?, pollInterval?, prefix? })`: uses lists, hashes and sorted sets.
    - Exhausted elements move to a failed list.
    - Delayed offers share the retry zset, scored by the offerer's clock and released by the poller's clock, so **clock skew shifts delivery**.
  - `layerStoreSql({ ..., tableName? })`: per-acquisition locks; delays use the DB clock, rounded up to whole seconds.
    - Gotcha: an `"untilExecuted"` offer inside a REPEATABLE READ transaction (MySQL default) checks the id against a stale snapshot and may be ignored.
- `layerCleanup({ timeToLive?, failedTimeToLive?, interval? })`:
  - Completed elements are kept 30 days by default; failed ones forever unless `failedTimeToLive` is set.
  - Run it on one instance; concurrent runs are safe but redundant.
- `isDeadLetterCause` (**Since 4.1.3**): a payload that can't be decoded is marked failed immediately.
- `PersistedQueueStore` (low-level service): `offer`, `take` (scoped claim returning `{ attempts (1-based), element, id }`), `cleanup`.
  Implement it to write a custom backend.
- **Upgrade warning (4.1.x Redis store):**
  - The lock format is incompatible with older workers on the same prefix. Stop all
    old workers and let their locks expire before starting new ones.
  - Don't flush the existing Redis data.

## 3. DurableQueue API page

- A workflow calls `process(queue, payload)`. This encodes the payload, offers it to a
  named `PersistedQueue` with a `DurableDeferred` token, and suspends. A worker
  (`makeWorker` / `worker` layer, `{ concurrency? }`) runs the handler and records
  its `Exit` through the token, and the workflow resumes.
- At-least-once. If an item exhausts its attempts, the deferred never resolves and
  **the workflow stays parked** until the item is requeued manually.
- `make({ name, payload, success?, error?, idempotencyKey })`.
- Matches the 4.0.5 source analysis in `effect-durable-queue.md`.

## 4. Worker API page

- Exports:
  - `makePlatform`
  - `makeUnsafe`
  - `layerSpawner`
  - `PlatformMessage` (`[0]` = ready, `[1, payload]` = data)
  - `Spawner` / `SpawnerFn` (`(id: number) => W`)
  - `Worker<O, I>` (`run(handler, { onSpawn? })`, `send(msg, transfers?)`)
  - `WorkerPlatform` (`spawn(id)`)
- Outgoing messages are buffered until the worker reports ready.
- No pooling, retries or concurrency semantics are described. Those live in the RPC
  layer (see `effect-workers.md`).

## 5. BunWorker API page

- `layer(spawn: (id) => Worker): Layer<WorkerPlatform | Spawner>`
- `layerPlatform`
- On scope close, the platform asks workers to close, and terminates them if the graceful shutdown times out (the page gives no timeout value).

## 6. Redis API page (4.1.3)

- `Redis` service: `send(cmd, ...args)`, `subscribe(channel)` → scoped `Dequeue`, `eval(script)(...params)`
  (loaded once with `SCRIPT LOAD`, then run with `EVALSHA`), and, **since 4.0.7**,
  `reserve`: a dedicated pooled `Connection` for blocking commands.
- `PoolOptions` (**since 4.0.7**): `maxConnections` 10, `minConnections` 0,
  `idleTimeout` 60 s, `acquireTimeout` unbounded.
- `Redis.make({ send, subscribe, connect, pool? })`. In 4.1.x `connect` is required.
- `script(f, { lua, numberOfKeys })` + `.withReturnType<R>()` for typed Lua.
- `RedisError { cause }`.

## 7. BunRedis API page

- `layer(options?)`, `layerConfig(Config)` → `Layer<BunRedis | Redis>`.
  - The options are typed `any` on the page; they are Bun `RedisClient` options plus pool options.
- `BunRedis` service exposes the raw Bun `client: RedisClient` and
  `use(f: (client) => Promise<A>): Effect<A, RedisError>`.
  - This is the escape hatch for anything the portable service doesn't wrap.
