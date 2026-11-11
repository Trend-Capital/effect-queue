# Effect `DurableQueue` (effect 4.0.5) and the workflow machinery behind it

> **Version note (added 2026-11-10):** this describes 4.0.5. When this was written the website also showed 4.0.5; it now documents 4.1.3. The DurableQueue API is unchanged, but the workflow engine got several interruption and replay fixes, and the underlying PersistedQueue stores got race fixes. See `effect-4.0.5-vs-4.1.3.md`.

Source of truth: `~/reference-repos/Effect-TS/effect-4.0.5` (detached at tag `effect@4.0.5`, commit `7f524e25c`). All `path:line` citations are relative to that root. The project installs `effect@4.0.5` (`node_modules/effect/package.json`), so the versions match.

Web docs (https://effect.website/docs/v4/api/effect/workflow/DurableQueue) are for 4.0.5. They list the same 7 exports and the same module text as the source. I found **no disagreement** between the docs and the source. The docs leave out the defaults, which are given below from the source.

All of `effect/workflow`, `effect/persistence` and `effect/cluster` are marked `@stability unstable`.

---

## 1. TL;DR

- `DurableQueue` is **not a standalone job queue.** It is a **workflow step that hands work to a background worker and waits for the result.**
  - `process` can only be called **inside a workflow body**, because it requires `WorkflowInstance` (`packages/effect/src/workflow/DurableQueue.ts:202-211`).
  - It offers an item to a `PersistedQueue`, then suspends on a `DurableDeferred`. A worker's `take` loop runs your handler and completes that deferred with the handler's `Exit` (`DurableQueue.ts:5-9`, `:212-256`, `:307-335`).
- It is **built directly on `PersistedQueue`.** Every DurableQueue is a PersistedQueue named `DurableQueue/<name>`, and its element is `{ token, payload, traceId, spanId, sampled }` (`DurableQueue.ts:160-183`, `:220-224`, `:301-304`).
- **Handler failures are NOT retried.** Typed failures and defects are captured with `Effect.exit` and delivered to the workflow as the result of `process` (`DurableQueue.ts:316-323`). I verified this at runtime: the handler ran once and the workflow failed with the handler's error or defect.
  - PersistedQueue's retry logic (10 attempts, backoff) only covers two cases: crash or lock-expiry redelivery, and failures while recording the result.
- Real durability needs a **durable `WorkflowEngine`.** In 4.0.5 the only durable engine is `ClusterWorkflowEngine`, which needs `Sharding` plus `MessageStorage`, which in practice means SQL. Alongside it you need a durable `PersistedQueueStore`: SQL or Redis.
  - `WorkflowEngine.layerMemory` is the only other engine. It is for tests and dev only (`packages/effect/src/workflow/WorkflowEngine.ts:709-725`).

---

## 2. Public API: every export (`packages/effect/src/workflow/DurableQueue.ts`)

Import path: `import { DurableQueue, Workflow, WorkflowEngine, DurableDeferred, Activity } from "effect/workflow"`. The export `"./workflow": "./src/workflow/index.ts"` is at `packages/effect/package.json:54`, and the barrel is at `packages/effect/src/workflow/index.ts`.

| Export | Kind | Signature / notes |
| --- | --- | --- |
| `TypeId` | type + const | `"~effect/workflow/DurableQueue"` (`:39`, `:48`) |
| `DurableQueue<Payload, Success = Schema.Void, Error = Schema.Never>` | interface | `{ [TypeId], name: string, payloadSchema: Payload, idempotencyKey: (payload: Payload["Type"]) => string, deferred: DurableDeferred<Success, Error> }` (`:58-68`) |
| `make(options)` | constructor | Takes `{ name: string; payload: Schema.Top \| Struct.Fields; idempotencyKey: (payload) => string; success?: Schema; error?: Schema }`. Plain fields are wrapped in `Schema.Struct` (`:150-152`). It builds the template deferred `DurableDeferred.make("DurableQueue/<name>", { success, error })` (`:154-157`). It has **no** options for `maxAttempts`, retry schedule, or delay. |
| `process(self, payload, options?)` | workflow op | `options: { retrySchedule?: Schedule<any, PersistedQueueError> }`. Returns `Effect<Success["Type"], Error["Type"], WorkflowEngine \| WorkflowInstance \| PersistedQueueFactory \| schema services>` (`:192-211`). `payload` is `Payload["~type.make.in"]`, the constructor input, and goes through `payloadSchema.make` (`:219`). |
| `makeWorker(self, f, options?)` | Effect | `f: (payload: Payload["Type"]) => Effect<Success["Type"], Error["Type"], R>`, `options: { concurrency?: number }`. Returns `Effect<never, never, WorkflowEngine \| PersistedQueueFactory \| R \| schema services>`, which never completes (`:270-288`, `:348`). |
| `worker(self, f, options?)` | Layer | `Layer<never, never, WorkflowEngine \| PersistedQueueFactory \| R \| ...>`. Implemented as `Layer.effectDiscard(Effect.forkScoped(makeWorker(...)))` (`:358-379`). |

Defaults, from the source; the web page does not state them:
- `concurrency` defaults to **1** (`:305`).
- `process`'s `retrySchedule` defaults to `Schedule.min([Schedule.exponential(500, 1.5), Schedule.spaced("1 minute")])` (`:258-261`).
  - `Schedule.min` keeps recurring while **any** schedule recurs and uses the minimum delay (`packages/effect/src/Schedule.ts:785-807`). So the offer retries **forever**, with the delay capped at 1 minute.
  - This schedule only applies to `PersistedQueueError` from `offer`. A `SchemaError` is turned into a defect (`DurableQueue.ts:244`).
- The underlying PersistedQueue is created without `maxAttempts` or `retrySchedule` (`:221-224`, `:301-304`). It therefore gets the PersistedQueue defaults: `maxAttempts = 10` and a retry delay of `min(exponential(1s), spaced(5m))` (`packages/effect/src/persistence/PersistedQueue.ts:191-194`, `:245`). DurableQueue does not let you change these.

---

## 3. Mental model: how it works, confirmed from source

### 3.1 The workflow side: `process` (`DurableQueue.ts:212-256`)
1. `payload = self.payloadSchema.make(fields)` (`:219`).
2. `queue = PersistedQueue.make({ name: "DurableQueue/<name>", schema: { token, traceId, spanId, sampled, payload } })` (`:220-224`, `:162-183`).
3. It computes an id with `Activity.idempotencyKey("DurableQueue/<name>/<self.idempotencyKey(payload)>")` (`:225`).
   - That is a SHA-256 hex digest (first 16 bytes) of `"<executionId>-<name>"` (`packages/effect/src/workflow/Activity.ts:265-281`, `packages/effect/src/workflow/internal/crypto.ts`).
   - So **the id is scoped to the workflow execution.** Two different workflow executions with the same queue idempotency key produce two different items.
4. It creates a per-item deferred named `"DurableQueue/<name>/<id>"` (`:227-230`) and mints a token for it (`:231`).
   - A token is a Base64Url-encoded JSON `[workflowName, executionId, deferredName]` (`packages/effect/src/workflow/DurableDeferred.ts:444-461`, `:524-533`).
5. Inside a span, it runs `queue.offer({ token, payload, traceId, spanId, sampled }, { id })`, retrying with `retrySchedule` and then `orDie` (`:233-253`).
   - The offer is **not wrapped in an Activity.** It runs again on every replay of the workflow body. That is safe only because PersistedQueue de-duplicates offers by id:
     - SQL uses `ON CONFLICT (id, queue_name) DO NOTHING` / `INSERT IGNORE` / `INSERT OR IGNORE` (`PersistedQueue.ts:1451-1472`).
     - Memory uses `if (queue.entries.has(options.id)) return` (`:591`).
     - De-duplication survives completion until `layerCleanup` removes the item (`PersistedQueue.ts:82-86`).
6. `return yield* DurableDeferred.await(deferred)` (`:255`).
   - `await` registers interest and reads `engine.deferredResult`. If there is no result yet, it calls `Workflow.suspend(instance)`, which self-interrupts the workflow fiber with `instance.suspended = true` (`DurableDeferred.ts:156-181`, `packages/effect/src/workflow/Workflow.ts:991-996`).
   - The workflow run ends as `Workflow.Suspended` (`Workflow.ts:746-749`).

### 3.2 The worker side: `makeWorker` (`DurableQueue.ts:289-349`)
- It builds the same PersistedQueue by name and schema (`:301-304`).
- Each worker fiber runs `queue.take(item => withSpan(f(item.payload).pipe(Effect.exit, flatMap(exit => DurableDeferred.done(self.deferred, { token: item.token, exit })))))` (`:307-335`).
  - The span's parent is an `externalSpan` rebuilt from the persisted `traceId/spanId/sampled`, so traces connect the workflow to the worker (`:326-334`).
- The loop is `Effect.catchCause(Effect.logWarning)` plus `Effect.forever` (`:337-338`). Errors from the take or ack path are logged and the loop keeps going.
- Concurrency comes from `Effect.replicateEffect(worker, concurrency, { concurrency, discard: true })` (`:347`). That means **N independent `take` loops per process**. There is no global, cross-process concurrency limit.
- `DurableDeferred.done` ignores the template deferred's *name*. It uses `self` only for the exit **schema** and takes the deferred name from the token (`DurableDeferred.ts:648-666`). It then calls `engine.deferredDone`, which encodes the `Exit` with `deferred.exitSchema` (`WorkflowEngine.ts:655-681`). This is why the worker can use `self.deferred` (named `DurableQueue/<name>`) to complete the per-item deferred `DurableQueue/<name>/<id>`.
- The worker needs `WorkflowEngine` but **not** `WorkflowInstance`. The handler `f` is a plain Effect, so you cannot use Activities or durable awaits inside it.

### 3.3 Waking the workflow
- **Memory engine:** `deferredDone` stores the exit in a map, **first write wins** (`if (deferredResults.has(id)) return`). It then interrupts a running run that awaits this name (`makeDeferredState`) and calls `resume(executionId, "automatic")`, which replays the workflow (`WorkflowEngine.ts:936-951`, `:368-403`, `:763-818`).
- **Replay:** the body runs again from the top. `process` re-offers (a no-op thanks to dedupe), then `await` finds the stored exit and returns it (`DurableDeferred.ts:173-180`).
- **Cluster engine:** `deferredDone` sends a persisted `DeferredRpc` message to the workflow entity (`packages/effect/src/cluster/ClusterWorkflowEngine.ts:795-830`). `DeferredRpc` is `primaryKey: ({ name }) => name` and annotated `Persisted` and `Uninterruptible` (`ClusterWorkflowEngine.ts:899-908`).
  - Inference: a duplicate completion for the same deferred name is de-duplicated by message storage, so the first result wins, just as in memory.
  - `deferredResult` asks the workflow entity for the reply and retries `PersistenceError` 3 times (`ClusterWorkflowEngine.ts:754-793`).
- **Caller of `Workflow.execute` without `discard`:** it loops `run` until the result is `Complete`. Between attempts it waits on `suspendedRetrySchedule`, which defaults to `min(exponential(200ms, 1.5), spaced(30s))`. It races that wait with `awaitComplete` when the engine supports it (`WorkflowEngine.ts:589-609`, `:699-702`). With `{ discard: true }` it just returns the deterministic executionId, which you can `poll` later (`WorkflowEngine.ts:572-575`, `Workflow.ts:400-404`).

---

## 4. Delivery, retries and crash semantics

| Situation | What happens | Evidence |
| --- | --- | --- |
| Handler succeeds | The `Exit.succeed` is recorded, the take scope closes successfully, the item is marked `completed`, and the workflow replays and returns the value | `DurableQueue.ts:316-323`, `PersistedQueue.ts:633-637` |
| Handler fails with a typed error | `Effect.exit` captures it and it is recorded as the workflow's `process` failure. **No retry.** The item is marked `completed` | `DurableQueue.ts:317`; test `packages/effect/test/workflow/DurableQueue.test.ts:85-104`; runtime check: 1 handler run, workflow failed with `"typed-fail"` |
| Handler dies with a defect | Same: recorded as a die exit, the workflow fails with the defect (by default `Workflow.CaptureDefects = true` makes it a `Complete` with a failure exit, `Workflow.ts:758-760`, `:1009-1014`). **No retry** | Runtime check: 1 run, workflow failed with `Error: kaboom` |
| Worker fiber interrupted (shutdown) | The take scope closes with an interrupt. The store releases the item **without counting the attempt** | `PersistedQueue.ts:488-491`; memory `:646-647`; SQL `:1547` |
| Process crash mid-handler | The lock is not refreshed. After `lockExpiration` (SQL default **2 min**, Redis **90 s**) another worker reclaims the item. The attempt **is** consumed | `PersistedQueue.ts:117-119`, `:1397-1400`, `:1599`, `:1620`, `:724-729` |
| Crash after `done` but before ack | The item is redelivered and the handler runs again (**at-least-once**). The second `done` is a no-op because the first result wins | `DurableQueue.ts:11-13`; `WorkflowEngine.ts:939`; `ClusterWorkflowEngine.ts:899-903` |
| `done` / ack path fails (engine unreachable, Exit encode error) | The take fails, so PersistedQueue retries with its schedule up to `maxAttempts = 10` | `PersistedQueue.ts:108-116`, `:245`, `:648-653` |
| Attempts exhausted | The item is marked `failed`, which is the dead letter. **The workflow's deferred never resolves, so the workflow stays parked forever** until the item is requeued out of band. Dedupe stops replays from re-creating the item | `DurableQueue.ts:13-16`; `PersistedQueue.ts:648-651`, `:1594-1599` |
| Element fails to decode | It is dead-lettered immediately and the next element is taken | `PersistedQueue.ts:121-123`, `:284-290` |
| Workflow crash or replay | `process` re-runs: the offer is deduped and `await` reads the stored result or suspends again | `DurableQueue.ts:225-255`; cluster integration test below |
| Store down when offering | `process` retries the offer **forever** (capped at 1 min between tries) inside the workflow body | `DurableQueue.ts:245`, `:258-261` |

Cluster integration test: `packages/platform/node/test/cluster-integration/Workflow.test.ts:817-833` runs a 3-runner cluster on PG and MySQL. It suspends a queue workflow, restarts the whole cluster, then opens the worker gate. It asserts the workflow completes with `processed:<id>` and that the handler ran **exactly once**. The wiring is at `:236-262` and `:462-476`, using `PersistedQueue.layerStoreSql({ pollInterval: 100, lockRefreshInterval: 500, lockExpiration: 1_750 })` plus `ClusterWorkflowEngine.layer`.

---

## 5. What persistence and infrastructure it needs

There are two independent stores. Both must be durable to get durability.

### 5.1 Queue store (`PersistedQueueStore`, `effect/persistence`, `packages/effect/package.json:46`)
- `PersistedQueue.layer` provides `PersistedQueueFactory` from `PersistedQueueStore` (`PersistedQueue.ts:317-321`).
- Store options:
  - `layerStoreMemory`: process-local and volatile (`:540-553`).
  - `layerStoreSql({ tableName = "effect_queue", pollInterval = 1s, lockRefreshInterval = 30s, lockExpiration = 2m })`: requires `SqlClient` and runs its own migrations (`:1374-1416`, `:2133-2144`).
  - `layerStoreRedis({ prefix = "effectq:", pollInterval = 1s, lockRefreshInterval = 30s, lockExpiration = 90s })`: requires the `Redis.Redis` service (`:703-740`, `:1345-1357`).
- `layerCleanup({ interval = 1h, timeToLive = 30d, failedTimeToLive })`: run it in **one** instance (`:325-365`). Without it, completed rows pile up forever.

### 5.2 Workflow engine (`WorkflowEngine`)
- `WorkflowEngine.layerMemory` (`WorkflowEngine.ts:726-967`) keeps executions, activity results and deferred results in maps.
  - After a restart nothing resumes. Pairing it with a SQL queue store does **not** make workflows durable.
  - Inference: after a restart, a worker's `done` for a lost execution just stores a result nobody reads, because `resume` returns early when there is no execution state (`:764-765`).
- `ClusterWorkflowEngine.layer: Layer<WorkflowEngine, never, Sharding | MessageStorage>` (`packages/effect/src/cluster/ClusterWorkflowEngine.ts:1028-1034`) represents executions, activities, deferreds, resumes and clocks as **persisted cluster entity messages** (`:1-9`, `:50-65`).
  - For a single node: `SingleRunner.layer({ shardingConfig?, runnerStorage?: "memory" | "sql" })` provides `Sharding | Runners | MessageStorage`. It requires `SqlClient | Crypto` and fails with `ConfigError` (`packages/effect/src/cluster/SingleRunner.ts:61-79`). Message storage is **always SQL** (`SingleRunner.ts:1-13`, `:44-50`).
  - For multiple nodes: a real runner transport (for example `BunClusterSocket` / `BunClusterHttp` in `@effect/platform-bun`) plus `SqlRunnerStorage` and `SqlMessageStorage`. That is out of scope here.
  - There is also `MessageStorage.layerMemory` (`packages/effect/src/cluster/MessageStorage.ts:1272-1278`), but it is not durable.
- SQL dialects: `SqlMessageStorage`, `SqlRunnerStorage` and the PersistedQueue SQL store all have sqlite branches as well as pg, mysql and mssql. On Bun, the candidates are `@effect/sql-sqlite-bun` and `@effect/sql-pg`.

**Bottom line:** a production DurableQueue on Bun needs a **SQL database**, for cluster message storage and optionally the queue table, plus the cluster sharding runtime, even on one node. Redis can only replace the *queue* store, not the engine store.

---

## 6. DurableQueue vs PersistedQueue: which to choose

| | `PersistedQueue` | `DurableQueue` |
| --- | --- | --- |
| Who enqueues | Any Effect code (`offer(value, { id?, delay? })`, `PersistedQueue.ts:101-104`) | Only a workflow body (`process` requires `WorkflowInstance`) |
| Result back to the producer | None (fire and forget) | Yes, the typed `Success` / `Error` is returned to the workflow |
| Handler failure | Retried with `retrySchedule` up to `maxAttempts`, then dead-lettered (`PersistedQueue.ts:108-116`) | Not retried; returned to the workflow as a failure |
| Delay | `offer({ delay })` | Not exposed |
| `maxAttempts` / retry schedule | Configurable per queue (`PersistedQueue.ts:177-189`) | Fixed at the defaults (10 attempts; 1s to 5m backoff); they only govern crash and ack-failure redelivery |
| Dedupe key | Caller-chosen `id` (global within the queue) | `hash(executionId + "-DurableQueue/<name>/<key>")`, so dedupe is per workflow execution |
| Infrastructure | Store only (memory, SQL or Redis) | Store **plus** WorkflowEngine (cluster, therefore SQL) |
| Dead letter | Item `failed` | Item `failed` **and the workflow is parked forever** |

Choose **PersistedQueue** for BullMQ-style background jobs: enqueue from an HTTP handler, retry on failure, no caller waiting.

Choose **DurableQueue** when a long-running *workflow* needs to delegate a step to a pool of workers rather than run it inline as an `Activity`, and has to resume with the result. Two typical reasons for using workers: you need to limit concurrency against a rate-limited API, or the workers run on different machines.

For a project building "BullMQ on Effect", DurableQueue is at most a *consumer* pattern on top of PersistedQueue, not the foundation. Inference.

---

## 7. Limitations compared with a full job queue (BullMQ-like)

- There is no enqueue API outside workflows, and no job handle, status query, progress, or events. Visibility is only through the workflow's `poll` or the raw store tables or keys.
- There are no priorities, delayed jobs, repeatable or cron jobs (`ClusterCron` exists separately in `effect/cluster`), rate limiting, or global concurrency. Concurrency is per worker process (`DurableQueue.ts:347`).
- There is no handler retry or backoff. You must add `Effect.retry` inside `f` yourself.
- Retrying from the workflow by calling `process` again with the *same* key returns the cached result, because the id does not include an attempt (`Activity.ts:270-281`). Use a different key, for example one that includes the attempt number.
- `maxAttempts` and lock settings cannot be configured per queue from `DurableQueue`. Lock settings can be set on the store layer only.
- There is no cancellation or removal of an enqueued item. Inference: interrupting the workflow does not delete the item, and the worker will still run it and call `done` into an interrupted execution.
- A dead letter silently parks the workflow. There is no built-in timeout. Inference: a workaround is to race `process` with `DurableClock.sleep` via `DurableDeferred.raceAll`, which is untested.
- There is no admin API. "Requeue out of band" means editing the store by hand: the `effect_queue` row's `state` / `attempts`, or the Redis `:failed` list. Inference: an escape hatch is to decode the `token` from the dead-lettered element JSON and call `DurableDeferred.fail(Queue.deferred, { token, error })` directly to unpark the workflow.
- Everything is marked `@stability unstable`, and the code is changing actively (see §10).

---

## 8. Minimal working example (verified on Bun + effect 4.0.5, in-memory)

I ran this with `bun -e` from the project directory. The output was `{"r1":"sent msg-a@b.c","r2":"sent msg-a@b.c","polled":{"_tag":"Some","value":"Complete"},"runs":2}`.
- The second `execute` with the same `userId` hit the existing execution and did **not** re-run the handler.
- A separate fan-out run, `Effect.all` of 5 `process` calls with `concurrency: "unbounded"`, a worker `concurrency: 2` and a 20 ms handler, returned `[10,20,30,40,50]` with 5 handler runs in about 124 ms.

```ts
import { Effect, Layer, Option, Schema } from "effect"
import { PersistedQueue } from "effect/persistence"
import { DurableQueue, Workflow, WorkflowEngine } from "effect/workflow"

const EmailQueue = DurableQueue.make({
  name: "SendEmail",
  payload: { to: Schema.String, subject: Schema.String },
  success: Schema.String,          // must be JSON-encodable (DurableDeferred.ts:106-110)
  error: Schema.String,
  idempotencyKey: ({ to, subject }) => `${to}:${subject}` // scoped to the workflow execution
})

const SignupWorkflow = Workflow.make("Signup", {
  payload: { userId: Schema.String, email: Schema.String },
  success: Schema.String,
  error: Schema.String,            // must cover EmailQueue's error type
  idempotencyKey: ({ userId }) => userId
})

const SignupLayer = SignupWorkflow.toLayer(Effect.fnUntraced(function*({ email }) {
  // offer + suspend; resumes with the worker's Exit
  const messageId = yield* DurableQueue.process(EmailQueue, { to: email, subject: "welcome" })
  return `sent ${messageId}`
}))

const EmailWorker = DurableQueue.worker(
  EmailQueue,
  ({ to }) => Effect.succeed(`msg-${to}`), // add Effect.retry here yourself if wanted
  { concurrency: 4 }
)

const MainLayer = Layer.mergeAll(SignupLayer, EmailWorker).pipe(
  Layer.provideMerge(WorkflowEngine.layerMemory),       // NOT durable
  Layer.provideMerge(PersistedQueue.layer),
  Layer.provideMerge(PersistedQueue.layerStoreMemory)   // NOT durable
)

const program = Effect.gen(function*() {
  const result = yield* SignupWorkflow.execute({ userId: "u1", email: "a@b.c" })
  const executionId = yield* SignupWorkflow.execute({ userId: "u2", email: "x@y.z" }, { discard: true })
  yield* Effect.sleep("50 millis")
  const polled = yield* SignupWorkflow.poll(executionId) // Option<Complete | Suspended>
  return { result, polled: Option.map(polled, (r) => r._tag) }
})

Effect.runPromise(program.pipe(Effect.provide(MainLayer))).then(console.log)
```

This matches the layer composition in `packages/effect/test/workflow/DurableQueue.test.ts:7-9` and `:46-55`.

### 8.1 Durable wiring sketch (single node, SQLite). NOT run: the deps are not installed in this project

The signatures below were checked against the source:
- `SingleRunner.layer` at `cluster/SingleRunner.ts:61-70`
- `ClusterWorkflowEngine.layer` at `cluster/ClusterWorkflowEngine.ts:1028-1031`
- `PersistedQueue.layerStoreSql` at `persistence/PersistedQueue.ts:2133-2144`
- `SqliteClient.layer({ filename })` at `packages/sql/sqlite-bun/src/SqliteClient.ts:97-100` and `:329-331`
- `BunCrypto.layer` at `packages/platform/bun/src/BunCrypto.ts:26`

```ts
import { BunCrypto } from "@effect/platform-bun"
import { SqliteClient } from "@effect/sql-sqlite-bun"
import { Layer } from "effect"
import { ClusterWorkflowEngine, SingleRunner } from "effect/cluster"
import { PersistedQueue } from "effect/persistence"

const EngineLive = ClusterWorkflowEngine.layer.pipe(
  Layer.provideMerge(SingleRunner.layer({ runnerStorage: "memory" })) // message storage is still SQL
)
const QueueLive = PersistedQueue.layer.pipe(
  Layer.provideMerge(PersistedQueue.layerStoreSql()) // table "effect_queue"
)
export const AppLive = Layer.mergeAll(SignupLayer, EmailWorker, PersistedQueue.layerCleanup()).pipe(
  Layer.provideMerge(EngineLive),
  Layer.provideMerge(QueueLive),
  Layer.provide(SqliteClient.layer({ filename: "data.db" })),
  Layer.provide(BunCrypto.layer)
)
```

---

## 9. Supporting machinery: just enough to use it

- `Workflow.make(tag, { payload, idempotencyKey, success?, error?, suspendedRetrySchedule?, annotations? })` (`Workflow.ts:458-490`). The `executionId` is `hash("<tag.length>:<tag>:<idempotencyKey(payload)>")` (`:340-341`). `.execute(payload, { discard?, detached? })`, `.poll`, `.interrupt`, `.resume`, `.toLayer(handler)` and `.executionId` are defined at `:96-166` and `:367-425`.
- Annotations: `Workflow.CaptureDefects` (default `true`, `:1009-1014`) and `Workflow.SuspendOnFailure` (default `false`, `:1027-1032`). With the latter, failures park the workflow instead of completing it (`:720-733`).
- `DurableDeferred` exports:
  - `make` (`:89-119`), `await` (`:156-196`), `into` (`:220-266`), `raceAll` (`:372-397`)
  - `Token` / `TokenParsed` (`:425-514`), `token` (`:524-533`), `tokenFromExecutionId` (`:543-568`), `tokenFromPayload` (`:578-`)
  - `done` / `succeed` / `fail` / `failCause` (`:624-776`)
  - `succeed`, `fail` and the others can be called from **outside** a workflow; they only need `WorkflowEngine`. That is exactly what the DurableQueue worker does.
- `Activity.idempotencyKey(name, { includeAttempt? })` (`Activity.ts:265-281`) is the source of the DurableQueue item id.

---

## 10. Recent history (`git log --oneline -20 -- packages/effect/src/workflow/`)

```
f15928437 Fix deferred callback wakes before parent workflow suspension (#9131)
b8c201d0f Add detached option for discarded workflow executions (#9092)
118c9c4fe Keep failure-suspended workflows parked until resumed or interrupted (#9091)
cf5179b48 Wake suspended workflow callers when their workflow completes (#9007)
f8379667c Release losing DurableDeferred.raceAll waits when the race settles (#8997)
7ba976c62 Fix interrupted activity replay in memory workflow engine (#8955)
63bfad88f Keep durable race and into continuations running beside a parked workflow sibling (#8926)
cad111867 Avoid cluster workflow replay for self-completed checkpoints (#8662)
35ac25a80 Normalize partition result order across all modules (#8583)
1a3eb9ea6 Fix workflow execution ID collisions from ambiguous hash inputs (#8455)
...
1b4461ec3 Move unstable Effect modules to top-level paths (#8354)
```

Only 14 commits touch the directory up to 4.0.5. Most are wake and suspend correctness fixes in the engines. The changelog notes that DurableQueue and the in-memory engine were added in 4.0 (`packages/effect/CHANGELOG.md:599`, `:4227`). There is no DurableQueue or Workflow usage in `~/reference-repos/Effect-TS/examples`; a grep returned nothing.

---

## Open questions / gotchas

1. **Handler errors are terminal for the workflow step.** Do not expect BullMQ-style retries: PersistedQueue's 10 attempts only count crash, lock-expiry and ack-failure redeliveries. Put `Effect.retry` inside the handler.
2. **A dead letter means a workflow parked forever,** with no alert. Monitor `state = 'failed'` rows in `effect_queue` (or the Redis `:failed` list) and build a requeue or `DurableDeferred.fail` tool.
3. **Dedupe expires.** After `layerCleanup`'s `timeToLive` (30 d), a still-running workflow that replays `process` re-offers the item, and the handler runs again.
   - The result is ignored because the first write wins, but side effects repeat. Inference.
   - Set `timeToLive` longer than your longest workflow lifetime.
4. **Self-interruption inside the handler.** If `f` exits with an interrupt-only cause, for example via `Effect.interrupt` inside a race, `Effect.exit` captures it and `DurableDeferred.done` records it unfiltered. Only `into`'s `recordExit` strips interrupts (`DurableDeferred.ts:279-286`).
   - Inference, untested: the workflow then sees an interrupt cause from `await`, which may be mistaken for suspension or interruption.
5. **`process` offers outside an Activity** on every replay, with infinite retry by default. An unavailable queue store blocks the workflow rather than failing it. Pass a bounded `retrySchedule` if you want failure; the error then becomes a defect via `orDie` (`DurableQueue.ts:246`).
6. **Same idempotency key twice in one execution** returns the first result. The id ignores `Activity.CurrentAttempt` (`DurableQueue.ts:225`), so the key can't be used to retry from the workflow.
7. **Cross-node completion.** The cluster `deferredDone` routes by workflow name via `RcMap` clients when the workflow is not registered locally (`ClusterWorkflowEngine.ts:812-828`).
   - Inference: workers can run on nodes that do not host the workflow, as long as they have `ClusterWorkflowEngine` wired to the same cluster.
   - The only end-to-end test of this setup uses PG or MySQL with the multi-runner harness.
8. **The in-memory engine is not durable,** even with a SQL queue store. Every real deployment pulls in `effect/cluster` (sharding plus SQL message storage), which is heavy if all you want is a job queue.
9. **Latency.** Pickup waits for the store's `pollInterval` (1 s default), or less when the offer happens in the same process because of the local nudge latch (`PersistedQueue.ts:408-411`). The waiting `execute` caller then polls with `suspendedRetrySchedule`, up to 30 s between polls on engines without `awaitComplete`.
10. **Not verified here:** the SQLite single-runner wiring in §8.1 (not run), Redis-store behavior with DurableQueue, and ordering guarantees (FIFO is not documented anywhere I found).
