# BullMQ v6 beyond the core: what to replicate

Source: BullMQ **v6.3.15** (`git describe` = `v6.3.15`, HEAD `afc9711a`), read-only worktree at
`~/reference-repos/taskforcesh/bullmq-6.3.15`. All `path:line` citations are relative to that root.
`package.json:3` still reads `6.3.14` and so does the top `CHANGELOG.md` entry, because the release tag comes before the version-bump commit.

This document skips the core (Redis key layout, the moveToActive/moveToFinished lifecycle, the lock/stalled loop, retries/backoff, delays, priority, rate limiting, retention). That is covered elsewhere.

---

## 1. Flows (parent/child dependencies)

### API surface
| Thing | Where |
|---|---|
| `FlowProducer.add(flow, { queuesOptions })`: atomic tree insert | `src/classes/flow-producer.ts:235-294` |
| `FlowProducer.addBulk(flows)`: many trees in one atomic op | `src/classes/flow-producer.ts:334-380` |
| `FlowProducer.getFlow({ id, queueName, depth, maxChildren })` | `src/classes/flow-producer.ts:301` |
| Typed tree: parent nodes vs leaf nodes; **dedup is forbidden on parent nodes**, `repeat` is forbidden everywhere | `src/interfaces/flow-job.ts:4-46` |
| Child failure policies (stored compressed as `fpof`/`cpof`/`idof`/`rdof`) | `src/types/job-options.ts:15-35`, `src/commands/moveToFinished-14.lua:42-45` |
| `job.getChildrenValues()` → `{ "<prefix>:<queue>:<id>": returnValue }` | `src/classes/job.ts:1007-1013` |
| `job.getIgnoredChildrenFailures()` (`getFailedChildrenValues` is a deprecated alias) | `src/classes/job.ts:1022-1035` |
| `job.getDependencies({ processed, unprocessed, failed, ignored })` (cursor-paginated) / `getDependenciesCount` | `src/classes/job.ts:1048-1066` |
| Dynamic children: `job.moveToWaitingChildren(token)` plus throwing `WaitingChildrenError` | `src/classes/job.ts:1200`, `src/classes/worker.ts:1209-1210` |
| `job.removeChildDependency()`, `job.removeUnprocessedChildren()` | `src/classes/job.ts:574`, `src/classes/job.ts:628` |

### How a flow is written
- `addNode` walks the tree **parent first**. A node with children is collected with `addToWaitingChildren: true`, so it goes to the `waiting-children` zset, not `wait`. Its children are then collected with `parentDependenciesKey = <parentKey>:dependencies` (`flow-producer.ts:445-480`).
- Node ids default to `randomUUID()` (`flow-producer.ts:400`). This is new in v6: v5 used Redis INCR ids (`docs/gitbook/guide/migrations/migrate-from-v5-to-v6.md:63-66`).
- The Redis backend runs **one `MULTI`** containing one Lua `addXxxJob` call per node (`src/classes/redis-queue-backend.ts:746-770`). Postgres sends the whole roots-first array to a single `add_flow` SQL function call (`src/postgres/postgres-queue-backend.ts:672-697`).
- A child whose parent key is missing returns `-5` (`src/commands/addParentJob-6.lua:61-62`), and `toFlowError` maps that to "Missing key for parent job" (`flow-producer.ts:669-677`).

### How a parent becomes ready (Redis Lua)
1. A child completes. `moveToFinished` reads the child's `parentKey`/`parent` fields (`moveToFinished-14.lua:108-109`). It then calls `updateParentDepsIfNeeded`, which does `HSET <parent>:processed <childKey> <returnvalue>` and checks `SCARD <parent>:dependencies == 0` (`src/commands/includes/updateParentDepsIfNeeded.lua:8-13`, `moveParentToWaitIfNoPendingDependencies.lua:7-13`).
2. If no dependencies are pending, `moveParentToWaitIfNeeded` does a ZREM from `waiting-children` and calls `moveParentToWait` (`moveParentToWaitIfNeeded.lua:6-13`). That function honours the parent's own `delay` (the parent goes to `delayed`) and `priority` (it goes to `prioritized`), respects pause/global concurrency, and emits a `waiting` event with `prev=waiting-children` (`moveParentToWait.lua:11-44`).
3. The child's return value is copied into the **parent's** `:processed` hash. `getChildrenValues` therefore still works after the child is removed by `removeOnComplete`.

### Child failure policies (applied only after the child's final attempt), from `includes/moveChildFromDependenciesIfNeeded.lua`
| Option on the **child** | Effect on parent | Lines |
|---|---|---|
| none (default) | Child stays in `:dependencies`, so the **parent stays in `waiting-children` forever** unless someone intervenes | (no branch) `:36-69` |
| `failParentOnFailure` | SREM the dep, ZADD to `<parent>:unsuccessful`, set `defa` ("deferred failure") on the parent hash, move the parent to **wait**. When a worker fetches it, the worker fails it with `UnrecoverableError("child <key> failed")` without running the processor. This can propagate recursively | `:41-52`, `:10-34`; `worker.ts:1058-1075`, `worker.ts:1142-1146`; `docs/gitbook/guide/flows/fail-parent.md:60` |
| `continueParentOnFailure` | SREM the dep, `HSET <parent>:failed child reason`, move the parent to wait **immediately**, even with other children pending. The parent usually calls `removeUnprocessedChildren()` | `:53-58`; `docs/gitbook/guide/flows/continue-parent.md:15-24` |
| `ignoreDependencyOnFailure` | SREM the dep and record the reason in `<parent>:failed` (readable via `getIgnoredChildrenFailures`). The parent proceeds once no deps remain | `:59-66` |
| `removeDependencyOnFailure` | SREM the dep and record nothing. The parent proceeds once no deps remain | `:59-62` |

- A deferred failure is "lazy": the parent only becomes `failed` after a worker on the parent's queue picks it up. Since v6.2.2 a deferred failure does not consume a rate-limit slot (`includes/prepareJobForProcessing.lua:17-27`, `CHANGELOG.md:111-113`).
- A stalled child can also set `defa` (`moveStalledJobsToWait-9.lua:98`).

### Postgres model
The `job_dependency(parent_queue, parent_id, child_queue, child_id, child_key, status ∈ {pending, processed, ignored, failed}, value)` table has an FK to the parent with `ON DELETE CASCADE` (`src/postgres/migrations/0001_schema.sql:87-92`, `:224-245`). Per-parent advisory locks serialize sibling completions to avoid deadlocks (`0002_functions.sql:353-366`, `:497-505`).

---

## 2. Job schedulers (repeatable jobs)

### Status in v6
The legacy repeat API is **removed**: `add(..., {repeat})`, `addBulk(..., {repeat})`, `Repeat`, `getRepeatableJobs`, `removeRepeatable[ByKey]`, `repeat.utc` (`CHANGELOG.md:236-241`, `migrate-from-v5-to-v6.md:19-40`). If v6 meets legacy repeat metadata it errors instead of running in a degraded mode (`migrate-from-v5-to-v6.md:84`). A key-shape heuristic detects legacy keys (`src/classes/job-scheduler.ts:22-80`), and the worker emits an error for them (`worker.ts:1004-1008`).

### API
- `queue.upsertJobScheduler(id, { pattern | every, limit, startDate, endDate, tz, immediately, offset }, { name, data, opts })` (`src/classes/queue.ts:473-506`). The name defaults to the scheduler id. `endDate` in the past throws.
- `getJobScheduler(s)`, `getJobSchedulersCount`, `removeJobScheduler` (`queue.ts:584-640`).
- Validation: `pattern` and `every` are mutually exclusive and one is required; `immediately` together with `startDate` throws; `immediately` with `every` only warns; passing `debounce` throws (`job-scheduler.ts:136-169`).
- `limit` and `endDate` are checked client-side before each iteration (`job-scheduler.ts:171-185`).
- Cron uses `cron-parser` (`job-scheduler.ts:517-542`). You can plug in a custom `settings.repeatStrategy` (`job-scheduler.ts:122-123`).

### Mechanics
- A scheduler is a template stored in the `repeat` zset (score = next millis) plus a `repeat:<id>` hash. Each iteration is a **normal delayed job** with deterministic id `repeat:<schedulerId>:<nextMillis>` (`job-scheduler.ts:505-514`, `updateJobScheduler-12.lua:78`).
- **Upsert** (`override: true` → `addJobScheduler-11.lua`): removes the currently pending iteration if it is still delayed, prioritized or waiting (`addJobScheduler-11.lua:93-133`). When `every` is unchanged it keeps the same `nextMillis` (`:135-143`). On id collision with a finished job it walks forward up to 32 slots (`:145-160`). The upsert is therefore safe to call on every boot.
- **Next iteration** is created by the **worker when it fetches an iteration job** (moves it to active), **not when the job completes**. `nextJobFromJobData` calls `upsertJobScheduler(..., { override: false, producerId: job.id })` (`worker.ts:950-999`). `updateJobScheduler-12.lua` only adds the next job if `producerId == "repeat:<id>:<prevMillis>"`, i.e. only the current iteration may produce the next one. It is a no-op if the next job key already exists, and in that case it emits a `duplicated` event (`updateJobScheduler-12.lua:64-110`).
  - Consequence: two iterations of the same scheduler can run concurrently if processing outlasts the interval.
  - Consequence: if scheduling the next iteration fails, it is only emitted as a worker `error` and the chain stops (`worker.ts:1009-1015`).
- `every` is computed server-side with a phase `offset` (`includes/getJobSchedulerEveryNextMillis.lua`; `updateJobScheduler-12.lua:57-74`). Cron `nextMillis` is computed in JS (`job-scheduler.ts:196-201`). This split is documented in the PG schema comment (`0001_schema.sql:305-312`).
- Postgres stores schedulers in the `scheduler` table (`0001_schema.sql:314-336`).

---

## 3. Deduplication (debounce is gone)

`debounce`, `Job#debounceId` and the `debounced` event are removed in v6. Use `deduplication` / `deduplicated` instead (`CHANGELOG.md:245-246`). Options (`src/types/deduplication-options.ts:4-41`):

| Mode | Options | Semantics | Lua |
|---|---|---|---|
| Simple | `{id}` | `SET de:<id> jobId NX`. Duplicates are dropped until the winner **completes or fails**, then the key is deleted | `includes/deduplicateJobWithoutReplace.lua:50-52`; `includes/removeDeduplicationKeyIfNeededOnFinalization.lua:16-21` |
| Throttle | `{id, ttl}` | `SET … PX ttl NX`. Duplicates are dropped for `ttl` **even after the winner finishes** (finalization only deletes keys with no TTL) | `deduplicateJobWithoutReplace.lua:43-48`; finalization `:12-14` |
| Debounce-extend | `{id, ttl, extend:true}` | Every duplicate resets the TTL on the existing key. The existing job is kept and the new one is dropped | `deduplicateJobWithoutReplace.lua:15-34` |
| Debounce-replace | `{id, ttl, replace:true[, extend]}` | If the current winner is still **delayed**, delete it and insert the new job (last-write-wins). If the winner has left the delayed state, the new job is dropped. Not allowed in flows | `includes/deduplicateJob.lua:31-63`; `flow-job.ts:4` |
| Keep-last-if-active | `{id, keepLastIfActive:true}` | If the winner is **active**, stash the newest payload in hash `dn:<id>` and `PERSIST` the de-key. When the winner finishes, `requeueDeduplicatedJob` turns the stash into a real job. At most 1 active + 1 pending. The TTL is ignored | `includes/storeDeduplicatedNextJob.lua:9-55`; `moveToFinished-14.lua:139` |

- Keys: `<prefix>:<queue>:de:<id>` (`src/classes/queue-keys.ts:27`) and `…:dn:<id>`.
- Stale-key recovery (6.3.7): a TTL-less de-key whose job hash no longer exists is discarded on the next add (`includes/recoverStaleDeduplicationKey.lua:12-27`, `CHANGELOG.md:57-62`).
- Admin calls: `queue.getDeduplicationJobId(id)`, `queue.removeDeduplicationKey(id)` (`queue-getters.ts:129`, `queue.ts:661`), and `job.removeDeduplicationKey()`.
- Plain `jobId` reuse is the other idempotency tool. Adding an existing id is a no-op that emits `duplicated` (`includes/handleDuplicatedJob.lua`).
- Postgres equivalent: `dedup` table with lazily reclaimed `expire_at_ms`, plus a `dedup_next` table (`0001_schema.sql:290-303`, `:343-349`).

---

## 4. Events, progress and logs

### Global events (`QueueEvents`)
- Every Lua script `XADD`s to `<prefix>:<queue>:events` with `MAXLEN ~ maxEvents` (e.g. `updateProgress-3.lua:27-28`). `maxEvents` comes from meta field `opts.maxLenEvents`, which defaults to 10000 and is set from `QueueOptions.streams.events.maxLen` (`includes/getOrSetMaxEvents.lua`; `queue.ts:245-249`; `interfaces/queue-options.ts:80-90`). `queue.trimEvents(n)` trims manually (`queue.ts:940`).
- The consumer is `QueueEvents.consumeEvents`, a loop of `backend.readEvents(lastId, blockingTimeout=10000ms)`. The start id defaults to `'$'` (only new events), and `opts.lastEventId` lets you resume (`src/classes/queue-events.ts:295-311`, `:371-418`).
- Redis `readEvents` = `XREAD BLOCK`, wrapped in a **watchdog**. Reason: with `maxRetriesPerRequest:null`, ioredis silently re-sends an interrupted blocking read after a reconnect, so the read can hang forever (#4479) (`redis-queue-backend.ts:2871-2926`). Workers' `BZPOPMIN` gets the same watchdog treatment (`redis-queue-backend.ts:2783-2845`).
- QueueEvents always uses its **own** (duplicated) connection, because a blocking consumer must not block a shared client (`src/utils/create-backend.ts:72-86`).
- Each event is emitted twice: as `event` and as `event:<jobId>`. `job.waitUntilFinished(queueEvents, ttl)` listens on `completed:<id>`/`failed:<id>`, then polls `isFinished` once to close the race (`job.ts:1109-1170`).
- Payload quirks: only `progress.data`, `completed.returnvalue` and `delayed.delay` are deserialized. Everything else arrives as strings (`queue-events.ts:394-405`).
- Event types: `active, added, cleaned, completed, deduplicated, delayed, drained, duplicated, error, failed, paused, progress, removed, resumed, retries-exhausted, stalled, waiting, waiting-children` (`queue-events.ts:29-247`).
- Delivery is **at-most-once and lossy**. There are no consumer groups and no acks. Events beyond `maxLen` are trimmed, and a consumer that starts at `$` misses earlier events.

### `QueueEventsProducer`
`publishEvent({ eventName, ...fields }, maxEvents = 1000)` writes custom events into the same stream (`src/classes/queue-events-producer.ts:55-66`). The default `maxEvents` here is 1000, not 10000, so it trims the shared stream more aggressively.

### Local events
- `Worker` is an EventEmitter with events `active, closed, closing, completed, drained, error, failed, paused, progress, ready, resumed, stalled` (`worker.ts:69-168`). These are in-process only.
- `job.updateProgress` writes the `progress` field and XADDs a `progress` event (`updateProgress-3.lua:24-31`). It also emits locally on the owning queue/worker (`job.ts:553-556`).
- Progress is typed via the `ProgressType` generic since 6.2.0 (`CHANGELOG.md:122-127`).

### Job logs
`job.log(row)` → `RPUSH <job>:logs`, optionally `LTRIM` to `opts.keepLogs` (`addLog-2.lua:15-29`, `job.ts:565`, `interfaces/base-job-options.ts:79`). Also available: `job.clearLogs(keep)` and `queue.getJobLogs(id, start, end, asc)` (`job.ts:593`, `queue-getters.ts:538`).

---

## 5. Sandboxed processors

| Piece | Role |
|---|---|
| `Worker` ctor | Accepts a processor that is a file path or `URL` (`.js/.ts/.flow/.cjs/.mjs`). It resolves `main.js` (fork) or `main-worker.js` (threads) next to the module, falls back to `cwd/dist/cjs/classes/`, and creates a `ChildPool` (`worker.ts:345-397`) |
| `ChildPool` | Free-list keyed by `processFile`. `retain` reuses or spawns a child; `release` returns it; children that exit or fail init are killed rather than reused (no zombies). **The pool has no size cap**: its effective size is the worker's `concurrency`. `clean()` SIGTERMs all children with a 30 s SIGKILL fallback (`src/classes/child-pool.ts:5`, `:40-120`) |
| `Child` | `useWorkerThreads ? new Worker(mainFile, {stdin,stdout,stderr,...workerThreadsOptions}) : fork(mainFile, [], {stdio:'pipe', ...workerForkOptions})`. Inherits a converted `execArgv`. Exit codes map to Node fatal-error names (`src/classes/child.ts:11-24`, `:78-130`) |
| `sandbox.ts` | The parent-side processor. It sends `Start{job: asJSONSandbox(), token}` and resolves on `Completed`, rejects on `Failed`/`Error`. **A child `exit` before completion rejects with "Unexpected exit code"**, which becomes a normal job failure and so a retry. An AbortSignal is forwarded as `Cancel` (`src/classes/sandbox.ts:21-160`) |
| `child-processor.ts` / `main-base.ts` | Child side. Statuses are Idle/Started/Terminating/Errored. It wraps the job JSON with RPC stubs (`updateProgress`, `log`, `moveToDelayed`, `getChildrenValues`, …). On `uncaughtException` it sends `Failed` and then `process.exit()`. SIGTERM/SIGINT wait for the current job (`child-processor.ts:88-147`; `main-base.ts:30-49`) |

- The message protocol is two enums of numeric commands.
  - Parent→child: `Init, Start, Stop, Cancel, *Response` (`src/enums/child-command.ts`).
  - Child→parent: `Completed, Error, Failed, InitFailed, InitCompleted, Log, MoveToDelayed, MoveToWait, Progress, Update, GetChildrenValues, GetIgnoredChildrenFailures, GetDependenciesCount, MoveToWaitingChildren, GetDependencies` (`src/enums/parent-command.ts`).
  - Request/response pairs are correlated by `requestId` (`sandbox.ts:66-121`).
- Why use sandboxing: lock renewal stays on the parent's event loop, so CPU-bound processors don't cause stalls (`docs/gitbook/guide/workers/sandboxed-processors.md:9-11`).
- Bun:
  - Bun ignores worker_threads stdio piping, so `child.ts` guards the pipe calls (`child.ts:120-126`).
  - The Bun suite **excludes `sandboxed_process.test.ts` and `child-pool.test.ts`** ("Node.js-specific tests (worker threads / child processes)", `vitest.bun.config.ts:16-34`). Sandboxing under Bun is therefore untested upstream.

---

## 6. Pluggable backends (the headline v6 feature)

### `IQueueBackend` (`src/interfaces/queue-backend.ts:61-782`)
This is roughly 90 promise-returning, datastore-agnostic operations. `Queue`/`Worker`/`Job`/`FlowProducer`/`QueueEvents` never touch a client directly (`:27-60`). Groups:

| Group | Methods |
|---|---|
| Lifecycle | `waitUntilReady, close(force), closing, disconnect, setName, minimumBlockTimeout, maximumBlockTimeout?, on/once/removeListener('ready'|'error'|'close'), forQueue(name, prefix)` (sibling backend sharing the connection, used by flows) |
| Identity | `qualifiedName, keys, toKey, parseNodeKey, clientName` |
| Add | `addJob, addJobs, addFlow (atomic multi-queue), addJobScheduler` |
| Transitions | `moveToActive, moveToCompleted/Failed(…, fetchNext), moveToDelayed, moveToWaitingChildren, moveJobFromActiveToWait, retryJob, retryFinishedJob, promote, moveStalledJobsToWait` |
| Bulk admin | `retryFinishedJobs, promoteJobs, pause(bool), drain, cleanJobsByState, obliterate, removeOrphanedJobs` |
| Locks | `extendLock, extendLocks` |
| Mutations | `updateData, updateProgress, addLog, clearLogs, changeDelay, changePriority, remove, removeUnprocessedChildren, removeChildDependency, removeDeduplicationKey, deleteDeduplicationKey` |
| Schedulers | `updateJobSchedulerNextMillis, removeJobScheduler, getJobScheduler, isJobScheduler, getJobSchedulerData, getJobSchedulersRange, getJobSchedulersCount` |
| Queries | `getState, isFinished, isMaxed, isJobInState, getJobData, getDeduplicationJobId, getJobLogs, getRateLimitTtl, getCounts, getCountsPerPriority, getRanges, getDependencyCounts, getDependencies, getProcessedChildrenValues, getIgnoredChildrenFailures, getMetrics, getClientList, paginate` |
| Meta | `set/get/remove/hasQueueMeta*, setRateLimit, removeRateLimitKey, removeDeprecatedPriorityKey, trimEvents` |
| Events | `publishEvent(fields, maxEvents), readEvents(id, blockTimeout)` |
| Blocking | `waitForJob(blockTimeout) → {member,score}|null, disconnectBlocking, reconnectBlocking` |

- The signatures still leak Redis shapes: `moveToActive` returns `any[]` tuples, `readEvents` returns raw `XREAD` arrays (`StreamReadRaw`), `getClientList` returns `CLIENT LIST` text, and key strings are `"<prefix>:<queue>:<id>"`. Postgres fakes all of these, e.g. `readEvents` returns `[['events', [[id, [k,v…]]]]]` (`postgres-queue-backend.ts:2052-2082`).
- Selection:
  - `BackendFactory(name, opts, {blocking, withBlockingConnection}) → IQueueBackend` (`queue-backend.ts:784-806`), passed as the last constructor argument.
  - `setDefaultBackendFactory(...)` sets it process-wide, and `withBackend(factory)` gives typed constructors (`docs/gitbook/guide/postgresql.md:32-164`).
  - Redis default: `createRedisBackend` duplicates a dedicated blocking connection for workers (`src/utils/create-backend.ts:36-105`).

### Postgres backend: how it emulates Lua and blocking
- **Atomicity**: every operation is a PL/pgSQL function (about 3.5k lines in `0002_functions.sql`) executed in one transaction, standing in for one Lua script (`postgres.md:269-271`).
  - **Claiming** uses `FOR UPDATE SKIP LOCKED` on a partial index over `(priority, seq)` (`0001_schema.sql:60-61`, `:168-172`; `0002_functions.sql:189`, `:280`).
  - **Transaction-scoped advisory locks** replace Lua's single-threadedness wherever a count-then-act race exists: global concurrency `bullmq:concurrency:<q>` (`0002_functions.sql:239-244`), limiter `bullmq:limiter:<q>` (`:264-270`), per-parent locks for flow completion with a consistent lock order to avoid `40P01` deadlocks (`:353-366`, `:497-505`), id sequence (`:36-39`), and migrations (`migrator.ts:223-260`).
- **Data model**:
  - A single `job` table keyed `(queue, id)` with a `state` enum `waiting|active|completed|failed|delayed|waiting-children`. "paused" is a meta flag and "prioritized" is waiting with `priority>0`. LIFO uses a negative `seq` (`0001_schema.sql:47-107`).
  - Other tables: `job_log`, `job_dependency`, `event` (global `event_seq`), `metrics`, `rate_limit`, `dedup`, `dedup_next`, `scheduler`, `meta` (`0001_schema.sql:29-349`).
  - The namespace is a PG **schema** (default `bullmq`). The per-queue Redis `prefix` is ignored (`forQueue` drops it) (`postgres-queue-backend.ts:422-430`).
- **Blocking (`waitForJob`)**:
  - A dedicated long-lived `LISTEN` connection, outside the pool and with TCP keepalive, listens on the shared channel `bullmq_jobs` (payload = queue name) (`postgres-queue-backend.ts:2106-2122`, `postgres-connection.ts:310-370`).
  - Producers `pg_notify('bullmq_jobs', queue)` from inside the SQL functions (e.g. `0002_functions.sql:168`).
  - After subscribing, the wait **probes `has_waiting_job`** to close the missed-NOTIFY race. It also probes **`next_delay`** to shorten the timer to the next delayed job, because delayed promotion is not announced by NOTIFY (`postgres-queue-backend.ts:2168-2268`).
  - `maximumBlockTimeout` is 3600 s with keepalive (lets serverless PG idle) and 10 s without (`:405-420`).
  - The connection rebuilds on drop and re-LISTENs (`postgres-connection.ts:413-457`, 6.3.8 fix).
- **Events**:
  - The `event` table is paged by `id > cursor`, and waits use `LISTEN bullmq_events`.
  - NOTIFY is throttled to one per transaction via `pg_try_advisory_xact_lock` (`0002_functions.sql:786-860`). Trimming happens inside publish, with a try-lock so only one trimmer runs.
- **Completeness**:
  - Docs claim full parity: queues, workers, flows, schedulers, rate limiting, priority, delay, dedup, metrics, events (`postgres.md:349-363`).
  - In code, `notImplemented()` remains for `paginate` on non-dependency keys, `removeDeprecatedPriorityKey`, and **`trimEvents`**, so `queue.trimEvents()` throws on PG (`postgres-queue-backend.ts:154-164`, `:1914`, `:2027-2033`).
  - `getWorkers` is emulated with `pg_stat_activity.application_name` (`:1876-1887`).
  - Requires PG ≥ 13 (`postgres.md:17-20`). Migrations are explicit via `runMigrations` since 6.1.0, are idempotent, and use an advisory lock; downgrades are unsupported (`postgres.md:227-263`, `CHANGELOG.md:143-148`).
  - Throughput is about 1.5–2× lower than Redis for processing and close to Redis for bulk adds (`postgres.md:285-329`).
- **Test coverage caveat**:
  - `vitest.postgres.config.ts` (the `yarn test:postgres` CI job, `.github/workflows/test.yml:361-414`) includes **only `tests/postgres/**`** (~1.3k lines: migration, operations, sql_loader, with-backend, worker) and wires in no setup file.
  - `vitest.postgres.setup.ts`/`global-setup.ts` are written to run the shared suite against PG, but no config references them in this tag.
  - Parity claims are therefore not backed by the shared adapter-agnostic suite in CI at v6.3.15. This is my reading of the configs; I did not run the suites.

---

## 7. Redis clients

### Abstraction
- `IRedisClient` (`src/interfaces/redis-client.ts:17-242`) covers:
  - lifecycle: `connect/disconnect/quit/duplicate` plus EventEmitter
  - scripts: `defineCommand(name, {lua, numberOfKeys})` and `runCommand(name, args)`
  - batching: `multi()`/`pipeline()` returning `IRedisTransaction`
  - typed subsets of hash/string/zset/list/set/stream commands (`xadd/xread/xtrim`) and `bzpopmin`
  - admin: `info, clientSetName, clientList, scan/scanStream`
  - cluster: `isCluster`, `nodes?()`

  Options are structured objects, not varargs (`:10-12`).
- Adapters: `ioredis-client.ts` (a transparent proxy, the reference impl), `node-redis-client.ts`, `bun-redis-client.ts`, `valkey-glide-client.ts`. `ioredis` and `redis` are now **optional peers** (`package.json:92-110`, `CHANGELOG.md:181-185`).
- **Auto-detection** in `RedisConnection`: `defineCommand` → ioredis; `sendCommand` + `isOpen`/`isReady` → node-redis; `send` + `connected` → **Bun** (`src/classes/redis-connection.ts:105-148`). Alternatively, set a global `RedisConnection.clientFactory = opts => createBunRedisClient(new RedisClient(url))` so BullMQ can create new connections itself (`redis-connection.ts:157-179`; `docs/gitbook/guide/connections.md:136-175`).
- Every Worker and QueueEvents **duplicates** the client for its blocking connection, so the adapter must implement `duplicate()` (`connections.md:7`; `create-backend.ts:21-59`).

### Bun native client adapter (`src/classes/bun-redis-client.ts`)
| Bun gap | Workaround |
|---|---|
| No EventEmitter, only `onconnect`/`onclose` callbacks | Bridged into `ready`/`close`/`error` events. **The adapter implements its own auto-reconnect** with exponential backoff capped at 20 s (`:147-151`, `:217-330`) |
| `duplicate()` is async, but `IRedisClient.duplicate` is sync, and Bun exposes no URL | Returns a lazy adapter whose `rawFactory` calls Bun's native `duplicate()` on first connect. Fixed wrong-server duplicates (#4582, 6.3.3) and nested `duplicate().duplicate()` (#4706, 6.3.6) (`:137-145`, `:520-600`) |
| No `MULTI` API | `exec()` writes `MULTI` + commands + `EXEC` via raw `send()` **synchronously, with no awaits between them**, so nothing interleaves on the socket. Pipelines are a `Promise.allSettled` of concurrent sends (`:1392-1476`) |
| No `defineCommand` | `EVALSHA` with a `NOSCRIPT` fallback to `EVAL`. Before any `MULTI` that references scripts it runs `SCRIPT LOAD` (`:628-700`) |
| Blocking `BZPOPMIN`/`XREAD BLOCK` | Raw `send` on the duplicated connection. Bun returns XREAD as an object keyed by stream, so the adapter normalizes it to the ioredis array shape (`:966-1060`) |
| `close()` rejects every in-flight command | During intentional teardown those rejections resolve `null`; unexpected drops reject with `ConnectionClosedError`. Close through the wrapper, **never** `raw.close()` (`:718-741`; `connections.md:103`) |
| Cluster | Not supported: `isCluster = false` (`:181`). node-redis is the same (`node-redis-client.ts:238`, "TODO: cluster support") |

- Under Bun the shared suite also excludes `job_scheduler_stress.test.ts`, which "hang[s] under bun due to bun Redis client limitations" (`vitest.bun.config.ts:33-34`).
- Valkey GLIDE uses `customCommand` plus `Batch`, and its `duplicate` needs `createClient` (`valkey-glide-client.ts:25-60`, `:639-660`).

---

## 8. Getters, metrics, pause, global concurrency, telemetry, manual processing

### Getters (`src/classes/queue-getters.ts`)
- `getJob`, `getJobs(types, start, end, asc)`, per-state `get{Waiting,Active,Delayed,Prioritized,Completed,Failed,WaitingChildren}` and their `*Count` variants, `getJobCounts(...types)`, `getCountsPerPriority`, `getJobState`, `getMeta`, `getDependencies`, `getRanges`, `getJobLogs`, `getRateLimitTtl`, `getGlobalConcurrency/RateLimit` (`:38-538`).
- `getWorkers()` parses `CLIENT LIST` names (`<prefix>:<b64(queue)>[:w:<name>]`). It doesn't work on providers without `CLIENT SETNAME`, such as GCP (`:575-600`).
- `exportPrometheusMetrics(globalLabels)` exports `getJobCounts` as gauges (`:688-720`).

### Metrics
- Enable with the Worker `metrics: { maxDataPoints }` option (`interfaces/metrics-options.ts`).
- `collectMetrics.lua` runs inside `moveToFinished`. It keeps one per-minute bucket list per completed/failed, using `HINCRBY count` plus `LPUSH delta` when the minute rolls over, padded with zeros for idle minutes and capped at `maxDataPoints`. It is lazy: a minute is flushed only when a later job finishes (`includes/collectMetrics.lua:6-46`).
- Read with `queue.getMetrics('completed'|'failed', start, end)` (`queue-getters.ts:639-660`).
- `MetricsTime` presets go up to ONE_MONTH (`enums/metrics-time.ts`).

### Pause/resume
- In v6, pause is a meta flag: `HSET meta paused 1` + `DEL marker` (`pause-7.lua:29-31`), which stops workers waking up.
- Resume clears the flag and migrates any **legacy `paused` list** back to `wait` in chunks of 7000 (`pause-7.lua:32-49`).
- The `paused` JobType is removed. Jobs in a paused queue count as `waiting` (`CHANGELOG.md:250`). The JSDoc on `Queue.pause` (RENAME/BRPOPLPUSH) is stale (`queue.ts:500-512`).
- `Worker.pause(doNotWaitActive)` / `await worker.resume()` are local, and resume became async in v6 (`worker.ts:1243-1335`).

### Global concurrency
- `queue.setGlobalConcurrency(n)` writes meta field `concurrency` (`queue.ts:290-292`). Lua compares `LLEN active >= concurrency` (`includes/isQueueMaxed.lua`, `isQueuePausedOrMaxed.lua`). PG serializes this check with an advisory lock (`0002_functions.sql:239-244`).
- Global rate limit: `setGlobalRateLimit(max, duration)` → meta `max/duration` (`queue.ts:299-301`).

### Groups
**Not in OSS.** Groups and worker-callback batches are BullMQ Pro (`docs/gitbook/bullmq-pro/groups/`, `docs/gitbook/guide/queues/batches.md:6-16`). The only trace in OSS is a comment about Pro rate-limited groups (`worker.ts:864`).

### Telemetry
- Vendor-neutral interfaces: `Telemetry { tracer, contextManager, meter? }`, `Meter.createCounter/Histogram/createGauge` (gauge is **required** in v6), and `ContextManager.getMetadata/fromMetadata` for propagation (`src/interfaces/telemetry.ts:11-200`; `CHANGELOG.md:243-244`).
- The OTel binding is the optional peer `bullmq-otel` (`package.json:93`).
- Context propagates by serializing into `job.opts.telemetry.metadata`, and `omitContext` opts out (`flow-producer.ts:422-438`, `types/job-options.ts:37-51`). Spans are created via `QueueBase.trace` (`queue-base.ts:225-240`).

### Manual processing
- `new Worker(name, null, opts)`, then `worker.getNextJob(token, { block })` (`worker.ts:745-800`) and `job.moveToCompleted(result, token, fetchNext)` / `moveToFailed(err, token, fetchNext)`.
- You must handle locks yourself: `job.extendLock(token, ms)`, `worker.startStalledCheckTimer()` (`docs/gitbook/patterns/manually-fetching-jobs.md:10-60`; `worker.ts:1417-1422`).
- `fetchNext=true` makes completion and the next fetch one round-trip.

---

## 9. Multi-language ports sharing the scripts

| Port | Shares | Scope |
|---|---|---|
| python | `rawScripts/*.lua` copied to `bullmq/commands`, plus the PG `migrations/*.sql` and `commands/*.sql` (`python/copy_scripts.sh`; `package.json:34-35`) | Queue, Worker, Flow, PG (`run_tests_postgres.sh`) |
| elixir | Same: Lua → `priv/scripts`, SQL → `priv/postgres` (`package.json:36-37`) | Full, with a PG backend (`elixir/lib/bullmq/backends`) |
| dotnet | Lua + SQL (`dotnet/scripts/test.sh:42-43`) | Full, with `RedisBackend.cs` + `PostgresBackend.cs` |
| rust | Lua | Full except sandbox and legacy repeat (`rust/FEATURE_PARITY.md:15-63`). No PG |
| php | Lua | **Producer only** (`php/README.md:5`) |

What this implies:
- The **Lua scripts plus the Redis key layout are the wire protocol**, and since v6 the SQL functions are too. `0001_schema.sql:8-10` calls itself "the *portable source of truth* … shared verbatim with the … Elixir and Python ports".
- Job options cross languages as **msgpack** (`cmsgpack.unpack(ARGV[…])` in every script; `msgpackr` dep in `package.json:88`). They use compressed keys (`fpof`, `idof`, `de`, `rjk`, …) (`types/job-options.ts:5-8`).
- Job data is a JSON string. Queue meta records `version = "<lib>:<ver>"` (`queue.ts:245-249`).
- An Effect-native queue that wants to interoperate with existing BullMQ workers or producers must reuse those exact scripts, keys and encodings.
- A greenfield Effect queue gains nothing from this, and inherits Redis-shaped constraints if it copies them.

---

## 10. v6 vs v5 (from `CHANGELOG.md:228-252` and the migration guide)

- **Pluggable backends**: `IQueueBackend` + `BackendFactory`; Redis and PostgreSQL ship in-box. The constructor `Connection` parameter is replaced by `BackendFactory`. `Queue#client`, `redisVersion`, `Worker#blockingClient`, `FlowProducer#client` are removed (use `getBackend()`). `Worker#waitUntilReady()` → `void`.
- Legacy repeatable jobs are removed (Job Schedulers only). `RepeatOptions` loses `utc`, `currentDate`, `nthDayOfWeek`.
- `debounce` / `debounceId` / `debounced` are removed (use deduplication). Dedup is forbidden on flow parent nodes, and `FlowJob` types now distinguish parent and leaf nodes.
- `Job#discard()` removed (use `UnrecoverableError`). `nextSchedulerJobId` removed.
- `ioredis` became an optional peer (lazy `require`, `redis-connection.ts:74-102`). Adapters for node-redis, Bun and GLIDE were added.
- The `paused` state was removed from `JobType` and counts. `Worker#resume()` is async.
- Telemetry: `createGauge` required, `JobState` attribute, `clean` reports a count.
- Flow ids default to UUIDs. Node ≥ 14.17.
- Custom-backend renames: `reprocessJob→retryFinishedJob`, `retryJobs→retryFinishedJobs`, `cleanJobsInSet→cleanJobsByState`, `isJobInList/ZSet→isJobInState` (`migrate-from-v5-to-v6.md:68-76`).
- Notable 6.x patches:
  - PG: explicit migrations (6.1.0), LISTEN retry (6.3.8), SQL inlined for bundlers (6.3.12).
  - Bun: duplicate fixes (6.3.3, 6.3.6).
  - Worker: blocking-read watchdog (6.0.7), backend-provided `maximumBlockTimeout` (6.3.2).
  - Typed `ProgressType` (6.2.0).

---

## Features worth replicating in an Effect-native queue vs. skip

Ranked by value-to-cost for an Effect 4 + Bun queue. These are opinion. For orientation, Effect already ships `PersistedQueue` with memory, Redis and SQL stores (the SQL store also claims with `FOR UPDATE SKIP LOCKED`; `~/reference-repos/Effect-TS/effect-4.0.5/packages/effect/src/persistence/PersistedQueue.ts:177`, `:703`, `:1374`, `:1622`). That covers durable enqueue, take and retry, but none of the features below.

**Replicate**
1. **Deduplication (simple + TTL + keep-last-if-active)**: the highest-leverage idempotency feature; it is a single key/row with clear semantics, and `keepLastIfActive` solves "coalesce while running" cleanly.
2. **Backend interface with a Postgres implementation built on `SKIP LOCKED` + `LISTEN/NOTIFY` + probe-after-subscribe + next-delay timer**: this is the proven recipe (§6). Define the interface in Effect terms (Schema-typed results, no Redis tuples) rather than copying `IQueueBackend`'s Redis-shaped signatures.
3. **Flows with `waiting-children`, a processed-values map on the parent, and the four failure policies**: parent/child fan-in is the main reason to choose BullMQ over a plain queue. Store child results on the parent so child retention doesn't break `getChildrenValues`.
4. **Job schedulers with deterministic iteration ids (`repeat:<id>:<millis>`) and producer-id gating**: idempotent upsert-on-boot and exactly-one-next-iteration fall out of the deterministic id. Consider scheduling the next run on *completion*, or adding an explicit `overlap: false`, which BullMQ lacks.
5. **Progress + job logs (`keepLogs`)**: cheap (one column/list) and very useful for UIs. Expose progress as an Effect `Stream`.
6. **Global concurrency + pause as a queue-level flag**: an O(1) meta flag, as in v6/PG. Don't move rows.
7. **Event stream with cursor resume (`lastEventId`)**: model it as `Stream<QueueEvent>` from a table or stream. Make it explicitly lossy or bounded, or use consumer groups if you need guarantees. Don't promise more than BullMQ does.
8. **Manual fetch API (`getNextJob` / `moveToCompleted(fetchNext)`)**: falls out naturally if the worker loop is built on these primitives, and it is the right seam for Effect's structured concurrency.
9. **Telemetry via context propagation in job metadata**: map it to Effect's built-in `Tracer` spans plus a `traceparent` stored on the job. No custom interface is needed.
10. **Per-minute metrics buckets**: nice to have; Prometheus counters from the worker process are usually enough.

**Skip**
- **Sandboxed processors (child_process/worker_threads pool)**: Node-specific, untested upstream under Bun, and the main motivation (CPU work starving lock renewal) is better handled by Effect fibers plus a Bun `Worker` running a pure function, or by separate processes.
- **Multi-driver Redis adapters (ioredis/node-redis/Bun/GLIDE)**: pick one client (Bun's `RedisClient` or `@effect/sql-pg`). The adapter layer is 4.3k lines of quirk-handling (§7).
- **Lua/SQL cross-language wire compatibility**: only worth it if you must interoperate with existing BullMQ producers or workers; otherwise it locks you into Redis-shaped keys and msgpack options.
- **Legacy repeat-key detection, the `paused` list migration, `removeDeprecatedPriorityKey`**: v5 compatibility debt.
- **`getWorkers` via `CLIENT LIST` / `pg_stat_activity`**: fragile (broken on GCP); use heartbeat rows instead.
- **Debounce-`replace` mode**: narrow (only replaces while delayed), and it interacts badly with flows (forbidden there). `extend` + `keepLastIfActive` cover most needs.

---

## Gotchas

- **Flows, default failure:** a failed child with no failure policy leaves its parent in `waiting-children` **forever** (§1). Pick a policy explicitly.
- **`failParentOnFailure` is lazy:** the parent is only marked failed after a worker on the **parent's** queue fetches it. With no worker on that queue, the parent never fails.
- **Flows on Redis Cluster:** every queue in a flow must share a hash tag (`prefix: '{x}'`), because the `MULTI` and the Lua scripts touch keys across queues (`docs/gitbook/patterns/redis-cluster.md:7-23`). Neither Bun nor node-redis supports Cluster at all.
- **Flows on Postgres ignore `prefix`:** two Redis "namespaces" collapse into one schema (`postgres-queue-backend.ts:422-430`).
- **Scheduler overlap:** the next iteration is enqueued when the current one is **fetched**, so long jobs overlap with their successors. If enqueuing the next iteration fails, only a worker `error` event is emitted and the chain silently stops (`worker.ts:985-1015`).
- **Scheduler time math:** `limit`/`endDate` are enforced client-side in JS. Cron `nextMillis` is also computed in JS, so clock skew between producers and workers matters.
- **Dedup TTL is not "until done":** with `ttl`, duplicates are rejected for the whole TTL even after the job completes (only TTL-less keys are deleted on finalization).
- **Dedup `replace` only replaces while the winner is delayed.** Once the winner is waiting or active, newer payloads are dropped unless `keepLastIfActive` is set.
- **QueueEvents is lossy and best-effort:** the stream is trimmed to about 10k entries (`~` is approximate); `QueueEventsProducer.publishEvent` defaults to `maxEvents=1000` on the shared stream; there are no acks; `waitUntilFinished` races are only closed by a one-shot poll.
- **QueueEvents values are mostly strings:** everything except `returnvalue`, `progress.data` and `delay` arrives as a string.
- **Blocking reads can hang after a reconnect** (ioredis re-sends them). BullMQ needed watchdogs for both `BZPOPMIN` and `XREAD` (6.0.7). Any Effect implementation using blocking Redis commands needs a timeout race.
- **Bun Redis teardown:** always close through the wrapper. A raw `close()` floods `ConnectionClosedError` and triggers reconnect. Upstream excludes the scheduler stress test under Bun because it hangs.
- **Postgres `trimEvents()` throws `notImplemented`.** The shared adapter-agnostic suite is not wired into the PG CI config at this tag, so treat "full parity" as a docs claim.
- **Postgres LISTEN connection:** each Worker/QueueEvents holds one extra non-pooled connection, so size `max_connections` for that. The 3600 s block only applies if keepalive could be enabled (user-supplied pools may silently fall back to 10 s).
- **Postgres delayed jobs are not NOTIFY-announced at their due time.** Workers wake up via a computed timer instead, so delayed precision depends on the probe.
- **Sandboxed child crash = job failure** (and therefore a retry), not a stall. The child pool has no cap beyond `concurrency`, and every child is a full runtime.
- **Legacy repeat data blocks a v6 upgrade:** v6 errors on legacy repeatable metadata, so migrate on v5 first.
- **Pause visibility:** paused jobs report as `waiting`, so dashboards that relied on the `paused` count break.
