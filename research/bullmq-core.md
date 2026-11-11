# BullMQ core internals (v6.3.15): design reference

Source: BullMQ v6.3.15, read-only worktree `~/reference-repos/taskforcesh/bullmq-6.3.15` (HEAD `afc9711a`).
All citations are `path:line` relative to that root. This file covers the **core** queue: data model, state
machine, worker loop, locks/stalls, retries, delays, priority, rate limiting, retention, ids and guarantees.
Flows, job schedulers, deduplication, the events stream, sandboxing, the Postgres backend and the client
adapters are only mentioned in passing; another document covers them.

---

## 0. Architecture in one paragraph

`Queue` (producer/admin), `Worker` (consumer) and `Job` are datastore-agnostic. In v6 every datastore
operation goes through an `IQueueBackend` (`src/interfaces/queue-backend.ts:61`). The default factory
is `createRedisBackend` (`src/utils/create-backend.ts:72-107,114`), which builds a `RedisQueueBackend`
(`src/classes/redis-queue-backend.ts:124`). In the Redis backend each state transition is **one Lua
script** that runs atomically on the Redis server. The worker is a client-side loop. It blocks on a
"marker" sorted set to learn that work may exist, then calls `moveToActive` to claim a job under a
time-limited lock. A per-worker timer renews the locks. Every worker also runs a periodic "stalled
checker" that returns jobs whose locks expired to `wait`. There is no central scheduler process: since
v2, promoting delayed jobs is a side effect of worker scripts (`docs/gitbook/guide/jobs/stalled.md:3-5`).

---

## 1. Redis data model

Key format: `<prefix>:<queue>:<suffix>`, where the prefix defaults to `bull`
(`src/classes/queue-keys.ts:4,35-41`). `QueueKeys.getKeys` enumerates the per-queue suffixes
(`src/classes/queue-keys.ts:8-28`). The job hash is `<prefix>:<queue>:<jobId>`, and scripts build job
keys as `ARGV prefix .. jobId` (for example `src/commands/includes/prepareJobForProcessing.lua:14`).

### 1.1 Per-queue keys

| Suffix | Redis type | Contents / semantics | Written by (examples) |
|---|---|---|---|
| `wait` | LIST | Ready job ids with priority 0. **Producers `LPUSH` (left); consumers `RPOPLPUSH` from the right**, so the right end is the head. LIFO jobs use `RPUSH` to jump to the head. In v6 jobs also stay here while the queue is paused. | `addStandardJob-9.lua:113-114`, `moveToActive-11.lua:74` |
| `paused` | LIST | **Legacy (pre-v6)**. v6 never writes it. `resume` migrates it into `wait` in batches of 7000; `obliterate` also cleans it. | `pause-7.lua:35-50`, `obliterate-2.lua:90-92` |
| `active` | LIST | Ids currently claimed by a worker. Jobs are pushed with `RPOPLPUSH` (from `wait`) or `LPUSH` (from `prioritized`) and removed with `LREM`. | `moveJobFromPrioritizedToActive.lua:8`, `moveToFinished-14.lua:122` |
| `prioritized` | ZSET | Ready jobs with priority >= 1. score = `priority * 2^32 + (pc % 2^32)`; consumed with `ZPOPMIN`. | `includes/getPriorityScore.lua:5-8`, `moveJobFromPrioritizedToActive.lua:6` |
| `pc` | STRING (int) | Priority counter that provides FIFO order within one priority. It is `DEL`eted when `prioritized` becomes empty. | `getPriorityScore.lua:6`, `moveJobFromPrioritizedToActive.lua:11` |
| `delayed` | ZSET | Delayed jobs. score = `dueMs * 0x1000 + seq` (12 sequence bits). | `includes/getDelayedScore.lua:7-25` |
| `completed` / `failed` | ZSET | Finished jobs, score = `finishedOn` ms. | `moveToFinished-14.lua:172` |
| `waiting-children` | ZSET | Parent jobs waiting on children (flows). | `moveToWaitingChildren-7.lua:67` |
| `stalled` | SET | Candidate stalled ids: a snapshot of `active` taken at the previous stalled check. `extendLock` and `removeLock` remove ids. | `moveStalledJobsToWait-9.lua:113-120`, `extendLock-2.lua:19` |
| `stalled-check` | STRING with PX TTL | Mutex/throttle that limits the stalled scan to one run per `stalledInterval` across all workers. | `moveStalledJobsToWait-9.lua:44-48` |
| `marker` | ZSET | Worker wake-up signal (see §6.3). Member `"0"` score 0 means "jobs ready now". Member `"1"` score = next delayed due ms. Workers `BZPOPMIN` on it. | `includes/addBaseMarkerIfNeeded.lua:5-9`, `includes/addDelayMarkerIfNeeded.lua:8-15` |
| `limiter` | STRING (int) with PX TTL | Rate-limit window counter (`INCR`; `PEXPIRE duration` on the first hit). A manual rate limit sets it to `MAX_SAFE_INTEGER` with PX. | `prepareJobForProcessing.lua:17-27`, `redis-queue-backend.ts:2750-2755` |
| `meta` | HASH | `paused`, `concurrency` (global concurrency), `max` + `duration` (global rate limit), `opts.maxLenEvents` (default 10000), `version` (`bullmq:<ver>`). | `getQueueMetadata.lua:6`, `queue.ts:245-249,290-301`, `getOrSetMaxEvents.lua:4-11` |
| `id` | STRING (int) | Auto-increment job-id counter. It is `INCR`ed on **every** add, even with a custom id. | `addStandardJob-9.lua:80` |
| `events` | STREAM | Event log (`added`, `waiting`, `active`, `completed`, `failed`, `delayed`, `stalled`, `drained`, ...). Capped with `MAXLEN ~ maxEvents`. | `storeJob.lua:33`, `trimEvents.lua:8-15` |
| `metrics:completed`, `metrics:failed` (+ `:data`) | HASH + LIST | Per-minute throughput counters (`count`, `prevTS`, `prevCount`) and a list of data points. | `includes/collectMetrics.lua:6-46` |
| `repeat`, `repeat:<id>` | ZSET + HASH | Job schedulers (out of scope). | `moveStalledJobsToWait-9.lua:78-92` |
| `de:<dedupId>` | STRING (TTL) | Deduplication key mapping to a job id (out of scope). | `redis-queue-backend.ts:657` |
| `priority`, `delay` | (legacy) | Pre-v5 keys. Only deleted (`removeDeprecatedPriorityKey`, `obliterate`). | `redis-queue-backend.ts:2762-2765`, `obliterate-2.lua:114-` |

### 1.2 Per-job keys

| Key | Type | Purpose |
|---|---|---|
| `<q>:<id>` | HASH | The job record (fields below). |
| `<q>:<id>:lock` | STRING with PX | Lock token of the owning worker. Value is `"<workerUUID>:<n>"`. (`prepareJobForProcessing.lua:30-33`, `worker.ts:684`) |
| `<q>:<id>:logs` | LIST | `job.log()` rows; `RPUSH`, optionally `LTRIM` to `keepLogs` (`addLog-2.lua:18-22`). |
| `<q>:<id>:dependencies` | SET | Pending child job keys (flows). |
| `<q>:<id>:processed` | HASH | childKey to return value (flows). |
| `<q>:<id>:failed`, `:unsuccessful` | HASH / ZSET | Failed and ignored children (flows). Deleted together in `removeJobKeys.lua:5-8`. |

### 1.3 Job hash fields

Writers are `storeJob.lua:29-33`, `prepareJobForProcessing.lua:43-45` and `moveToFinished-14.lua:166-178`.
The decoder is `rawToJobJson` (`redis-queue-backend.ts:2947-3040`).

| Field | Meaning |
|---|---|
| `name`, `data` (JSON string), `opts` (JSON of *compressed* opts) | Set at add time. |
| `timestamp` | Creation ms (or `opts.timestamp`). |
| `delay`, `priority` | Copied from opts. `delay` is reset to 0 on promotion (`promoteDelayedJobs.lua:39`). |
| `processedOn` | Set on each `moveToActive`. |
| `pb` | "processedBy": the worker `name`, if one is set. |
| `ats` | **attemptsStarted**: `HINCRBY` on every `moveToActive` (`prepareJobForProcessing.lua:45`). |
| `atm` | **attemptsMade**: `HINCRBY` on finish, retry, and moveToDelayed unless `skipAttempt` (see §5). |
| `stc` | stalledCounter (`moveStalledJobsToWait-9.lua:75`). |
| `defa` | Deferred failure reason, set when a job exceeds `maxStalledCount` (`moveStalledJobsToWait-9.lua:96-99`). Deleted on failure (`moveToFinished-14.lua:176-178`). |
| `returnvalue` / `failedReason`, `finishedOn` | Set in `moveToFinished` (`moveToFinished-14.lua:173`). |
| `stacktrace` (JSON array), `tm` (telemetry) | Passed as `fieldsToUpdate` and written atomically inside the move script (`job.ts:760-764`, `includes/updateJobFields.lua`). |
| `progress` | `updateProgress-3.lua`. |
| `parentKey`, `parent` (JSON), `rjk` (scheduler id), `deid` (dedup id) | Optional, from `storeJob.lua:12-27`. |

The opts JSON uses short keys for some options (`de`, `fpof`, `cpof`, `idof`, `kl`, `rdof`, `tm`,
`omc`): `src/utils/index.ts:145-156`, `redis-queue-backend.ts:3065-3099`. The script args themselves
are msgpack-encoded (`cmsgpack.unpack(ARGV[3])` in `addStandardJob-9.lua:58`, `pack(...)` in
`redis-queue-backend.ts:661`).

---

## 2. Job lifecycle state machine

States are `wait`, `prioritized`, `delayed`, `active`, `completed`, `failed` and `waiting-children`.
**There is no `stalled` state** (only a `stalled` event; `docs/gitbook/guide/jobs/stalled.md:11-13`).
**`paused` is no longer a state in v6**; jobs in a paused queue count as waiting (`CHANGELOG.md:251`).

```
add ─┬─ delay>0 ───────────────► delayed ──(due: promoteDelayedJobs / promote)──┐
     ├─ priority>0 ────────────► prioritized ◄──────────────────────────────────┤ (priority>0)
     ├─ else ──────────────────► wait ◄─────────────────────────────────────────┘ (priority=0)
     └─ flow parent ───────────► waiting-children ──(last child done)──► wait/prioritized/delayed
wait/prioritized ──moveToActive──► active
active ──moveToFinished(completed)──► completed | deleted (removeOnComplete)
active ──moveToFinished(failed)─────► failed    | deleted (removeOnFail)
active ──retryJob (attempts left, backoff 0)──► wait / prioritized
active ──moveToDelayed (attempts left, backoff>0, or DelayedError)──► delayed
active ──moveJobFromActiveToWait (RateLimitError / WaitingError)──► wait head / prioritized front
active ──moveStalledJobsToWait (lock expired)──► wait head (+defa if over maxStalledCount)
active ──moveToWaitingChildren──► waiting-children
completed/failed ──reprocessJob (job.retry) / moveJobsToWait (queue.retryJobs)──► wait/prioritized
delayed ──moveJobsToWait('delayed') (queue.promoteJobs)──► wait
any non-locked ──removeJob──► gone;  queue ──drain / clean / obliterate──► gone
```

### 2.1 Transitions and their scripts

| Transition | Script (`src/commands/`) | Key checks, in order |
|---|---|---|
| add → wait | `addStandardJob-9.lua` | parent exists (-5); `INCR id`; custom id already exists → `handleDuplicatedJob` (returns the existing id); dedup; `storeJob`; `LPUSH`/`RPUSH` + base marker if not paused/maxed (`:74-125`). |
| add → prioritized | `addPrioritizedJob-9.lua` | Same steps, then `ZADD` with the priority score (`:74-118`). |
| add → delayed | `addDelayedJob-6.lua` + `includes/addDelayedJob.lua` | `ZADD delayed`, `delayed` event, delay marker (`addDelayedJob.lua:12-23`). |
| add → waiting-children | `addParentJob-6.lua` | Flows (out of scope). |
| wait/prioritized → active | `moveToActive-11.lua` | promote due delayed jobs; rate-limit TTL; paused/maxed; `RPOPLPUSH wait active`, else `ZPOPMIN prioritized`; lock; `ats++` (`:54-97`). |
| active → completed/failed (+ fetch next) | `moveToFinished-14.lua` | job exists (-1); completed requires no pending/failed children (-4/-9); **lock token matches (-2 missing / -6 mismatch)**; `LREM active` (-3); parent bookkeeping; `atm++`; keep or remove; events; metrics; optional `fetchNextJob` (`:77-239`). |
| active → delayed | `moveToDelayed-11.lua` | job exists; lock; `LREM active` (-3); `atm++` unless skipAttempt; `ZADD delayed`; optional fetch next (`:49-96`). |
| active → wait (retry) | `retryJob-11.lua` | promote delayed; lock; `LREM active`; push to wait (L/R) or prioritized; `atm++` (`:44-87`). |
| active → wait (rate limited / manual) | `moveJobFromActiveToWait-9.lua` | lock; `LREM`; `RPUSH` to the **head**, or priority score with counter 0; **no attempt increment**; returns limiter PTTL (`:32-67`). |
| active → wait (stalled) | `moveStalledJobsToWait-9.lua` | see §4.3. |
| delayed → wait (single) | `promote-9.lua` | `ZREM delayed` (-3 if absent); push/prioritize; `delay=0` (`:33-61`). |
| finished → wait | `reprocessJob-9.lua` | Rejects locked jobs or jobs not in the given set (`redis-queue-backend.ts:1941-1986`). |
| bulk finished/delayed → wait | `moveJobsToWait-8.lua` | Cursor-based (`redis-queue-backend.ts:1887-1932`). |
| pause/resume | `pause-7.lua` | `HSET/HDEL meta paused`; pause `DEL`s the marker; resume migrates the legacy paused list and re-adds a marker (`:29-64`). |
| remove | `removeJob-2.lua` | Refuses locked jobs (`isLocked.lua`) and scheduler-owned jobs (-8) (`:30-44`). |
| clean | `cleanJobsInSet-3.lua` | Per-state grace/limit (`:34-58`). |
| obliterate | `obliterate-2.lua` | Requires `meta.paused` (-1); active jobs need `force` (-2); batched by count (`:35-120`). |
| lock extend | `extendLock-2.lua`, `extendLocks-1.lua` | see §4. |

Error codes are in `src/enums/error-code.ts:1-13`. They are mapped to `Error`s in
`src/classes/finished-errors.ts`; -9 maps to an `UnrecoverableError`.

### 2.2 Why Lua, and how scripts are loaded

- **Atomicity.** Each transition touches several keys (lists, zsets, hash, lock, stream, marker), and
  some checks must happen in the same step as the move. For example, the lock token must be verified
  in the same step as `LREM active` (`moveToFinished-14.lua:1-5,95-126`). A Lua script runs without
  interleaving, so no `WATCH`/`MULTI` retries are needed. The scripts also return the next job in the
  same round trip (§3.3).
- **Cluster caveat.** Scripts compute job keys from `ARGV` (`prefix .. jobId`) instead of declaring them
  in `KEYS`. On Redis Cluster all keys of a queue must therefore share one hash slot: use a hash-tag
  prefix such as `{myprefix}` (`docs/gitbook/patterns/redis-cluster.md:7-15`).
- **Includes.** Script sources use `--- @include "includes/foo"`. `ScriptLoader`
  (`src/commands/script-loader.ts:11,383-406`) resolves includes recursively, inlines each include once
  (later occurrences are blanked), and detects cycles. The file name encodes the key count:
  `moveToActive-11.lua` → `numberOfKeys = 11` (`script-loader.ts:591-598`).
- **Build and registration.** `pretest`/`build` run `generate:raw:scripts` (flattened `rawScripts/*.lua`)
  and `transform:commands` (TS modules in `src/scripts`) (`package.json:54,60,81`). At connect time,
  `RedisConnection.loadCommands` calls `client.defineCommand("<name>:<pkgVersion>", { numberOfKeys,
  lua })` (`src/classes/redis-connection.ts:383-399`). `execCommand` invokes `"<name>:<version>"`
  (`redis-queue-backend.ts:437-444`). The version suffix lets different BullMQ versions coexist on one
  Redis. ioredis uses EVALSHA with an EVAL fallback; the Bun adapter does the same on `NOSCRIPT`
  (`src/classes/bun-redis-client.ts:628-662`).
- **Server requirements.** Minimum Redis 5.0.0, recommended 6.2.0 (`redis-connection.ts:154-155`).
  The capability flags are `canDoubleTimeout` (>= 6.0) and `canBlockFor1Ms` (>= 7.0.8)
  (`redis-connection.ts:464-473`). BullMQ warns when `maxmemory-policy != noeviction`
  (`redis-connection.ts:854-856`). Blocking connections force `maxRetriesPerRequest: null`
  (`redis-connection.ts:238-240`).

---

## 3. Worker loop

Defaults (`src/classes/worker.ts:290-305`):

| Option | Default |
|---|---|
| `concurrency` | 1 |
| `lockDuration` | 30000 |
| `lockRenewTime` | `lockDuration/2` (`:334-335`) |
| `stalledInterval` | 30000 |
| `maxStalledCount` | 1 |
| `drainDelay` | 5 s |
| `maximumRateLimitDelay` | 30000 |
| `runRetryDelay` | 15000 |
| `autorun` | true |
| `blockingConnection` | always true |

### 3.1 Connections

The worker asks its factory for `withBlockingConnection: true` (`worker.ts:421-425`), so it gets a
**dedicated blocking connection** next to the normal one (`create-backend.ts:91-93`). Blocking calls
(`BZPOPMIN`) never stall the commands on the main connection. The worker emits `ready` only after
both connections are ready (`worker.ts:404-414`).

### 3.2 Fetching: block on the marker, then claim with `moveToActive` (confirmed)

`mainLoop` (`worker.ts:662-738`):

1. The inner loop runs while not closing or paused, not already `waiting` (blocked), with fewer than
   `concurrency` jobs in flight or fetched, and not rate limited (`:677-683`). Each iteration creates a
   token `${workerId}:${n}` (`:684`) and calls `_getNextJob(token, {block:true})`. Fetches are
   **awaited one at a time** to avoid redundant Redis calls under high concurrency (`:702-704`). The
   loop exits early if a fetch returned nothing while other jobs are runnable, or if `blockUntil` is set
   (`:706-715`).
2. Fetched jobs and running jobs share an `AsyncFifoQueue` (`src/classes/async-fifo-queue.ts:58-196`).
   The outer loop takes the next resolved non-empty result and starts `processJob(...)` on it. That
   promise resolves to the **next job** (from the fetch-next path) or to `undefined`, and goes back into
   the same FIFO (`worker.ts:718-736`).
3. `_getNextJob` (`worker.ts:769-800`) has two paths:
   - If `drained && block && !limitUntil && !waiting`, it calls `waitForJob(blockUntil)`
     (`:846-896`): **`BZPOPMIN <marker> timeout`** on the blocking client (`redis-queue-backend.ts:2783-2858`).
     If the popped score (`blockUntil`) is 0 or already past, it then calls `moveToActive` (`worker.ts:787-789`).
   - Otherwise it calls `moveToActive` directly. The worker starts with `drained = false`, so the
     first fetch never blocks.
4. Block timeout (`getBlockTimeout`, `worker.ts:898-921`):
   - No delayed job known: `max(drainDelay, minimumBlockTimeout)`, so an idle worker re-polls every 5 s.
   - Delayed job pending: `min((blockUntil-now)/1000, maximumBlockTimeout)`. The maximum is 10 s for
     Redis (`redis-queue-backend.ts:402-404`; reason: reconnect issues, #1658) and 3600 s for Postgres
     LISTEN/NOTIFY (`src/postgres/postgres-queue-backend.ts:404-415`). The minimum is 0.001 s, or
     0.002 s on Redis older than 7.0.8 (`redis-queue-backend.ts:390-397`).
   - A watchdog races `BZPOPMIN` against `timeout+1s`. When the watchdog wins, it resets the blocking
     connection, because ioredis can silently re-send a blocking command after reconnect and hang
     forever (#4479; `redis-queue-backend.ts:2800-2857`).
5. `moveToActive` returns `[jobHash|0, jobId, rateLimitDelay, delayUntil]` (`moveToActive-11.lua:66,69,95,97`;
   decoded by `raw2NextJobData`, `redis-queue-backend.ts:2929-2938`). `updateDelays` sets `limitUntil`
   and `blockUntil` (`worker.ts:940-948`).
6. **Drained detection, worker side.** If `moveToActive` returns no job, the worker emits `drained`
   once and sets `drained = true`; from then on it blocks on the marker (`worker.ts:955-959`).
   **Global `drained` event:** `moveToFinished` XADDs `drained` when `wait`, `active` and
   `prioritized` are all empty (`moveToFinished-14.lua:223-234`). Delayed jobs may still exist at that
   point (`worker.ts:101-106`).

### 3.3 Fetch-next in the same round trip

`handleCompleted` / `handleFailed` pass `fetchNext = fetchNextCallback() && !(closing||paused)`. The
callback is `numTotal() <= concurrency` (`worker.ts:731,1163-1186,1203`). `moveToFinished` then runs
`fetchNextJob` (`includes/fetchNextJob.lua:32-94`), which is the same logic as `moveToActive`, inside
the finishing script (`moveToFinished-14.lua:212-221`). `moveToDelayed` does the same
(`moveToDelayed-11.lua:80-88`). The backend forces `fetchNext = 0` while closing
(`redis-queue-backend.ts:1162`). Under steady load a worker therefore needs **one Redis round trip per
job**.

### 3.4 Processing a job

`processJob` (`worker.ts:1031-1140`):

1. `lockManager.trackJob` registers the job and creates an `AbortController` when the processor
   accepts a third `signal` parameter (`:1050-1055`, `:345`).
2. If the job carries `deferredFailure`, or `attemptsStarted > maxStartedAttempts`, the worker fails
   it with `UnrecoverableError` **without running the processor** (`:1058-1080,1142-1154`).
3. Otherwise it runs the processor. On success it calls `handleCompleted` → `job.moveToCompleted`;
   on throw it calls `handleFailed`.
4. Finalization runs inside `retryIfFailed` (`:1559-1607`). Connection errors are retried forever every
   `runRetryDelay`. Other errors are emitted and rethrown, or swallowed with `onlyEmitError`.

### 3.5 pause / resume / close

- `worker.pause(doNotWaitActive?)` is **local** to the worker. It sets `paused`, by default waits for
  the current jobs (`whenCurrentJobsFinished`: disconnect the blocking connection to abort `BZPOPMIN`,
  await the main loop, reconnect), and stops the stalled checker (`worker.ts:1243-1279,1544-1557`).
  `resume()` is async in v6 (`CHANGELOG.md:241`).
- `queue.pause()` is **global**: it sets `meta.paused` and deletes the marker. Every `moveToActive`
  then returns `{0,0,0,0}` (`pause-7.lua:29-31`, `moveToActive-11.lua:69`). Adds still go to `wait` but
  do not set a marker (`addBaseMarkerIfNeeded.lua:5-9`). Note that the doc comment on `Queue.pause`
  still describes the old RENAME approach (`queue.ts:503-512`).
- `worker.close(force=false)` (`worker.ts:1361-1408`) runs these steps in order:
  1. Emit `closing` and abort the rate-limit delay.
  2. Unless `force`, wait for active jobs. Each job finishes with `fetchNext = false` (`:1167,1203`).
  3. Close the lock manager.
  4. Clean the child pool.
  5. Close the backend (`backend.close(force)`).
  6. Stop the stalled checker.
  7. Emit `closed`.

  With `force`, jobs still in flight keep their locks until expiry. They are then recovered as stalled.

---

## 4. Locks and stalled jobs

### 4.1 Lock

`moveToActive` sets `SET <job>:lock <token> PX lockDuration`, unless the token is `"0"`
(`prepareJobForProcessing.lua:30-33`). Token `"0"` means "no lock" and is used for manual processing
and admin calls (`removeLock.lua:2`). Every active→X script calls `removeLock`, which compares the
token and then `DEL lock` + `SREM stalled`. It returns **-2** if the lock is missing and **-6** if it is
owned by another token (`includes/removeLock.lua:1-19`).

### 4.2 Renewal (`LockManager`)

`src/classes/lock-manager.ts`:

- A timer fires every `lockRenewTime/2`, which is 7.5 s with the defaults (`:97-127`).
- Each tick picks the tracked jobs whose last renewal is older than `lockRenewTime/2` (`:114-117`) and
  calls **one** batched `extendLocks` (`extendLocks-1.lua:26-48`). The script runs `GET`; if the token
  matches, `SET PX lockDuration` + `SREM stalled`; otherwise it reports the id as failed.
- On failure the manager emits `lockRenewalFailed` and `error` (`lock-manager.ts:69-78`). It does **not**
  abort the processor. The job keeps running and fails later at `moveToFinished` with -2/-6.
- Users can cancel jobs through `worker.cancelJob(id)`, which aborts the job's `AbortController`
  (`lock-manager.ts:193-212`).
- `skipLockRenewal` disables renewal (`worker.ts:630-632`).

### 4.3 Stalled checker

Each worker runs `stalledChecker` once at `run()` and then every `stalledInterval`
(`worker.ts:628,1422-1537`). Each run calls `moveStalledJobsToWait-9.lua`:

1. If `stalled-check` exists, the script returns at once. Otherwise it sets the key with
   `PX stalledInterval`, so all workers together scan **at most once per interval** (`:44-48`).
2. **Phase 2 of the previous round.** For every id in the `stalled` set (the snapshot of `active` from
   the previous run that was not renewed since), it checks whether `<job>:lock` is missing. If so:
   - `LREM active`
   - `HINCRBY stc`
   - if `stc > maxStalledCount` and the job is not a scheduler job, set `defa = "job stalled more than allowable limit"`
   - `RPUSH` to the **head of `wait`** and emit `stalled` (`:54-111`).
3. **Phase 1 of the next round.** `SADD stalled <all of active>` (`:113-120`).

Consequences:

- A job is declared stalled only when two conditions hold together: its lock expired, and it was in
  `active` at the previous check without being renewed since. Detection latency is therefore up to
  about `lockDuration + stalledInterval`.
- Over-limit stalled jobs are **not failed directly**. They go back to `wait` with `defa` set; the next
  worker that picks one fails it as `UnrecoverableError` without running it (`worker.ts:1145-1147`).
  Since 6.2.2 these jobs do not count against the rate limit (`prepareJobForProcessing.lua:17-27`,
  `CHANGELOG.md:113`). If no worker runs, they stay in `wait`.
- `stc` is never reset. `maxStalledCount` is therefore a lifetime budget per job.
- `skipStalledCheck` disables the checker (`worker.ts:1423-1425`).

---

## 5. Retries and backoff

The retry decision is made **in JS, not in Lua**: `Job.moveToFailed` → `shouldRetryJob`
(`src/classes/job.ts:706-727,735-821`).

- `opts.attempts` defaults to 0 (`job.ts:207-212`). A job retries iff `attemptsMade + 1 < attempts`
  and the error is not `UnrecoverableError` (checked by `instanceof` or by `name`) (`:707-710`). Both
  `attempts` 0 and 1 mean a single run.
- Delay = `Backoffs.calculate(backoff, attemptsMade+1, err, job, settings.backoffStrategy)` (`:712-722`).
  - `backoff: number` is normalized to `{type:'fixed', delay}` (`src/classes/backoffs.ts:37-48`).
  - `fixed` = `delay`, with optional jitter in `[delay*(1-j), delay]`.
  - `exponential` = `round(2^(attempt-1) * delay)`, with the same jitter (`backoffs.ts:10-35`).
  - Otherwise the custom `settings.backoffStrategy(attemptsMade, type, err, job)` is used; it must be
    configured on the **worker** (`backoffs.ts:65-82`).
  - A strategy returning `-1` means "do not retry" (`job.ts:724`).
- The outcome selects the script (`job.ts:767-805`):
  - delay > 0: `moveToDelayed` (`atm++`, fetch-next allowed)
  - delay == 0: `retryJob` (`atm++`; `LPUSH`, or `RPUSH` when lifo, to wait or prioritized; promotes delayed jobs first)
  - otherwise: `moveToFinished(failed)` (`atm++`; emits `retries-exhausted` when `atm >= attempts`, `moveToFinished-14.lua:200-205`).
- `failedReason` and `stacktrace` (capped by `stackTraceLimit`, `job.ts:1412-1424`) are written as
  `fieldsToUpdate` inside the same script.

**attemptsMade vs attemptsStarted**

| Counter | Field | Incremented by | Not incremented by |
|---|---|---|---|
| attemptsMade | `atm` | completion/failure (`moveToFinished-14.lua:166`), `retryJob` (`retryJob-11.lua:76`), `moveToDelayed` unless `skipAttempt` (`moveToDelayed-11.lua:66-68`) | stalls, rate-limit requeue, `job.moveToDelayed` |
| attemptsStarted | `ats` | every `moveToActive` (`prepareJobForProcessing.lua:45`) | (always counts) |

`job.moveToDelayed` passes `skipAttempt: true` (`job.ts:1181-1191`). The worker option
`maxStartedAttempts` caps `ats` (`worker.ts:1148-1153`). `job.retry({resetAttemptsMade,
resetAttemptsStarted})` reprocesses finished jobs (`job.ts:1237-1254`).

**Special errors** (`src/classes/errors/*`; `worker.ts:1188-1237`)

| Error (message) | Worker behaviour |
|---|---|
| `UnrecoverableError` (`bullmq:unrecoverable`) | Fail now and skip remaining attempts. v6 removed `Job#discard()` in its favor (`CHANGELOG.md:248`). |
| `DelayedError` (`bullmq:movedToDelayed`) | The processor must already have called `job.moveToDelayed(ts, token)`. The worker records nothing and just fetches the next job (`worker.ts:1204-1217`). |
| `WaitingError` (`bullmq:movedToWait`) | Same handling. The processor must have called `job.moveToWait(token)`. |
| `WaitingChildrenError` | Same handling. The processor must have called `job.moveToWaitingChildren` (flows). |
| `RateLimitError` (`bullmq:rateLimitExceeded`, matched **by message**) | `job.moveToWait(token)`: `moveJobFromActiveToWait` puts the job at the head, with no attempt increment, and returns the limiter PTTL, which becomes the worker's `limitUntil` (`worker.ts:1197-1201`). |

If the processor throws one of the "moved" errors without having moved the job, the job stays in
`active` without lock renewal (it was untracked) and is recovered as stalled later.

---

## 6. Delayed jobs, priority, LIFO, markers

### 6.1 Delayed

- **Score.** `getDelayedScore` computes `due = timestamp + delay`. The candidate range is
  `[due*0x1000, (due+1)*0x1000-1]`. The script takes the current max score in that range + 1, so jobs
  with the same ms keep FIFO order, up to 4096 per ms; after that they clamp to the max
  (`includes/getDelayedScore.lua:1-25`). Decoding is `score / 0x1000` (`getNextDelayedTimestamp.lua:4-12`).
- **Promotion is lazy and runs inside worker scripts.** `promoteDelayedJobs` (`includes/promoteDelayedJobs.lua:16-44`):
  - It selects `ZRANGEBYSCORE delayed 0 (now+1)*0x1000-1 LIMIT 0 1000` and `ZREM`s the result.
  - Each job is `LPUSH`ed to `wait` if its priority is 0 (so it lands at the **tail**), or `ZADD`ed to `prioritized`.
  - Each job gets a `waiting` event and `delay=0`, and one base marker is set unless paused/maxed.
  - It runs at the start of every `moveToActive`, every `fetchNextJob` and every `retryJob`
    (`moveToActive-11.lua:59-60`, `fetchNextJob.lua:40-41`, `retryJob-11.lua:49`).
  - Since 5.x, promotion continues while the queue is paused (`docs/gitbook/changelogs/changelog-v5.md:1903`).
- The worker learns the next due time from `moveToActive` (4th element) or from the delay-marker
  score. It then blocks at most until that time, capped at 10 s (§3.2).
- `promote`, `changeDelay` and `queue.promoteJobs` are manual overrides (`promote-9.lua`,
  `changeDelay-4.lua`, `redis-queue-backend.ts:1920-1926`).

### 6.2 Priority

- Allowed values are 1..`2^21-1`, integers only; lower runs first. Priority 0 means "no priority" and
  is **always served before** prioritized jobs, because `moveToActive` tries `wait` first
  (`job.ts:43,1369-1376`; `moveToActive-11.lua:74-90`; `docs/gitbook/guide/architecture.md:18-20`).
- Score = `priority * 2^32 + (INCR pc) % 2^32` (`getPriorityScore.lua:5-8`). This gives FIFO within a
  priority, and the score stays below 2^53, so it is exact in a double. `pc` is deleted when
  `prioritized` empties (`moveJobFromPrioritizedToActive.lua:10-12`).
- A rate-limited job going back uses counter 0, so it lands at the front of its priority
  (`includes/pushBackJobWithPriority.lua:4-9`).

### 6.3 LIFO and the marker mechanism

- LIFO: `opts.lifo` turns `LPUSH` into `RPUSH`, which puts the job at the head (`addStandardJob-9.lua:113`,
  `redis-queue-backend.ts:1853`). LIFO does not apply to prioritized jobs.
- **Marker ZSET** (introduced in v5 as a dedicated key; it replaced the `0:<delay>` fake job ids that
  used to sit in `wait`; `docs/gitbook/changelogs/changelog-v5.md:2301-2311`):
  - **Base marker** `ZADD marker 0 "0"`. It is added on add, retry, promote, stalled requeue and
    resume, and **also every time a job is claimed** (`prepareJobForProcessing.lua:47`). The extra
    marker on claim chains wake-ups so that other idle workers also start
    (`docs/gitbook/changelogs/changelog-v5.md:1517`). The marker is skipped when the queue is paused or
    at global concurrency.
  - **Delay marker** `ZADD marker <nextDueMs> "1"`. It overwrites the score with the newest
    next-due time (`addDelayMarkerIfNeeded.lua:8-15`).
  - A worker `BZPOPMIN`s the marker (destructive), so one marker wakes one blocked worker. Members
    `"0"` and `"1"` are the only two possible members.
  - The legacy `0:` handling is still present in the scripts (`moveToActive-11.lua:76-80`,
    `moveStalledJobsToWait-9.lua:61-64`).

---

## 7. Rate limiting and global concurrency

- **Where it is enforced.** The check is inside `moveToActive`/`fetchNextJob`, **before** popping a
  job (`moveToActive-11.lua:62-66`).
  - `maxJobs = meta.max ?? worker.limiter.max`. The global value set with
    `queue.setGlobalRateLimit(max, duration)` wins over the worker option (`queue.ts:299-301`).
  - `getRateLimitTTL` returns the limiter PTTL when `GET limiter >= maxJobs` (`includes/getRateLimitTTL.lua:4-17`).
    The script then returns `{0,0,ttl,0}`, and the worker sleeps `min(ttl, maximumRateLimitDelay)`
    before trying again (`worker.ts:643-655,923-927`).
  - After a successful claim, `INCR limiter` runs, with `PEXPIRE duration` on the first hit in the
    window (`prepareJobForProcessing.lua:17-27`). This is a **fixed window** shared by all workers of
    the queue (`docs/gitbook/guide/rate-limiting.md:26-28`).
  - Rate-limited jobs simply stay in `wait`.
- **Manual rate limit.** `queue.rateLimit(ms)` (or the deprecated `worker.rateLimit`) sets
  `limiter = MAX_SAFE_INTEGER PX ms` (`redis-queue-backend.ts:2750-2755`). The processor then throws
  `Worker.RateLimitError()` (`worker.ts:236-238`), and the job returns to the head of `wait` (§5).
  **The limiter check runs only when `maxJobs` is defined.** Without a configured `limiter.max` (or
  `meta.max`) a manual rate limit has no effect (`docs/gitbook/guide/rate-limiting.md:92-94`).
- **Admin.** `getRateLimitTtl(maxJobs)` and `removeRateLimitKey()` (`queue.ts:679-690`).
- **Global concurrency.** `meta.concurrency` (`queue.setGlobalConcurrency`, `queue.ts:290-292`).
  `getQueueMetadata` treats `LLEN active >= concurrency` as "maxed", which behaves like paused for that
  call: no claim and no marker (`includes/getQueueMetadata.lua:5-21`). Per-worker `concurrency` is
  purely client side (§3.2).

---

## 8. Retention and cleanup

- **`removeOnComplete` / `removeOnFail`** accept `true` (remove now), `false` (keep), `number` (keep the
  last N) or `{age (seconds), count, limit}` (`src/types/keep-jobs.ts`, `base-job-options.ts:60-74`).
  - Resolution order: job opts win over the worker default, and the default is keep-all `{count:-1}`
    (`redis-queue-backend.ts:1184-1197`).
  - In `moveToFinished`, `count == 0` deletes the job hash and child keys at once (`removeJobKeys`).
    Any other value `ZADD`s the job to completed/failed and then trims old entries:
    - `removeJobsByMaxAge` deletes up to `limit` (default 1000) entries older than `age`.
    - `removeJobsByMaxCount` uses `ZREVRANGE count -1` to delete everything but the newest N
      (`moveToFinished-14.lua:168-196`; `includes/removeJobsByMaxAge.lua`, `removeJobsByMaxCount.lua`).
  - **Trimming only happens when another job of the same kind finishes.** There is no background
    sweeper (`src/types/keep-jobs.ts:8-14`).
- **`queue.clean(grace, limit, type)`** loops `cleanJobsInSet` in batches of at most 10000
  (`queue.ts:789-853`). The script handles wait/active/delayed/prioritized/completed/failed, judges age
  by `finishedOn`/`processedOn`/`timestamp`, and **skips locked jobs** (`cleanJobsInSet-3.lua:34-58`).
- **`queue.drain(delayed?)`** removes waiting and prioritized jobs, and delayed jobs when asked
  (`drain-5.lua`).
- **`queue.obliterate({force,count})`** pauses first, then loops the script until cursor 0
  (`queue.ts:855-878`). The script refuses an unpaused queue (-1). It refuses active jobs (-2) unless
  `force` is set, in which case it also deletes their locks. It then deletes jobs from every
  structure and finally the queue-level keys (`obliterate-2.lua:35-120`).
- **`job.remove()`** refuses locked jobs, and with `removeChildren` also locked descendants
  (`removeJob-2.lua:34-43`, `includes/isLocked.lua`).
- **Events stream.** `MAXLEN ~ meta.opts.maxLenEvents` (default 10000) on every XADD and in
  `trimEvents` (`trimEvents.lua:8-15`, `queue.ts:247`).

---

## 9. Job ids, custom ids, idempotent add

- **Auto ids.** `INCR <q>:id` returns a decimal string (`addStandardJob-9.lua:80-88`). The counter is
  incremented even when a custom id is used. Flow nodes without a `jobId` get UUIDs in v6
  (`docs/gitbook/guide/migrations/migrate-from-v5-to-v6.md:63-66`).
- **Custom ids** are validated (`job.ts:1354-1366`, `queue.ts:377-379`):
  - not purely numeric ("Custom Id cannot be integers"), to avoid collisions with auto ids;
  - no `:`, except the 3-part legacy shape;
  - not `'0'` and not starting with `'0:'`.
- **Idempotent add.** If `<q>:<customId>` exists, `handleDuplicatedJob` returns the existing id, emits
  `duplicated`, and changes nothing else; at most it re-links the parent
  (`addStandardJob-9.lua:89-97`, `includes/handleDuplicatedJob.lua:8-26`).
  - The check is "hash exists", so a job that was removed (for example through `removeOnComplete`)
    **can be added again with the same id** (`docs/gitbook/guide/jobs/job-ids.md:13-15`).
  - Callers get back a `Job` built from **their** data, not from the stored job.
- **`addBulk`** uses a Redis **pipeline**, not `MULTI` (`redis-queue-backend.ts:703-744`). Each job is
  atomic on its own, but the batch is not, despite the "atomically" wording in `job.ts:285-290`.
  `addFlow` uses `MULTI` (`redis-queue-backend.ts:746-770`).

---

## 10. Delivery guarantees

**At-least-once.** A job leaves `active` only through a script that checks the lock, or through
stalled recovery. Nothing removes a job from the queue before it has finished.

Where duplicate runs happen:

1. **The lock expires while the processor still runs.** Typical causes are a blocked event loop,
   a long GC pause, or a Redis partition that exceeds `lockDuration`. The stalled checker requeues the
   job and another worker runs it. The original run then fails at `moveToFinished` with -2/-6, which
   is emitted as `error`; the result is lost but the side effects already happened
   (`removeLock.lua:5-16`, `worker.ts:1089-1126`).
2. **The worker crashes after the side effect but before `moveToFinished`.** The job is retried
   after stall detection.
3. **Retries.** Retries re-run the processor by design, and the decision is taken in JS from the
   `attemptsMade` value that was read when the job was fetched (`job.ts:706-710`).
4. **`force` close.** `worker.close(true)` leaves jobs in `active`; they are recovered as stalled.

Duplicates from the producer side are avoided only with custom `jobId`s or deduplication.

**Ordering**

- FIFO by add order only within `wait` (priority 0), and only with one worker and `concurrency=1`.
- With several workers or concurrency > 1, ordering is start order, not completion order.
- These events break FIFO:
  - stalled jobs and rate-limited jobs go back to the **head** (`RPUSH`);
  - LIFO jobs go to the head;
  - immediate retries go to the **tail** (`LPUSH`);
  - promoted delayed jobs go to the tail;
  - prioritized jobs always run after every priority-0 job.
- Delayed jobs are FIFO within the same ms, up to 4096 (`getDelayedScore.lua:1-6`).

**Exactly-once processing is not provided.** Processors must be idempotent.

---

## 11. The v6 backend interface (`IQueueBackend`) as a spec

`src/interfaces/queue-backend.ts:61-784`. This is the full set of operations Queue, Worker and Job
need from a datastore; no high-level class touches the datastore directly (`:27-60`).

| Group | Methods |
|---|---|
| Lifecycle | `waitUntilReady`, `close(force)`, `closing`, `disconnect`, `setName`, `minimumBlockTimeout`, `maximumBlockTimeout?`, `on/once/removeListener('ready'\|'error'\|'close')`, `forQueue(name,prefix)` (sibling backend on a shared connection, for flows) |
| Identity | `qualifiedName`, `keys`, `toKey(type)`, `parseNodeKey`, `clientName` |
| Add | `addJob(job, id, parentKeyOpts)`, `addJobs(entries)` (ordered ids), `addFlow(entries)` (atomic, multi-queue), `addJobScheduler(...)` |
| Transitions | `moveToActive(token,name)` → `[job, id, rateLimitDelay, delayUntil]`; `moveToCompleted/moveToFailed(job, val, keep, token, fetchNext, fields?)` → `{result: nextJobTuple?, finishedOn}`; `moveToDelayed`; `moveToWaitingChildren`; `moveJobFromActiveToWait` → limiter TTL; `retryJob`; `retryFinishedJob`; `promote`; `moveStalledJobsToWait` → ids |
| Bulk admin | `retryFinishedJobs`, `promoteJobs`, `pause(bool)`, `drain`, `cleanJobsByState`, `obliterate` (cursor), `removeOrphanedJobs` |
| Locks | `extendLock(id, token, ms)`, `extendLocks(ids, tokens, ms)` → failed ids |
| Mutations | `updateData`, `updateProgress`, `addLog`, `clearLogs`, `changeDelay`, `changePriority`, `remove`, `removeUnprocessedChildren`, `removeChildDependency`, dedup-key ops |
| Schedulers | `updateJobSchedulerNextMillis`, `removeJobScheduler`, `getJobScheduler*`, `isJobScheduler` |
| Queries | `getState`, `isFinished`, `isMaxed`, `isJobInState`, `getJobData`, `getJobLogs`, `getRateLimitTtl`, `getCounts`, `getCountsPerPriority`, `getRanges`, `getDependency*`, `getMetrics`, `getClientList`, `paginate` |
| Meta | `setQueueMeta`, `getQueueMeta*`, `removeQueueMetaFields`, `hasQueueMetaField`, `setRateLimit`, `removeRateLimitKey`, `trimEvents` |
| Events | `publishEvent(fields, maxEvents)`, `readEvents(id, blockMs)` |
| Blocking | `waitForJob(timeoutSec)` → `{member, score}` or `null`; `disconnectBlocking`; `reconnectBlocking` (`:755-784`) |

`BackendFactory(name, opts, {blocking?, withBlockingConnection?})` (`:794-806`). The Postgres backend
is the second implementation:

- It keeps everything in a `job` table with partial indexes per state (`src/postgres/migrations/0001_schema.sql:109-200`).
- Its "marker" is LISTEN/NOTIFY.
- Its operations are SQL files in `src/postgres/commands/*.sql`.
- Details are covered in the other document.

Test layout: backend-agnostic suites are `tests/*.test.ts`; Redis-only suites are `tests/*.redis.test.ts`.
This is a useful conformance corpus for a reimplementation.

---

## 12. v6 vs v5

From `CHANGELOG.md:228-253` and `docs/gitbook/guide/migrations/migrate-from-v5-to-v6.md`:

- **Pluggable `IQueueBackend`** (Redis and PostgreSQL). `Queue#client`, `Worker#blockingClient` and
  similar accessors are gone; constructors take a `BackendFactory`; `ioredis` is now an optional peer
  dependency. Driver adapters exist for ioredis, node-redis, Bun and valkey-glide.
- **The paused list is gone.** Pausing is `meta.paused` plus a deleted marker, and jobs stay in `wait`.
  `getTargetQueueList` was replaced by `getQueueMetadata` (diff in commit `e1f86eff`, `pause-7.lua:29-64`).
  `paused` was removed from `JobType` and from the counts. `resume` migrates any legacy paused list.
- Legacy repeatable jobs (`repeat` opt, `Repeat` class, `getRepeatableJobs`...) were removed in favor
  of Job Schedulers. Workers raise an error on legacy repeat metadata (`worker.ts:1004-1011`).
- `debounce` was removed (use `deduplication`), and so was the `debounced` event.
- `Job#discard()` was removed (use `UnrecoverableError`).
- `Worker#resume()` and `Queue#resume()` are async.
- Flow nodes without an id get UUIDs.
- Backend method renames: `reprocessJob→retryFinishedJob`, `retryJobs→retryFinishedJobs`,
  `cleanJobsInSet→cleanJobsByState`, `isJobInList/isJobInZSet→isJobInState`.
- Worker reliability fixes after 6.0:
  - `BZPOPMIN`/`XREAD` watchdog (6.0.7);
  - `maximumBlockTimeout` delegated to the backend (6.3.2);
  - deferred failures no longer consume the rate limit (6.2.2).

The marker ZSET itself is a v5 change (5.0.0, `changelog-v5.md:2301-2311`), not v6.

---

## What a minimal reimplementation needs (prioritised)

Reimplementing on Postgres or Redis, or modelling it with Effect, needs at least the following.

**P0: correctness core (at-least-once, crash recovery)**

1. A job record: id, name, data, opts, timestamp, `attemptsMade`, `attemptsStarted`, `stalledCounter`,
   `processedOn`, `finishedOn`, `returnvalue`, `failedReason`, `stacktrace`.
2. The states `wait` (FIFO), `active`, `completed`, `failed`, and an atomic **claim** op. The claim
   pops the head of `wait`, adds the id to `active`, sets lock(token, ttl) and `attemptsStarted++`,
   and returns the job (`moveToActive`).
3. An atomic **finish** op. It verifies the lock token, removes the job from `active`, writes the
   result/error, applies `attemptsMade++`, and applies retention. Its return value can carry the next
   claimed job (`moveToFinished` + `fetchNextJob`).
4. Lock renewal: a batched `extendLocks` every `lockDuration/4`. Renewal also clears stall candidacy.
5. A **stalled sweep** with a cross-worker throttle (the `stalled-check` mutex). It uses the two-phase
   snapshot: requeue to the head of `wait` if the lock is gone and the id was not renewed since the
   last sweep. Add `stalledCounter` and a lifetime cap that leads to a permanent failure.
6. Retry: `attempts`, fixed/exponential backoff (+jitter), and `UnrecoverableError`. Both the
   immediate-retry and the delayed-retry paths must re-check the lock.
7. Errors as codes: job missing, lock missing, lock mismatch, not in the expected state.

**P1: scheduling and throughput**

8. `delayed` ordered by due time with a FIFO tiebreak. Promotion runs lazily inside claim/retry. The
   claim returns the next due time so workers can bound their wait.
9. A wake-up primitive in place of polling: BZPOPMIN on a marker key, or LISTEN/NOTIFY. Notify on add,
   retry, promote, requeue and resume; also on claim, to chain wake-ups. Workers keep `drainDelay` and
   max-block fallbacks.
10. A worker loop with client-side `concurrency`, a single in-flight blocking wait, sequential fetches,
    and fetch-next on finish. Graceful close: stop fetching, finish in-flight jobs with
    `fetchNext=false`, then close the connections.
11. `prioritized` with the `(priority << 32) + counter` score; priority 0 is served first.
12. Global pause (a meta flag checked at claim time; jobs remain in `wait`) and worker-local pause.

**P2: operational**

13. Custom job ids with idempotent add (return the existing id when the record exists).
14. `removeOnComplete`/`removeOnFail` (count/age, trimmed on finish), `clean`, `drain`, `obliterate`
    (requires pause, batched).
15. A rate limiter (fixed window counter checked before the pop) plus a manual rate limit with
    requeue-to-head and no attempt increment. Global concurrency (`LLEN active` compared with
    `meta.concurrency`).
16. An event log (`waiting`/`active`/`completed`/`failed`/`delayed`/`stalled`/`drained`, capped), progress, and logs.

Skip for a first cut: flows, schedulers, dedup, metrics, sandboxing, telemetry.

---

## Gotchas

- **Lock loss does not stop the processor.** Renewal failure only emits events (`lock-manager.ts:69-78`).
  The losing run's `moveToFinished` fails with -2/-6 and its result is dropped, while another worker
  may already be running the job. Pass an `AbortSignal` and check it if this matters.
- **Stall detection takes two sweeps.** A crashed job is recovered roughly `lockDuration` to
  `lockDuration + stalledInterval` after the crash, and only while at least one worker runs its checker.
- **`maxStalledCount` defaults to 1, and `stc` is never reset.** Two stalls over a job's whole life
  fail it, including stalls from worker restarts during deploys. Over-limit jobs are failed lazily by
  the next worker, not by the sweep.
- **The retry decision uses the stale in-memory `attemptsMade`** (`job.ts:708`), not the Redis value.
- **`attempts: 1` and the default `attempts: 0` both mean no retry.** Use `attempts: N` for N total runs.
- **Custom backoff strategies are a Worker setting** (`settings.backoffStrategy`), not a per-job option.
- **A manual rate limit is a no-op unless `limiter.max` (or the global `max`) is set.** The
  `RateLimitError` check is by **message** (`worker.ts:1197`).
- **The rate limiter is a fixed window.** The counter is incremented at claim time, so bursts of up
  to 2×max can straddle a window boundary.
- **`removeOnComplete: true` deletes the record at once.** Idempotent-add protection disappears with
  it, and `job.returnvalue` is only available from the events stream or the worker. Age-based retention
  only trims when later jobs finish.
- **`addBulk` is a pipeline, not a transaction.** A partial failure leaves part of the batch enqueued.
- **Duplicate custom id:** `add` returns a `Job` built from the caller's data/opts, not the stored
  job. The stored job is unchanged and a `duplicated` event is emitted.
- **Custom ids cannot be numeric strings or contain `:`.** The `id` counter still increments on
  every add.
- **Ordering is not strict FIFO.** Stalled and rate-limited jobs jump to the head, immediate retries
  go to the tail, and priority-0 jobs starve prioritized jobs.
- **Redis Cluster needs a hash-tag prefix,** because scripts derive keys from ARGV. Redis must run
  `noeviction`, or locks and keys can be evicted silently.
- **Blocking connections need `maxRetriesPerRequest: null`.** In v6 the worker races `BZPOPMIN`
  against a watchdog because ioredis can hang a re-sent blocking command after reconnect.
- **Worker pause and queue pause are different.** `worker.pause()` is local and waits for jobs;
  `queue.pause()` is global and only stops new claims. Active jobs continue under both.
- **Throwing `DelayedError`/`WaitingError`/`WaitingChildrenError` without first calling the
  matching `job.moveTo*`** leaves the job in `active`, unrenewed, until the stalled sweep requeues it.
- **Lua scripts are version-suffixed** (`name:<pkgVersion>`). Mixed BullMQ versions can share a Redis,
  but the data model must stay compatible (see the legacy `0:` marker handling still in the scripts).
- **`drained` has two meanings.** On a Worker it is a local, one-shot event emitted when a fetch
  returns nothing. In the events stream it means wait, active and prioritized are all empty. In both
  cases delayed jobs may still exist.
