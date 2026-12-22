# effect-queue design

An Effect-native job queue. The platform-specific parts (the Redis client, the thread used
for sandboxed processing) are ordinary Effect layers, so they can be swapped without touching application code.

Research behind these decisions: [`research/README.md`](../research/README.md).

## Goals

- **Typed end to end.** A queue is defined once with an Effect `Schema` for its payload and result. `dispatch` and
  the worker's handler both use those types.
- **Swappable parts.** The library depends only on Effect's portable services:

  | Part              | Service the library needs                             | Bun                     | Node                                   | Tests                 |
  | ----------------- | ----------------------------------------------------- | ----------------------- | -------------------------------------- | --------------------- |
  | Storage           | `QueueBackend`, implemented on `effect` `Redis.Redis` | `BunRedis.layer`        | `NodeRedis.layer`                      | `MemoryBackend.layer` |
  | Sandboxed handler | `effect` `Worker.WorkerPlatform` + `Worker.Spawner`   | `BunWorker.layer`       | `NodeWorker.layer` (threads or `fork`) | run inline            |
  | Worker entrypoint | `WorkerRunner.WorkerRunnerPlatform`                   | `BunWorkerRunner.layer` | `NodeWorkerRunner.layer`               | n/a                   |

  New backends (Postgres, for example) implement the `QueueBackend` service and pass the shared conformance suite in
  `test/backend/`.

- **Production-grade correctness core:**
  - at-least-once delivery;
  - locks with a fencing token on every claim;
  - lock renewal;
  - stalled-job recovery;
  - retries with backoff;
  - delayed jobs;
  - priorities;
  - a rate limiter;
  - pause and resume;
  - retention;
  - progress;
  - an event stream;
  - graceful shutdown.

## Non-goals (for now)

- Flows (parent/child) and deduplication modes beyond idempotent custom ids. The data model leaves room for them.
- Redis Cluster. Bun's client doesn't support it.

## Architecture

```
JobQueue.define({ name, payload, result, defaults })  -- typed definition, no runtime state
  ├─ dispatch / dispatchMany / getJob / getCounts / pause / resume / remove / retryJob / events
  │    encode or decode with Schema, then call QueueBackend
JobWorker.run(queue, handler, options)                -- scoped; JobWorker.layer wraps it
  ├─ claim loop (one claim fills every free concurrency slot; blocking wait for work)
  ├─ lock renewal fiber (extends every held lock; interrupts a handler whose lock was lost)
  ├─ stalled-job sweep fiber (throttled across workers by the backend)
  └─ settles each job: complete / retry / fail, from the handler's Exit
QueueBackend (service)
  ├─ MemoryBackend   -- process-local, Clock-driven (works with TestClock)
  ├─ RedisBackend    -- effect-queue/redis; atomic Lua per transition, Redis TIME for all timestamps
  └─ PostgresBackend -- effect-queue/postgres; SqlClient; SKIP LOCKED claims, LISTEN/NOTIFY wake-ups, clock_timestamp()
JobScheduler.run(queue, { id, cron | every, payload }) -- scoped; dispatches each fire time as a delayed job
  └─ fire times from the store clock (QueueBackend.time); run id `<id>:<fire time>` dedupes across processes
Sandbox                                                -- effect-queue/sandbox; run the handler in a thread or process pool
  ├─ Sandbox.handler(queue)           -- parent side; a drop-in handler that forwards over Effect RPC
  └─ Sandbox.serve(queue, handler)    -- worker side; layer for the worker entry file
```

### Decisions (and why)

- **Optional parts are subpath exports.** The root `effect-queue` is the core (queue, worker, scheduler, metrics, the
  memory backend, the `QueueBackend` contract, errors and types) and never imports the rest. `effect-queue/redis`,
  `effect-queue/postgres` and `effect-queue/sandbox` each pull in one area of `effect` (`persistence`, `sql`, `rpc` and
  `workers`), so an app only loads and type checks what it uses. The package ships `.ts` source, so a consumer's type
  checker checks every file it reaches; with one entry, a memory-only app type checked the Postgres backend against its
  own `effect` and TypeScript. `test/queue/public-api.spec.ts` walks the root's import graph to keep it that way.
- **Time comes from the store.** Redis scripts read `TIME`, never the client clock. Effect's PersistedQueue scores
  delays with the client clock, so clock skew between hosts shifts delivery.
- **Every claim gets a fresh lock token.** Complete, retry, fail, progress and lock extension all check it, so a
  handler whose lock lapsed cannot settle a job another worker has re-claimed. Effect fixed exactly this bug in
  PersistedQueue after 4.0.5.
- **One claim fills every free slot.** A worker claims sequentially, so before this its throughput was capped at one
  job per claim round trip whatever its `concurrency` (measured: about 6k jobs/s on Redis and 500 on Postgres at any
  concurrency). Now the worker waits for one free slot, takes every other free slot, and claims that many jobs in one
  atomic call (one Lua script, one Postgres transaction). The batch adapts to load: the longer a claim takes, the
  more slots free up meanwhile. A batch shares the claim's lock token, which is safe because every settlement checks
  the job id and the token together. Under a limiter a batch gets what is left of the window. The alternative, having the
  completing call claim the next job, would touch every settlement of every backend.
- **Retry decisions are made in TypeScript, settlements in the store**: the worker computes the backoff
  and the backend applies the move atomically.
- **Payloads are opaque strings in the store.** They are JSON-encoded with `Schema.toCodecJson` and never parsed in
  Lua (Redis cjson rejects lone surrogates). Custom job ids must be well-formed UTF-16 strings.
- **Single ready set ordered by `priority * 2^32 + sequence`.** Lower priority values run first; equal priorities are
  FIFO. Priority is an integer in `[0, 2^20]`, default `0`.
- **Blocking wake-ups, not polling.** Producers push a token onto a marker list. Idle workers block on it with `BLPOP`
  over a connection from `Redis.reserve`, so the shared connection is never stalled. A claim that leaves more work
  re-arms the marker, so one wake-up chains through every idle worker.
- **A lost lock interrupts the handler**, rather than letting it run on with only its result rejected, because
  another worker may already own the job.
- **Release without spending an attempt.** A handler can fail with `RetryLaterError({ delay })` (rate limited, circuit
  open), and shutdown interrupts in-flight jobs. Both put the job back without counting an attempt. This is the
  `CircuitBreaker` integration pattern verified in `research/effect-circuit-breaker.md`.
- **Schedulers are stateless processes on top of dispatch, not store state.** Rather than keeping schedulers in the
  store and creating the next run inside the claim, a scheduler computes fire times with Effect's `Cron` (or an
  epoch-aligned interval) from the store clock, and dispatches each run as a delayed job with the id
  `<id>:<fire time>`, one fire time ahead. Custom-id dedup makes any number of scheduler processes safe, and no
  backend needs scheduler-specific code. The cost: missed fire times are not caught up, and with
  `removeOnComplete: true` a run can repeat if a scheduler starts within a round trip of it.
- **Observability is Effect's, not ours.** Spans, `Metric`s and `ErrorReporter` reports go wherever the app's
  exporters send them. The dispatch span is stored on the job as a W3C `traceparent` (an opaque string to the
  backend) and each attempt's span links to it, the OpenTelemetry convention for messaging; `trace: 'parent'` makes
  it a child instead. Only failures that end a job are reported, with the original cause, so error trackers group
  them by the handler's own error.
- **Postgres `add` joins the caller's transaction.** It is one statement on the `SqlClient` in context, with
  `pg_notify` for the wake-up, so a dispatch inside `sql.withTransaction` is committed or rolled back with the
  caller's writes, and workers are only woken on commit. It never locks the queue row, so a long caller transaction
  does not hold up claims.
- **Postgres events are read by transaction age, not id.** Concurrent transactions commit their `bigserial` ids out
  of order, so a reader polling `id > last` would skip events. Event ids are `<xid>-<id>`, and a stream reads only
  events from transactions older than every running one (`pg_snapshot_xmin`). Nothing is skipped; a long
  transaction anywhere on the server delays events until it ends.
- **Defaults** (the library's call; override per queue or per job):
  - `attempts: 3`;
  - exponential backoff from 1 s, capped at 5 min, with jitter;
  - keep the last 1000 completed jobs;
  - keep the last 5000 failed jobs;
  - lock 30 s, renewed every 10 s;
  - stalled sweep every 30 s;
  - `maxStalledCount: 1`.

## Conventions

The coding standards (see `eslint.config.mjs` and `CLAUDE.md`):

- kebab-case files with a role suffix (`job-worker.service.ts`, `job.type.ts`, `redis-backend.lua.ts`);
- data shapes are `type`s;
- `function` declarations at the top level;
- string-valued `enum`s with UPPER_CASE members;
- `is`/`has`/`can` prefixes on booleans;
- present-tense test names.

## Status (2026-11-24)

Built and verified (`bun run test`: 1,525 tests across 26 files, about 3.8 minutes, stable across repeated runs):

- `QueueBackend` conformance suite: 122 tests, passing on memory, Redis over BunRedis, Redis over NodeRedis, Postgres
  over `PgClient` (LISTEN wake-ups), and Postgres over a `SqlClient` without `listen` (polling). It covers adding and
  duplicate ids, claim order, getters and paging, fencing, retention, retrying on request, stalled jobs, the rate
  limiter, pausing, isolation between queues, obliterate, waiters and every event type.
- Memory: delays, lock expiry, the stalled sweep, the limiter window and retention age all run on `TestClock`.
- Redis (both clients): key layout and no leaked keys after settlement, removal, retention or obliterate; the marker
  and event stream caps; prefix isolation; timestamps from Redis `TIME` under a skewed client clock; a worker
  recovering after `CLIENT KILL`, and an event stream resuming after it without losing or repeating an event.
- Postgres: transactional dispatch (rolled back means never seen or run; committed wakes a blocked worker at once),
  events delivered in transaction order, idempotent table creation, prefix isolation, a dropped LISTEN connection
  surfacing as an error, and a worker and an event stream recovering after `pg_terminate_backend`.
- `JobWorker` on all four backends:
  - processing, result and progress types, bulk dispatch;
  - retries, backoff timing, `UnrecoverableError`, `RetryLaterError`, interruption, handlers that throw or die;
  - ordering by priority and delay, pause, the rate limiter, retention;
  - lock renewal, lost locks and fencing, stalled recovery, graceful shutdown;
  - on memory with a faulty backend: surviving failing claims, waits, sweeps and settlements, and option
    validation.
- Observability (memory, BunRedis, Postgres): span links and parents, span attributes per attempt, dispatch,
  settlement and stalled counters, the duration and wait histograms, and one `ErrorReporter` report per job that
  fails for good.
- `JobScheduler`: fire-time maths (intervals, cron, time zones, DST); on memory with `TestClock`, hours of fire times
  each run exactly once; on every backend, several schedulers with one id run each fire time once.
- `Sandbox` on BunWorker threads, Node worker_threads and Node child processes: outcomes, progress, typed payloads
  and results, pool concurrency and reuse, timeouts, exits, crashes, a killed child process and graceful shutdown.
- `JobQueue`: typed round trips, option resolution and validation, ids and duplicates, and every control method.
- `examples/email/main.ts` runs end to end on Redis, inline and sandboxed.

The suite was written against BullMQ 6.3.15's tests for every behaviour the two libraries share. It found six bugs,
all fixed with regression tests:

- a handler that throws before returning its Effect was never settled, and sat until its lock expired;
- a scheduler `payload` function that throws killed the scheduler;
- a `NaN` delay or timeout was read as zero;
- a schedule with neither `cron` nor `every` was not rejected up front;
- a sandboxed handler's invalid result was retried instead of failing at once;
- on Redis, the finish order of jobs wrapped once per thousand finishes.

A second pass closed what the first left open, again with regression tests:

- a Bun sandbox thread that exits (`process.exit`) kept its pool slot, so every later job on it hung. Effect's
  `BunWorker` only listens for `error`; `Sandbox.layerPool` now re-emits the thread's `close` as an `error`, and the
  pool replaces the thread as it does on Node;
- queue names were not validated: an empty name worked, and on Redis `a}:job:{x` shared keys with queue `a`;
- on Postgres, a NUL character in a custom `jobId` failed the dispatch, and one in a failure reason made the job
  impossible to settle, so it ended up stalled. Ids with NUL are rejected on every backend, ids and names are capped
  below the Postgres index row limit, and Postgres stores a NUL in a reason as U+FFFD;
- an event stream failed when its connection dropped. Redis and Postgres streams now reconnect and resume from
  their cursor, and every backend rejects an `after` that is not an event id;
- `getJobs` order differed between backends for active jobs and for delayed jobs due at the same millisecond (the
  memory backend ignored priority there). All three now agree; the order is in the `QueueBackend` doc comment.

`failedReason` staying on a job that later completes was left as it is: BullMQ behaves the same, and it is now
documented.

Before that, an independent review found nine bugs, all fixed with regression tests. Most came from one root cause: a Redis script
that errors partway is not rolled back, and some numeric options reached integer-only commands unvalidated. The
defences:

- validate at the edges;
- round every number at the Redis boundary;
- retry transient settlement failures while the lock is still renewed;
- keep finish order for jobs finishing in the same millisecond;
- wake idle workers when delayed work arrives.

Next, in rough order of value:

1. Deduplication modes (TTL, extend, keep-last-if-active).
2. Flows: parent/child dependencies, with failure policies.
