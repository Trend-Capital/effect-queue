# effect-queue design

An Effect-native job queue, and a durable workflow engine built on it. The platform-specific parts (the Redis
client, the thread used for sandboxed processing) are ordinary Effect layers, so they can be swapped without touching
application code.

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
  `packages/effect-queue/test/backend/`.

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

- **Durable workflows without a cluster.** Effect's `WorkflowEngine` service, implemented on `QueueBackend`, so
  `effect/workflow` programs get Temporal-style durability from the queue's own Redis or Postgres.

## Non-goals (for now)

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
QueueWorkflowEngine.layer({ name })                    -- effect-queue/workflow; Effect's WorkflowEngine on a QueueBackend
  ├─ one queue `<name>`: run jobs (`run/<generation>/<workflow>/<execution>`), timers (delayed `clock/...` jobs),
  │    `step/...` jobs that wait for a `JobStep`'s job on another queue, and retention (`expire/...`), processed by a JobWorker that starts with the first registered workflow
  └─ one state group per execution (`<workflow>/<execution>`) in QueueBackend's state store:
       `execution` (parents, pending wake, run token, generation, latest result), `payload`,
       `activity/<name>/<attempt>`, `deferred/<name>`, `child/<child group>`
```

### Decisions (and why)

- **Optional parts are subpath exports.** The root `effect-queue` is the core (queue, worker, scheduler, metrics, the
  memory backend, the `QueueBackend` contract, errors and types) and never imports the rest. `effect-queue/redis`,
  `effect-queue/postgres` and `effect-queue/sandbox` each pull in one area of `effect` (`persistence`, `sql`, `rpc` and
  `workers`), so an app only loads and type checks what it uses. The package ships `.ts` source, so a consumer's type
  checker checks every file it reaches; with one entry, a memory-only app type checked the Postgres backend against its
  own `effect` and TypeScript. `packages/effect-queue/test/queue/public-api.spec.ts` walks the root's import graph to keep it that way.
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
  and the backend applies the move atomically. So a worker can also take a `backoff` function, for curves the stored
  options cannot express. It is a worker option and not a job option because a function cannot be stored with a job.
- **Payloads are opaque strings in the store.** They are JSON-encoded with `Schema.toCodecJson` and never parsed in
  Lua (Redis cjson rejects lone surrogates). Custom job ids must be well-formed UTF-16 strings.
- **A group is a plain queue whose payload carries the job type's name.** `JobQueue.group` stores
  `{"name": ..., "payload": ...}`, so several job types share a queue's workers and priority order with no change to any
  backend and no Postgres migration. The cost: a store cannot count or filter by type without reading the jobs. Storing
  the name as a field of its own would allow that, at the price of changing every backend and the Postgres schema.
- **Adapters are packages of their own.** The repository is a workspace, so the library keeps `effect` as its only
  dependency and `@effect-queue/nestjs` brings Nest. In a Nest app the worker's module is given distance 0, so that Nest
  stops it before every other module: by default the root module's services are destroyed while jobs still use them.
- **A worker puts back a job type it does not know**, instead of failing it like any payload it cannot decode. In a
  rolling deploy, new producers and old workers run side by side.
- **Single ready set ordered by `priority * 2^32 + sequence`.** Lower priority values run first; equal priorities are
  FIFO. Priority is an integer in `[0, 2^21 - 1]`, default `0`. That is the most a double can hold exactly next to
  2^32 sequence numbers, and it is BullMQ's limit too.
- **Deduplication keys are records of their own, not job ids.** A key names the job that holds it and how it is let go
  (`until-finished`, `throttle`, `debounce`, `keep-last`), so it can be freed before the job is gone and can outlive it.
  Every decision is made inside the store's own transition: the claim frees a `debounce` key, and whatever ends a job
  (completing, failing, removal, the stalled sweep) frees its key and adds the dispatch that `keep-last` put aside. A
  crash cannot come between the two, so the last dispatch is never lost. Replacing a job that has not started changes it
  in place, so it keeps its id and its place in line; adding a new one would let a busy key push its own job back for
  ever.
- **On Postgres a dispatch locks its keys first, and never waits for a job while it holds one.** Settling a job locks
  the job and then its key. A dispatch goes the other way round, so it takes the job with `SKIP LOCKED` and treats one
  that is locked as started. A bulk dispatch locks its keys in sorted order. Dispatches without a key are still one
  statement.
- **A flow's parent keeps its own record of its children.** Whatever ends a child (completing, failing, removal, the
  stalled sweep, obliterating its queue) also writes the outcome to the parent, in the same atomic step, on whichever
  queue the parent is. So a parent is never left waiting by a crash, and the results outlive the children, whose
  retention is their own. On Redis this needs one script to touch the keys of several queues, which is fine without
  Cluster. The record is checked against the child's id and state before it changes, so a parent id that was used again
  is not mistaken for the old one.
- **A child is what gets retried, not its parent.** A parent waits only while a child is pending, and every pending child
  exists. If a failed parent could be put back to waiting for a child that had failed, and that child was then removed
  by its retention, it would wait for ever. So `retryJob` on the child reopens the parents above it, and on a parent
  that a child failed it does nothing.
- **On Postgres a flow's rows are locked from child to parent**, and one transaction starts from one job. The stalled
  sweep used to fail all its jobs in one transaction; failing jobs of one flow that way deadlocked with failures of
  other jobs in it, 4 times out of 4 in a test. Jobs that have a parent now get a transaction each.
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
- **Workflows implement Effect's `WorkflowEngine`, not an API of our own.** `effect/workflow` already has the
  authoring model (`Workflow`, `Activity`, `DurableClock`, `DurableDeferred`) and treats the engine as a service:
  `WorkflowEngine.makeUnsafe` (`workflow/WorkflowEngine.ts:516`) turns a small encoded contract into the typed one.
  Effect ships an in-memory engine (`:742`), `ClusterWorkflowEngine` and a Cloudflare one. The cluster engine is the
  one "advertised as Temporal", and it cannot be reused piecemeal: runs, activities and deferreds are persisted
  entity messages (`cluster/ClusterWorkflowEngine.ts`, `Sharding`, `MessageStorage`), so it needs runners, shard
  assignment and SQL message storage. The Cloudflare engine (`platform/cloudflare/src/internal/workflowRuntime.ts`)
  shows the contract fits a plain store: an execution row, activity and deferred results, timers and a pending-wake
  flag. This engine has that shape, with a job where Cloudflare has a Durable Object alarm.
- **A keyed state store in `QueueBackend`, written atomically with jobs.** `getState` / `putState` / `removeState`:
  versioned string values in named groups under a queue, where one `putState` applies several writes, each optionally
  conditional on its key's version, and adds jobs, all or nothing. The engine needs exactly this: "store the deferred's
  result" and "add the job that wakes its workflow" must not be separable by a crash, and every change to an
  execution is a read, a decision in TypeScript and a conditional write that starts over on conflict. It is generic
  rather than workflow-shaped so the three backends stay small (one Lua script, one transaction under an advisory
  lock, one synchronous block) and the conformance suite can pin it down. The Lua for adding jobs is shared between
  `add` and `putState`.
- **Listing executions is a scan of the state store, newest first.** `listState` pages through the groups that have a
  key, so the engine keeps no second list that could disagree with the records. The order is that of creation, which
  never changes, so a page boundary stays put while executions run and new ones start; ordering by last change would
  move them between pages. Redis already had an index of groups (for `obliterate`) scored by a counter, and one script
  looks at no more than 1,000 of them, which is why a page may be short. Postgres gets a `sequence` column and an
  index; groups from before the column are listed last. Statuses are worked out from the record on reading. An index
  by status would add a write to every transition, for a query a dashboard makes now and then.
- **One job per execution and generation; the wake request lives in the state.** A wake sets `wake` on the execution
  record and adds the job `run/<generation>/…` in the same write. Custom-id dedup makes any number of wakes one job.
  The job's handler takes the request (and marks a run token), runs the workflow, stores the result, and runs again
  if a request arrived meanwhile. When it ends with nothing requested it moves the generation on in the write that
  stores the result, so a wake that arrives after that write gets a job with a new id instead of being deduplicated
  against the one about to be removed. That closes the lost-wake window without a "re-run if active" mode in every
  backend's `complete`, which the spike had expected to need. Two processes cannot replay one execution at once
  short of a lost lock, and a run that was taken over finds another token on the record and discards its result.
- **A wake that depends on a state write re-checks the record; one that does not may skip it.** Completing a
  deferred always writes the execution record, even when it already asks for a run, so the write fails and starts
  over if a run picked the request up in between: that run may have looked for the deferred before it was stored.
  A plain wake (resume, a finished child) leaves an existing request alone, because the state it announces was
  written before it read the record.
- **Completion is stored first, parents are woken second, the job completes last.** The process can stop between
  any two of these. The job is at-least-once, so a retry finds the execution complete and wakes the parents again,
  which is idempotent. A parent that registers concurrently either is on the list the completing write returned or
  reads the result.
- **Activities run inline in the run's job**, as in all three of Effect's engines: an `Activity`'s effect is a
  closure in the workflow body, so it can only run inside a replay. A finished activity's exit is stored with
  `ifVersion: 0`; a run that lost the race (it was taken over while still executing) adopts the stored exit, so every
  replay sees one result.
- **A step can be a job on a queue: `JobStep.run`, not an option of `Activity`.** Per-activity rate limits,
  concurrency and sandboxing are what a queue already has, but an activity's effect cannot leave the process its run is
  in, so the work has to be a handler that a worker has, named by a queue and a payload. Effect's `DurableQueue` has the
  same split, with a `PersistedQueue` of its own that has none of those features; a failed item there never completes
  its deferred, so the workflow waits for ever.
  - It is a flow: the user's job is the child of a `step/...` job on the engine's queue, with `onFailure: 'ignore'`. The
    parent runs once the child has finished, failed for good or been removed, on any process with the engine, and
    completes a deferred the way a timer does. So the user's worker needs no knowledge of workflows, and there is no
    window in which the outcome of a job can be lost: that was the reason to build flows first.
  - Both jobs have an id made of the execution record's id, the step's name and the attempt. A replay adds the flow
    again, which does nothing while either exists, and the outcome is stored before the parent is removed. No note of
    "dispatched" is kept: it would save a write on replay, and strand the workflow if the job was ever lost.
  - `run` needs a `JobStepRunner`, which only this engine's layer provides, so using it with another engine does not
    compile. The engine's contract has no place for it.
  - Dispatching counts as a running activity (`Workflow.wrapActivityResult`), so a sibling that suspends the run waits
    for it. Otherwise the second of two concurrent steps would only start once the first had finished.
- **A parent does not hold its job while a child runs.** `execute` from inside a workflow registers the parent on the
  child and reports `Suspended`; the child's completion wakes it. So the run worker needs ordinary concurrency (the
  spike needed 10,000 slots).
- **A parent notes its children in its own state.** `child/<child group>` in the parent's group holds "started",
  then the child's result once the parent has read it, and a replay reads the note before it looks at the child.
  Without it a parent that replays after a child's `retention` has passed would find no child and start it again.
  The one case left: a parent that cannot run for a whole retention period after its child completed never saw the
  result, and runs the child again.
- **A suspended run is closed as abandoned.** Its scope is closed at once with `instance.abandoned` set, which
  releases process-local resources and skips `Workflow.addFinalizer` callbacks and compensations; the run that
  completes the execution rebuilds them by replaying. Effect's in-memory engine keeps every suspended run's scope
  until completion, which cannot hold when the next run may be in another process; the cluster engine does the same
  as this one whenever an entity is passivated or moved (`closeRuns(pending, true)`, `cluster/ClusterWorkflowEngine.ts:543`). The same flag is set when a
  job is taken away (shutdown, a lost lock), so stopping a process compensates nothing.
- **Store failures inside a run are retried forever; outside, a few times.** The engine contract has no error
  channel, so a failed read would otherwise become a defect that `Workflow.intoResult` records as the workflow's
  failure. `ClusterWorkflowEngine` makes the same split (`retryPersistence`, `cluster/ClusterWorkflowEngine.ts:1060`).
- **Callers wait on runs through the queue's events.** A run ends as a completed job, so one `events()` stream per
  engine tells a caller in any process to look at the store again; this is what makes `execute` return promptly
  from a client-only process. The caller also re-reads every 5 seconds, so a missed event only delays it.
- **A run that completes its own deferred asks for no replay.** `DurableDeferred.raceAll` and `into` record their
  result as a deferred of the running execution; treating that like a completion from outside made every such
  workflow replay once more at its next suspension. The wake is skipped only when the caller is the run's own
  instance and neither it nor one of its activities waits on that name (activity waits are noted on the run for
  this), which is the rule `ClusterWorkflowEngine` applies (`completedDeferreds`, `activityAwaits`).
- **A timer belongs to one execution record.** The record gets an id when it is first stored; a timer's job id and
  payload carry it, and a timer that fires for a completed, forgotten or restarted execution stores nothing. Before
  this, a timer that outlived its execution's `retention` shortened, or ended at once, the same sleep of the next
  execution of that payload. Timers are still not removed when their execution ends: that needs the engine to keep
  a list of them, and a leftover timer is now only a delayed job that does nothing.
- **A busy run looks in the store for the deferreds it waits on.** A completion in the run's own process interrupts
  it at once (`makeDeferredState`). One from another process, the usual case for a signal, only reaches the store,
  and a run racing it against an activity, or against `Effect.never`, would finish the activity first or never
  finish. So a run notes the names it looked for and did not find, and reads them every 250 ms while it has any.
  Every interruption of this kind is followed by a wake: the request stored with the deferred may already have
  been taken by the very run being interrupted.
- **A try that will be retried is thrown away whole.** `Workflow.intoResult` closes a dying run's scope with the
  defect, which would run compensations once per try. The engine marks such a run's instance as abandoned first,
  with a property that `intoResult` cannot reset, so only the try whose defect is recorded compensates.
- **Exits are stored as their schemas left them.** Activity and deferred values reach the engine already encoded,
  so they are stored with `Schema.Any` (a union with `Schema.Undefined` turned a typed error of `null` into
  `undefined` on the way back), activity defects with `Schema.Defect`, and deferred defects untouched, because the
  deferred's own schema has encoded them. An activity returns its exit as read back from that form, so a workflow
  that inspects a defect takes the same path on the first run as on a replay.
- **A state transaction survives losing its own answer.** A write can be applied and its answer lost, and the
  retry then reads the record the first attempt wrote. Deciding again from that record is wrong in the cases that
  matter most: a run that stored its final result finds itself "no longer running" and would skip waking the parents;
  one that stored "suspended, run again" finds its request gone and would stop. So the engine remembers the record
  of a write that got no answer, and reading back exactly that record means the first decision stands.
- **A run that was taken over does not finalize.** A process that cannot renew its lock but still reaches the store
  keeps running after another job has taken the execution. Its result was already ignored; as it exits it now also
  sees that the record names another run, and is thrown away like a try that will be retried, so a workflow that
  fails compensates once, in the run that replaced it.
- **Jobs the engine adds carry the trace context** of the span that started, woke or scheduled, as dispatched jobs
  do, so a run's `effect-queue.process` span links back to it. They are added with state writes and not through
  `dispatch`, so they do not count in `effect_queue_jobs_dispatched_total`.
- **Tests run on Vitest, on the Bun runtime.** `@effect/vitest` is what Effect documents and tests itself with
  (`it.effect` with `TestClock`, `it.live`), and Effect's CI runs its Bun package the same way
  (`bun run --bun vitest run`, `.github/workflows/check.yml`). Bun is required because `BunRedis` and `BunWorker`
  are under test. The queue's own test files run one at a time: measured on them, running files in parallel takes
  37 s instead of 280 s, but 3 of 18 parallel runs had one failure each, in two tests that measure short real
  intervals (a 200 ms lock renewed every 67 ms, a 100 ms retention age), and 3 of 3 sequential runs had none. The
  workflow tests were written to wait on state instead, and run in parallel as a second project (113 s instead of
  about 9 minutes; 3 of 3 runs clean after two order-dependent assertions were fixed). Everything in parallel at
  once takes 166 s and failed 5 of the queue's timing tests in the one run measured, so there is no script for it.
- **Defaults** (the library's call; override per queue or per job):
  - `attempts: 3`;
  - exponential backoff from 1 s, capped at 5 min, with jitter;
  - keep the last 1000 completed jobs;
  - keep the last 5000 failed jobs;
  - lock 30 s, renewed every 10 s;
  - stalled sweep every 30 s;
  - `maxStalledCount: 1`.

## Conventions

The coding standards (see `oxlint.config.ts` and `CLAUDE.md`):

- kebab-case files with a role suffix (`job-worker.service.ts`, `job.type.ts`, `redis-backend.lua.ts`);
- data shapes are `type`s;
- `function` declarations at the top level;
- string-valued `enum`s with UPPER_CASE members;
- `is`/`has`/`can` prefixes on booleans;
- present-tense test names.

## Status (2026-12-22)

Built and verified (`bun run test`: 3,822 tests across 52 files, about 6 minutes; 3,815 pass, 6 are the expected
failures of Effect's own suite listed below, and 1 is skipped by Effect under Bun):

- `QueueBackend` conformance suite: 144 tests, passing on memory, Redis over BunRedis, Redis over NodeRedis, Postgres
  over `PgClient` (LISTEN wake-ups), and Postgres over a `SqlClient` without `listen` (polling). It covers adding and
  duplicate ids, claim order, getters and paging, fencing, retention, retrying on request, stalled jobs, the rate
  limiter, pausing, isolation between queues, obliterate, waiters, every event type, and the state store
  (conditional and multi-key writes, jobs added with a write, concurrent writers, groups, listing, removal).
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
- `JobFlow`: 87 tests over the four backends. Order and results across queues, nested flows, both failure policies, retrying,
  removing and stalling children and parents, and many changes to one flow at once.
- `QueueWorkflowEngine`: 1,660 tests in 15 files under `packages/effect-queue/test/workflow`, each scenario on memory, BunRedis, NodeRedis
  and Postgres unless it needs `TestClock` or a fault hook (memory only). The scenarios were taken from two
  catalogues: Temporal's TypeScript SDK tests (v1.27.0, about 160 scenarios that have a counterpart here) and
  Effect's durable-engine tests beyond the file we run verbatim (`ClusterWorkflowEngine.test.ts`, the Cloudflare
  engine's, and the node cluster integration tests, about 110 cases), plus what neither covers (retention, crash
  takeover, one run at a time, compensation order, double completion, concurrent starts).

  | File                             | Tests | What it covers                                                                                                                                          |
  | -------------------------------- | ----- | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
  | `queue-workflow-engine*.spec.ts` | 121   | The end-to-end scenarios, a six-hour sleep under `TestClock`, a store outage mid-run.                                                                   |
  | `workflow-start.spec.ts`         | 173   | Starting, idempotency, concurrent starts, clients, waiting and polling, retention, replay from stored state, `WorkflowProxy`.                           |
  | `workflow-activity.spec.ts`      | 145   | Results and errors of every shape through the store, defects, concurrency, `Activity.retry`, `Activity.raceAll`.                                        |
  | `workflow-timer.spec.ts`         | 152   | Deadlines, rounding, the in-memory threshold, many timers, timers that outlive their execution, exact wake times under `TestClock`.                     |
  | `workflow-deferred.spec.ts`      | 221   | Completion by token, first completion wins, `into`, `raceAll`, and the windows around a suspension being stored (with fault hooks).                     |
  | `workflow-child.spec.ts`         | 143   | Awaited, discarded and detached children, fan-out, shared children, failures, interrupt cascade, the parent's note of its children.                     |
  | `workflow-interrupt.spec.ts`     | 134   | Interrupt at every point (before the first run, in an activity, a timer, a child, cleanup), `interruptUnsafe`, compensation order and failures.         |
  | `workflow-failure.spec.ts`       | 128   | Typed failures, defects and their retries, `SuspendOnFailure` and resume, finalizers and scopes at each suspension and at completion.                   |
  | `workflow-recovery.spec.ts`      | 164   | Graceful stop, crash, lost locks, takeover, three competing processes, rolling restart, concurrency limits.                                             |
  | `workflow-store-failure.spec.ts` | 168   | Every kind of write failing once before and once after it happens; read outages inside a run and for an outside caller.                                 |
  | `workflow-durable-queue.spec.ts` | 35    | `DurableQueue` with `PersistedQueue` on its memory, Redis and SQL stores.                                                                               |
  | `workflow-job-step.spec.ts`      | 46    | Steps as jobs: results, job and workflow retries, groups, concurrent steps, a stopped process, interrupts, retention, races, lost replies of the store. |
  | `workflow-list.spec.ts`          | 12    | Listing in every status, by workflow, from a cursor, over several pages.                                                                                |
  | `workflow-observability.spec.ts` | 18    | Log annotations, spans, trace context on the engine's jobs, job metrics.                                                                                |

  Writing them found 18 defects, all fixed. Each has a test now, and all but one of those tests were seen failing
  before the fix (the exception is the parent that still started a child, where a test that pinned the old
  behaviour was replaced):
  - a store outage as a run ended was recorded as the workflow's failure;
  - with `CaptureDefects` off, compensations and finalizers ran once per retried try;
  - a compensation that slept durably during an interrupt was cut short;
  - a timer outlived its execution's retention and shortened, or ended at once, the same sleep of the next
    execution of that payload;
  - a typed error of `null` came back as `undefined` on replay and failed to decode;
  - a deferred that died with an `Error` reached the workflow as a schema error;
  - a workflow saw a defect's class on the run that hit it and not on replays;
  - the name limit applied to the state key, so a 255-character activity name was rejected (and a 244-character
    one at its tenth retry);
  - a deferred completed from another process did not reach a busy run: a race against `Effect.never` never ended;
  - a preempt computed for one run could land on its replacement and leave it suspended with nothing to wake it;
  - on memory, a run's own completion of a deferred asked for a needless replay;
  - a sleep beside an awaited deferred could miss its timer until a later run;
  - a parent being interrupted still started a new child;
  - a final result whose write was applied but whose answer was lost never woke the parents;
  - a "suspended, run again" write whose answer was lost dropped the pending run;
  - a run that had been taken over still compensated when it failed;
  - the jobs the engine adds carried no trace context;
  - in `JobWorker`: a worker that claimed again a job it had lost never interrupted the earlier handler, which
    kept its slot, and whose end stopped the new claim's lock from being renewed.

  Left as they are, and documented in the package README: timers are not cancelled; a child started inside an activity is
  not interrupted with its parent; there is no rule between wake-ups due together; a process that lacks a workflow
  can keep winning the claim for its run on memory.

- Effect's own engine tests (`WorkflowEngine.test.ts` and `DurableQueue.test.ts` at 4.2.0, 51 tests) are copied
  unchanged into `packages/effect-queue/test/upstream` and run on this engine, over the memory backend, in every `bun run test`: **44 pass,
  6 are expected failures, 1 is skipped by Effect itself under Bun**; Effect's in-memory engine passes 50 and skips
  the same one (`bun run test:upstream:baseline`). The six, all differences this engine chose:

  | Test (`layerMemory …`)                                                      | Why it fails here                                                                                                                                       |
  | --------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
  | closes finalizers registered before suspension                              | A suspended run's finalizers are skipped, not kept for completion.                                                                                      |
  | closes every suspended run scope and wakes its parent when a finalizer dies | Same: the suspended run's dying finalizer never runs.                                                                                                   |
  | does not wake a caller from a run that died before a resume                 | Expects the first run's defect to reach the caller at once; here the run is retried.                                                                    |
  | defers finalizers of a replay after a defect until completion               | Same, and kept finalizers.                                                                                                                              |
  | runs compensations when the engine is shut down                             | Shutdown hands the run to another process and compensates nothing.                                                                                      |
  | reruns an activity interrupted by replay preemption                         | Waits for a third run that only a timer's wake landing inside the replay's activity causes; the replay here reads the stored timer and finishes in two. |

- `packages/effect-queue/examples/email/main.ts` runs end to end on Redis, inline and sandboxed. `packages/effect-queue/examples/order/main.ts` runs a workflow
  on Redis, and carries on after being killed mid-wait and started again.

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

## The workflow engine across hosts (2026-12-22)

`bun run bench:workflow`, results in `packages/effect-queue/bench/result/workflow-2026-12-22.md`. Every host is a container with one CPU and
its own network stack, so faults between hosts are real, but they share one machine, disk and kernel: the throughput
is not that of a real cluster.

**Losing a host.** Three hosts, 1,000 executions of four activities and a sleep; one host is killed, frozen for 9 s or
cut off the network for 9 s, and another host's clock is an hour fast. In every run each execution completed, and every
later step saw the values its execution ended with. Up to 5 of 4,000 activities ran twice, which at-least-once allows.

**Load** (three activities per execution):

| Backend  | Hosts | Completed / s | With 1 ms packet delay |
| -------- | ----- | ------------- | ---------------------- |
| Redis    | 1     | 2,843         | 2,402                  |
| Redis    | 2     | 5,186         |                        |
| Redis    | 4     | 7,679         | 5,829                  |
| Postgres | 1     | 622           |                        |
| Postgres | 2     | 767           |                        |
| Postgres | 4     | 620           | 455                    |

What it showed:

- **Postgres does not scale with hosts.** Commits that call `pg_notify` take one lock for the whole server, held while
  the commit reaches the disk; sampling showed up to 25 commits queued on it.
- **`execute` is slow to return on Postgres**: p50 263 ms and p99 507 ms at 100 a second, against 4 ms and 8 ms on Redis.
  Callers wait on `events()`, which polls every 500 ms there.
- **Replay time grows with the activities**, one read after another: with 1 ms packet delay, 1,000 finished activities
  take 3.0 s to replay on Redis and 4.8 s on Postgres. Reading an execution's whole state once would remove this.
- **A host frozen inside a Postgres claim keeps its transaction open**, and the jobs it was claiming locked, until it
  comes back or Postgres drops the connection. With the default TCP keepalive that can be two hours for a host that
  vanishes. `idle_in_transaction_session_timeout` on the connection should bound it; not tested.
- **`obliterate` on Redis blocked the server.** It scanned every key of the database in one script: 110 ms at 546,000
  keys, even for an empty queue. Fixed since: it deletes in batches of 500 from the queue's own indexes. With 945,000 keys in
  the database an empty queue now takes 1.4 ms, and deleting 200,000 jobs delays other clients by 4.2 ms at most.

Not measured: hosts on different machines, and runs of more than half a minute.

Next: packaging. The packages ship `.ts` source and are not published. Every feature planned for the library itself is
built.
