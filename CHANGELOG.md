# Changelog

What changes for those who use `effect-queue`, `@effect-queue/nestjs` and `@effect-queue/dashboard`. They have the same version. How versions are
numbered and how a release is made is in [`docs/release.md`](docs/release.md).

## Unreleased

Nothing has been published yet. This lists what changed since commit `7e11945`, for those who run that.

### Before you upgrade

- Jobs in Redis and Postgres stay as they are and are read as before. A Postgres database gets its new tables and columns on
  the next start.
- Upgrade every process of a queue before you use what its older ones do not know: `cancel`, `setLimits` and `rateLimit`, a `lane`,
  `awaitResult` and `execute`, an `index`, `at`, `order: 'lifo'`, `runChildren`, `detach`, `StoreLink`, `onFailure: 'continue'` or
  `'remove'`, `keepMinuteCounts` and, on Redis, attempts and job logs. `docs/production.md` says for each what goes wrong
  otherwise. Without them, what is stored is what the older version reads and writes.
- Tests read what commit `7e11945` stored, jobs and workflows, on Redis and on Postgres. Old and new processes side by side were
  tried by hand, with plain jobs, keys and flows on both stores while processes were killed, and with workflows.

### Breaking

- `retryJob` answers with a word (`'retried'`, `'unfinished'`, `'failed-by-child'`, `'not-found'`) and no longer with a
  boolean. `if (yield* queue.retryJob(id))` is now always true.
- `retryJob` also takes completed and cancelled jobs, which it used to leave alone.
- NestJS: a `ProcessorJob` has the name of its queue in `queue`, as every other job has, and no longer in `queueName`. The tokens that
  `getQueueToken` returns are other strings.
- There is a new job state and event, `cancelled`. `getCounts` includes it, and a `switch` over all states needs a case for it.
- Sandboxes: build the entry files together with the worker, because the two no longer speak Effect RPC. `Sandbox.serve` takes no
  options: set `captureLogs` on the worker. `killAfter` replaces Effect's `Worker.CloseTimeout`. The layer fails if its
  first thread does not start; `minSize: 0` starts none until there is a job. A `SandboxError` has a `reason`.
- An implementation of `QueueBackend` of your own has more operations to provide, and must obey the `checks` of `putState` and
  the check of `removeState`, which workflows rely on. `subscribe` is in the place of `events`: an Effect that ends once it
  listens, with the stream.
- Errors have one name each, exported by the entry: `InvalidJobOptionsError`, not `JobQueue.InvalidJobOptionsError`, and so
  `JobTimeoutError` and `JobStalledError` without `JobWorker`, `SandboxError` without `Sandbox`, `JobStepError` without `JobStep`.
  `JobWorkerStatus` is without `JobWorker` too. `JobType.withDefaults` was internal and is no longer exported.
- Names that only commits after `7e11945` had: the pages of `search` and `getChildrenPage` go on with `after`, as all others do, not
  with `cursor` and `from`. `events` of a `QueueBackend` is `subscribe`.
- The metrics `effect_queue_job_duration_ms` and `effect_queue_job_wait_ms` are now `effect_queue_job_duration_seconds` and
  `effect_queue_job_wait_seconds`, and in seconds.
- Spans are named after OpenTelemetry's conventions: `send <queue>` and `process <queue>`, no longer `effect-queue.dispatch` and
  `effect-queue.process`. Their attributes are `messaging.destination.name` for `queue`, `messaging.message.id` for `jobId`,
  `messaging.batch.message_count` for `count`, `effect_queue.job.attempt` for `attempt` and `effect_queue.job.name` for `jobName`.

### Added

- **Cancel jobs**, also while they run: `cancel`, `cancelByDeduplication`, and `children: true` for a whole flow. The request
  is stored with the job, so it holds even if the worker crashes. `removeOnCancel` says how long they are kept.
- **Limits for a queue**, over all its workers and changeable while they run: `setLimits({ concurrency, rate })`. `rateLimit`
  stops a queue for a time, and so does a handler that fails with `RateLimitedError`.
- **Lanes**: jobs with a `lane`, for example their tenant, are served in turn, so that one with 100,000 jobs does not hold up the others.
  Each lane can have a concurrency and a rate, `setLimits({ perLane })` for all and `setLimits(limits, { lane })` for one, and can
  be paused or stopped by itself, also by `RateLimitedError({ scope: 'lane' })`. `getLane` and `listLanes` read them.
- **Change jobs that are stored**: `promote`, `changeDelay`, `changePriority`, `updatePayload`. In bulk: `promoteAll`,
  `retryJobs`, `removeMany`, `drain`, `clean`, `trimEvents`. `remove(id, { children: true })` removes a flow.
- **Dispatch options**: `at` for a date, `order: 'lifo'`, `timeout` for each attempt, `metadata`, and a `debounce` that keeps the
  first payload.
- **Search** jobs by state, name, creation time and indexed metadata, with stable pages. `getCountsByPriority`, and `order` for
  `getJobs`.
- **Counts per minute** of the jobs that end, kept by the store for as long as you say: `keepMinuteCounts`, `getMinuteCounts`.
- **See every queue**: `QueueMonitor` lists the queues of a store and reads their counts, settings, longest wait and workers, also
  as text for Prometheus. `getOverview` and `getWorkers` do so for one queue, and `MonitorService` from NestJS.
- **Live workers**: each worker tells the store every 10 seconds that it is alive. `heartbeatInterval` changes that or stops it.
- **Events of your own** among those of a queue: `publishEvent`.
- **Know when you listen**: `subscribe()` is `events()` that says when it has started, so that nothing is missed that you do next.
  In NestJS too, with a signal to end it.
- **Typed errors**: an `error` schema on a queue or a job type stores what a handler failed with and gives it back decoded.
  `retryable` decides which of them are worth another attempt.
- **Wait for a result**: `execute` dispatches and waits, `awaitResult` waits for a job by its id, from any process and also from
  NestJS. No outcome is missed, and there is an error for each way a job can end without a result.
- **`idempotencyKey`** on the definition: the same payload is the same job. **`maxPayloadBytes`** refuses payloads over a size.
- **A handle on a running worker**: `JobWorker.make` returns one to `pause`, `resume`, `setConcurrency`, `cancel`, `awaitIdle`
  and see its jobs. `JobWorker.sharedConcurrency` is one limit for several workers of a process.
- **Jobs by hand**: `JobWorker.take` gives one job as a lease, for a loop of your own.
- **Attempts**: `getAttempts(id)` lists the last 20 runs of a job that did not complete, each with its outcome, times, worker, and
  the error with its stack and causes. `recordAttempts` makes it all runs, or none.
- **Job logs**: `log` in a handler, `getLogs` and `clearLogs`. `keepLogs` says how many lines are kept. The worker option
  `captureLogs` adds what the handler logs with `Effect.log`.
- **Stored schedules**, which the queue's workers run: `JobScheduler.upsert`, `sync` for those declared in code, `get`, `list`,
  `trigger`, `pause`, `resume` and `remove`, also from NestJS. A due time gives one job, whatever crashes when.
  `JobScheduler.run` and `layer`, which store nothing, stay.
- **Several stores in one program**: `QueueStore.named('emails')` is a store next to the default one, and `store: Emails` in a
  definition keeps a queue there. A layer that is missing is a type error.
- **Flows over several stores**: a job in one store can wait for jobs in another, with a `StoreLink` between the two. Each child
  is added once and each outcome counts once, whatever crashes in between. In NestJS it is `EffectQueueModule.link(...)`.
- **Children from a handler**: `JobFlow.runChildren(job, key, children)` adds children to the job that runs, frees its slot
  until they are done, and returns their results. Also from NestJS and in a sandbox.
- **More on flows**: `onFailure: 'continue'` and `'remove'`, `JobFlow.dispatchMany`, `getFlow`, `getChildrenPage`,
  `streamChildren`, `detach` and `removeUnprocessedChildren`.
- **A dashboard**, `@effect-queue/dashboard`: a web page to see every queue, job, schedule and worker of a store and to act on
  them, as one web handler for any server. It requires an `authorize` function. Lanes can be seen, paused and limited there.
- **A relay between processes**, `effect-queue/relay`: typed topics to publish and subscribe to, retained values, and leases with
  fencing tokens. On Redis (7 or later), on Postgres and in memory. A subscriber that missed something is told.
- **Sandboxes for groups**: `Sandbox.layerGroup`, `makeGroup`, `handlerGroup` and `serveGroup`. `Sandbox.make` returns the worker's
  handle.
- **Limits for sandbox threads**: `killAfter`, `maxJobsPerThread` and `maxMemoryPerThread`. The pool starts threads as jobs need
  them (`minSize`) and lets them go (`idleTimeout`). `SandboxPool` says what it is doing.
- **Durations everywhere**: the `delay` and `maxDelay` of a `backoff` and the `age` of `removeOnComplete` and its like also take
  `'5 seconds'` or a `Duration`. A number is still milliseconds.
- **Worker options** `name`, `startPaused`, `maxAttemptsStarted`, `removeOnComplete` and `removeOnFail`.
- **NestJS**: `@InjectWorker` for the worker's handle, and `queue.take` for jobs by hand.
- **NestJS**, more of it: several stores in one app (`forRoot({ store })`), `useClass` and `useExisting` for `forRootAsync`, `workerAsync`,
  `defaultWorkerOptions`, processors that the worker finds by itself, one per job if they are request-scoped, `@OnWorkerEvent` and
  `@OnQueueEvent`, `QueueHealthService` for `@nestjs/terminus`, and errors that say what to import.
- **NestJS without Effect**: `redis(...)` and `postgres(...)` connect, also to a cluster or through sentinels, and `json<T>()` and
  `fromStandardSchema(...)`, for zod and the like, say what is in a payload. `RelayModule` with `RelayService` and `@OnTopic`, `DashboardModule`
  on Express and Fastify, processors in threads or processes (`sandbox`, `serveProcessors`), and `useTestStore`, `getTestQueues` and
  `makeTestJob` for tests. Each has its own import, so an app loads what it uses. The README has a guide from `@nestjs/bullmq`.
- **`onSettled`**, an option of workers: called after each run with the state that the job was left in.
- **Tests of your own code**, `effect-queue/testing`: `TestQueue` is a store with a clock that the test moves. It lists what was
  dispatched, runs the jobs through the real handler until none is left, with every delay and retry passing at once, and makes
  the store fail. For any test runner, and with workflows and NestJS too.
- **Redis Cluster, Sentinel and addresses that fail over**: `RedisCluster`, `RedisSentinel` and `RedisEndpoint` make a client out of
  `BunRedis` or `NodeRedis`, for queues and the relay. `RedisBackend.layer({ hashTag })` puts queues in one hash slot, which
  flows between them need on a cluster; a flow over two slots goes over two stores. [Redis](docs/redis.md) has what was
  tested, with Valkey and Dragonfly, and what a failover can lose.
- **A conformance suite for backends of your own**, `effect-queue/testing/conformance`: the one that ours pass, for Vitest, Bun,
  Jest and Node.
- **Your own migrations on Postgres**: `PostgresBackend.schemaSql()` is the schema as SQL for any migration tool, `schemaVersion` its
  version, and `layer({ migrate: false })` never changes a table and fails early if one is missing or old. `PostgresRelay` too.
- **Compiled packages**: ESM JavaScript with declarations and source maps, for Node 22.19 and later and for Bun.
- **Documentation**: the README is a guide with a page for each topic in [`docs/`](docs), among them a
  [checklist for production](docs/production.md), a [comparison](docs/comparison.md), and how to come from
  [BullMQ](docs/migrate-from-bullmq.md) or [effect-mq](docs/migrate-from-effect-mq.md). Every example is compiled by the lint.

### Changed

- Postgres runs jobs twice as fast: those that finish together are completed in one statement, which also claims the next. It writes
  less than half as much to the log of the server, for tables made by this version.
- Jobs that a process dispatches to Postgres one by one at about the same time share a statement and a commit: four times as
  many per second with ten fibers, and fifty times with a thousand. The same goes for `execute`.
- Redis runs a third more jobs per second with 20 slots on Node and a quarter more on Bun, and spends a quarter less time on each. Dispatches made at the
  same moment share one script.
- A worker fills a slot that gets free while it waits for an answer from the store. With 20 slots, jobs of 1 ms and a store that is
  2 ms away it runs 40% more jobs, and sandboxed handlers on one machine up to twice as many.
- The events in Postgres are in an `UNLOGGED` table: a crash of the server empties the history of events. Jobs are not affected.
- A sandbox takes a third of the time per job that it did.
- The `timeout` of a sandboxed job counts from when a thread takes it, not from when the worker does.
- Importing `effect-queue` no longer loads Effect's HTTP modules: 47 modules fewer to load at every start.
- An idle worker no longer asks the store once a second about jobs that it does not have.
- A worker that stops for good, for example because its options are invalid, says so once in the log.
- Workflow activities that follow each other take one round trip to the store each, not two.

### Fixed

- NestJS 12.8 changed the order in which modules start and stop: workers started before the app had, and stopped after what their jobs use.
  They start last and stop first again.
- On Redis, each idle worker held a pooled connection. From the eleventh on, workers never heard of their jobs. They now share
  four at most, and poll, with a warning, if the client has none left.
- A settlement whose answer was lost counted as a lost lock if the job was deleted when it ended. It was missing from the
  metrics, `onSettled` was not called, and `lease.complete` failed with a `LockLostError`.
- A job that `maxAttemptsStarted` had failed failed again at once when it was retried by hand. The runs before a `retryJob` no
  longer count.
- A handler that died with an object that very many paths lead through held up its process for good while the reason was
  written. So did a failure of that kind with an `ErrorReporter`.
- A store that could not be reached filled the log, with several lines per second and worker. An outage is one error when it
  begins, a reminder a minute, and a line when the store answers again. The rest is logged at `Debug`.
- On Postgres, `events()` could deliver the events of a job in the wrong order, such as `active` before `added`.
- A claim that never got an answer, on a connection that had gone silent without closing, held its worker up for good. The
  worker now claims again after `lockDuration`, and puts back what the lost claim got if its answer comes after all.
- So did a worker that began to wait for work on such a connection, one whose renewal after a slow claim got no answer, and a
  completion without an answer while the renewals of its lock had one.
- A job could start although its lock had lapsed while the answer to its claim was on the way.
- `RedisEndpoint`, `RedisSentinel` and `RedisCluster` replace a connection that has gone silent.
- A job that a worker only got after the deadline of its shutdown still ran, up to where its handler first waited.
- A result whose schema never ended encoding it held up a shutdown for good.
- A parent that a child had failed could never be retried once that child was removed. `retryJob` retries it then.
- On Postgres, idle workers held one pooled connection each. As many of them as the pool has connections, ten by default, and
  everything in the program hung. They now share one.
- Behind PgBouncer in transaction mode workers heard of no job for seconds. They notice, log a warning and poll.
- The first calls of `execute` or `awaitResult` of a process each cleaned up after other processes on Postgres. 5,000 at once
  kept the pool busy for five seconds before the first job started.
- A transaction that stayed open anywhere on a Postgres server slowed its queues down more and more, to a fifth after 30 seconds.
- Adding many jobs to a Postgres queue that had been small made each claim read all of them, until the next autovacuum.
- **Workflows**, each of which needed a crash, a delay or an interrupt at a bad moment:
  - An interrupted workflow whose compensation waits could go on, and even succeed, when what it had waited for arrived in
    between. With a child workflow it ended as failed and not as interrupted. A workflow that had failed could do the same
    after an `Effect.race` between a step and a signal.
  - A deferred completed while its execution was being started or resumed could leave the workflow waiting for ever, and so
    could two deferreds completed at once if the store refused one of the writes.
  - A parent was never woken if the process stopped as a child completed and the child's `retention` passed first.
  - A process that had been frozen could write old results into an execution that had been started again, or delete it.
  - `execute` ran the workflow again when the result expired while it waited. It now dies and says so.
  - A `JobStep` whose job was detached, or whose job on the engine's queue was removed, never ended. It fails with a
    `JobStepError`.
- `rateLimit`, and a handler that failed with `RateLimitedError`, could let one more claim by on Redis when over 100 jobs settled
  at once.
- On Postgres, delayed jobs that came due stayed `delayed` while their queue was full or rate limited. `clearRateLimit` did not
  start a new window. A child that failed its parent on the same queue could be deleted at once although `removeOnFail` kept it.
- When jobs failed together on Redis and one of them held a `keep-last` key with a dispatch waiting, `removeOnFail` could keep one
  job fewer than it should.
- `removeMany` on Postgres left a dispatch that had waited for the `keep-last` key of a job removed before it in the same call.
- `retryJobs` left out a parent whose failed child it retried after it, on Redis and in memory.
- Postgres could not store a failure whose text was cut in the middle of an emoji, so the job was never settled.
- The `failedReason` of an error without a message no longer shows the fields of an error inside it, which can be a request with
  its credentials. Describing an error that refers to the same objects many times over no longer blocks the worker.
- On Postgres, `events()` could begin with events from before the call, while any transaction on the server was open.
- A cron expression for every hour, such as `*/15 * * * *`, left out an hour when the clocks go back.
- A new version that starts on a Postgres database while others work on it upgrades the tables without a deadlock. Before, the
  start, a dispatch or a claim could fail.
- On Postgres, a script of `schemaSql()` that ran in one transaction while many jobs were run got its locks after seconds or not at all, and held up the
  workers with each try. It gets them within milliseconds.
- When Redis had no memory left, the jobs of a worker that died could not be recovered.
- `dispatchMany` with more than about 100,000 jobs failed on Redis. It takes any number, in one step as before.
- Many large jobs or results at the same moment made one message to the store of any size. They are sent in parts.
- On Postgres, a `debounce` key could stay with a job that had started, if a dispatch with that key was under way as a claim took the
  job. Until the job ended, `getDeduplicationJob` named it, and a dispatch with that key as `until-finished` was its duplicate.
- On Postgres, `obliterate` could deadlock with workers, and leave half of a flow that was added at the same time. A dispatch that
  Postgres rolls back to end a deadlock runs again, where it is not in a transaction of yours.
- The backend refuses a Postgres database whose transactions are `REPEATABLE READ` or `SERIALIZABLE` by default. Calls failed there
  now and then.
- Reading or changing a job by an id that Postgres cannot store, one with a NUL character, failed. It finds nothing, as elsewhere.
- A delay or a lock of more milliseconds than Postgres or Redis can count made the call fail.
- A job type that was defined inside `JobQueue.group({ jobs: [...] })` lost the types of its result and errors: they were `unknown`.
- On Redis, an event stream or a relay that found no free connection in the pool waited for one without a word. It now logs a
  warning after five seconds that says to raise `maxConnections`.
