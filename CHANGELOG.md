# Changelog

What changes for those who use `@trendcapital/effect-queue`, `@trendcapital/effect-queue-nestjs` and `@trendcapital/effect-queue-dashboard`.
They have the same version. How versions are numbered and how a release is made is in [`docs/release.md`](docs/release.md).

## 1.0.0 (2026-12-29)

The first release. What is in it:

- **Typed queues**: payloads and results checked by schemas, job types in one queue, delays, priorities, retries with backoff,
  deduplication, progress and events.
- **Workers** in any number of processes, with locks that are renewed, jobs of a crashed worker given to another, and a shutdown that waits
  for its jobs.
- **Three stores with the same promises**: Redis, Postgres and memory. On Postgres, jobs can be dispatched in a transaction of your own.
- **Flows**, jobs that wait for other jobs. **Durable workflows**, Effect's `Workflow` on a queue, whose steps can be jobs. **Sandboxes**,
  handlers in threads or processes.
- **NestJS**, `@trendcapital/effect-queue-nestjs`: injectable queues with promises, a class per job type, and workers that start and stop
  with the app.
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
  `JobScheduler.run` and `layer` run schedules without storing them.
- **Several stores in one program**: `QueueStore.named('emails')` is a store next to the default one, and `store: Emails` in a
  definition keeps a queue there. A layer that is missing is a type error.
- **Flows over several stores**: a job in one store can wait for jobs in another, with a `StoreLink` between the two. Each child
  is added once and each outcome counts once, whatever crashes in between. In NestJS it is `EffectQueueModule.link(...)`.
- **Children from a handler**: `JobFlow.runChildren(job, key, children)` adds children to the job that runs, frees its slot
  until they are done, and returns their results. Also from NestJS and in a sandbox.
- **More on flows**: `onFailure: 'continue'` and `'remove'`, `JobFlow.dispatchMany`, `getFlow`, `getChildrenPage`,
  `streamChildren`, `detach` and `removeUnprocessedChildren`.
- **A dashboard**, `@trendcapital/effect-queue-dashboard`: a web page to see every queue, job, schedule and worker of a store and to act on
  them, as one web handler for any server. It requires an `authorize` function. Lanes can be seen, paused and limited there.
- **A relay between processes**, `@trendcapital/effect-queue/relay`: typed topics to publish and subscribe to, retained values, and leases with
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
- **Tests of your own code**, `@trendcapital/effect-queue/testing`: `TestQueue` is a store with a clock that the test moves. It lists what was
  dispatched, runs the jobs through the real handler until none is left, with every delay and retry passing at once, and makes
  the store fail. For any test runner, and with workflows and NestJS too.
- **Redis Cluster, Sentinel and addresses that fail over**: `RedisCluster`, `RedisSentinel` and `RedisEndpoint` make a client out of
  `BunRedis` or `NodeRedis`, for queues and the relay. `RedisBackend.layer({ hashTag })` puts queues in one hash slot, which
  flows between them need on a cluster; a flow over two slots goes over two stores. [Redis](docs/redis.md) has what was
  tested, with Valkey and Dragonfly, and what a failover can lose.
- **A conformance suite for backends of your own**, `@trendcapital/effect-queue/testing/conformance`: the one that ours pass, for Vitest, Bun,
  Jest and Node.
- **Your own migrations on Postgres**: `PostgresBackend.schemaSql()` is the schema as SQL for any migration tool, `schemaVersion` its
  version, and `layer({ migrate: false })` never changes a table and fails early if one is missing or old. `PostgresRelay` too.
- **Compiled packages**: ESM JavaScript with declarations and source maps, for Node 22.19 and later and for Bun.
- **Documentation**: the README is a guide with a page for each topic in [`docs/`](docs), among them a
  [checklist for production](docs/production.md), a [comparison](docs/comparison.md), and how to come from
  [BullMQ](docs/migrate-from-bullmq.md) or [effect-mq](docs/migrate-from-effect-mq.md). Every example is compiled by the lint.
