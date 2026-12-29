# In production

## Checklist

**The store**

- [ ] **Redis:** `maxmemory-policy noeviction`. With any other policy a full Redis deletes parts of your queues.
- [ ] **Redis:** persistence, `appendonly yes`. Without it a restart loses every job. With `appendfsync everysec`, the default, a
      crash of the server loses up to about a second.
- [ ] **Redis with replicas:** `min-replicas-to-write 1` and `min-replicas-max-lag 10`. Know [what a failover can lose](redis.md#what-a-failover-can-lose).
- [ ] **Postgres:** `idle_in_transaction_session_timeout` for your own transactions. A dispatch in one holds locks until it ends.
- [ ] A backend's `prefix` for each environment that shares a server.

**Connections**

- [ ] **Redis:** each event stream and each process with relay subscriptions keeps one connection for itself, and all idle workers of a
      client share up to four. The pool of the client (`maxConnections`, 10) has to be larger than all of them together. A stream **that finds
      none left waits for ever**, and workers look for jobs once a second, both with a warning in the log.
      A [link between stores](several-stores.md#flows-over-several-stores) takes two more for each other store.
- [ ] **BunRedis:** `maxRetries: 2 ** 32 - 1`. By default it gives up for good about 30 seconds after Redis has gone.
- [ ] **Postgres:** at least 2 (`maxConnections`, 10). All workers of a client share one connection to listen on. Beyond that, one for each
      statement that you want to run at the same time.
- [ ] **PgBouncer** in transaction mode: jobs start up to 500 ms late. Connect the workers directly, or use session mode.

**Jobs**

- [ ] Every handler may run twice for one job. Make it safe to repeat.
- [ ] `attempts`, `backoff` and a `timeout` that fit the work. There is no `timeout` by default, and a handler that hangs keeps its slot.
- [ ] How long finished jobs are kept: by default the newest 1,000 completed and 5,000 failed ones. A payload with personal data stays as long
      as its job does.
- [ ] `maxPayloadBytes`, if a payload comes from outside. Store a big file elsewhere, and dispatch its address.

**Shutdown**

- [ ] The program ends its layers on `SIGTERM`: `BunRuntime.runMain` and `NodeRuntime.runMain` do.
- [ ] `shutdownTimeout` (30 s) is less than what the platform gives a process. Kubernetes gives 30 s too, so raise
      `terminationGracePeriodSeconds` or lower the other.

- [ ] A worker shuts down in about 15 seconds at most even if the store never answers again. Your own calls may take longer: `PgClient`
      cannot be interrupted while it waits for a `COMMIT`, so on a connection that went silent at that moment, the program ends when
      the operating system gives the connection up. Have the platform kill a process that does not stop, as Kubernetes does.

**Start**

- [ ] When a program starts while the store is down, `BunRedis.layer` waits for it, but `NodeRedis.layer` and `PostgresBackend.layer`,
      which creates its tables, fail. To wait there too: `Layer.launch(Live).pipe(Effect.retry(Schedule.spaced('2 seconds')))`.
- [ ] **A connection that went silent**, because a firewall or a network lost it without telling either side: on Redis only
      [`RedisEndpoint`, `RedisSentinel` and `RedisCluster`](redis.md#clusters-failover-and-other-systems) notice it.

**Watch**

- [ ] An alert on the age of the oldest waiting job: `effect_queue_oldest_waiting_job_age_seconds`. It shows a queue that is too slow and one
      without workers.
- [ ] An alert on failed jobs: an [`ErrorReporter`](observability.md#errors), or `effect_queue_finished_jobs_total`.
- [ ] `keepMinuteCounts('14 days')` once for each queue, for the charts of the [dashboard](../packages/dashboard/README.md).
- [ ] Redis: `used_memory`. Postgres: the size of `eq_job`, and transactions that stay open.

## What it guarantees

- **A job runs at least once.** It can run more than once if a worker dies or loses its lock after the handler has done its work and before
  the store has the result. A process that crashes runs again what was in progress and up to `concurrency` jobs that had just completed.
- **One worker at a time has a job**, and only it can settle it. A worker that loses its lock interrupts the handler. In the time between
  the end of the lock and that, two handlers can overlap: this is the case that an idempotent handler is for.
- **A crashed worker's jobs come back** once their lock has ended (`lockDuration`, 30 s) and the next look for them (`stalledInterval`, 30 s)
  is due. A job that this happens to more than `maxStalledCount` times (1) fails, as it may be the job that kills the workers.
- **Every change of a job is one atomic step** of the store: a dispatch with its deduplication, a result with the parent that waits for it.
- **Order:** lower `priority` first, then the order of dispatch. With more than one job at a time they overlap, and a retry comes later. Between
  [lanes](limits-and-lanes.md#lanes-fair-shares-for-tenants), turns count.
- **Times are the store's.** The clocks of your servers can differ. Those of the servers of one Redis setup should not.

## What is lost when

| What happens                           | Redis                                                                        | Postgres                                    |
| -------------------------------------- | ---------------------------------------------------------------------------- | ------------------------------------------- |
| a worker or its host dies              | nothing; its jobs run again                                                  | the same                                    |
| the connection drops during a dispatch | the dispatch fails and may have worked. Repeat it with a `jobId`             | the same                                    |
| the server restarts                    | nothing with `appendonly`; without it, all that is not in the last snapshot  | nothing                                     |
| the server crashes                     | up to a second with `appendfsync everysec`                                   | nothing. The history of events is emptied   |
| a replica takes over                   | what it had not received yet, [see there](redis.md#what-a-failover-can-lose) | the same, unless replication is synchronous |
| the server's memory or disk is full    | dispatches fail, stored jobs stay                                            | the same                                    |

Repeating a dispatch with a `debounce` or `keep-last` key can run its payload twice, also with a `jobId`. If the first one replaced the
payload of a job that waited, and that job has started since, there is no job with the id of the repeat, so it counts as a new dispatch.
Here the handler has to be idempotent by what the payload says.

An event stream is for looking, not for relying on: Redis keeps about the last 10,000 events of a queue, and only
[`subscribe`](jobs.md#events) tells you from when on you have all.

## Upgrades

Old and new versions can work on one queue at the same time, as in a rolling deploy, with this order:

1. Read "Before you upgrade" in the [changelog](../CHANGELOG.md).
2. Postgres: nothing to do if the library makes its tables: the first new process upgrades them, and old ones go on. With `migrate: false`,
   [run the new schema](postgres.md#migrations) first.
3. **Upgrade every process of a queue, workers first, before you use what is new.** An old worker does not know a feature that did not exist, and
   some do harm in its hands:

| Feature                                                         | What a process from before it does                                                                            |
| --------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| `cancel`                                                        | completes or retries a job that is to be cancelled                                                            |
| `setLimits`, `rateLimit`                                        | takes jobs past the limits                                                                                    |
| `lane`                                                          | does not find these jobs, or takes them past their limits                                                     |
| `awaitResult`, `execute`                                        | does not answer. The wait finds out within 30 s, and gets `JobNotFoundError` if the job is deleted by then    |
| `order: 'lifo'`, `at`                                           | cannot read a `lifo` job on Redis; runs the parent of a flow, or a job that `keep-last` kept, before its `at` |
| `index`                                                         | deletes jobs and leaves their index entries. A search does not return those                                   |
| `runChildren`, `detach`, `onFailure: 'continue'` and `'remove'` | treats both policies as `ignore`                                                                              |
| `StoreLink`                                                     | cancels a flow and not its children in other stores                                                           |
| `keepMinuteCounts`                                              | does not count the jobs it ends                                                                               |
| attempts and logs, on Redis                                     | deletes a job and leaves its history, which a later job with the same id would go on with                     |

A type of job that is new is no problem: an old worker of a group puts such a job back for 5 seconds.

## What was tested

- **On every change:** Redis 7.4 through both clients (`BunRedis`, `NodeRedis`) and Postgres 17, on Bun 1.5; the packed packages also on
  Node 22.19, 24 and 26.
- **Systems:** Redis 6.2 to 8, Cluster, Sentinel, Valkey and Dragonfly, with [this result](redis.md#systems-it-was-tested-on). Postgres 13 to 18,
  tried by hand.
- **Upgrades:** jobs and workflows as the version before stored them are read and finished. Old and new processes next to each other were tried by
  hand, with plain jobs on Postgres and with workflows.
- **Not tried:** any managed Redis or Postgres, CockroachDB and other databases that speak Postgres' protocol, KeyDB (its server hung), months of
  uptime.
