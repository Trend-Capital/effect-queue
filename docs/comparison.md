# Compared with BullMQ and effect-mq

As of December 2026: BullMQ 6.9.3 and effect-mq 0.8.0, by reading their code and documentation. "Pro" is BullMQ Pro, which is paid for.
Tell us if a line is wrong or out of date.

## When to take which

- **BullMQ** if you want what has run in production for years, need workers in Python, Elixir, PHP, Rust or .NET, or do not want Effect in
  your code. It has a large community, several dashboards and a company behind it.
- **effect-mq** if you use Drizzle and want the jobs as tables of your own schema: with your columns and foreign keys on them, typed queries,
  and drizzle-kit for their migrations.
- **effect-queue** if your app is built on Effect (or on NestJS, where you do not see Effect) and you want limits, fair shares, flows,
  schedules, workflows and messages from one library, on Redis or on Postgres, with the same promises on both.

**effect-queue is new.** It has thousands of tests, among them random operations that are compared between its stores, killed processes and
servers that fail over. It has no years in production, one language, and nobody but its authors has run it at scale.

## Jobs

|                                                                | effect-queue                                | BullMQ                                                   | effect-mq                                   |
| -------------------------------------------------------------- | ------------------------------------------- | -------------------------------------------------------- | ------------------------------------------- |
| Payloads and results checked at runtime                        | yes, by schemas                             | no, types only                                           | yes, by schemas                             |
| Typed errors stored and decoded                                | yes                                         | no                                                       | yes                                         |
| Delay, or a date                                               | both                                        | delay                                                    | both                                        |
| Priority                                                       | yes, lower first                            | yes, lower first                                         | yes, higher first                           |
| Last in, first out                                             | yes                                         | yes                                                      | no                                          |
| Deduplication: while pending, throttle, replace, keep the last | yes                                         | yes                                                      | yes, but for "keep the last while one runs" |
| Key from the payload as the job's id                           | `idempotencyKey`                            | by hand, with `jobId`                                    | `idempotencyKey`                            |
| Dispatch inside your own Postgres transaction                  | yes                                         | no: it makes its own connection                          | yes, with Drizzle or `@effect/sql-pg`       |
| Many jobs in one call                                          | one atomic step                             | one atomic step                                          | in chunks, not atomic                       |
| Wait for the result                                            | yes, stored with the job, so none is missed | yes, by an event; may miss a job that is deleted at once | yes, by polling                             |
| Cancel a waiting job                                           | yes, as a state of its own                  | `remove`                                                 | yes, as a state of its own                  |
| Cancel a running job from any process                          | yes                                         | only in the process of its worker                        | yes, at the next heartbeat                  |
| Timeout of an attempt                                          | yes                                         | by hand                                                  | yes                                         |
| Change a stored job: payload, delay, priority                  | yes                                         | yes                                                      | delay, and by replacing                     |
| History of attempts with errors and stacks                     | the last 20 that did not complete, or all   | stack traces of failures                                 | every attempt                               |
| Job logs, progress                                             | both                                        | both                                                     | neither                                     |
| Search by metadata                                             | yes, by fields that you index               | no                                                       | yes                                         |
| Columns of your own on the job table                           | no                                          | no                                                       | yes                                         |

## Queues and workers

|                                              | effect-queue                          | BullMQ                                | effect-mq       |
| -------------------------------------------- | ------------------------------------- | ------------------------------------- | --------------- |
| Limit of concurrency over all workers        | yes                                   | yes                                   | no              |
| Rate limit over all workers                  | yes                                   | yes                                   | no              |
| Fair shares for tenants, with own limits     | lanes                                 | groups, in Pro                        | no              |
| A largest size for a tenant's line           | no                                    | groups, in Pro                        | no              |
| Several jobs in one call of the handler      | no; `take` them in a loop of your own | batches, in Pro                       | no              |
| Schedules: cron, interval, time zones        | yes                                   | yes                                   | yes             |
| Schedules declared in code, old ones removed | yes                                   | no                                    | yes, by `group` |
| Handlers in threads or processes             | both, killed if they do not stop      | both                                  | no              |
| Memory limit, recycling of threads           | yes                                   | no                                    | no              |
| Take a job by hand                           | yes, with its lock renewed            | yes, locks and stalled jobs are yours | no              |

## Flows, workflows, messages

|                                        | effect-queue               | BullMQ                  | effect-mq                |
| -------------------------------------- | -------------------------- | ----------------------- | ------------------------ |
| A job that waits for others            | yes, any depth             | yes, any depth          | yes, flows can be nested |
| Children added by the running parent   | in one step, `runChildren` | in three calls, by hand | that is how flows work   |
| What a failed child does to its parent | four policies              | four policies           | two policies             |
| Flows over two stores                  | yes                        | no                      | yes                      |
| Durable workflows                      | yes, Effect's `Workflow`   | no                      | no                       |
| Messages and leases between processes  | yes                        | messages, `Relay`       | no                       |

## Running it

|                                | effect-queue                                       | BullMQ                                        | effect-mq                              |
| ------------------------------ | -------------------------------------------------- | --------------------------------------------- | -------------------------------------- |
| Redis                          | 6.2 or later, Cluster, Sentinel, Valkey            | 6.2 or later, Cluster, Sentinel, Valkey       | one server                             |
| Postgres                       | 13 or later                                        | 13 or later                                   | yes, through Drizzle                   |
| In memory, for tests           | yes, with a clock that the test moves              | no                                            | yes, with a test clock                 |
| Managed Redis                  | [not tried](redis.md#systems-it-was-tested-on)     | used by many, with documentation for AWS      | not said                               |
| Languages                      | TypeScript                                         | TypeScript, Python, Elixir, PHP, Rust, .NET   | TypeScript                             |
| Dashboard                      | its own, free                                      | bull-board and others; Taskforce.sh, paid for | data for one that you make; an example |
| Traces and metrics             | Effect's tracer and metrics, OpenTelemetry's names | OpenTelemetry                                 | Effect's tracer and metrics            |
| Prometheus text for all queues | yes                                                | for each queue                                | no                                     |
| NestJS                         | its own package, with promises                     | `@nestjs/bullmq`                              | no                                     |
| Tests for a store of your own  | yes                                                | no                                            | yes                                    |

## Speed

One process on a fast laptop (Apple M4 Pro), with the store in a container beside it, in December 2026. Jobs have 200 bytes of payload and
the newest 1,000 are kept. Medians of runs that took turns: five on Redis 7.4, seven on Postgres 17, and three for one slot on Postgres,
handlers of a millisecond, memory and effect-mq on Redis. BullMQ is 6.9.3, effect-mq 0.8.0, Node 24 and Bun 1.5.0. Your handlers, network
and server will give other numbers, so take the relations and not the values.

### Jobs run per second on Redis, with a handler that does nothing

This is the cost of the library and nothing else.

| Slots of the worker | effect-queue, Node | BullMQ, Node | effect-queue, Bun | BullMQ, Bun |
| ------------------- | ------------------ | ------------ | ----------------- | ----------- |
| 1                   | 11,676             | 12,277       | 11,550            | 10,703      |
| 2                   | 18,444             | 20,430       | 16,935            | 23,501      |
| 6                   | 30,655             | 29,340       | 29,634            | 31,736      |
| 20                  | 44,112             | 27,306       | 44,788            | 34,679      |
| 100                 | 53,560             | 31,592       | 54,133            | 36,039      |

effect-mq runs 13,840 (Node) and 20,699 (Bun) with 20 slots if it keeps every job. With a count to keep it reads all kept jobs at each
end, and runs about 800.

### The same with handlers that take a millisecond

| Slots of the worker | effect-queue, Node | BullMQ, Node | effect-queue, Bun | BullMQ, Bun |
| ------------------- | ------------------ | ------------ | ----------------- | ----------- |
| 1                   | 310                | 319          | 316               | 316         |
| 2                   | 599                | 569          | 622               | 593         |
| 6                   | 1,543              | 1,354        | 1,673             | 1,463       |
| 20                  | 4,242              | 3,942        | 5,169             | 5,149       |

### Jobs run per second on Postgres that waits for its disk

| Slots of the worker | effect-queue, Node | BullMQ, Node | effect-mq, Node | effect-queue, Bun | BullMQ, Bun | effect-mq, Bun |
| ------------------- | ------------------ | ------------ | --------------- | ----------------- | ----------- | -------------- |
| 1                   | 996                | 852          | 472             | 1,033             | 861         | 540            |
| 20                  | 8,651              | 2,172        | 1,461           | 9,710             | 2,245       | 1,559          |
| 100                 | 15,518             | 2,063        | 1,405           | 15,546            | 2,140       | 1,475          |

A few runs of each library were much slower than its others, down to a third, when the server was busy with its own files.

### What a job costs, with 20 slots

|                                             | effect-queue, Node | BullMQ, Node | effect-queue, Bun | BullMQ, Bun |
| ------------------------------------------- | ------------------ | ------------ | ----------------- | ----------- |
| CPU of the worker's process on Redis, µs    | 11.8               | 18.9         | 13.7              | 14.1        |
| CPU of Redis, µs                            | 12.5               | 27.2         | 12.9              | 27.3        |
| Jobs added per second to Redis, 500 a call  | 124,990            | 54,027       | 156,572           | 62,681      |
| CPU of the worker's process on Postgres, µs | 35.4               | 67.4         | 36.3              | 64.1        |
| Written to the log of Postgres, bytes       | 1,042              | 2,274        | 1,046             | 2,274       |
| Memory of the process at the end, MB        | 315                | 245          | 130               | 97          |

A job of 200 bytes takes 626 bytes in Redis while it waits and 946 when it is done, against 748 and 1,178 with BullMQ.

### Node or Bun

Bun and Node run about the same number of jobs, mostly within 10% of each other, on either store. Bun adds them up to a quarter faster.
The difference is memory: a worker on Bun takes well under half. So choose by what else your program needs.

### Where the others are ahead

- **BullMQ runs more empty jobs with one to six slots**: 5% with one and 10% with two on Node, 28% with two and 7% with six on Bun. It has
  a round trip to Redis under way for each slot, while ours settle together. That is why Redis has less to do with ours, and with a
  millisecond of work per job the difference is gone.
- **BullMQ takes less memory**: 70 MB less for a process on Node and 33 MB on Bun, most of it the code of Effect. Waiting jobs with a tiny
  payload are smaller too, 252 bytes against 305.
- **BullMQ dispatches faster on Node if each dispatch waits for the one before**, by 30 to 45% when [last
  measured](design.md#speed-on-redis-2026-12-29).
- **BullMQ spends less CPU on a trickle of jobs on Node**: 391 µs against 639 µs with one slot and a millisecond of work.
- **effect-mq starts a job sooner on Postgres if the same process dispatched it**: 2.5 to 3.3 ms after the call against 4.7, because it
  wakes its own worker directly. On Redis it is 0.6 to 0.7 ms against 0.7 to 1.1.
