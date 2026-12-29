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

<!-- SPEED: this place is for the numbers of the final benchmark. Until then there are none here, on purpose. -->

Not measured on the final code yet. The numbers of the development are in [design.md](design.md#speed-on-postgres-2026-12-29).
