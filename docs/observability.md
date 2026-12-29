# Observability

Everything goes through Effect's own tracer, metrics and error reporter, so install whichever exporter you use
(`effect/observability` has OTLP and Prometheus) and the queue shows up there. For a web page to look at queues and act on
them there is [`@trendcapital/effect-queue-dashboard`](../packages/dashboard/README.md).

## Traces

`dispatch` runs in a `send <queue>` span (kind `producer`), and the job stores it as a W3C `traceparent` if a
tracer is installed. Each attempt runs in a `process <queue>` span (kind `consumer`) that links back to it, so you can
jump from a request to the jobs it dispatched. Links rather than parenthood are the OpenTelemetry convention for
messaging: a delayed or retried job may run hours later. Pass `trace: 'parent'` to the worker to continue the
dispatcher's trace instead. A sandboxed handler runs in a span below it.

The names and attributes follow OpenTelemetry's semantic conventions for messaging (1.45):

| Attribute                                              | Value                                          |
| ------------------------------------------------------ | ---------------------------------------------- |
| `messaging.system.name`                                | `effect_queue`                                 |
| `messaging.operation.name`, `messaging.operation.type` | `send` or `process`                            |
| `messaging.destination.name`                           | the queue; for flows, that of their roots      |
| `messaging.message.id`                                 | the job's id, except for a batch or a flow     |
| `messaging.batch.message_count`                        | the number of jobs in `dispatchMany` or a flow |
| `effect_queue.job.attempt`                             | the attempt's number, from 1                   |
| `effect_queue.job.name`                                | the job type, in a group                       |

## Metrics

Those of `JobMetric`, each with a `queue` attribute:

| Metric                               | Type      | Attributes                                                                                                      |
| ------------------------------------ | --------- | --------------------------------------------------------------------------------------------------------------- |
| `effect_queue_jobs_dispatched_total` | counter   | duplicates are not counted                                                                                      |
| `effect_queue_jobs_settled_total`    | counter   | `outcome`: `completed`, `retried`, `released`, `suspended` (waits for children it added), `failed`, `cancelled` |
| `effect_queue_jobs_stalled_total`    | counter   | `outcome`: `requeued`, `failed`, `cancelled`                                                                    |
| `effect_queue_jobs_cancelled_total`  | counter   | jobs that `cancel` ended while they were not running                                                            |
| `effect_queue_job_duration_seconds`  | histogram | handler run time per attempt                                                                                    |
| `effect_queue_job_wait_seconds`      | histogram | time from a job becoming due to its first claim (queueing delay)                                                |

They count what this process did. For what happened to a queue as a whole, ask its store.

## Counts per minute

The store can count the jobs that end, for a chart or an alert that needs no metrics server:

<!-- check run -->

```ts
yield* EmailQueue.keepMinuteCounts('14 days'); // once, from any process; `false` stops it and deletes the counts

const counts = yield* EmailQueue.getMinuteCounts({ last: '6 hours' }); // undefined if the queue keeps none
counts?.minutes; // [{ startsAt, completed, failed, cancelled, isPartial }, …], the oldest first
counts?.total; // { completed, failed, cancelled } since counts.since
```

- A job is counted in the step that ends it, by the store. So the counts have the jobs of every worker, the ones that the
  stalled sweep or a child failed, and the ones that were cancelled, and a crash loses or repeats none.
- `minutes` has no gaps, and ends with the current minute. `isPartial` marks that one, and the one in which the counting
  began. There is nothing from before that: `minutes` begins later than you asked for.
- A job settled by a process from before this feature is not counted, so upgrade a queue's workers first.
- Retried attempts are not counted. A job that you retry after it failed ends twice, and counts twice.
- A queue that does not count pays nothing for it. One that does pays two writes per batch of settled jobs on Redis and
  at most 2 kB per hour; on Postgres it adds to a row in the statement that ends the job, and never waits for a lock.

## Every queue at once

`QueueMonitor` reads the queues of a store by name, without their definitions, for a dashboard or a
metrics endpoint:

<!-- check run -->

```ts
yield* QueueMonitor.queues; // the names of the queues in the store
yield* QueueMonitor.overviews({ queues: ['email-send'] }); // or of every queue, without `queues`
// [{ queue, counts, isPaused, limits, oldestWaitingMs, ended, version }]
yield* QueueMonitor.workers();
// [{ queue, id, name, host, processId, version, status, concurrency, active, startedAt, lastSeenAt }]
yield* QueueMonitor.minuteCounts('email-send', { last: '6 hours' });
```

- `oldestWaitingMs` is how long the job has waited that has done so the longest: the best single number to alert on.
- A worker reports every `heartbeatInterval`, also while it is idle or paused, so `status`, `active` and `concurrency` are up
  to 10 seconds old. One that stops takes itself off the list. One that died is listed until it has missed three reports: 30
  seconds, by the store's clock. That is one small write per worker and interval, however many jobs it runs.
- `EmailQueue.getOverview()` and `EmailQueue.getWorkers()` are the same for one queue.
- A queue that only processes from before this feature use is listed once a newer worker starts on it. On Redis the first
  `queues` ever also looks for older queues, with one `SCAN` of the database.
- On Postgres an overview counts the rows of the queue: about 25 to 100 ms for 300,000 stored jobs. On Redis it does not
  depend on how many there are.

## Prometheus

`QueueMonitor.prometheus({ queues })` is the text for a scrape, to serve from a route of your own:

<!-- check run -->

```ts
const text = yield* QueueMonitor.prometheus();
return HttpServerResponse.text(text, { contentType: QueueMonitor.PROMETHEUS_CONTENT_TYPE });
```

| Metric                                        | Type    | Labels besides `queue`                                                                 |
| --------------------------------------------- | ------- | -------------------------------------------------------------------------------------- |
| `effect_queue_stored_jobs`                    | gauge   | `state`                                                                                |
| `effect_queue_oldest_waiting_job_age_seconds` | gauge   |                                                                                        |
| `effect_queue_paused`                         | gauge   | 1 or 0                                                                                 |
| `effect_queue_workers`                        | gauge   |                                                                                        |
| `effect_queue_finished_jobs_total`            | counter | `outcome`: `completed`, `failed`, `cancelled`; only for queues that `keepMinuteCounts` |

These are facts about the store, so every process that serves them says the same. Let Prometheus scrape one, or use `max`
over the instances and not `sum`. The metrics further up are about one process and have other names, so both texts can go in one
response: `(yield* PrometheusMetrics.format()) + (yield* QueueMonitor.prometheus())`.

For another exporter, such as OTLP, `QueueMonitor.record()` sets the gauges of this table in Effect's own registry. Repeat it in
one process: `QueueMonitor.record().pipe(Effect.repeat(Schedule.spaced('15 seconds')))`. That process should not add
`prometheus()` to Effect's text as well, or the gauges are there twice.

## When the store is down

Workers, schedulers and streams go on by themselves once it is back. In the log that is one error when it
begins, `Failed to claim a job` for instance, another every minute, and `The store answers again` with the number of failures
and how long it took. For every single failure set `References.MinimumLogLevel` to `Debug`.

## Errors

When a job fails for good (attempts used up, `UnrecoverableError`, an invalid payload or result,
or the stalled sweep giving up on it), the worker passes the cause to `ErrorReporter.report`. Install a reporter to
send dead-lettered jobs to Sentry or similar; retried attempts are not reported. The reporter's fiber carries `queue`,
`workerId` and `jobId` as log annotations:

```ts
const Sentry = ErrorReporter.layer([
  ErrorReporter.make(({ error, fiber }) => {
    const { queue, jobId } = fiber.getRef(References.CurrentLogAnnotations);
    sentry.captureException(error, { tags: { queue, jobId } });
  }),
]);
```

To report every failed attempt as well, wrap the handler in `Effect.withErrorReporting`.
