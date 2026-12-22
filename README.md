# effect-queue

A job queue for [Effect](https://effect.website) 4. Jobs are typed end to end with `Schema`,
and every platform-specific part is a layer you can swap:

| Part               | Bun                               | Node                                          | Tests                 |
| ------------------ | --------------------------------- | --------------------------------------------- | --------------------- |
| Storage            | `RedisBackend` + `BunRedis.layer` | `RedisBackend` + `NodeRedis.layer`            | `MemoryBackend.layer` |
| Storage (Postgres) | `PostgresBackend` + `PgClient`    | `PostgresBackend` + `PgClient`                | `MemoryBackend.layer` |
| Sandboxed handlers | `BunWorker.layer` (threads)       | `NodeWorker.layer` (worker_threads or `fork`) | run inline            |
| Sandbox entry      | `BunWorkerRunner.layer`           | `NodeWorkerRunner.layer`                      | n/a                   |

The library itself only imports `effect`. You pick the platform packages (`@effect/platform-bun`,
`@effect/platform-node`).

```sh
bun add effect-queue effect @effect/platform-bun
```

### Entry points

| Import                  | Exports                                                                                              | Loads                          |
| ----------------------- | ---------------------------------------------------------------------------------------------------- | ------------------------------ |
| `effect-queue`          | `JobQueue`, `JobWorker`, `JobScheduler`, `JobMetric`, `MemoryBackend`, `QueueBackend`, errors, types | `effect`, `effect/http`        |
| `effect-queue/redis`    | `RedisBackend`                                                                                       | `effect/persistence`           |
| `effect-queue/postgres` | `PostgresBackend`, `PostgresBackendOptions`                                                          | `effect/sql`                   |
| `effect-queue/sandbox`  | `Sandbox`, `SandboxError`                                                                            | `effect/rpc`, `effect/workers` |

The root never imports a subpath, so an app on `MemoryBackend` alone never loads or type checks the Redis, Postgres
or sandbox code.

## Define a queue

```ts
import { Effect, Schema } from 'effect';
import { JobQueue } from 'effect-queue';

export const EmailQueue = JobQueue.define({
  name: 'email-send',
  payload: Schema.Struct({ to: Schema.String, subject: Schema.String }),
  result: Schema.Struct({ messageId: Schema.String }), // optional, defaults to Schema.Void
  defaults: { attempts: 5 }, // optional, see "Defaults"
});
```

A definition holds no state. Its methods read and write through whichever `QueueBackend` is in context, so producers,
workers and dashboards share one definition.

A name is 1 to 255 characters and may not contain a control character, `{` or `}`; `define` throws a `RangeError`
otherwise. A custom `jobId` is 1 to 512 characters and may not contain a NUL character.

## Dispatch

```ts
const { id, isDuplicate } =
  yield *
  EmailQueue.dispatch(
    { to: 'ada@example.com', subject: 'Welcome' },
    {
      jobId: 'welcome:ada', // optional; dispatching an existing id is a no-op
      delay: '10 minutes',
      priority: 0, // integer in [0, 2^20]; lower runs first
      attempts: 3,
      backoff: { type: 'exponential', delay: 1_000, maxDelay: 60_000, jitter: 0.25 },
      removeOnComplete: { count: 1_000 },
      removeOnFail: { age: 7 * 24 * 3_600_000 },
    },
  );

yield * EmailQueue.dispatchMany(users.map((user) => ({ payload: { to: user.email, subject: 'Hi' } }))); // atomic
```

## Process

```ts
import { Effect, Layer } from 'effect';
import { BunRedis } from '@effect/platform-bun';
import { JobWorker, RetryLaterError, UnrecoverableError } from 'effect-queue';
import { RedisBackend } from 'effect-queue/redis';

const sendEmail = JobWorker.layer(
  EmailQueue,
  ({ payload, attempt, updateProgress }) =>
    Effect.gen(function* () {
      yield* updateProgress({ step: 'sending' });
      return { messageId: yield* mailer.send(payload) };
    }),
  { concurrency: 10, limiter: { max: 100, duration: '1 second' }, timeout: '30 seconds' },
);

const Backend = RedisBackend.layer().pipe(Layer.provide(BunRedis.layer({ url: 'redis://localhost:6379' })));

Layer.launch(sendEmail.pipe(Layer.provide(Backend))).pipe(BunRuntime.runMain);
```

What the handler's outcome does to the job:

| Outcome                                    | Job                                                                                          |
| ------------------------------------------ | -------------------------------------------------------------------------------------------- |
| success                                    | completed; the result is encoded with the result schema and stored                           |
| `UnrecoverableError`                       | failed at once                                                                               |
| `RetryLaterError({ delay })`               | put back after `delay` **without counting the attempt** (rate limits, open circuit breakers) |
| interrupted (shutdown, `Effect.interrupt`) | put back at once without counting the attempt                                                |
| a payload that no longer decodes           | failed at once                                                                               |
| any other failure, defect, or `timeout`    | retried with backoff; failed once `attempts` are used up                                     |

`JobWorker.run` is the same worker as an Effect that runs until interrupted. Either way, shutdown is graceful:

1. The worker stops claiming.
2. In-flight jobs get `shutdownTimeout` (30 s) to finish, with their locks still renewed.
3. Anything still running is then interrupted and put back.

### With a circuit breaker

```ts
({ payload }) =>
  callProvider(payload).pipe(
    breaker.execute({ key: 'provider' }),
    Effect.catchReason('CircuitBreakerError', 'CircuitOpen', (open) =>
      Effect.fail(new RetryLaterError({ delay: open.retryAfter, reason: 'circuit open' })),
    ),
  );
```

Without this, every rejection counts as an attempt, and jobs fail without ever reaching the provider. See
`research/effect-circuit-breaker.md` §7.

## Sandboxed handlers

Run handlers in worker threads or child processes, for CPU-heavy or crash-prone work. The handler code is unchanged.

```ts
// email-sandbox.entry.ts: the sandbox's entry file
import { BunRuntime, BunWorkerRunner } from '@effect/platform-bun';
import { Sandbox } from 'effect-queue/sandbox';
Sandbox.serve(EmailQueue, sendEmail).pipe(Layer.provide(BunWorkerRunner.layer), Layer.launch, BunRuntime.runMain);

// main.ts
const Worker = Sandbox.layer(EmailQueue, { size: 4, timeout: '1 minute' }).pipe(
  Layer.provide(
    BunWorker.layer(() => new globalThis.Worker(new URL('./email-sandbox.entry.ts', import.meta.url).href)),
  ),
  // Node threads:   NodeWorker.layer(() => new WorkerThreads.Worker(url))
  // Node processes: NodeWorker.layer(() => ChildProcess.fork(path))
);
```

The sandbox behaves like an inline handler:

- progress, `RetryLaterError` and `UnrecoverableError` cross the boundary;
- a handler that dies fails only its own job;
- a thread that crashes or exits (`process.exit`) fails its job's attempt and is replaced, on Bun and Node alike.

## Inspect and control

```ts
yield * EmailQueue.getJob(id); // Option<Job>: decoded payload and result, state, attempts, timestamps, progress
yield * EmailQueue.getJobs(JobState.FAILED, { offset: 0, limit: 50 });
yield * EmailQueue.getCounts(); // { waiting, delayed, active, completed, failed }
yield * EmailQueue.retryJob(id); // failed -> waiting, attempts reset
yield * EmailQueue.remove(id); // any state but active
yield * EmailQueue.pause(); // and resume(), isPaused()
yield * EmailQueue.events().pipe(Stream.runForEach(Effect.log)); // added, active, progress, completed, failed, ...
```

- `getJobs` order: waiting in the order jobs will be claimed, delayed by due time, active by claim time (oldest first),
  completed and failed newest first. Every backend returns the same order.
- `failedReason` is the reason of the job's latest failed or released attempt. It stays on a job that later completes,
  so a completed job with `attemptsMade` above 1 still shows what its retries were for.
- An `events()` stream that loses its connection logs the error, reconnects and resumes after the last event it
  delivered, so nothing is skipped or repeated. It fails only if the store cannot be reached when it starts, or for an
  `after` that is not an event id.

## Schedule recurring jobs

```ts
import { JobScheduler } from 'effect-queue';

const NightlyReport = JobScheduler.layer(ReportQueue, {
  id: 'nightly-report',
  cron: '0 3 * * *', // 5 fields, or 6 with seconds
  timeZone: 'Europe/Berlin', // optional; defaults to UTC
  payload: (firesAt) => ({ day: firesAt.toISOString().slice(0, 10) }), // or a fixed payload
  options: { attempts: 5 }, // optional, any dispatch option except jobId and delay
});
// or { id: 'heartbeat', every: '30 seconds', payload: {} }: intervals aligned to the Unix epoch
```

- Each run is a normal job with the id `<scheduler id>:<fire time in epoch ms>`, dispatched as a delayed job one fire
  time ahead. Workers process it like any other job, with retries and backoff.
- Run the scheduler in as many processes as you like. Every process computes the same fire times from the store's
  clock, and dispatching an existing id is a no-op, so each run happens once.
- Fire times that pass while no scheduler runs are skipped, not caught up.
- With `removeOnComplete: true`, a scheduler starting within a round trip of a run can dispatch it again after it
  finished and was removed. Keep any other retention when several processes run the scheduler.

## Observability

Everything goes through Effect's own tracer, metrics and error reporter, so install whichever exporter you use
(`effect/observability` has OTLP and Prometheus) and the queue shows up there.

**Tracing.** `dispatch` runs in an `effect-queue.dispatch` span (kind `producer`), and the job stores it as a W3C
`traceparent`. Each attempt runs in an `effect-queue.process` span (kind `consumer`) that links back to it, so you can
jump from a request to the jobs it dispatched. Links rather than parenthood are the OpenTelemetry convention for
messaging: a delayed or retried job may run hours later. Pass `trace: 'parent'` to the worker to continue the
dispatcher's trace instead. Sandboxed handlers inherit the span over RPC.

**Metrics** (`JobMetric`), each with a `queue` attribute:

| Metric                               | Type      | Attributes                                                       |
| ------------------------------------ | --------- | ---------------------------------------------------------------- |
| `effect_queue_jobs_dispatched_total` | counter   | duplicates are not counted                                       |
| `effect_queue_jobs_settled_total`    | counter   | `outcome`: `completed`, `retried`, `released`, `failed`          |
| `effect_queue_jobs_stalled_total`    | counter   | `outcome`: `requeued`, `failed`                                  |
| `effect_queue_job_duration_ms`       | histogram | handler run time per attempt                                     |
| `effect_queue_job_wait_ms`           | histogram | time from a job becoming due to its first claim (queueing delay) |

**Error reporting.** When a job fails for good (attempts used up, `UnrecoverableError`, an invalid payload or result,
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

## Guarantees

- **At-least-once delivery.** A job can run more than once:
  - if a worker crashes after the handler succeeds but before the result is stored;
  - if a worker loses its lock and another worker takes over.

  Handlers must be idempotent.

- **Fenced settlement.** Every claim gets a fresh lock token. A worker whose lock lapsed cannot complete or fail a job
  that another worker has since claimed, and its handler is interrupted.
- **Crash recovery.** Locks expire after `lockDuration` (30 s) unless renewed. A throttled sweep requeues jobs whose
  lock expired, and fails them after `maxStalledCount` stalls.
- **Ordering.** Lower `priority` first, FIFO within a priority. Released and stalled jobs keep their original place.
- **Time comes from the store**, never the client clock: Redis `TIME`, or `Clock` in memory, which works with
  `TestClock`. Clock skew between hosts does not shift delays.

## Defaults

| Option                                | Default                                            |
| ------------------------------------- | -------------------------------------------------- |
| `attempts`                            | 3                                                  |
| `backoff`                             | exponential from 1 s, capped at 5 min, 25 % jitter |
| `removeOnComplete`                    | keep the newest 1000                               |
| `removeOnFail`                        | keep the newest 5000                               |
| `concurrency`                         | 1                                                  |
| `lockDuration` / renew interval       | 30 s / 10 s                                        |
| `stalledInterval` / `maxStalledCount` | 30 s / 1                                           |
| `blockTimeout`                        | 5 s (longest idle wait before polling again)       |
| `shutdownTimeout`                     | 30 s                                               |

## Redis notes

- Each worker's idle wait and each `events()` stream uses one connection from `Redis.reserve`, so it never blocks other
  commands. Size the client's `maxConnections` (default 10) to cover your workers and event streams.
- Keys live under `eq:{<queue>}:`; change the root with `RedisBackend.layer({ prefix })`. Every transition is a single
  Lua script.
- No Redis Cluster support (Bun's client has none). Redis 6.0+ is required (fractional `BLPOP` timeouts); tested on 7.
- The event stream is capped at about 10,000 entries per queue. It is a live feed, not an audit log.

## Postgres notes

```ts
import { PgClient } from '@effect/sql-pg';
import { PostgresBackend } from 'effect-queue/postgres';

const Backend = PostgresBackend.layer().pipe(Layer.provide(PgClient.layer({ url: Redacted.make(DATABASE_URL) })));
```

**Dispatch inside your own transaction.** `dispatch` runs on the `SqlClient` in context, so inside
`sql.withTransaction` the job is written in your transaction. If the transaction rolls back, the job never existed,
and workers are only woken on commit. This is the transactional outbox, with no outbox table.

```ts
yield *
  sql.withTransaction(
    Effect.gen(function* () {
      yield* sql`INSERT INTO users ${sql.insert(user)}`;
      yield* EmailQueue.dispatch({ to: user.email, subject: 'Welcome' }); // only if the insert commits
    }),
  );
```

- Use the same `SqlClient` the backend was built from.
- A failing `dispatch` aborts your transaction, as any failing statement does in Postgres. Wrap it in a nested
  `withTransaction` (a savepoint) if you want to recover from that.
- Tables (`eq_job`, `eq_queue`, `eq_event`, `eq_sequence`; change the prefix with `PostgresBackend.layer({ prefix })`)
  are created at layer build when missing.
- Idle workers `LISTEN` for wake-ups when the client supports it (`PgClient` does), each holding one pooled
  connection. Size `PgClient`'s `maxConnections` to cover your workers. Other `SqlClient`s poll every `pollInterval`
  (500 ms).
- `events()` polls every `pollInterval`. To never skip an event that commits late, a stream only reads events from
  transactions older than every running one. A long-running or idle-in-transaction session on the server delays
  events for every queue until it ends. Job processing is not affected.

## Known limitations

- **Not built yet:**
  - flows (parent/child jobs);
  - deduplication beyond custom ids.

  The `QueueBackend` interface and its conformance suite (`test/backend/backend.conformance.ts`) are the contract a
  new backend has to meet.

## Development

```sh
bun install
bun run redis:up   # Redis 7 on localhost:56390 and Postgres 17 on localhost:56391 for the e2e tests
bun run test       # Vitest on Bun: unit, backend conformance (memory, BunRedis, NodeRedis, Postgres), worker, scheduler, sandbox
bun run lint && bun run typecheck && bun run prettier:check
bun examples/email/main.ts [--sandbox]
```

Design notes: [`docs/design.md`](docs/design.md). Background research: [`research/README.md`](research/README.md).
