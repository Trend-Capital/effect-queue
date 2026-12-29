# @trendcapital/effect-queue

A job queue for [Effect](https://effect.website) 4 on Redis or Postgres, and a durable workflow engine on top of it.

You define a queue once, with schemas for its payload and result. Any process dispatches jobs to it, and workers in any process run
them, with retries, delays, priorities, limits and schedules. A job survives a crash of any of these processes.

- [Start in five minutes](#start-in-five-minutes) · [Do things](#do-things) · [Guarantees and limits](#guarantees-and-limits) ·
  [Reference](#reference)
- [In production](../../docs/production.md) · [From BullMQ](../../docs/migrate-from-bullmq.md) ·
  [From effect-mq](../../docs/migrate-from-effect-mq.md) · [Comparison](../../docs/comparison.md)
- For NestJS, without Effect in your code: [`@trendcapital/effect-queue-nestjs`](../nestjs/README.md). For a web page to look at your queues:
  [`@trendcapital/effect-queue-dashboard`](../dashboard/README.md).

## Start in five minutes

You need a Redis, for example `docker run -p 6379:6379 redis`, and Node 22.19 or later, or Bun.

```sh
npm install @trendcapital/effect-queue effect @effect/platform-node redis # Node
bun add @trendcapital/effect-queue effect @effect/platform-bun            # Bun
```

This is a whole program: a queue, a worker and a dispatch. Save it as `main.mts` and run it with `node main.mts`:

<!-- check run -->

```ts
import { NodeRedis, NodeRuntime } from '@effect/platform-node';
import { Effect, Layer, Schema } from 'effect';
import { JobQueue, JobWorker } from '@trendcapital/effect-queue';
import { RedisBackend } from '@trendcapital/effect-queue/redis';

// What the queue holds. Producers and workers share this.
const EmailQueue = JobQueue.define({
  name: 'email-send',
  payload: Schema.Struct({ to: Schema.String, subject: Schema.String }),
  result: Schema.Struct({ messageId: Schema.String }),
});

// Runs the jobs, ten at a time.
const EmailWorker = JobWorker.layer(
  EmailQueue,
  ({ id, payload }) => Effect.as(Effect.log(`sending "${payload.subject}" to ${payload.to}`), { messageId: `m-${id}` }),
  { concurrency: 10 },
);

const Backend = RedisBackend.layer().pipe(Layer.provide(NodeRedis.layer({ url: 'redis://localhost:6379' })));

const program = Effect.gen(function* () {
  yield* EmailQueue.dispatch({ to: 'ada@example.com', subject: 'Welcome' }); // returns once the job is stored
  const { messageId } = yield* EmailQueue.execute({ to: 'grace@example.com', subject: 'Hello' }); // waits for the result
  yield* Effect.log(`sent as ${messageId}`);
});

program.pipe(Effect.provide(EmailWorker), Effect.provide(Backend), NodeRuntime.runMain);
```

On **Bun** only the platform is another. Run it with `bun main.mts`:

<!-- check
const EmailWorker = JobWorker.layer(EmailQueue, sendEmail);
const program = Effect.void;
-->

```ts
import { BunRedis, BunRuntime } from '@effect/platform-bun';

// Bun's client gives up for good after 20 attempts to reconnect, unless `maxRetries` says otherwise. 2^32 - 1 is the most.
const Backend = RedisBackend.layer().pipe(
  Layer.provide(BunRedis.layer({ url: 'redis://localhost:6379', maxRetries: 2 ** 32 - 1 })),
);

program.pipe(Effect.provide(EmailWorker), Effect.provide(Backend), BunRuntime.runMain);
```

On **Postgres**, with `npm install @effect/sql-pg`, on either. It makes its tables when it starts:

```ts
import { PgClient } from '@effect/sql-pg';
import { Redacted } from 'effect';
import { PostgresBackend } from '@trendcapital/effect-queue/postgres';

const Backend = PostgresBackend.layer().pipe(
  Layer.provide(PgClient.layer({ url: Redacted.make('postgres://postgres:postgres@localhost:5432/postgres') })),
);
```

In an app, the worker is a program of its own, or a part of your server: `Layer.launch(EmailWorker)` runs it until the process is told to
stop, and then lets the running jobs end.

## Do things

### Dispatch

<!-- check run -->

```ts
yield* EmailQueue.dispatch({ to, subject }, { delay: '10 minutes', priority: 5, attempts: 5 });
yield* EmailQueue.dispatch({ to, subject }, { jobId: `welcome:${to}` }); // a job with this id is there: does nothing
yield* EmailQueue.dispatchMany(users.map((user) => ({ payload: { to: user.email, subject: 'Hi' } }))); // all or none
```

[Dispatching](../../docs/dispatching.md) has the options, ids and `idempotencyKey`, and deduplication: throttle, debounce, keep the last.

### Run jobs

```ts
const EmailWorker = JobWorker.layer(
  EmailQueue,
  ({ payload, attempt, log, updateProgress }) =>
    Effect.gen(function* () {
      yield* log(`attempt ${attempt} for ${payload.to}`); // kept with the job
      yield* updateProgress({ step: 'sending' });
      const messageId = yield* mailer.send(payload); // a failure: tried again with backoff, until `attempts` are used up
      return { messageId };
    }),
  { concurrency: 10, timeout: '30 seconds', limiter: { max: 100, duration: '1 second' } },
);
```

A handler can end its job in other ways: fail with `UnrecoverableError` for no more attempts, with `RetryLaterError({ delay })` to put the job
back, or with `RateLimitedError({ delay })` to stop the queue for a while. [Workers](../../docs/workers.md) has these, all options, the
shutdown, `make` for a worker that you pause and resize, and `take` for a loop of your own.

### Wait for a result

<!-- check run
yield* JobWorker.make(EmailQueue, sendEmail);
const { id } = yield* EmailQueue.dispatch({ to, subject });
-->

```ts
const { messageId } = yield* EmailQueue.execute({ to, subject }, { waitTimeout: '10 seconds' });
const same = yield* EmailQueue.awaitResult(id, { timeout: '10 seconds' }); // of a job that was dispatched anywhere
```

[It fails](../../docs/dispatching.md#wait-for-the-result) with what became of the job.

### Put several kinds of jobs in one queue

<!-- check run -->

```ts
const LeadProcess = JobType.define({ name: 'lead-process', payload: Schema.Struct({ leadId: Schema.Number }) });
const ClickCheck = JobType.define({ name: 'click-check', payload: Schema.Struct({ clickId: Schema.String }) });
const Work = JobQueue.group({ name: 'work', jobs: [LeadProcess, ClickCheck] });

yield* Work.dispatch(LeadProcess, { leadId: 1 });

const Worker = JobWorker.layerGroup(Work, {
  'lead-process': { handler: ({ payload }) => processLead(payload.leadId) },
  'click-check': { handler: ({ payload }) => checkClick(payload.clickId) },
});
```

They share the workers, their concurrency and one order. [Job types](../../docs/job-types.md).

### Run a job when others are done

<!-- check run -->

```ts
yield* JobFlow.dispatch(
  JobFlow.job(ReportQueue, { month: '2026-12' }, { children: [JobFlow.job(ExportQueue, { table: 'orders' })] }),
);
```

The report waits for the export and gets its result. A handler can add children too, and wait for them. [Flows](../../docs/flows.md).

### Run jobs on a schedule

<!-- check run -->

```ts
yield* JobScheduler.upsert(ReportQueue, {
  id: 'nightly-report',
  cron: '0 3 * * *',
  timeZone: 'Europe/Berlin',
  payload: { month: 'current' },
});
```

The queue's workers run it, once for each due time, however many there are. [Schedules](../../docs/schedules.md).

### Limit a queue, and share it fairly

<!-- check run -->

```ts
yield* EmailQueue.setLimits({ concurrency: 50, rate: { max: 100, duration: '1 second' } }); // over all workers, from now on
yield* EmailQueue.dispatch({ to, subject }, { lane: tenantId }); // lanes are served in turn
yield* EmailQueue.setLimits({ perLane: { concurrency: 5 } });
```

[Limits and lanes](../../docs/limits-and-lanes.md).

### Look at jobs and change them

<!-- check run -->

```ts
yield* EmailQueue.getCounts(); // { waiting, active, delayed, completed, failed, cancelled, 'waiting-children' }
yield* EmailQueue.getJobs(JobState.FAILED, { limit: 50 });
yield* EmailQueue.getAttempts(id); // each run that went wrong, with its error and stack
yield* EmailQueue.retryJob(id); // and cancel, remove, promote, changeDelay, changePriority, updatePayload
yield* EmailQueue.pause(); // until resume()
```

[Jobs](../../docs/jobs.md) has these, search by metadata, the logs and the events. [Observability](../../docs/observability.md) has traces, metrics,
Prometheus and error reports.

### Run heavy work in threads

```ts
// email-sandbox.entry.ts
import { NodeRuntime, NodeWorkerRunner } from '@effect/platform-node';
import { Layer } from 'effect';
import { Sandbox } from '@trendcapital/effect-queue/sandbox';
import { EmailQueue, sendEmail } from './email.queue.ts';

Sandbox.serve(EmailQueue, sendEmail).pipe(Layer.provide(NodeWorkerRunner.layer), Layer.launch, NodeRuntime.runMain);
```

A job that hangs or crashes there costs its thread and not your worker. [Sandboxes](../../docs/sandbox.md).

### Dispatch in your own transaction

```ts
yield* sql.withTransaction(
  Effect.gen(function* () {
    yield* sql`INSERT INTO users ${sql.insert(user)}`;
    yield* EmailQueue.dispatch({ to: user.email, subject: 'Welcome' }); // only if the insert commits
  }),
);
```

On [Postgres](../../docs/postgres.md). With queues on Redis next to it, see [several stores](../../docs/several-stores.md).

### Test it

<!-- check run
const signUp = (to: string) => EmailQueue.dispatch({ to, subject: 'Welcome' }, { delay: '1 hour' });
-->

```ts
import { TestQueue } from '@trendcapital/effect-queue/testing';

const test = Effect.gen(function* () {
  yield* signUp('ada@example.com');
  const [email] = yield* TestQueue.run(EmailQueue, sendEmail); // delays and retries take no time
  expect(email).toMatchObject({ state: 'completed', attemptsMade: 1 });
});

await Effect.runPromise(test.pipe(Effect.provide(TestQueue.layer)));
```

[Testing](../../docs/testing.md), and tests for a store of your own.

### Beyond jobs

- [Workflows](../../docs/workflows.md): Effect's own `effect/workflow`, made durable by the queue's Redis or Postgres. For processes of many
  steps that wait for days, for timers and signals.
- [The relay](../../docs/relay.md): messages that every process gets that listens now, and leases, so that one process of many does something.

## Guarantees and limits

- **At least once.** A job can run more than once: if its worker dies, or loses its lock, between the end of the work and the moment the store
  has the result. Make handlers safe to repeat.
- **One worker at a time.** Each claim has a token, and a worker that lost its lock can neither complete nor change the job.
- **Atomic.** Each change of a job is one step of the store, with all that belongs to it: its deduplication key, its parent, whoever waits for it.
- **In order**, by `priority` and then by age, as far as starting goes. Jobs run side by side, so they do not end in that order.
- **As durable as your store.** On Redis, the last jobs before a crash or a failover can be lost, by its configuration. On Postgres a dispatch that
  has returned is on disk.
- **Finished jobs are not kept for ever**: by default the newest 1,000 completed and 5,000 failed ones of each queue.

What it cannot do:

- Search jobs by their payload, or by a part of a value. It finds exact values of [metadata](../../docs/jobs.md#metadata-and-search) that you index.
- Give a handler several jobs in one call.
- Stop a handler that never yields, unless it runs in a [sandbox](../../docs/sandbox.md).
- Put a flow over several hash slots of a Redis Cluster [without some help](../../docs/redis.md#clusters-failover-and-other-systems).

[In production](../../docs/production.md) says what is lost when, what old and new versions may do side by side, which systems were tested, and
has a checklist to go through before the first deploy.

## Reference

### Entry points

| Import                                           | Exports                                                                                                                                                               | Loads                                                           |
| ------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------- |
| `@trendcapital/effect-queue`                     | `JobQueue`, `JobType`, `JobFlow`, `JobWorker`, `JobScheduler`, `JobMetric`, `QueueMonitor`, `QueueStore`, `StoreLink`, `MemoryBackend`, `QueueBackend`, errors, types | `effect`, `effect/http/Headers`, `effect/http/HttpTraceContext` |
| `@trendcapital/effect-queue/redis`               | `RedisBackend`, `RedisRelay`, `RedisCluster`, `RedisSentinel`, `RedisEndpoint`, their options                                                                         | `effect/persistence`                                            |
| `@trendcapital/effect-queue/postgres`            | `PostgresBackend`, `PostgresRelay`, their options                                                                                                                     | `effect/sql`                                                    |
| `@trendcapital/effect-queue/sandbox`             | `Sandbox`, `SandboxError`, types                                                                                                                                      | `effect/workers`                                                |
| `@trendcapital/effect-queue/relay`               | `Relay`, `Topic`, `MemoryRelay`, `RelayStore`, errors, types                                                                                                          | nothing more                                                    |
| `@trendcapital/effect-queue/testing`             | `TestQueue`, types                                                                                                                                                    | `effect/testing`                                                |
| `@trendcapital/effect-queue/testing/conformance` | `testQueueBackend`, `CONFORMANCE_PARTS`, types                                                                                                                        | nothing more                                                    |
| `@trendcapital/effect-queue/workflow`            | `QueueWorkflowEngine`, `JobStep`, `JobStepError`, types                                                                                                               | `effect/workflow`                                               |

The root never imports a subpath, so an app that uses only a part does not load or type check the rest. The library itself only imports
`effect`, 4.2 or later. `@trendcapital/effect-queue/postgres` needs `@effect/sql-pg` 4.2.2 or later. The packages are ES modules with type declarations, for
TypeScript 5.8 or later with `moduleResolution` `bundler` or `nodenext`. A CommonJS app can `require` them.

| Service                    | Bun                         | Node                                    | Tests                              |
| -------------------------- | --------------------------- | --------------------------------------- | ---------------------------------- |
| Redis                      | `BunRedis.layer`            | `NodeRedis.layer`                       | `TestQueue.layer`, `MemoryBackend` |
| Postgres                   | `PgClient.layer`            | `PgClient.layer`                        | the same                           |
| Threads and processes      | `BunWorker.layer` (threads) | `NodeWorker.layer` (threads, or `fork`) | the handler inline                 |
| The entry file of a thread | `BunWorkerRunner.layer`     | `NodeWorkerRunner.layer`                |                                    |

### A queue

`JobQueue.define(options)`, and `JobQueue.group({ jobs, ... })` with `JobType.define(options)` for several kinds of jobs. A definition holds no
state and no connection.

| Option            |                                                                                                                     |
| ----------------- | ------------------------------------------------------------------------------------------------------------------- |
| `name`            | 1 to 255 characters, without control characters, `{` and `}`. Anything else throws a `RangeError`                   |
| `payload`         | a schema                                                                                                            |
| `result`          | a schema of what the handler returns. `Schema.Void` without it                                                      |
| `error`           | a schema of [failures to keep](../../docs/workers.md#typed-errors), and to get back typed                           |
| `retryable`       | `(error) => boolean`: which failures are worth another attempt. All, without it                                     |
| `idempotencyKey`  | `(payload) => string`: [the job's id](../../docs/dispatching.md#one-job-per-key)                                    |
| `metadata`        | `(payload) => ({ ... })`: strings to [keep and search by](../../docs/jobs.md#metadata-and-search)                   |
| `index`           | the fields of the metadata that `search` finds jobs by. `indexName: true` of a group adds the job's type            |
| `lane`            | `(payload) => string`: [whose turn](../../docs/limits-and-lanes.md#lanes-fair-shares-for-tenants) the job waits for |
| `maxPayloadBytes` | a dispatch over it fails with `InvalidJobOptionsError`. Counts the stored JSON                                      |
| `defaults`        | the options of its jobs, where a dispatch does not say                                                              |
| `store`           | [where the queue is kept](../../docs/several-stores.md), if not in the default store                                |

| Method                                                                                                      | Page                                                                     |
| ----------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------ |
| `dispatch`, `dispatchMany`, `getDeduplicationJob`, `releaseDeduplication`                                   | [Dispatching](../../docs/dispatching.md)                                 |
| `execute`, `awaitResult`                                                                                    | [Wait for the result](../../docs/dispatching.md#wait-for-the-result)     |
| `getJob`, `getJobs`, `search`, `getCounts`, `getCountsByPriority`                                           | [Jobs](../../docs/jobs.md)                                               |
| `promote`, `changeDelay`, `changePriority`, `updatePayload`, `retryJob`, `remove`                           | [Change a job](../../docs/jobs.md#change-retry-and-remove-jobs)          |
| `promoteAll`, `retryJobs`, `removeMany`, `drain`, `clean`, `obliterate`                                     | [Change many](../../docs/jobs.md#change-retry-and-remove-jobs)           |
| `cancel`, `cancelByDeduplication`                                                                           | [Cancel](../../docs/jobs.md#cancel)                                      |
| `getAttempts`, `getLogs`, `clearLogs`                                                                       | [Attempts](../../docs/jobs.md#attempts), [logs](../../docs/jobs.md#logs) |
| `events`, `subscribe`, `publishEvent`, `trimEvents`                                                         | [Events](../../docs/jobs.md#events)                                      |
| `pause`, `resume`, `isPaused`, `setLimits`, `getLimits`, `rateLimit`, `getRateLimitDelay`, `clearRateLimit` | [Limits](../../docs/limits-and-lanes.md)                                 |
| `getLane`, `listLanes`                                                                                      | [Lanes](../../docs/limits-and-lanes.md#lanes-fair-shares-for-tenants)    |
| `getOverview`, `getWorkers`, `keepMinuteCounts`, `getMinuteCounts`                                          | [Observability](../../docs/observability.md)                             |

### Options of a job

Of `dispatch`, of `defaults`, of a flow's jobs and of a schedule's `options`. All durations are `'10 seconds'`, a `Duration`, or a number of
milliseconds.

| Option                                  | Default                                         | Meaning                                                                                   |
| --------------------------------------- | ----------------------------------------------- | ----------------------------------------------------------------------------------------- |
| `attempts`                              | 3                                               | how often it runs before it fails for good                                                |
| `backoff`                               | exponential from 1 s, at most 5 min, 25% jitter | `{ type: 'fixed' \| 'exponential', delay, maxDelay, jitter }`                             |
| `timeout`                               | none                                            | the longest that an attempt may run                                                       |
| `priority`                              | 0                                               | 0 to 2,097,151. The lowest goes first                                                     |
| `order`                                 | `'fifo'`                                        | `'lifo'` goes in front of the waiting jobs of its priority                                |
| `removeOnComplete`                      | `{ count: 1000 }`                               | `true`: delete at once. `false`: keep. `{ count, age }`: keep the newest, and for so long |
| `removeOnFail`                          | `{ count: 5000 }`                               | the same for failed jobs                                                                  |
| `removeOnCancel`                        | as `removeOnFail`                               | the same for cancelled ones                                                               |
| `metadata`                              |                                                 | strings kept with the job, added to those of the definition                               |
| `lane`                                  |                                                 | in place of the definition's                                                              |
| `recordAttempts`                        | `'failed'`                                      | the last 20 runs that did not complete. `'all'` or `'none'`                               |
| `keepLogs`                              | 1,000                                           | lines of log that are kept                                                                |
| `delay`, `at`, `jobId`, `deduplication` |                                                 | [of one dispatch only](../../docs/dispatching.md)                                         |

### Options of a worker

They are [with the workers](../../docs/workers.md#options).

### Errors

Each has a `_tag` with its name, for `Effect.catchTag`, and all are exported from `@trendcapital/effect-queue`.

| From                              | Errors                                                                                                                                  |
| --------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| any call                          | `QueueBackendError`: the store cannot be reached, or refused                                                                            |
| a dispatch                        | `InvalidJobOptionsError`, `SchemaError` for a payload                                                                                   |
| `execute`, `awaitResult`          | `JobFailedError`, `JobCancelledError`, `JobRemovedError`, `JobNotFoundError`, `AwaitTimeoutError`, or one of the queue's `error` schema |
| a wrong argument                  | `InvalidSearchError`, `InvalidLimitsError`, `InvalidScheduleError`, `InvalidMinuteCountsError`                                          |
| your handler, to say what is next | `UnrecoverableError`, `RetryLaterError`, `RateLimitedError`, `WaitForChildrenError`                                                     |
| the worker, about a job           | `JobTimeoutError`, `JobStalledError`, `LockLostError`                                                                                   |
| `JobFlow.runChildren`             | `ChildResultMissingError`                                                                                                               |

## More

[Examples](examples) · [Changelog](../../CHANGELOG.md) · [Versions and releases](../../docs/release.md) · [How it works inside](../../docs/design.md)
