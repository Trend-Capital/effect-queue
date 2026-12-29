# effect-queue

A job queue for [Effect](https://effect.website) 4, and a durable workflow engine on top of it. Jobs are typed end
to end with `Schema`, and every platform-specific part is a layer you can swap:

| Part               | Bun                               | Node                                          | Tests             |
| ------------------ | --------------------------------- | --------------------------------------------- | ----------------- |
| Storage            | `RedisBackend` + `BunRedis.layer` | `RedisBackend` + `NodeRedis.layer`            | `TestQueue.layer` |
| Storage (Postgres) | `PostgresBackend` + `PgClient`    | `PostgresBackend` + `PgClient`                | `TestQueue.layer` |
| Sandboxed handlers | `BunWorker.layer` (threads)       | `NodeWorker.layer` (worker_threads or `fork`) | run inline        |
| Sandbox entry      | `BunWorkerRunner.layer`           | `NodeWorkerRunner.layer`                      | n/a               |

The library itself only imports `effect`. You pick the platform packages (`@effect/platform-bun`,
`@effect/platform-node`).

```sh
bun add effect-queue effect @effect/platform-bun          # Redis on Bun
npm install effect-queue effect @effect/platform-node redis # Redis on Node
npm install effect-queue effect @effect/sql-pg            # Postgres on either; 4.2.2 or later
```

It runs on Node 22.19 and later and on Bun (tested on 1.3 and 1.5), with `effect` 4.2 or later in version 4. The packages are ES modules with
type declarations, for TypeScript 5.8 or later with `moduleResolution` `bundler` or `nodenext`. A CommonJS app can
`require` them on these versions of Node.

### Entry points

| Import                             | Exports                                                                                                                                               | Loads                                                           |
| ---------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------- |
| `effect-queue`                     | `JobQueue`, `JobType`, `JobFlow`, `JobWorker`, `JobScheduler`, `JobMetric`, `QueueStore`, `StoreLink`, `MemoryBackend`, `QueueBackend`, errors, types | `effect`, `effect/http/Headers`, `effect/http/HttpTraceContext` |
| `effect-queue/redis`               | `RedisBackend`, `RedisRelay`, `RedisCluster`, `RedisSentinel`, `RedisEndpoint`, their options                                                         | `effect/persistence`                                            |
| `effect-queue/postgres`            | `PostgresBackend`, `PostgresRelay`, their options                                                                                                     | `effect/sql`                                                    |
| `effect-queue/sandbox`             | `Sandbox`, `SandboxError`                                                                                                                             | `effect/workers`                                                |
| `effect-queue/relay`               | `Relay`, `Topic`, `MemoryRelay`, `RelayStore`, errors, types                                                                                          | nothing more                                                    |
| `effect-queue/testing`             | `TestQueue`, types                                                                                                                                    | `effect/testing`                                                |
| `effect-queue/testing/conformance` | `testQueueBackend`, `CONFORMANCE_PARTS`, types                                                                                                        | nothing more                                                    |
| `effect-queue/workflow`            | `QueueWorkflowEngine`, `JobStep`, types                                                                                                               | `effect/workflow`                                               |

The root never imports a subpath, so an app on `MemoryBackend` alone never loads or type checks the Redis, Postgres,
sandbox, relay, testing or workflow code.

## Define a queue

```ts
import { Effect, Schema } from 'effect';
import { JobQueue } from 'effect-queue';

export const EmailQueue = JobQueue.define({
  name: 'email-send',
  payload: Schema.Struct({ to: Schema.String, subject: Schema.String }),
  result: Schema.Struct({ messageId: Schema.String }), // optional, defaults to Schema.Void
  error: Schema.Union([MailboxFullError, AddressUnknownError]), // optional: see "Typed errors"
  retryable: (error) => error._tag !== 'AddressUnknownError', // optional: which of them are worth another attempt
  idempotencyKey: ({ to, subject }) => `${to}/${subject}`, // optional: see "One job per key"
  maxPayloadBytes: 64 * 1024, // optional: a dispatch over it fails with InvalidJobOptionsError
  defaults: { attempts: 5 }, // optional, see "Defaults"
});
```

A definition holds no state. Its methods read and write through whichever `QueueBackend` is in context, so producers,
workers and dashboards share one definition.

A name is 1 to 255 characters and may not contain a control character, `{` or `}`; `define` throws a `RangeError`
otherwise. A custom `jobId` is 1 to 512 characters and may not contain a NUL character.

`maxPayloadBytes` counts what is stored: the payload as JSON in UTF-8, in a group with the job type's name around it.

## Dispatch

```ts
const { id, isDuplicate } = yield* EmailQueue.dispatch(
  { to: 'ada@example.com', subject: 'Welcome' },
  {
    jobId: 'welcome:ada', // optional; dispatching an existing id is a no-op
    delay: '10 minutes', // or `at`: a Date or DateTime
    priority: 0, // integer in [0, 2^21 - 1]; lower runs first
    order: 'fifo', // or 'lifo': in front of the waiting jobs of its priority
    attempts: 3,
    backoff: { type: 'exponential', delay: 1_000, maxDelay: 60_000, jitter: 0.25 },
    removeOnComplete: { count: 1_000 },
    removeOnFail: { age: 7 * 24 * 3_600_000 },
    removeOnCancel: true, // without it, cancelled jobs are kept as removeOnFail says
    timeout: '1 minute', // of one attempt; if the worker has a `timeout` too, the shorter one applies
    metadata: { campaign: 'spring' }, // optional; stored with the job, see "Metadata and search"
    lane: 'tenant-42', // optional: lanes are served in turn, see "Lanes"
  },
);

yield* EmailQueue.dispatchMany(users.map((user) => ({ payload: { to: user.email, subject: 'Hi' } }))); // atomic
```

- `at` is a time of the store's clock. One that has passed means no delay.
- A `lifo` job goes in front of every waiting job of its priority, so the one dispatched last runs first. That holds
  within a `dispatchMany` too: the last `lifo` job of the batch runs first. A job keeps the place it was dispatched to
  when it is delayed, retried or put back.
- **Upgrade every process of the queue before you use `lifo` or `at`.** An earlier version cannot read a `lifo` job on
  Redis, and does not wait for the time of a flow's parent or of a job that `keep-last` kept.

### One job per key

With an `idempotencyKey` the payload says which job it is, so dispatching it again is a no-op with `isDuplicate: true`:

```ts
const InvoiceQueue = JobQueue.define({
  name: 'invoice-create',
  payload: Schema.Struct({ orderId: Schema.String }),
  idempotencyKey: ({ orderId }) => orderId,
});
```

The key becomes the job's id, as if each dispatch passed it as `jobId` (which wins if a dispatch does). Any string but an
empty one will do: a key that cannot be an id, because it is too long for example, is replaced by its SHA-256. In a group
each job type has its own keys, and the id is `<type>/<key>`.

It is not [deduplication](#deduplication):

|                           | `idempotencyKey`                                        | `deduplication`                                  |
| ------------------------- | ------------------------------------------------------- | ------------------------------------------------ |
| is for                    | one job per thing, however often it is asked for        | fewer jobs while one is already on its way       |
| holds                     | as long as the job is stored, also once it has finished | until the job finishes or starts, or for a `ttl` |
| a dispatch meanwhile      | is dropped                                              | is dropped, replaces the job, or runs after it   |
| the job's id              | is the key                                              | has nothing to do with the key                   |
| to run it again on demand | `retryJob`, or `remove` it and dispatch again           | dispatch again once the key is free              |

So how long a key holds is up to `removeOnComplete`, `removeOnFail` and `removeOnCancel`: once the job has been deleted,
the same payload makes a new job.

### Deduplication

Give dispatches a key, and those that share it become one job while a job holds the key:

```ts
yield* SyncQueue.dispatch({ userId }, { deduplication: { id: `sync-${userId}`, mode: 'keep-last' } });
```

| `mode`                       | The key is held                            | A dispatch meanwhile                                                                            |
| ---------------------------- | ------------------------------------------ | ----------------------------------------------------------------------------------------------- |
| `until-finished` _(default)_ | until the job completes or fails for good  | is dropped                                                                                      |
| `throttle`                   | for `ttl`, even if the job finishes before | is dropped; with `extend: true` it starts the `ttl` again                                       |
| `debounce`                   | until the job starts                       | replaces the job's payload and options, restarts its `delay`; with `payload: 'first'` only that |
| `keep-last`                  | until the job finishes                     | as `debounce` before the start; after it, the last one is kept and added when the job finishes  |

- `dispatch` returns the id of the job that stands for the dispatch, and `isDuplicate: true` if it added none. The
  first dispatch that `keep-last` keeps for later gets the id of the job to come, with `isDuplicate: false`. That job
  does not exist until the running one finishes.
- The dispatch that takes the key decides how long it is held, unless `keep-last` dispatches follow while its job runs:
  then the key is held until that job finishes. Keys belong to one queue, across its job types.
- A replaced job keeps its id and its place in line. A dispatch with the `jobId` of an existing job stays a no-op,
  whatever its key.
- `SyncQueue.getDeduplicationJob(key)` returns the id of the job that holds a key, and
  `SyncQueue.releaseDeduplication(key)` frees it early. Removing the job frees it too. `cancelByDeduplication(key)`
  [cancels](#cancel) the job that holds it.
- `retryJob` does not take the key back: the retried job can run next to a newer one with the same key.
- An absorbed dispatch emits a `deduplicated` event.

### Wait for the result

```ts
const { score } = yield* ScoreQueue.execute({ leadId }, { waitTimeout: '10 seconds' }); // dispatch, and wait

const { id } = yield* ScoreQueue.dispatch({ leadId });
const later = yield* ScoreQueue.awaitResult(id, { timeout: '10 seconds' }); // from any process, before or after it ends
```

Both succeed with the decoded result, or fail with what became of the job:

| Error                                                                            | The job                                                                |
| -------------------------------------------------------------------------------- | ---------------------------------------------------------------------- |
| one of the definition's [`error` schema](#typed-errors)                          | failed for good with that error                                        |
| `JobFailedError`                                                                 | failed for good with anything else; `message` is its `failedReason`    |
| `JobCancelledError`                                                              | was [cancelled](#cancel), with the `reason` that was given             |
| `JobRemovedError`                                                                | was removed before it ended, on its own, with others or with its queue |
| `JobNotFoundError`                                                               | never existed, or was deleted before the call                          |
| `AwaitTimeoutError`                                                              | has not ended in time. It goes on                                      |
| `QueueBackendError`, `SchemaError`, and for `execute` what `dispatch` fails with | could not be asked about, or its result does not fit the schema        |

- **No outcome is missed**, also if `removeOnComplete: true` deletes the job as it ends. The wait is stored with the job, and
  the step that ends the job answers it. If the connection drops meanwhile, the answer is there when it is back.
- An attempt that will be retried is not the end. If the job failed and is retried by hand, those who waited have the
  failure, and whoever waits from then on gets the new outcome.
- `execute` has no gap between dispatching and waiting. If the job id, `idempotencyKey` or deduplication key stands for a
  job that is already there, it waits for that one, and returns at once if it has ended. A `throttle` key can stand for a
  job that has been deleted: that is a `JobNotFoundError`.
- A dispatch that `keep-last` puts aside can be waited for before its job exists.
- With `cancelOnInterrupt: true`, `execute` cancels its job when nobody waits for it any more: when the caller is
  interrupted, or `waitTimeout` has passed. It leaves a job that was there before alone.
- **Any number of waits in a process share one connection**, which is closed a few seconds after the last one. A job that
  nobody waits for costs nothing more.
- A handler that waits for a job on its own queue keeps its slot meanwhile. If every slot does, none is left for the jobs
  they wait for: use a [flow](#flows-a-job-that-waits-for-other-jobs).
- **Upgrade every worker before you use it.** A worker of a version without `awaitResult` does not answer. Waits find out by
  themselves within about 30 s, but if the job was deleted as it ended, they get a `JobNotFoundError`.

## Process

```ts
import { BunRedis, BunRuntime } from '@effect/platform-bun';
import { Effect, Layer } from 'effect';
import { JobWorker, RetryLaterError, UnrecoverableError } from 'effect-queue';
import { RedisBackend } from 'effect-queue/redis';

const EmailWorker = JobWorker.layer(
  EmailQueue,
  ({ payload, attempt, updateProgress }) =>
    Effect.gen(function* () {
      yield* updateProgress({ step: 'sending' });
      return { messageId: yield* mailer.send(payload) };
    }),
  { concurrency: 10, limiter: { max: 100, duration: '1 second' }, timeout: '30 seconds' },
);

const Backend = RedisBackend.layer().pipe(
  // See "Redis notes" for `maxRetries`.
  Layer.provide(BunRedis.layer({ url: 'redis://localhost:6379', maxRetries: 2 ** 32 - 1 })),
);

Layer.launch(EmailWorker.pipe(Layer.provide(Backend))).pipe(BunRuntime.runMain);
```

What the handler's outcome does to the job:

| Outcome                                                                          | Job                                                                                          |
| -------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------- |
| success                                                                          | completed; the result is encoded with the result schema and stored                           |
| `UnrecoverableError`                                                             | failed at once                                                                               |
| a failure that `retryable` turns down                                            | failed at once                                                                               |
| `RetryLaterError({ delay })`                                                     | put back after `delay` **without counting the attempt** (rate limits, open circuit breakers) |
| `WaitForChildrenError`, by [`JobFlow.runChildren`](#add-children-from-a-handler) | put aside until its children are done, **without counting the attempt**                      |
| `RateLimitedError({ delay })`                                                    | put back like that, and **no worker starts a job of the queue** for `delay`                  |
| `RateLimitedError({ delay, scope: 'lane' })`                                     | the same, for the jobs of its [lane](#lanes-fair-shares-for-tenants) only                    |
| interrupted (shutdown, `Effect.interrupt`)                                       | put back at once without counting the attempt                                                |
| anything, after `cancel`                                                         | cancelled                                                                                    |
| a payload or result its schema rejects                                           | failed at once                                                                               |
| any other failure, defect, or `timeout`                                          | retried with backoff; failed once `attempts` are used up                                     |

`JobWorker.run` is the same worker as an Effect that runs until interrupted, and `JobWorker.make` starts it in the current
scope and returns a [handle](#control-a-running-worker). Whichever it is, shutdown is graceful:

1. The worker stops claiming.
2. In-flight jobs get `shutdownTimeout` (30 s) to finish, with their locks still renewed.
3. Anything still running is then interrupted and put back. If the store does not answer within 5 seconds, the worker
   stops anyway, with a warning, and the stalled sweep recovers the jobs it left.

### Control a running worker

`JobWorker.make`, or `JobWorker.makeGroup` for [several job types](#several-job-types-in-one-queue), returns the worker as
soon as it runs. It stops when the scope closes.

```ts
const worker = yield* JobWorker.make(EmailQueue, sendEmail, { name: 'emails', concurrency: 10 });

yield* worker.pause; // claims nothing more; its jobs go on
yield* worker.awaitIdle; // until they are done
yield* worker.resume;
yield* worker.setConcurrency(50);
yield* worker.cancel(id); // `EmailQueue.cancel(id)`, but at once if the job runs here
yield* worker.activeJobs; // [{ id, name, attempt, startedAt }]
yield* worker.state; // { status: 'running', concurrency: 50, active: 3 }
worker.changes; // the state as a Stream: now, and after every change until it has stopped
```

- `pause` is for this worker; `EmailQueue.pause()` stops every worker of the queue. When it returns, the worker has started
  its last job: those of a claim that was under way still run. `startPaused: true` starts a worker that waits for `resume`.
- A lower concurrency interrupts nothing: the jobs over it run to their end, and no new one starts before there is room.
- `awaitIdle` returns once the worker runs nothing and has asked the store and found nothing ready. So after `dispatch`,
  it waits until that job has run, with any retry that was due at once.
- A handler may close the scope of its own worker. The worker then waits for its other jobs only.

Several workers of one process can share their concurrency, whatever their queues. They take turns while they all have
jobs waiting:

```ts
const concurrency = JobWorker.sharedConcurrency(20);
yield* JobWorker.make(EmailQueue, sendEmail, { concurrency });
yield* JobWorker.make(ReportQueue, makeReport, { concurrency });
```

### Take jobs by hand

A loop of your own, instead of a handler: for one job per run of a cron task, jobs that are worked on in groups, or an
order of your own over several queues. `JobWorker.take` gives one job as a lease, held until it is settled or the scope
closes, with its lock renewed meanwhile:

```ts
const step = Effect.scoped(
  Effect.gen(function* () {
    const lease = yield* JobWorker.take(EmailQueue, { waitFor: '10 seconds' }); // without `waitFor` it does not wait
    if (Option.isNone(lease)) return;
    const { payload, complete, awaitRevoked } = lease.value;
    const send = Effect.flatMap(mailer.send(payload), (messageId) => complete({ messageId }));
    // Or: fail(error), which does as a worker whose handler fails: retry with backoff while there are attempts left
    // Or: release({ delay: '1 minute', reason: 'provider is down' }), which does not count the attempt
    yield* Effect.raceFirst(send, awaitRevoked);
  }),
);
yield* step.pipe(Effect.tapError(Effect.logError), Effect.retry(Schedule.spaced('1 second')), Effect.forever);
```

- `complete`, `fail` and `release` return the state that the job is in then: `cancelled`, for example, if it was to be cancelled.
- A scope that closes with the job unsettled puts it back. If it closes with a failure, as when `mailer.send` fails
  above, that is as good as `fail`.
- `awaitRevoked` returns when there is no more point in working on the job: `'cancelled'`, or `'lock-lost'` when the store
  could not be reached for too long. After a lost lock the three fail with `LockLostError` and do not touch the job.
- A taker respects pauses, limits and the options `name`, `limiter`, `maxAttemptsStarted`, `backoff`, `removeOnComplete`,
  `removeOnFail` and those of locks and stalls [as a worker does](#worker-options). It recovers stalled jobs too, so a
  queue needs no worker besides. There is no span around the work, since it is yours.
- `lease.log` writes to the job's [log](#logs), as in a handler.
- While it waits it holds a connection to the store, like an idle worker.
- `JobWorker.takeGroup(group)` takes a job of any type of a group: `lease.name` tells which, and narrows the rest.

### Worker options

| Option                             | Default  |                                                                                                             |
| ---------------------------------- | -------- | ----------------------------------------------------------------------------------------------------------- |
| `name`                             |          | what to call the worker, as `workerName` in its logs                                                        |
| `concurrency`                      | 1        | jobs at once: a number, or a `sharedConcurrency`                                                            |
| `startPaused`                      | `false`  | claim nothing until `resume`                                                                                |
| `timeout`                          | none     | longest that an attempt may run                                                                             |
| `backoff`                          |          | see [Custom retry delays](#custom-retry-delays)                                                             |
| `onSettled`                        |          | called with the job, its new state and the cause of a failure after each run, for logs and alerts           |
| `limiter`                          | none     | `{ max, duration }`: claims per window, across the queue's workers                                          |
| `maxAttemptsStarted`               | none     | fail a job that was started more often, also if it never failed: releases and stalls count here             |
| `removeOnComplete`, `removeOnFail` | by job   | what to keep, for jobs whose dispatch and definition do not say (or say the library's [default](#defaults)) |
| `lockDuration`                     | 30 s     | how long a job stays locked if its worker is gone                                                           |
| `lockRenewInterval`                | a third  | how often the locks are renewed                                                                             |
| `stalledInterval`                  | 30 s     | how often the queue's workers look for jobs whose lock has lapsed                                           |
| `heartbeatInterval`                | 10 s     | how often it tells the store that it is alive, for `getWorkers`; `false` keeps it off that list             |
| `maxStalledCount`                  | 1        | how often a job may stall before it fails                                                                   |
| `shutdownTimeout`                  | 30 s     | how long a shutdown waits for jobs before it interrupts them                                                |
| `blockTimeout`                     | 5 s      | longest wait before an idle worker asks again                                                               |
| `captureLogs`                      | `false`  | what a handler logs with `Effect.log` goes to the job's [log](#logs) too                                    |
| `trace`                            | `'link'` | see [Observability](#observability)                                                                         |

### Typed errors

A failed job always has its `failedReason`, as text. With an `error` schema on the queue or the job type it also has the
error itself:

```ts
class CardDeclinedError extends Schema.TaggedError<CardDeclinedError>()('CardDeclinedError', { code: Schema.String }) {}

const ChargeQueue = JobQueue.define({
  name: 'charge',
  payload: Charge,
  error: CardDeclinedError, // a Schema.Union for several
  retryable: () => false, // asked about each failure that fits the schema; without it they are all retried
});

const job = yield* ChargeQueue.getJob(id); // job.error: CardDeclinedError | undefined
```

- The handler may still fail with anything. A failure that does not fit the schema leaves `error` undefined and is
  retried like any other.
- Of an `UnrecoverableError`, the `cause` is stored if it fits: `new UnrecoverableError({ message, cause: declined })`.
- `error` is that of the last attempt, and is gone once the job is retried by hand. An error stored under an older schema
  that no longer fits reads as undefined.
- In a [flow](#flows-a-job-that-waits-for-other-jobs), `getChildren` gives the parent its failed children's errors.
  [`awaitResult`](#wait-for-the-result) fails with them.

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

### Custom retry delays

A job's `backoff` is `fixed` or `exponential`, which doubles. For any other curve, give the worker a function:

```ts
JobWorker.layer(EmailQueue, handler, {
  // `attempt` is the one that failed, from 1. Here: 4 s, 16 s, 64 s, ...
  backoff: ({ attempt }, error) => (error instanceof MailboxFullError ? '1 hour' : 1_000 * 4 ** attempt),
});
```

Return `undefined` to use the job's own `backoff`. That is also what happens, with an error logged, if the function
throws or returns an invalid delay. It is only asked about attempts that will be retried, so not after the last one, nor
for `UnrecoverableError`, `RetryLaterError`, `RateLimitedError` or `WaitForChildrenError`. With sandboxed handlers `error` is a `SandboxError`,
unless it fits the queue's `error` schema: other errors stay in their thread, and `error.thrown` describes them.

## Several job types in one queue

A queue normally holds one kind of job. When many kinds should share workers, one concurrency limit and one priority
order, define each as a `JobType` and put them in a group:

```ts
import { JobQueue, JobType, JobWorker } from 'effect-queue';

const LeadProcess = JobType.define({
  name: 'lead-process',
  payload: Schema.Struct({ leadId: Schema.Number }),
  defaults: { attempts: 4, priority: 100 },
});
const ClickCheck = JobType.define({ name: 'click-check', payload: Schema.Struct({ clickId: Schema.String }) });

const Work = JobQueue.group({ name: 'work', jobs: [LeadProcess, ClickCheck], defaults: { priority: 500 } });

yield* Work.dispatch(LeadProcess, { leadId: 1 }, { jobId: 'lead-1' });

const Worker = JobWorker.layerGroup(
  Work,
  {
    'lead-process': { handler: processLead, backoff: ({ attempt }) => 5_000 * 3 ** attempt },
    'click-check': { handler: ({ payload }) => checkClick(payload.clickId) },
  },
  { concurrency: 6 },
);
```

- Every type needs a handler: a missing or misspelled one is a type error, and a `RangeError` before the worker starts.
- Options come from the dispatch, then the type's `defaults`, then the group's.
- A type can have its own `error`, `retryable`, `idempotencyKey` and `maxPayloadBytes`, as a queue can. `maxPayloadBytes`
  can also be set for the whole group.
- `getJob` and `getJobs` return jobs with a `name` that narrows `payload`, `result` and `error`. Counts, pausing, removing and
  events work on the whole group.
- `Work.producer(LeadProcess)` dispatches one type only. Pass it to `JobScheduler` to schedule that type.
- Metrics carry the type's name as `job`, except the counts of stalled jobs and of jobs cancelled before they ran; logs carry it as `jobName` and spans as `effect_queue.job.name`.
- A worker puts back a job whose type it does not know for 5 seconds, without counting an attempt, and logs a warning.
  So during a rolling deploy an old worker does not fail a new type's jobs. A type that no worker handles any more is
  put back until its jobs are removed. `getJob` fails on such a job, and `getJobs` lists it as
  [unreadable](#inspect-and-control).
- With `indexName: true` a group's jobs can be [searched](#metadata-and-search) by the name of their type. A `JobType` can
  have a `metadata` function like a queue's, and the group has the `index`.
- The name is stored inside the job's payload, so a group and a plain queue cannot share a queue name.
- To run the handlers in threads or processes, see [sandboxed groups](#a-group-in-a-sandbox).

## Flows: a job that waits for other jobs

`JobFlow` dispatches a job together with the jobs it waits for, on any queues, in one atomic step:

```ts
import { JobFlow } from 'effect-queue';

yield* JobFlow.dispatch(
  JobFlow.job(
    ReportQueue,
    { month: '2026-12' },
    {
      options: { jobId: 'report:2026-12' }, // any dispatch option except deduplication
      children: [
        JobFlow.job(ExportQueue, { table: 'orders' }),
        JobFlow.job(ExportQueue, { table: 'refunds' }, { onFailure: 'ignore' }),
      ],
    },
  ),
);

const handleReport = (job: JobContext<Report>) =>
  Effect.gen(function* () {
    const exports = yield* JobFlow.getChildren(ReportQueue, job.id, ExportQueue);
    // [{ id, state: 'completed', result }, { id, state: 'failed', failedReason, error }], in the order of `children`
  });
```

- The parent is in the state `waiting-children` until every child has finished. Then its own `delay` starts, or it is put
  in line. Children can have children of their own. For a job type of a group, use `Work.producer(LeadProcess)`.
- **When a child fails for good**, its parent fails at once, without running, and so does the parent's parent. The other
  children carry on. A child that is [cancelled](#cancel), or removed before it finished, counts as failed. `onFailure` on
  a child says otherwise:

  | `onFailure`      | when the child fails for good                                                                   |
  | ---------------- | ----------------------------------------------------------------------------------------------- |
  | `fail` (default) | the parent fails at once. If it runs just then, it fails when it next waits for children        |
  | `ignore`         | the parent runs once every child has finished, and finds the failure among them                 |
  | `continue`       | the parent runs at once, while its other children go on                                         |
  | `remove`         | the parent forgets the child: it runs once the others have finished, and does not find this one |

- **To retry a flow, retry the child that failed** (`ExportQueue.retryJob(id)`): the parents that failed because of it wait
  again. `retryJob` on such a parent answers `'failed-by-child'`.
- A completed child can be retried too. A parent that still waits, or has finished, gets the new outcome in place of the
  old one. A parent that is in line or runs keeps the result it was given.
- The children's results are stored with the parent, so they are there even if the children themselves are deleted.
- Dispatching a flow whose root id exists is a no-op with `isDuplicate: true`. If only a child's id exists, nothing is
  added and the dispatch fails with `InvalidJobOptionsError`.
- `JobFlow.dispatchMany(flows)` adds many flows in one step, or none of them if one conflicts like that.
- Removing a parent does not remove its children, unless you say `remove(id, { children: true })`. That removes nothing if
  one of them is running. `cancel(id, { children: true })` stops a whole flow, running or not.

### Add children from a handler

A handler that only knows at runtime what has to be done adds the children itself:

```ts
const handleOrder = (job: JobContext<Order>) =>
  Effect.gen(function* () {
    const [stock, price] = yield* JobFlow.runChildren(job, 'check', [
      JobFlow.job(StockQueue, { sku: job.payload.sku }),
      JobFlow.job(PriceQueue, { sku: job.payload.sku }),
    ]);
    const labels = yield* JobFlow.runChildren(
      job,
      'ship',
      stock.parcels.map((parcel) => JobFlow.job(LabelQueue, { parcel, price })),
    );
    return { labels };
  });
```

- **`runChildren` waits by ending the run.** The first time it fails the handler with `WaitForChildrenError`. The worker then
  adds the children and puts the job aside, in one atomic step. While it waits the job takes no slot, so a queue with
  `concurrency: 1` can run a parent and its children. Once they are done the handler runs again **from its start**, and
  the call returns their results.
- So what comes before a call runs again: keep it short and safe to repeat, or make it a child of its own. And do not
  catch `WaitForChildrenError` where the handler catches errors.
- **The key names the wait.** It tells which children were added already, so a retry, a crash or `retryJob` adds none twice.
  Give each call of a handler its own, and the same children in every run. `job.record.waits` lists the waits so far.
- A wait does not count as an attempt, nor for the worker's `maxAttemptsStarted`.
- The results are typed by position. If a child has none, because its failure was ignored or it was removed, the call fails
  with `JobFlow.ChildResultMissingError`. `{ mode: 'outcomes' }` returns how each child ended instead.
- For thousands of children use `{ mode: 'discard' }`, which returns nothing, and `JobFlow.streamChildren` to read them.
- `JobFlow.waitForChildren(job, key)` waits without adding any. A parent that runs because a child with
  `onFailure: 'continue'` failed can wait for the others with it.
- If the id of a child exists already, no child is added and the attempt fails. A deduplication key is refused.
- With `JobWorker.take`, pass the error to `lease.fail(error)`.

For timers, signals, or steps too costly to run again, use a [workflow](#workflows).

### Read and change a flow

```ts
yield* JobFlow.getFlow(ReportQueue, id, { depth: 3, maxChildren: 50 }); // Option of { id, queue, job, outcome, counts, children }
yield* JobFlow.getChildrenPage(ReportQueue, id, ExportQueue, { limit: 100 }); // { children, next, counts }
JobFlow.streamChildren(ReportQueue, id, ExportQueue); // a Stream of all of them
yield* JobFlow.detach(ExportQueue, childId); // 'detached' | 'no-parent' | 'not-found'
yield* JobFlow.removeUnprocessedChildren(ReportQueue, id); // how many were removed
```

- `getFlow` reads at most 10 levels, 20 children per job and 1,000 jobs unless you say otherwise. `counts` tells how many
  children a job really has.
- A detached child goes on as a job of its own. Its parent forgets it, and runs if it waited for nothing else.
- `removeUnprocessedChildren` leaves the children alone that run, have finished, or have a running job below them.
- **Size.** What a child costs as it ends does not depend on how many siblings it has. On Redis, `cancel` and `remove` with
  `children: true` are one script each: 10,000 children stop the server for 0.15 to 0.3 seconds.
- Upgrade every process before you use `runChildren`, `detach` or the policies `continue` and `remove`: an older worker treats
  these two as `ignore`.

## Several stores

A program can keep some queues in another store than the rest: orders in Postgres, where they are dispatched in the
transaction that makes them, and emails in Redis. Name the other store, and bind queues to it:

```ts
import { QueueStore } from 'effect-queue';

const Emails = QueueStore.named('emails');

const OrderQueue = JobQueue.define({ name: 'order-ship', payload: Order }); // in the default store
const EmailQueue = JobQueue.define({ name: 'email-send', payload: Email, store: Emails });

program.pipe(
  Effect.provide(PostgresBackend.layer()), // the default store
  Effect.provide(QueueStore.layer(Emails, RedisBackend.layer())),
);
```

- Whatever uses `EmailQueue`, a dispatch as much as a worker, requires `Emails` where it otherwise requires `QueueBackend`.
  So a missing layer is a type error, and a program with one store has nothing to do with any of this.
- `JobQueue.group` takes a `store` too. Schedules, flows, leases and sandboxes go by the store of their queue.
- A store is known by its name: call it the same in every program that uses it.
- A handler that is typed on its own names the store of its job, for `runChildren`:
  `(job: JobContext<Email, typeof Emails.Identifier>) => …`.
- `QueueWorkflowEngine` uses the default store. So does `QueueMonitor`, unless you provide it
  another: `QueueMonitor.overviews().pipe(Effect.provideServiceEffect(QueueBackend, Emails))`.
- A [flow](#flows-a-job-that-waits-for-other-jobs) can have its jobs in several stores, with a `StoreLink`.

### Flows over several stores

A job can wait for jobs in another store. The types then ask for a `StoreLink` between the two:

```ts
import { JobFlow, QueueBackend, StoreLink } from 'effect-queue';

const placeOrder = JobFlow.dispatch(
  JobFlow.job(OrderQueue, order, { children: [JobFlow.job(EmailQueue, email)] }), // EmailQueue is in Emails
);

const Link = StoreLink.layer([QueueBackend, Emails]);

placeOrder.pipe(Effect.provide(Link), Effect.provide(PostgresBackend.layer()), Effect.provide(EmailStore));
```

- **The dispatch stays one atomic step, in the store of the root**, and on Postgres a part of your transaction. That step also
  stores what the other store is to know. `StoreLink.layer` takes it there and brings the outcomes back.
- `StoreLink.layer` does that for all programs, so one that runs is enough and any number may. They need no leader. A program that only
  dispatches, and may not even reach the other store, takes `StoreLink.layerDispatchOnly([QueueBackend, Emails])`.
- **A child is added once and its outcome counts once**, whatever crashes, is cut off or stops for an hour. A parent never runs before
  its children are done.
- **How late.** Usually 2 to 12 ms each way. After a crash of the program at the worst moment, about a minute. A store that is down
  holds up only the flows that need it, and they go on within 15 seconds of its return.
- `runChildren`, all of `onFailure`, `getChildren`, `getFlow`, `retryJob` on the child, and `cancel` with `children: true` work as
  in one store, a moment later. `getFlow` goes on into the other stores with `StoreLink.layer`.

What is different:

- If the id of a child exists in the other store, the dispatch cannot know. The child then counts as failed, as its `onFailure` says,
  and the job that has the id is left alone.
- A child that was sent counts as one that runs, because its parent's store cannot know better: `removeUnprocessedChildren` leaves it, and
  `remove(id, { children: true })` removes nothing. Cancel the flow first.
- A child that is retried reports again for up to seven days after it failed. Its failed parent goes on when it has completed, and
  not already when it is retried.
- `job.record.parent` of such a child is a job of the link's own, on a queue that begins with `~for/`. The children that are on their
  way are on `~to/<store>` in the store of the parents: `QueueMonitor` shows how many.
- **Give each store one name in every program that shares it.** The link finds its work by the names.
- If a store loses its data, the children there that had not ended are added again. A `MemoryBackend` loses it with every restart, so link
  one only in a program of which one copy runs.
- Upgrade every process first. An older one that cancels a flow does not cancel the children in other stores.
- `JobFlow.dispatchMany` takes only roots in one store. A `JobStep` of a workflow has to be in the default store.
- On Redis the link keeps two connections open to each store for each other store.

## Sandboxed handlers

Run handlers in worker threads or child processes, for CPU-heavy or crash-prone work. The handler code is unchanged.

```ts
// email-sandbox.entry.ts: the sandbox's entry file
import { BunRuntime, BunWorkerRunner } from '@effect/platform-bun';
import { Layer } from 'effect';
import { Sandbox } from 'effect-queue/sandbox';
import { EmailQueue, sendEmail } from './email.queue.ts'; // sendEmail is the handler, a function of the job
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

`size` is the most threads there are, each with one job at a time, and the worker's `concurrency` unless you set another. The
options are those of the worker and:

| Option               | Default  | Meaning                                                                                                     |
| -------------------- | -------- | ----------------------------------------------------------------------------------------------------------- |
| `minSize`            | 1        | threads to start with and to keep. The others start when jobs need them                                     |
| `idleTimeout`        | 1 minute | how long a thread over `minSize` is kept without a job                                                      |
| `killAfter`          | 5 s      | how long an interrupted handler may take to end before its thread is killed and replaced                    |
| `startTimeout`       | 30 s     | how long an entry file may take until it calls `serve`                                                      |
| `maxJobsPerThread`   | no limit | replaces a thread after so many jobs                                                                        |
| `maxMemoryPerThread` | no limit | replaces a thread that uses more bytes than this after a job: the heap of a thread, all memory of a process |

What a handler can do inline it can do in the sandbox:

- progress, log lines, `captureLogs`, `RetryLaterError`, `RateLimitedError`, `UnrecoverableError`, `JobFlow.runChildren` and failures
  that fit the `error` schema cross the boundary, and so do the tag, stack and causes of any error, for `getAttempts`.
  `updateProgress` returns once the progress is stored, and fails if it is not. The trace goes on in the thread;
- `runChildren` reads the results of the children from the store, so the thread needs a `QueueBackend` layer of its own. With
  `{ mode: 'discard' }` it needs none. For children in another store give it `StoreLink.layerDispatchOnly`;
- what the `error` schema does not have fails as a `SandboxError`, whose `thrown` says what it was. `backoff` gets that too;
- `cancel`, `timeout`, a lost lock and a shutdown interrupt the handler. It runs its finalizers and keeps its thread. If it has
  not ended after `killAfter`, because it never yields for example, the thread is killed. The job is settled only once the
  handler has ended. A timeout counts from when a thread takes the job.

What goes wrong costs only the job that ran on the thread:

- a crash (an uncaught exception, `process.exit`, running out of memory, a signal) fails the attempt with a `SandboxError` whose
  `reason` is `crashed`, such as `sandbox thread failed: exited with code: 1: Error: …`, and the thread is replaced;
- if the first thread does not start, because of a wrong path or an exception at import, the layer fails with what was wrong. If
  a later one does not, it is tried again after a pause that grows from 0.1 to 30 seconds. Jobs run on the threads that are left.
  If there are none, jobs are put back for a while, which does not count as an attempt;
- a worker that is killed leaves no process behind: a sandbox process ends with it, within 3 seconds even if its handler never
  yields. `SIGINT` and `SIGTERM`, which a terminal sends to the whole process group, are left to the worker, so that running
  jobs can end.

To stop a job that uses too much memory, set a limit where the thread is made. Bun has none for threads:

```ts
NodeWorker.layer(() => new WorkerThreads.Worker(url, { resourceLimits: { maxOldGenerationSizeMb: 256 } }));
NodeWorker.layer(() => ChildProcess.fork(path, { execArgv: ['--max-old-space-size=256'] }));
```

A sandbox adds some 15 to 30 µs to a job, most of it the time that a thread takes to wake up. A thread costs less than a process, but only a process survives a crash in native code and
can be ended in it.

`Sandbox.make` returns the handle of the worker, like `JobWorker.make`. Both it and `Sandbox.handler`, the handler alone for
`JobWorker.take` or a worker of your own, take their threads from `Sandbox.layerPool({ size })`, which several workers can share.
Its service `Sandbox.SandboxPool` has a `state`: how many threads there are, how many are busy, and how many jobs wait.

### A group in a sandbox

`serveGroup` and `layerGroup` (or `makeGroup`) do the same for a [group](#several-job-types-in-one-queue):

```ts
// mail-sandbox.entry.ts
Sandbox.serveGroup(MailQueue, { sendEmail: { handler: sendEmail }, sendDigest: { handler: sendDigest } });

// main.ts
Sandbox.layerGroup(MailQueue, { size: 4, backoff: { sendEmail: (job, error) => '1 minute' } });
```

`backoff` runs in the worker, so it is given there. To run only some of the types in the sandbox, mix its handlers with others,
inside `Effect.gen`:

```ts
const sandboxed = yield* Sandbox.handlerGroup(MailQueue);
yield* JobWorker.makeGroup(MailQueue, { ...sandboxed, sendEmail: { handler: sendEmail } });
```

## Inspect and control

```ts
yield* EmailQueue.getJob(id); // Option<Job>: decoded payload and result, state, attempts, timestamps, progress
yield* EmailQueue.getJobs(JobState.FAILED, { offset: 0, limit: 50, order: 'asc' }); // { jobs, unreadable }
yield* EmailQueue.search({ state: JobState.FAILED, createdAfter: yesterday }); // see "Metadata and search"
yield* EmailQueue.getCounts(); // { waiting, delayed, active, completed, failed, cancelled, 'waiting-children' }
yield* EmailQueue.getOverview(); // the counts, settings and longest wait in one read: see "Observability"
yield* EmailQueue.getWorkers(); // the workers that are alive, in every process
yield* EmailQueue.getCountsByPriority(); // of the waiting jobs, the first to run first: [{ priority, count }]
yield* EmailQueue.cancel(id, { reason: 'unsubscribed' }); // stops a job in any state: see below
yield* EmailQueue.getAttempts(id); // each run that went wrong, with its error and stack: see below
yield* EmailQueue.getLogs(id, { offset: 0, limit: 100 }); // what the handler logged: see below
yield* EmailQueue.pause(); // and resume(), isPaused()
yield* EmailQueue.setLimits({ concurrency: 50 }); // on all workers together: see below
yield* EmailQueue.events().pipe(Stream.runForEach(Effect.log)); // added, active, progress, completed, failed, ...
```

- A stored job can stop matching its schemas: its payload schema changed, or its job type left the group. `getJobs`
  returns such jobs in `unreadable`, each with its stored `record` (`data` is the raw payload) and the `error`. They
  count for `offset` and `limit`. `getJob` fails with that `SchemaError`.
- `getJobs` order: waiting (and waiting-children) in the order jobs will be claimed, delayed by due time, active by
  claim time (oldest first), completed, failed and cancelled newest first. Every backend returns the same order, except
  that Redis lists delayed jobs by id once thousands of them are due at the same millisecond. With
  `order: 'asc'` the first to run, to be claimed or to finish is at the top, and `'desc'` is the reverse.
- `failedReason` is the reason of the job's latest failed or released attempt. It stays on a job that later completes,
  so a completed job with `attemptsMade` above 1 still shows what its retries were for. It is the error's name and
  message, or its name, fields and cause if the message is empty, as in many tagged errors.
- `publishEvent(detail, { jobId })` adds an event of your own to the stream, of the type `custom`. `detail` is any text, such as
  JSON. Events are kept like the others: the store drops the oldest ones.
- An `events()` stream that loses its connection logs the error, reconnects and resumes after the last event it
  delivered, so nothing is skipped or repeated. It fails only if the store cannot be reached when it starts, or for an
  `after` that is not an event id.

### Change, retry and remove jobs

| One job                      | Does                                                | Answers                                                 |
| ---------------------------- | --------------------------------------------------- | ------------------------------------------------------- |
| `promote(id)`                | puts a delayed job in line now                      | `promoted`, `not-delayed`, `not-found`                  |
| `changeDelay(id, '1 hour')`  | makes a job due that long from now, or now with `0` | `changed`, `active`, `finished`, `not-found`            |
| `changePriority(id, 5)`      | moves a job in line                                 | the same                                                |
| `updatePayload(id, payload)` | replaces the payload, also of a finished job        | `changed`, `active`, `not-found`                        |
| `retryJob(id)`               | runs a completed, failed or cancelled job again     | `retried`, `unfinished`, `failed-by-child`, `not-found` |
| `remove(id, { children })`   | deletes a job, and frees its deduplication key      | `removed`, `active`, `not-found`                        |

| Many jobs                            | Does                                                                                       |
| ------------------------------------ | ------------------------------------------------------------------------------------------ |
| `promoteAll()`                       | promotes every delayed job                                                                 |
| `retryJobs({ state, limit })`        | retries the jobs in a final state, or the first `limit` of them to have ended              |
| `removeMany(ids)`                    | as `remove`, with an answer for each id                                                    |
| `drain({ delayed })`                 | removes every waiting job, and with `delayed: true` every delayed one                      |
| `clean({ state, olderThan, limit })` | removes jobs that ended that long ago, or in a state that is not final, were dispatched so |
| `trimEvents(count)`                  | deletes the events but the last `count`                                                    |

- **A running job is not changed.** Its handler already has its payload. If a worker claims the job at the same moment, one
  of the two comes first: the run has the new payload, or the answer is `active`. Use `cancel` to stop it.
- A retried job starts over: no attempts, no result. Its history and log stay. Fix the payload of a failed job with `updatePayload`, then retry it.
  On a group that is `updatePayload(type, id, payload)`. The job keeps its id, also one from an
  `idempotencyKey`. `search` finds it by the new payload: the fields that the definition's `metadata` gives are replaced,
  and other metadata stays.
- The operations for many jobs return how many they changed. They go through the queue in short batches, so workers
  and dispatches carry on, and they deal with the jobs that were there when they began, each of them once: a job that
  fails again while `retryJobs` runs is not retried twice, and one that is dispatched while `drain` runs stays. If one is
  interrupted, call it again for the rest.
- `drain` also removes the parents that it puts in line by removing their children, and what `keep-last` had put aside for
  the jobs it removes. It leaves running and finished jobs, and parents that wait for a child elsewhere.
- `clean` deletes finished jobs as their retention would: without an event, and the key of a `throttle` is held to its end.
  Every other removal emits `removed`.

### Cancel

```ts
const result = yield* ReportQueue.cancel(id, { reason: 'report was deleted' });
// 'cancelled': it was not running, and will not
// 'requested': it is running; its handler is interrupted within about a second
// 'finished' or 'not-found': nothing changed
```

- **A cancelled job is in the state `cancelled` and never runs again.** The reason is its `failedReason`. It counts no
  attempt, and is not passed to `ErrorReporter`.
- **`requested` is a promise.** The request is stored with the job, so the job ends as cancelled even if the handler
  finishes first, fails, times out, or its worker shuts down. If the worker is gone, the stalled sweep cancels the job. A
  handler cleans up with Effect's finalizers, and the job ends once they have run.
- Its deduplication key is freed as when it fails. A `keep-last` dispatch that was waiting for it runs next.
- In a flow it counts as a failed child, with the reason `cancelled: report was deleted`. `cancel(id, { children: true })`
  also cancels every unfinished job below it, on any queue, in one atomic step.
- `cancelByDeduplication(key, { reason })` cancels the job that holds a key.
- `removeOnCancel` says how long cancelled jobs are kept, like `removeOnFail`, which applies without it. A kept job still
  holds its id: a dispatch with the same `jobId` stays a no-op until it is removed.
- **Upgrade every worker before you use it.** A worker of a version without `cancel` does not see a request: it completes or
  retries a job that is to be cancelled.

### Limits

A worker's `concurrency` is its own, and its `limiter` is fixed in its code. The limits of a queue are stored with it, hold
on all workers together, and can be changed while they run:

```ts
yield* EmailQueue.setLimits({ concurrency: 50, rate: { max: 100, duration: '1 second' } });
yield* EmailQueue.getLimits(); // { concurrency: 50, rate: { max: 100, duration: 1000 } }
yield* EmailQueue.setLimits({}); // no limits

yield* EmailQueue.rateLimit('30 seconds'); // no worker starts a job for that long
yield* EmailQueue.getRateLimitDelay(); // milliseconds until one may start: 0 if now
yield* EmailQueue.clearRateLimit(); // go on now
```

A handler that is told to slow down stops the queue in the same step that puts its job back:

```ts
if (response.status === 429) {
  return yield* new RateLimitedError({ delay: retryAfter, reason: 'status 429' });
}
```

- `concurrency` is the most jobs that are `active` at once. The jobs of a worker that crashed count until the stalled
  sweep recovers them.
- `rate` lets `max` jobs start in each window of `duration`. A window begins with the first job after the last window. So
  around the end of one, up to twice `max` can start in a short time.
- Every limit that applies has to have room: these two, a stop by `rateLimit`, and the worker's `concurrency` and
  `limiter`. A refused claim uses up none of them.
- `setLimits` replaces all limits of the queue. Jobs that run already go on, and count. Waiting workers notice a change at once, or
  within about 100 ms if a rate limit held them.
- A second stop can make the first one longer, not shorter. `clearRateLimit` ends a stop and also starts a new window of
  the queue's `rate`. It leaves the workers' `limiter` alone.
- A release by `RateLimitedError` counts for `attemptsStarted` and not for `attempts`, so a job can be released any number
  of times. Use `RetryLaterError` when only this job has to wait.
- **Upgrade every worker before you use them.** A worker of an earlier version does not know the limits and claims past them.

### Lanes: fair shares for tenants

Without lanes a queue is one line, so a tenant that adds 100,000 jobs holds up everybody after it. Give each job a `lane`,
and the workers serve the lanes in turn:

```ts
const ReportQueue = JobQueue.define({
  name: 'report-render',
  payload: Schema.Struct({ tenantId: Schema.String, reportId: Schema.String }),
  lane: ({ tenantId }) => tenantId, // of every job, also those of schedules and flows
});

yield* ReportQueue.dispatch(report, { lane: 'big-tenant' }); // or for one job; it wins over the definition's
```

**Once a lane has a job that may run, no other lane is served twice before it is served.** So with 100 busy tenants, a new
one waits for at most 100 jobs to start, however many are waiting.

A lane is any string of 1 to 512 characters without a NUL character: a tenant, an account, a host. Nobody has to create or delete one. It
is not the job's type, which says how to run it, nor a [deduplication key](#deduplication), which drops jobs.

Each lane can have a concurrency and a rate of its own, next to those of the queue:

```ts
yield* ReportQueue.setLimits({
  concurrency: 50, // of the queue
  perLane: { concurrency: 5, rate: { max: 100, duration: '1 minute' } }, // of each lane
});
yield* ReportQueue.setLimits({ concurrency: 20 }, { lane: 'big-tenant' }); // of this one, in place of `perLane`
yield* ReportQueue.setLimits(undefined, { lane: 'big-tenant' }); // `perLane` holds again

yield* ReportQueue.pause({ lane: 'big-tenant' }); // until resume({ lane: 'big-tenant' })
yield* ReportQueue.rateLimit('30 seconds', { lane: 'big-tenant' });
yield* ReportQueue.clearRateLimit({ lane: 'big-tenant' });

yield* ReportQueue.getLane('big-tenant');
// { lane, waiting: 1200, active: 5, isPaused: false, limits: undefined, rateLimitDelay: 0 }
const { lanes, next } = yield* ReportQueue.listLanes({ limit: 100 }); // those with waiting jobs, by name
yield* ReportQueue.listLanes({ after: next }); // the next page
```

A handler that is told to slow down for one tenant stops only the lane of its job:

```ts
return yield* new RateLimitedError({ delay: retryAfter, scope: 'lane' }); // a job without a lane waits by itself
```

- **Inside a lane** `priority`, `lifo` and age count as in a queue without lanes. **Between lanes they do not**: an urgent job of one
  tenant does not go before the turn of another.
- **Jobs without a lane** are one more lane together. `perLane` does not hold for it, and it cannot be paused or limited by itself.
- A delayed or retried job is in no lane until it is due. A flow's parent joins its lane when its children are done. A lane that had no
  job to run joins behind all others when it gets one, or when its limit, stop or pause is over.
- **A lane that is at its limit costs nothing** until it has room again: it is not looked at by a claim, and holds up no other lane.
- `setLimits` for a lane replaces both of its limits. `{}` is no limit at all for it, whatever `perLane` says. A longer `duration` holds from
  a lane's next window on.
- Limits and pauses of a lane stay until they are taken back, also while it has no jobs. Of any other lane nothing stays stored once its last
  job has ended and its rate's window is over.
- Lanes share what the workers can do, and `concurrency` of the queue and of the workers comes on top. A lane does not get slots that long jobs
  of other lanes hold, so use `perLane` if one tenant could fill them all.
- **Upgrade every process before you use lanes.** A worker of an earlier version does not find jobs with a lane, or takes them past
  their limits. Queues without lanes are not affected.
- A claim costs more once a queue has lanes, whatever their number: see the notes on [Redis](#redis-notes) and
  [Postgres](#postgres-notes).

### Metadata and search

```ts
const ReportQueue = JobQueue.define({
  name: 'report-render',
  payload: Schema.Struct({ tenantId: Schema.String, reportId: Schema.String }),
  metadata: ({ tenantId }) => ({ tenant: tenantId }), // optional: metadata of every job, from its payload
  index: ['tenant'], // the fields that `search` can find jobs by
});

yield* ReportQueue.dispatch({ tenantId: 'acme', reportId: 'r1' }, { metadata: { source: 'import' } }); // added to it

const page = yield* ReportQueue.search({ metadata: { tenant: 'acme' }, state: JobState.FAILED, limit: 50 });
page.jobs; // and page.unreadable, as for getJobs
if (page.next !== undefined) {
  yield* ReportQueue.search({ metadata: { tenant: 'acme' }, state: JobState.FAILED, limit: 50, cursor: page.next });
}

const Work = JobQueue.group({ name: 'work', jobs: [LeadProcess, ClickCheck], index: ['tenant'], indexName: true });
yield* Work.search({ name: 'lead-process', metadata: { tenant: 'acme' } });
```

- **Metadata** is up to 32 string values of up to 512 characters. A field name is 1 to 64 letters, digits, `_`, `.` and
  `-`. It is on every job that is read, and a handler has it as `job.record.metadata`. The dispatch's fields win over the
  definition's, and a field that is `undefined` is left out. A `debounce` dispatch replaces it with the payload.
- **A search takes a `state`, a `name` or indexed metadata**, at least one of them, and `createdAfter` (inclusive) and
  `createdBefore` (exclusive). Everything given has to match, and values match exactly. A field that is not in the `index`
  is a type error, and an `InvalidSearchError` where TypeScript cannot see it.
- **Order.** By `name` or `metadata`, jobs come in the order of their creation, newest first unless `order` is `asc`. By
  `state` alone, they come in the order of `getJobs`.
- **Pages.** A job that matches the whole time is on exactly one page, whatever is added, finishes or is removed
  meanwhile. One that changes state between pages while you search by state alone may move past you. One call looks at up
  to 1,000 jobs, so a page can be short, or even empty, and still have a `next`: go on until it is `undefined`.
- **What it costs.** Without metadata, nothing. For each indexed field that a job has, measured with 50,000 jobs and
  values of about 10 characters:

  |          | Memory or disk per job                    | Work per job                                                    |
  | -------- | ----------------------------------------- | --------------------------------------------------------------- |
  | Redis    | 120 to 170 bytes, and 40 for the metadata | 1 command to add it, 1 to delete it, and 1 more for all of them |
  | Postgres | 210 to 250 bytes, and 30 for the metadata | 1 row in `eq_index`, in the statement that adds or deletes it   |

  Claims, retries and completions that keep the job do not touch the index. `indexName` costs as much as one more field.

- **Only jobs that are dispatched with an `index` are in it.** Adding a field does not find older jobs by it, and
  removing one makes searches by it fail.
- **Upgrade every worker before you index a queue.** An older worker deletes jobs without their index entries. A search
  never returns those. Redis drops them when a search comes across them; Postgres keeps their rows until `obliterate`.

### Attempts

```ts
yield* EmailQueue.getAttempts(id);
// [{ number: 1, outcome: 'retried', startedAt, endedAt, worker: '0Vf9…', count: 1,
//    error: { tag: 'MailError', message: 'refused', stack: 'at send (email.queue.ts:12:9)\nat send-mail (…)', cause: {…} } }]
```

- **Every run that did not complete is recorded**, in the same atomic step that ends it: `retried` and `failed` (also by a
  `timeout`, with the tag `JobTimeoutError`), `released` (`RetryLaterError`, `RateLimitedError`, a shutdown), `stalled` and `cancelled`. A job
  that completes the first time stores nothing. The option `recordAttempts: 'all'` also records completed runs, and
  the `suspended` ones that ended in a wait for children, and `'none'` records nothing.
- `number` counts the job's runs from 1, and goes on after `retryJob`. Something that ends a job while it is not running
  (`cancel`, a failed child) is not a run, so it is not listed.
- The last 20 are kept. Runs that are released one after another are one entry with a `count`, so a job that is rate
  limited for a day still shows why it failed the day before.
- A `stalled` run has no `worker` and no `error`: nobody was there to say.
- `stack` has the frames of your own code, without Effect's, and then the spans that the error passed through. The error,
  with its causes, takes at most 8,000 bytes: 2,000 for a message and 4,000 for a stack. What is cut says so.
- **Only the tag, message, stack and causes of an error are stored**, not its other fields: an HTTP client's error may
  carry a request with its credentials. An error without a message is described by its fields, with `Redacted` ones
  redacted. A secret that you put in a message is stored.

### Logs

```ts
const handler = ({ log, payload }) =>
  Effect.gen(function* () {
    yield* log(`sending to ${payload.to}`);
    // ...
  });

yield* EmailQueue.getLogs(id); // { lines: [{ text, at, attempt }], total: 1, dropped: 0 }
yield* EmailQueue.clearLogs(id);
```

- `log` returns at once and never fails. Lines go to the store in the background, as many together as there are, so
  thousands of lines take a few calls. The job is settled after its last line is stored, also when the handler fails, times
  out or is interrupted. If the store does not take them, the job is settled without them, with a warning.
  Fork with `Effect.forkChild` and join: what a fiber logs that outlives its handler may not be stored.
- With the worker option `captureLogs: true`, what the handler logs with `Effect.log` goes to the job's log as well.
- `keepLogs` (a job option, 1,000 by default) is how many lines are kept: the last ones. `dropped` counts the others. A line
  is cut at 4,000 bytes. `keepLogs: 0` keeps no log.
- A handler that lost its lock cannot write to the log any more. If the store's answer is lost, its lines can be there twice.
- Attempts and logs are deleted with their job. **Upgrade every worker before you use them on Redis**: a worker of a version
  without them removes a job but not its history, which then stays, and a job with the same id would go on with it.

## Schedule recurring jobs

A schedule is stored in the queue, and the workers of the queue run it. No other process has to be alive for that.

```ts
import { JobScheduler } from 'effect-queue';

yield* JobScheduler.upsert(ReportQueue, {
  id: 'nightly-report',
  cron: '0 3 * * *', // 5 fields, or 6 with seconds
  timeZone: 'Europe/Berlin', // optional; defaults to UTC
  payload: { kind: 'daily' },
  options: { attempts: 5 }, // optional, any dispatch option except jobId, delay and at
});

// In the handler: when this run was due, however late it is.
const day = new Date(job.schedule?.dueAt ?? Date.now()).toISOString().slice(0, 10);
```

| Option             |                                                                             |
| ------------------ | --------------------------------------------------------------------------- |
| `cron`, `timeZone` | a cron expression, as a string                                              |
| `every`            | or an interval, counted from `startAt`, or from the Unix epoch without one  |
| `startAt`, `endAt` | not due before or after; a time that is one of them counts                  |
| `limit`            | how often it runs in all                                                    |
| `immediately`      | run once as soon as it is created, and then at its due times                |
| `maxLateness`      | leave a run out that would be later than this; by default it is made up for |

- **Each due time gives one job**, `<schedule id>:<due time in epoch ms>`, whatever crashes when, and also with
  `removeOnComplete: true`. The job is added and the next due time stored in one step, by whichever worker is first.
- **Runs that were missed** because no worker was there become one run, with the oldest due time that was missed.
- **`upsert` can be called on every start.** If nothing changed it does nothing (`'unchanged'`), so an interval keeps its
  phase. A new `cron` or `every` counts from now on, but a run that is due already still happens. A schedule that has
  ended stays ended, unless its new `endAt` or `limit` leaves it a run.
- **Paused queue or worker, rate limit, every worker busy:** schedules go on adding jobs, which wait. To keep only one, give the
  schedule `options: { deduplication: { id: 'nightly-report' } }`: a run then adds nothing while the last one is not
  finished.
- **How late:** a run is added a few milliseconds after it is due, by a worker that slept until then. Only a schedule
  that was just stored or changed can take longer, if every worker of the queue is busy with long jobs or over its rate
  limit: up to `blockTimeout` + 1 s (6 s by default).
- **The queue needs a worker**, which may be paused. `JobWorker.take` alone runs no schedules.
- **When the clocks change,** a daily time that is skipped runs an hour later by the clock (02:30 at 03:30), and one that
  comes twice runs the first time only. An expression for every hour of the day (`*/15 * * * *`) runs on through both.

```ts
yield* JobScheduler.get(ReportQueue, 'nightly-report'); // Option of { payload, timing, dueAt, runs, isPaused, ... }
yield* JobScheduler.list(ReportQueue, { limit: 100, after }); // { schedules, unreadable, next }
yield* JobScheduler.trigger(ReportQueue, 'nightly-report'); // a job now; the next run stays when it is
yield* JobScheduler.pause(ReportQueue, 'nightly-report'); // until it is resumed; an upsert does not
yield* JobScheduler.resume(ReportQueue, 'nightly-report'); // from the next due time on
yield* JobScheduler.remove(ReportQueue, 'nightly-report'); // jobs that it added stay
```

For a `JobQueue.group`, pass the group to all of these but `upsert`, which takes `Work.producer(ReportSend)`.

### Schedules declared in code

`sync` makes the stored schedules of a named group the ones that you pass. It adds, changes and removes in one step, so
one that you delete from the code is gone with the next deploy. Schedules outside the group are not touched.

```ts
yield* JobScheduler.sync(ReportQueue, 'app', [
  { id: 'nightly-report', cron: '0 3 * * *', payload: { kind: 'daily' } },
  { id: 'heartbeat', every: '30 seconds', payload: { kind: 'ping' } },
]);
```

On a `JobQueue.group` each one also has the `type` of its jobs. During a rolling deploy the process that calls `sync`
last wins, so an old one that restarts late puts its own schedules back. To rule that out, pass a number that grows with
every deploy: `{ version: BUILD_NUMBER }`. A lower one than the last does nothing and returns `isOutdated: true`.

### Without storing anything

`JobScheduler.layer` (or `run`) is a scheduler that lives in your process. Use it if the payload has to be computed for each
run, or if the schedule should end with the process. Otherwise use a stored schedule.

```ts
const NightlyReport = JobScheduler.layer(ReportQueue, {
  id: 'nightly-report',
  cron: '0 3 * * *',
  payload: (firesAt) => ({ day: firesAt.toISOString().slice(0, 10) }), // or a fixed payload
});
```

- It dispatches each run as a delayed job one fire time ahead, with the id `<scheduler id>:<fire time in epoch ms>`.
- Run it in as many processes as you like: dispatching an existing id is a no-op, so each run happens once. With
  `removeOnComplete: true` a run can repeat, if a scheduler starts within a round trip of it.
- Fire times that pass while no scheduler runs are skipped, not caught up.

## Observability

Everything goes through Effect's own tracer, metrics and error reporter, so install whichever exporter you use
(`effect/observability` has OTLP and Prometheus) and the queue shows up there.

**Tracing.** `dispatch` runs in a `send <queue>` span (kind `producer`), and the job stores it as a W3C `traceparent` if a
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

**Metrics** (`JobMetric`), each with a `queue` attribute:

| Metric                               | Type      | Attributes                                                                                                      |
| ------------------------------------ | --------- | --------------------------------------------------------------------------------------------------------------- |
| `effect_queue_jobs_dispatched_total` | counter   | duplicates are not counted                                                                                      |
| `effect_queue_jobs_settled_total`    | counter   | `outcome`: `completed`, `retried`, `released`, `suspended` (waits for children it added), `failed`, `cancelled` |
| `effect_queue_jobs_stalled_total`    | counter   | `outcome`: `requeued`, `failed`, `cancelled`                                                                    |
| `effect_queue_jobs_cancelled_total`  | counter   | jobs that `cancel` ended while they were not running                                                            |
| `effect_queue_job_duration_seconds`  | histogram | handler run time per attempt                                                                                    |
| `effect_queue_job_wait_seconds`      | histogram | time from a job becoming due to its first claim (queueing delay)                                                |

They count what this process did. For what happened to a queue as a whole, ask its store:

**Counts per minute.** The store can count the jobs that end, for a chart or an alert that needs no metrics server:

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

**A web page for all of this** is [`@effect-queue/dashboard`](../dashboard/README.md).

**Every queue at once.** `QueueMonitor` reads the queues of a store by name, without their definitions, for a dashboard or a
metrics endpoint:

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
- A queue that only processes from before this feature use is listed once a newer worker starts on it. On Redis the first
  `queues` ever also looks for older queues, with one `SCAN` of the database.
- On Postgres an overview counts the rows of the queue: about 25 to 100 ms for 300,000 stored jobs. On Redis it does not
  depend on how many there are.

**Prometheus.** `QueueMonitor.prometheus({ queues })` is the text for a scrape, to serve from a route of your own:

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

## Workflows

`QueueWorkflowEngine` runs Effect's own workflows (`effect/workflow`) on the queue: long-running, multi-step
processes that survive restarts, in the style of Temporal, with nothing to operate but the Redis or Postgres the
queue already uses. The `effect` package has two engines for these workflows: an in-memory one for tests, and
`ClusterWorkflowEngine`, which needs an `effect/cluster` deployment (runners, shards, SQL message storage). This is
another. A workflow does not know which engine runs it.

```ts
import { Effect, Layer, Schema } from 'effect';
import { QueueWorkflowEngine } from 'effect-queue/workflow';
import { Activity, DurableClock, DurableDeferred, Workflow } from 'effect/workflow';

const OrderWorkflow = Workflow.make('Order', {
  payload: { orderId: Schema.String, amount: Schema.Number },
  success: Schema.Struct({ trackingCode: Schema.String }),
  error: PaymentDeclined,
  idempotencyKey: ({ orderId }) => orderId, // the same order is the same execution
});
const Packed = DurableDeferred.make('packed', { success: Schema.Struct({ weightGrams: Schema.Number }) });

const OrderWorkflowLive = OrderWorkflow.toLayer(({ amount, orderId }) =>
  Effect.gen(function* () {
    // An activity runs once: on a replay it returns the result it stored.
    const chargeId = yield* Activity.make({
      name: 'charge',
      success: Schema.String,
      error: PaymentDeclined,
      execute: charge(orderId, amount),
    }).pipe(OrderWorkflow.withCompensation((charged) => refund(charged))); // if the order fails later

    yield* DurableClock.sleep({ name: 'cooling off', duration: '3 days' }); // a delayed job, not a sleeping fiber
    const { weightGrams } = yield* DurableDeferred.await(Packed); // until someone completes it

    const trackingCode = yield* Activity.make({
      name: 'ship',
      success: Schema.String,
      execute: ship(chargeId, weightGrams),
    });
    return { trackingCode };
  }),
);

// The engine, the workflows this process runs, and any backend.
const Workflows = OrderWorkflowLive.pipe(Layer.provideMerge(QueueWorkflowEngine.layer()), Layer.provide(Backend));
```

```ts
const { trackingCode } = yield* OrderWorkflow.execute({ orderId: 'o-1', amount: 120 }); // waits for the result
const executionId = yield* OrderWorkflow.execute({ orderId: 'o-2', amount: 80 }, { discard: true }); // returns at once

yield* OrderWorkflow.poll(executionId); // Option of Suspended or Complete
yield* OrderWorkflow.interrupt(executionId); // runs its compensations
yield* OrderWorkflow.resume(executionId);

// From anywhere that holds the token: a webhook, another service.
const token = DurableDeferred.tokenFromExecutionId(Packed, { workflow: OrderWorkflow, executionId });
yield* DurableDeferred.succeed(Packed, { token, value: { weightGrams: 450 } });
```

The rest of `effect/workflow` is used as documented there, and is covered by this repo's tests: `Activity.retry` and
`Activity.raceAll`, child workflows (calling another workflow's `execute` inside one), compensation,
`DurableDeferred.into` and `raceAll`, `DurableQueue`, `Workflow.SuspendOnFailure`, and `WorkflowProxy` (workflows
over RPC). `examples/order` is a complete program.

**How it runs**

- **A run is a job.** Starting or waking an execution adds a job to the engine's queue, and a `JobWorker` in a
  process that registered the workflow performs it. The workflow function runs from the top each time; activities
  that already finished return their stored result.
- **A suspended execution holds nothing.** Waiting on a timer, a deferred or a child ends the run, and the job with
  it. A timer is a delayed job. A million sleeping executions are a million rows or keys and no fibers. A sleep of 60
  seconds or less is not suspended: Effect runs it in memory, as an activity, so it keeps its run and starts again after
  a crash. Pass `inMemoryThreshold: 0` to `DurableClock.sleep` for a timer whatever the length.
- **State and wake-ups commit together.** An execution's payload, activity results, deferred results and latest
  result live in the backend's state store, and every write that needs a run is one atomic step with the job that
  performs it (a Lua script, a Postgres transaction). A crash cannot leave a completed deferred with no wake-up.
- **A stopped or crashed process loses nothing.** Shutdown releases its runs, and a crash lets their locks expire;
  either way another process replays the execution. Activities are therefore **at-least-once**: one cut short runs
  again, so make them idempotent (`Activity.idempotencyKey` gives a stable key).
- **One run at a time per execution**, across all processes, however many wake-ups arrive at once.
- **Any process can be a client.** An engine with no workflows registered claims no runs, and can still start, poll,
  signal, interrupt and wait for executions. A caller waiting in `execute` is woken by the run finishing, in
  whichever process that happens.

**Steps that run as jobs.** An activity runs inside the workflow's own run, in whichever process has it.
`JobStep.run` dispatches a job to one of your queues instead, and suspends the workflow until that job has finished:

```ts
import { JobStep } from 'effect-queue/workflow';

const InvoiceWorkflowLive = InvoiceWorkflow.toLayer(({ email, orderId }) =>
  Effect.gen(function* () {
    const { invoiceUrl } = yield* JobStep.run(InvoiceQueue, { name: 'invoice', payload: { orderId } });
    yield* JobStep.run(EmailQueue, { name: 'receipt', payload: { to: email, subject: invoiceUrl } });
  }),
);
```

So the step gets what the queue has: its workers and their concurrency, its rate limit, retries, priority and sandbox. It
takes a queue or a job type of a group (`Work.producer(LeadProcess)`), and returns the job's decoded result.

- `name` identifies the step in its execution, as an activity's does: a replay finds the job it dispatched by it. Two
  steps with one name are one step. It can be 255 characters.
- `options` are those of `dispatch`, without `jobId` and `deduplication`. The job is retried by its own `attempts`. When
  they run out, or the job is removed or detached before it has finished, the step fails with a `JobStepError` (`queue`, `jobId`,
  `reason`), which is a schema, so it can be in the workflow's `error`. `Activity.retry` dispatches a new job for each
  attempt.
- Steps run together with `Effect.all(..., { concurrency: 'unbounded' })` are all dispatched before the workflow suspends.
- Interrupting the workflow does not stop the job, and retrying a failed job by hand does not change what the workflow
  got.
- The job is stored together with one on the engine's queue that waits for it (a
  [flow](#flows-a-job-that-waits-for-other-jobs)). That one shows up as `waiting-children` in the engine's counts.

**Listing executions.** `QueueWorkflowEngine.listExecutions` streams an engine's executions, newest first. It reads a
page at a time as the stream is consumed and needs only the backend, so an admin process can call it without the
engine:

```ts
const latest = yield* QueueWorkflowEngine.listExecutions({ workflow: OrderWorkflow }).pipe(
  Stream.filter((execution) => execution.status === 'failed'),
  Stream.take(20),
  Stream.runCollect,
);
// [{ workflowName, executionId, status: 'failed', startedAt, cursor }, ...]
```

`status` is `running` (also when a run is only asked for), `suspended`, `suspended-on-failure`, `succeeded`, `failed` or
`interrupted`. Pass the `cursor` of the last execution you showed as `after` to go on from there. Leave `workflow` out
to list every workflow's, and pass the engine's `name` if it has one. Statuses are not indexed: a filter reads past
every execution it rejects.

**Options** (`QueueWorkflowEngine.layer(options)`)

| Option           | Default    | Meaning                                                                                                                                                                                                                                                                            |
| ---------------- | ---------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `name`           | `workflow` | The engine's queue and state. Engines with one name on one backend share their executions.                                                                                                                                                                                         |
| `concurrency`    | 100        | Runs in progress at once in this process.                                                                                                                                                                                                                                          |
| `retention`      | forever    | How long a completed execution is kept. After that, executing the same payload starts over. A parent keeps its children's results itself. An `execute` that still waits when the result is deleted dies with a message that says so. Keep it longer than your callers can be away. |
| `defectAttempts` | 3          | Tries of a run that dies (see below) before the execution completes with the defect.                                                                                                                                                                                               |
| `worker`         |            | `lockDuration`, `lockRenewInterval`, `stalledInterval`, `heartbeatInterval`, `maxStalledCount`, `blockTimeout`, `shutdownTimeout` of the worker. `maxStalledCount` defaults to no limit.                                                                                           |

**What to know**

- **Register the same workflows in every process that registers any** under one engine `name`. A run claimed by a
  process that lacks its workflow is put back and tried again a second later, which works but is slow. Use a second
  `name` for a second group of workers.
- **Workflow code must be deterministic between activities**, as with any replaying engine: read the clock, random
  numbers and the outside world inside activities. A replay matches stored results by activity name and attempt, and
  does not notice that the code changed: rename an activity when it starts to mean something else.
- **Finalizers and compensations run once, in the run that completes the execution.** A run that suspends releases
  what it holds in its process and skips its `Workflow.addFinalizer` and `withCompensation` callbacks; the replay
  registers them again. One that waits durably suspends the execution, and the replay runs them again from the first
  up to that one before it goes on to the next, so put what they do in activities if one of them waits. Effect's
  in-memory engine instead keeps every suspended run's scope until the end, which only works within one process.
- **Shutting down does not interrupt a workflow.** Its run is released for another process, and no compensation
  runs. `interrupt` is what cancels an execution.
- **A defect is retried, then recorded.** With `Workflow.CaptureDefects` off, or when a result cannot be encoded, a
  run that dies is tried `defectAttempts` times with the queue's backoff, and then the execution completes with the
  defect. Only the last try runs finalizers and compensations; an activity that died runs again in each try. By
  default (`CaptureDefects` on) a defect is simply the workflow's failure.
- **Defects are stored as JSON.** An `Error` keeps its name, message and chain of causes, not its class or other
  fields, and the workflow sees that stored form on the run that hit the defect as well as on replays. Typed errors
  and results go through their schemas and come back as they were.
- **`interrupt` takes effect where the workflow would wait.** A run that is already past its last wait finishes with
  its result. A run in the middle of an activity lets it finish, then starts nothing new and completes as
  interrupted, running the compensations of the steps that finished. Children the workflow started are interrupted
  with it, except detached ones, and except children started from inside an activity. Children that still run when their
  parent completes go on.
- **What comes after the end is not seen.** If a compensation or finalizer waits, and a signal, timer or child result that the
  workflow had been waiting for arrives meanwhile, the workflow still ends as it had: interrupted, failed or with its result.
- **Stop a workflow with `interrupt`, not through its jobs.** `getJobs`, `cancel`, `drain` and `remove` work on the
  engine's queue as on any other, but its jobs only say when to look at an execution, and removing one leaves the
  execution waiting. `resume` adds the jobs back: the run, and the timers and steps it still waits for. `pause` and
  `setLimits` are safe, and hold up every run and timer of the engine.
- **`interruptUnsafe` also compensates, and stops a run at once only in the process that performs it.** A run that
  is replaying first gets back to where it was, so that it knows what to compensate, and one that is compensating
  finishes that. In another process the execution ends as interrupted when its run next suspends or finishes, even if
  it would have succeeded.
- **A deferred completed in another process reaches a busy run within about a quarter of a second.** A run that is
  racing a deferred against an activity looks in the store for it that often; one completed in the run's own process
  cuts the run short at once. The activity it was racing is interrupted and, if it is reached again, runs again.
- **Timers are not cancelled.** The timer of a sleep that lost a race, or whose execution finished or was
  interrupted, stays in the queue as a delayed job until it is due, and then does nothing. When a timer and a
  deferred, or two timers, are due at the same wake-up, either may win; the winner is recorded once.
- **A store outage does not fail a workflow.** Inside a run the engine retries the store until it answers; meanwhile
  the run's lock lapses and whichever process reaches the store first takes over. Callers outside a workflow get a
  defect after a few quick retries.
- **Names are stored.** A workflow name and execution id may be 199 characters together, and an activity, deferred or clock
  name of up to 255 always fits. Registering one workflow name twice in a process is allowed: the latest
  registration runs it.
- On Redis each engine that registers workflows holds one reserved connection for its worker, and one more once
  something waits for an execution. On Postgres it shares the connection that its workers `LISTEN` on.

Effect's own engine tests (`WorkflowEngine.test.ts` and `DurableQueue.test.ts` of effect 4.2.2) are copied unchanged
into `test/upstream` and run on this engine, over the memory backend, with every `bun run test`. Of 51, **44 pass**,
6 fail on purpose and run as expected failures, and 1 is skipped by Effect itself under Bun (it measures garbage
collection inside the in-memory engine). Effect's in-memory engine passes 50 and skips the same one
(`bun run test:upstream:baseline`). The six pin behaviour of a single process: two expect a suspended run's
finalizers to be kept until completion, two expect a defect to reach the caller at once, one expects shutdown to run
compensations, and one needs a timer's wake-up to land inside an activity that the replay here never has to wait
for. They are listed with reasons in `test/upstream/upstream-suite.util.ts`.

### The state store

The engine is built on five `QueueBackend` methods that any code can use to remember something between jobs:

```ts
const backend = yield* QueueBackend;
const [entry] = yield* backend.getState('email-send', 'campaign-42', ['cursor']); // { value, version } | undefined
const everything = yield* backend.getStateGroup('email-send', 'campaign-42'); // Map of key to { value, version }
const isWritten = yield* backend.putState('email-send', 'campaign-42', {
  writes: [{ key: 'cursor', value: '1500', ifVersion: entry?.version ?? 0 }], // only if nobody wrote since
  jobs: [nextBatchJob], // added in the same atomic step, or not at all
  checks: [{ key: 'owner', value: 'worker-7' }], // only while this key, which is not written, has this value
});
const page = yield* backend.listState('email-send', { key: 'cursor', prefix: 'campaign-', limit: 50 });
yield* backend.removeState('email-send', 'campaign-42'); // or only while a key has a value: a check as third argument
```

Values are strings in named groups under a queue. A write with `ifVersion` only happens while the key is at that
version (`0`: it must not exist), and when any condition fails nothing is written and no job is added. A check compares
the value, and `undefined` means that the key must not exist. Versions start at 1 again once a group was removed. `listState`
returns the groups that have a key, newest first, with that key's value. Go on with `after: page.next` until it is
undefined; a page before that can be short or empty.

## Relay: messages and leases between processes

A job is for one worker, and is kept until it is done. A relay message is for every process that listens right now: a
progress bar on another host, a cache that has to forget something, a setting that changed. A lease lets one process of
the fleet do something at a time.

```ts
import { BunRedis } from '@effect/platform-bun';
import { Effect, Layer, Schema, Stream } from 'effect';
import { RedisRelay } from 'effect-queue/redis';
import { Relay, Topic } from 'effect-queue/relay';

const Progress = Topic.make('jobs.{id}.progress', { payload: Schema.Number });
const Mode = Topic.make('settings.mode', { payload: Schema.Literals(['on', 'off']), retain: '30 days' });

const RelayLive = Relay.layer({ name: 'api-1' }).pipe(
  Layer.provide(RedisRelay.layer()), // or PostgresRelay.layer(), or MemoryRelay.layer in tests
  Layer.provide(BunRedis.layer({ url: 'redis://localhost:6379' })),
);

const program = Effect.gen(function* () {
  const relay = yield* Relay;
  yield* relay.publish(Progress.with({ id: 42 }), 0.5); // to one topic

  const events = yield* relay.subscribe(Progress); // to every job's: `id` is open
  yield* Stream.runForEach(events, (event) =>
    event._tag === 'Message' ? Effect.log(`${event.params.id}: ${event.payload}`) : Effect.log(event),
  );
}).pipe(Effect.scoped, Effect.provide(RelayLive));
```

- **Topics** are dot-separated, with `{parameters}` that take any text. A last `{path+}` stands for one or more segments.
  You publish to a topic with all its parameters given; one that is left open in a subscription matches everything.
- **`subscribe`** lasts as long as its scope, and is active once it returns. `stream` is the same as one `Stream`.
- **`retain`** keeps a topic's last message for that long. A new subscriber gets it first, with `isRetained: true`, and
  then what is published after it. `getRetained` reads the current values, `deleteRetained` takes one away.
- **`nodes`** lists the processes with subscriptions, and what they listen to; `leases` the leases that are held.
- Relays with the same `namespace` hear each other. All subscriptions of a process share one connection.

### What a subscriber can rely on

- Messages of one topic arrive in the order in which the store got them, and **each at most once**.
- **What may be missing is announced** by a `Gap` event at that place in the stream:
  - `overflow`: the subscriber was too slow. Up to `bufferSize` (1,000) messages wait for it; after that the oldest are
    dropped, and `dropped` says how many.
  - `interrupted`: the process had no contact with the store for longer than `resumeWindow` (30 s), more than
    `maxBacklog` (10,000) messages came in the meantime, or the store lost its data. A shorter interruption loses nothing.
- **After a gap, the retained values that were missed follow.** So whoever listens to retained topics always ends with
  their current values, and has nothing to do about a gap.
- `publish` ends when the store has the message, not when somebody has read it. If it fails, the message may have gone
  out; it is not retried for you, since that could deliver it twice.
- An `Unreadable` event is a message that this process's schema cannot decode, from another version of the publisher.

A message that must be handled even if nobody is there is a job.

### Leases

```ts
yield* relay.withLease('nightly-report', { ttl: '30 seconds', wait: '1 minute' }, (lease) =>
  writeReport({ fence: lease.token }),
);
```

One process has a lease at a time. The others fail with `LeaseHeldError`, or wait up to `wait`; those who wait hear at once
when it is released. It is renewed every third of `ttl`, and expires on its own if the process dies. `lease` holds one
for the lifetime of a scope instead of around an effect.

A holder can lose its lease while it runs, if it was frozen or cut off. `withLease` then interrupts the work and fails
with `LeaseLostError`: on the next renewal if someone took it, and otherwise a tenth of `ttl` before it can expire. **A
process that is frozen cannot stop itself in time**, so what must never have two writers has to check `lease.token`: it is
higher for every new holder, and the resource refuses one lower than the highest it has seen.

## Testing

`TestQueue` takes the place of the store in the tests of a program that uses queues. It is the memory backend, with a clock
that moves only when a test says so. A test sees what was dispatched, and runs it through the real handler:

```ts
import { TestQueue } from 'effect-queue/testing';

const program = Effect.gen(function* () {
  yield* signUp('ada@example.com');

  const [welcome] = yield* TestQueue.dispatched(EmailQueue);
  expect(welcome).toMatchObject({ payload: { to: 'ada@example.com' }, delayMs: 3_600_000 });

  const [email] = yield* TestQueue.run(EmailQueue, sendEmail); // the hour passes at once
  expect(email).toMatchObject({ state: 'completed', attemptsMade: 1, finishedAt: 3_600_000 });
});

await Effect.runPromise(program.pipe(Effect.provide(TestQueue.layer)));
```

It needs no test runner of its own. Every time the layer is built its store is empty and its clock is at 0. Under `it.effect` of
`@effect/vitest`, or wherever else there is a `TestClock`, it uses that one.

| Function                              | What it does                                                                                     |
| ------------------------------------- | ------------------------------------------------------------------------------------------------ |
| `dispatched(queue)`                   | the dispatches to a queue or a group, in order, with their payloads and options                  |
| `dispatched(group, type)`             | those of one job type. `dispatched()` has those of every queue, with payloads as stored          |
| `run(queue, handler, options?)`       | runs a worker until there is nothing left to run, and returns the jobs that ended meanwhile      |
| `runGroup(group, handlers, options?)` | the same for a group                                                                             |
| `awaitIdle`                           | the same for the workers that the program runs itself                                            |
| `ended(queue)`                        | the jobs that completed, failed for good or were cancelled, in that order, also if deleted since |
| `advance(duration)`                   | moves the clock on, and stops at every time at which something is due                            |
| `fastForward(effect)`                 | runs an effect that waits for jobs, such as `queue.execute` or a workflow's `execute`            |
| `failNext(operation, options?)`       | makes the next calls of one operation of the store fail                                          |
| `whileDown(effect)`                   | runs an effect while every call to the store fails                                               |

**Dispatches** are listed as the program made them, whatever has become of their jobs. One that a job id or a deduplication key
held back is there too, with `isDuplicate: true`. The jobs of a flow have their `parent`. Jobs that a stored schedule adds are
not listed, as nobody dispatched them; `ended` has them.

**Time.** The clock moves on once everything in the program waits for it, to the next time at which something is due. So delays,
backoffs, rate limits, timeouts and sleeps in handlers take no time, happen in their order, and at the same times in every
run: a test can compare `finishedAt`. Only the jitter of a backoff, which the default one has, is random; `Random.withSeed`
around the program settles that too. For a promise it waits up to a second of real time first. A test that would wait for
ever dies and says for which job, and so does one whose jobs do not come to an end within 10,000 runs.

A schedule never ends, so `run` and `awaitIdle` do not wait for its next time. `advance` does:

```ts
const App = JobWorker.layer(ReportQueue, sendReport).pipe(Layer.provideMerge(TestQueue.layer));

it.effect('sends a report every morning', () =>
  Effect.gen(function* () {
    yield* JobScheduler.upsert(ReportQueue, { id: 'daily', cron: '0 9 * * *', timeZone: 'UTC', payload: {} });
    yield* TestQueue.advance('3 days');
    expect(yield* TestQueue.ended(ReportQueue)).toHaveLength(3);
  }).pipe(Effect.provide(App)),
);
```

**Failures.** `failNext('add', { times: 2 })` fails the next two dispatches with a `QueueBackendError`. Operations have the names
they have in `QueueBackend`: `add`, `addFlow`, `claim`, `complete`, `retry`, `extendLocks` and so on. With
`isAnswerLost: true` the store does what it was asked for and the caller hears nothing of it, which is how jobs come to be
dispatched twice.

**Workflows** run on it as on any store: provide `QueueWorkflowEngine.layer()` with `TestQueue.layer`. `awaitIdle` lets the
days of a `DurableClock.sleep` pass, up to where the execution waits for something from outside.

**NestJS** apps have [helpers for it](../nestjs/README.md#test) that need no Effect.

**Several stores.** `TestQueue.layerFor(ReportStore, …)` has a store for each of these besides the default one.

Two things differ from a worker in production. Unless its options say otherwise, a worker renews locks, sweeps and polls once
an hour, so that months pass in a moment. And it does not wait for its jobs when it stops.

### Test a backend of your own

A store that the library has no backend for needs an implementation of the `QueueBackend` service. The suite that defines
what one has to do comes with the package, and the library's own backends run through the same:

```ts
import { testQueueBackend } from 'effect-queue/testing/conformance';
import { describe, expect, it } from 'vitest'; // or 'bun:test', or @jest/globals

testQueueBackend({ name: 'my store', layer: MyBackend.layer, runner: { describe, expect, it } });
```

It needs no test runner of its own. With `node:test`, take `expect` from the package of that name. The tests run in real
time against the real store, on queues with names of their own, and take a minute or so.

`parts` runs some of them, to spread them over files or while the backend grows. A worker needs `core`, `cancel` and
`wake`, so these are required. The rest is each for one thing an application may do:

| Part       | Without it                                                                      |
| ---------- | ------------------------------------------------------------------------------- |
| `control`  | no promoting, changing, retrying, removing, draining or cleaning of stored jobs |
| `copy`     | no copies of stored jobs, as from a dashboard                                   |
| `counts`   | no `keepMinuteCounts`                                                           |
| `flow`     | no `runChildren`, `dispatchMany` of flows, `getChildrenPage` or `detach`        |
| `history`  | no attempts and no job logs                                                     |
| `lanes`    | no `lane` of a job, and no `perLane` limits. Needs most others                  |
| `limits`   | no `setLimits` and `rateLimit`, and none by `RateLimitedError`                  |
| `link`     | no `StoreLink`, for flows over several stores                                   |
| `overview` | no `QueueMonitor`, `getOverview` and `publishEvent`                             |
| `results`  | no `execute` and `awaitResult`                                                  |
| `schedule` | no stored schedules. A claim must leave out `nextScheduleInMs` then             |
| `search`   | no `search` and `getCountsByPriority`                                           |
| `workers`  | no list of live workers. A worker logs that once and works on                   |

## Guarantees

- **At-least-once delivery.** A job can run more than once:
  - if a worker crashes after the handler succeeds but before the result is stored;
  - if a worker loses its lock and another worker takes over.

  Handlers must be idempotent.

- **Fenced settlement.** Every claim gets a fresh lock token. A worker whose lock lapsed cannot complete or fail a job
  that another worker has since claimed, and its handler is interrupted. That needs no answer from the store: a worker
  that is cut off interrupts its handlers when their locks must have lapsed.
- **Crash recovery.** Locks expire after `lockDuration` (30 s) unless renewed. A throttled sweep requeues jobs whose
  lock expired, and fails one that stalls more than `maxStalledCount` times. It cancels one that was to be cancelled.
- **A process that crashes runs its unconfirmed jobs again**: those in progress, and up to `concurrency` more that had
  completed while the store had yet to confirm it. A worker does not wait for that answer to start its next job.
- **Ordering.** Lower `priority` first, FIFO within a priority, behind the `lifo` jobs. Released and stalled jobs keep their original place.
  Between [lanes](#lanes-fair-shares-for-tenants) turns count instead.
- **Time comes from the store**, never the client clock: Redis `TIME`, or `Clock` in memory, which works with
  `TestClock`. Clock skew between hosts does not shift delays.

## Defaults

| Option                       | Default                                            |
| ---------------------------- | -------------------------------------------------- |
| `attempts`                   | 3                                                  |
| `backoff`                    | exponential from 1 s, capped at 5 min, 25 % jitter |
| `removeOnComplete`           | keep the newest 1000                               |
| `removeOnFail`               | keep the newest 5000                               |
| `removeOnCancel`             | as `removeOnFail`                                  |
| `recordAttempts`             | `'failed'`: the last 20 runs that did not complete |
| `keepLogs`                   | 1,000 lines                                        |
| `timeout`, `maxPayloadBytes` | none                                               |

For those of a worker see [Worker options](#worker-options).

## Redis notes

- Each worker's idle wait and each `events()` stream uses one connection from `Redis.reserve`, so it never blocks other
  commands. Size the client's `maxConnections` (default 10) to cover your workers and event streams.
- A process that waits for results has one more connection, for `SUBSCRIBE`, which `maxConnections` does not count.
- With `BunRedis`, set `maxRetries` as in the example above. By default Bun's client gives up after 20 attempts to
  reconnect, about 30 seconds, and from then on every command fails until the process restarts, even with Redis back.
  2^32 - 1 is the most it takes. `NodeRedis` keeps trying by default.
- On Node, `import * as NodeRedis from '@effect/platform-node/NodeRedis'` takes almost 40 MB less memory than importing it from
  `@effect/platform-node`, which brings the HTTP server along.
- node-redis starts a timer for each command, so that one that could not be sent for 5 seconds fails.
  `NodeRedis.layer({ commandOptions: { timeout: 0 } })` saves that, some microseconds per command. Without it, a dispatch waits for as long as Redis is
  away.
- Plain jobs take a shorter way through the scripts, which saves Redis about a third of the time at a `concurrency` of 1. Jobs with a
  deduplication key, in a flow or with a result that somebody awaits take the longer one, and so do all jobs of a queue with
  an `index` or limits. A delay, metadata and `lifo` only make the dispatch longer.
- Keys live under `eq:{<queue>}:`; change the root with `RedisBackend.layer({ prefix })`. Every transition is a single
  Lua script. A state group is one hash, `eq:{<queue>}:state:<group>`.
- A claim from a queue with [lanes](#lanes-fair-shares-for-tenants) took Redis 1.2 to 1.3 ms, with 10 lanes as with 100,000, and 0.2 ms from one
  without. A queue whose last laned job has ended is as fast as before.
- Redis 6.2 or later, or one of the [systems below](#clusters-failover-and-other-systems).
- Set `maxmemory-policy noeviction`. Any other policy makes Redis delete parts of a queue when its memory is full. With it,
  adding a job fails instead, and nothing is half done: a script gets that answer at its first write. Workers go on claiming,
  settling and recovering jobs, so a full store empties itself as far as jobs are removed when they end.
- An ACL user needs `~eq:* &eq:* -@all +@read +@write +@blocking +@pubsub +@connection +@scripting +time -@dangerous`, and
  neither `CONFIG` nor `KEYS`. A cluster takes `+cluster|info +cluster|slots` on top, and the user of a sentinel
  `+sentinel|get-master-addr-by-name`.
- TLS is up to the client: `BunRedis.layer({ url: 'rediss://…', tls: { ca } })`, or `NodeRedis.layer({ url: 'rediss://…',
  socket: { tls: true, ca } })`.
- A `dispatchMany` is one script, however many jobs it has, and Redis does nothing else meanwhile: about 60 ms for 10,000 jobs
  and 800 ms for 100,000. Send a large import in calls of a thousand or so unless it has to be all or nothing.
- The event stream is capped at about 10,000 entries per queue. It is a live feed, not an audit log.

- **The relay needs Redis 7.** Its keys are under `eq:relay:{<namespace>}:`, and go when nobody uses them. A process with
  subscriptions holds one connection from `Redis.reserve` and has a stream there with what it has yet to read, of at most
  about `maxBacklog` entries. A message goes only to the processes that listen to its topic.

### Clusters, failover and other systems

The clients of `@effect/platform-bun` and `@effect/platform-node` talk to one server. Three layers make a client for more out
of them, one connection pool per server. Each is an ordinary `Redis.Redis`, for the queues, the relay and your own code:

```ts
import { BunRedis } from '@effect/platform-bun';
import { RedisBackend, RedisCluster, RedisEndpoint, RedisSentinel } from 'effect-queue/redis';

// The client for one server. With NodeRedis it is the same.
const connect = ({ host, port }: { host: string; port: number }) => BunRedis.layer({ url: `redis://${host}:${port}` });

// Redis Cluster. Any of its servers will do to find the others.
const Cluster = RedisCluster.layer({ nodes: ['10.0.0.1:6379', '10.0.0.2:6379'], connect });

// Sentinel. `connectSentinel` is there for sentinels with a password of their own.
const Sentinel = RedisSentinel.layer({ sentinels: ['10.0.0.1:26379', '10.0.0.2:26379'], name: 'main', connect });

// One address that leads to another server after a failover, as managed services and proxies have it.
const Managed = RedisEndpoint.layer({ connect: BunRedis.layer({ url: 'rediss://my-redis.example.com' }) });

const Backend = RedisBackend.layer().pipe(Layer.provide(Cluster));
```

Workers were back at work about three seconds after the servers had agreed on a new primary, at most. Workers, waits for
results, event streams, relay subscriptions and leases go on by themselves. A command that was under way fails, since it may
have been carried out: `dispatch` fails then, and is safe to repeat with the same `jobId`. What the server refused, with
`READONLY` for instance, is sent again for up to ten seconds. Without `RedisEndpoint`, a client can stay connected to the
former primary, and every job fails with `READONLY` until the process restarts.

**On a cluster, a flow needs its queues in one hash slot.** A queue has all its keys in one slot, so it is on one server, and
different queues are spread over the servers. A flow over queues in different slots fails with a `QueueBackendError` that names
two of them, before anything is written. Give queues that belong together the same tag, in every process:

```ts
RedisBackend.layer({ hashTag: (queue) => (queue.startsWith('order-') ? 'orders' : undefined) });
```

A queue that gets a tag has new keys, so it starts out empty: let it run dry before. `RedisBackend.layer({ prefix: '{eq}' })`
puts all queues in one slot, which leaves the other servers without work. The queue of a workflow engine needs the tag of
the queues that its `JobStep`s use.

**A flow over several slots is a [flow over several stores](#flows-over-several-stores)**, on one cluster:

```ts
const Emails = QueueStore.named('emails'); // the store of EmailQueue
const Stores = Layer.merge(
  RedisBackend.layer({ prefix: '{orders}' }),
  QueueStore.layer(Emails, RedisBackend.layer({ prefix: '{emails}' })),
).pipe(Layer.provide(Cluster));
const Backend = StoreLink.layer([QueueBackend, Emails]).pipe(Layer.provideMerge(Stores));
```

In a linked store, the queues of such flows share a slot with those of the link, whose names begin with `~`. A `prefix` with
braces does that for the whole store, and `hashTag` for some of its queues. If they do not, the dispatch fails, or the child
does, with an error that says so.

- While a slot is moved key by key, its queue stands still, for up to ten seconds. After that its commands fail until the slot
  has moved, and workers go on then. No job is lost. Redis 8.4 and Valkey 9 have a way to move a slot at once, which we have not tried.
- `maxConnections` is per server. Size it for all workers and event streams whose queues may be on one.
- Time comes from the server that has the queue. If the clocks of two servers differ, delays and locks shift by that much when
  one takes over from the other. Run NTP on them.

#### What a failover can lose

Redis replicates after it has answered. **The jobs that the primary took last, and that no replica has yet, are lost with it**,
also when `dispatch` has succeeded. The same goes for the last results and settlements: such a job runs again. Usually that is
the last moment before the crash; with a replica that lags, or a primary that is cut off and goes on alone, it is as long as
that lasts. To put a limit to it:

```
min-replicas-to-write 1
min-replicas-max-lag 10
```

A primary that has had no sign of a replica for ten seconds then refuses writes. `dispatch` fails with `NOREPLICAS`, and workers
wait until a replica is back. This narrows the gap and does not close it. To know that a job is safe, send a write to a
key of its slot and then `WAIT 1 1000` on one connection of `Redis.reserve`, after the dispatch: replicas get writes in order. A
job that must not be lost at all belongs in Postgres, or is dispatched again with the same `jobId` until its effect shows.

A planned failover needs no loss. `CLUSTER FAILOVER` hands over without any. `SENTINEL FAILOVER` does not: the old primary takes
writes for another second or two, and in our runs up to 586 jobs were lost that way, also with `min-replicas-to-write`. Send
the primary `CLIENT PAUSE 5000 WRITE` before it, and none is lost. Workers stand still for up to four seconds then.

#### Systems it was tested on

`bun run test:redis-systems` runs the specs of the backend, the relay, the queue, workers, flows, schedules and workflows on each,
with both clients, about 2,700 tests. On those with several servers, primaries are also killed, frozen and replaced under load.

| System                                     | Version        | Works                                      | Does not                                                              |
| ------------------------------------------ | -------------- | ------------------------------------------ | --------------------------------------------------------------------- |
| Redis                                      | 7.4.12, 8.12.2 | everything                                 |                                                                       |
| Redis                                      | 6.2.24         | everything but the relay                   | the relay, which needs Redis 7                                        |
| Redis, a restricted user, without `CONFIG` | 7.4.11         | everything                                 |                                                                       |
| Redis Cluster, 3 primaries, 3 replicas     | 7.4.11, 8.12.2 | everything, with failovers and moved slots | flows over queues without a common tag, in one store                  |
| Redis with 3 sentinels, 2 replicas         | 7.4.11         | everything, with failovers                 |                                                                       |
| Valkey                                     | 8.1.13, 9.2.2  | everything                                 |                                                                       |
| Valkey cluster, the same                   | 9.2.2          | everything, with failovers and moved slots | flows over queues without a common tag, in one store                  |
| Valkey with 3 sentinels                    | 9.2.2          | everything, with failovers                 |                                                                       |
| Dragonfly, with `--lock_on_hashtags`       | 2.2.1          | everything, with `isCluster: true`         | flows over queues without a common tag, in one store                  |
| KeyDB                                      | 6.3.4          |                                            | the server itself hung during the specs, and answered no `PING` after |

Dragonfly refuses scripts that touch keys which they do not declare, unless it runs with `--lock_on_hashtags` as above, and
`RedisBackend.layer({ isCluster: true, hashTag })`. With `--default_lua_flags=allow-undeclared-keys` flows need no tag, and adding
jobs is 15 to 20 times slower. TLS was tried on one Redis 7 with both clients. **Not tried**: any managed service (ElastiCache,
MemoryDB, Upstash, Redis Cloud and others), Redis Cluster over TLS, moving a slot at once, and failovers of Dragonfly. Those that
offer the cluster protocol need `RedisCluster`, and their user the permissions above.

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
yield* sql.withTransaction(
  Effect.gen(function* () {
    yield* sql`INSERT INTO users ${sql.insert(user)}`;
    yield* EmailQueue.dispatch({ to: user.email, subject: 'Welcome' }); // only if the insert commits
  }),
);
```

- Use `@effect/sql-pg` 4.2.2 or later. In earlier versions a claim or settlement that is interrupted at the wrong moment,
  for example by a shutdown, can leave its pooled connection unusable for good
  ([Effect #12160](https://github.com/Effect-TS/effect/pull/12160)).
- Use the same `SqlClient` the backend was built from.
- Dispatches that a process makes at about the same time go to the server in one statement, so they share a commit. Nothing
  waits for others to come: a dispatch is only held back while two statements for its queue are under way, and never for more
  than 20 ms. With a commit of 1 ms, ten fibers that dispatched one job after another stored 4,000 to 6,700 jobs/s, where each
  job in a statement of its own gave 1,100. Dispatches in your transaction, and those with a `jobId`, an `idempotencyKey` or a
  deduplication key, take a statement each. `dispatchMany` is still the cheapest way to add many jobs.
- Waiting for jobs costs little more than running them: 5,000 calls of `execute` at once took 0.8 s, and as many that
  nobody waited for 0.5 s.
- `awaitResult` and `execute` fail inside a transaction: nobody else sees the job before the commit, so its result could
  not come. Dispatch in the transaction and wait after it.
- A failing `dispatch` aborts your transaction, as any failing statement does in Postgres. Wrap it in a nested
  `withTransaction` (a savepoint) if you want to recover from that.
- The backend needs transactions to be `READ COMMITTED` unless they say otherwise, which is how Postgres comes. Where a role or
  database has another `default_transaction_isolation` the layer fails to build. Your own transactions can be `REPEATABLE READ` or
  `SERIALIZABLE`. A dispatch with a deduplication key, or a `putState`, then fails when another one was there first, and you
  run the transaction again, as you do for your own statements.
- The tables (`eq_job`, `eq_queue`, `eq_event` and others; change the prefix with `PostgresBackend.layer({ prefix })`) are
  created when the layer is built, and a database of an earlier version is brought up to date. That works while older
  processes run. If you run migrations yourself, see [below](#postgres-migrations).
- `putState` joins your transaction like `dispatch` does. Writers of one state group take turns (an advisory lock
  held to the end of the transaction), so keep a transaction that writes state short.
- A dispatch with a deduplication key locks the key to the end of your transaction. Until then, other dispatches with
  the key wait, and so does settling the job that holds it. Keep such a transaction short.
- If a host freezes or vanishes in the middle of a claim or settlement, Postgres ends its session after 30 s, which
  frees the jobs. The backend sets `idle_in_transaction_session_timeout` for this in the transactions it opens, unless the
  connection already has one. It leaves your transactions alone, so set your own for those.
- A retention `count` of 20 or more is approximate. A process trims a queue on the first job it finishes there and then
  on one in every tenth of `count` (at most 5,000), so the queue can hold that many more for each process that works on
  it, also once it is idle. For an `age` it looks after a tenth of that, and at least once a second.
- Workers complete jobs that finish at the same time in one statement, which also claims the next ones. A job with a
  deduplication key or a parent, one with `recordAttempts: 'all'`, and one that fails or is retried takes a transaction of its own.
- A transaction elsewhere on the server that stays open for minutes does not slow the queue down, but Postgres cannot reuse the
  space of deleted jobs until it ends.
- The history of events is in an `UNLOGGED` table, which costs no write to the log. A crash of the server empties it, and a
  standby starts without it. Jobs are not affected.
- Idle workers `LISTEN` for wake-ups when the client supports it (`PgClient` does). All workers, waits for results and relay
  subscriptions on one client share one pooled connection for that, however many there are, so give the client at least two
  (`maxConnections`, 10 by default). With one, and with other `SqlClient`s, they poll every `pollInterval` (500 ms).
- PgBouncer in transaction mode does not pass notifications on. The backend finds out as it starts to listen, logs a warning
  and polls, so jobs start up to 500 ms late. To avoid that, connect to the server directly or use session mode. If
  PgBouncer has `max_prepared_statements = 0`, also set `prepare: false` on `PgClient`.
- Postgres 13 or later. It was tried on 13 to 18.
- The claims of a queue with limits take turns: each locks the queue's row until it commits, and counts the active jobs. So
  the disk sets the pace. With a `concurrency` of 10, jobs of 5 ms and four processes, a queue ran 650 to 1,100 jobs/s where
  a commit took 1 ms; Redis ran 1,500. Other queues are not affected. `setLimits` and
  `rateLimit` inside your own transaction hold those claims up until it ends.
- The claims of a queue with [lanes](#lanes-fair-shares-for-tenants) take turns in the same way, and one takes about ten round trips, so
  let workers have a `concurrency` that claims many jobs at once. A claim of 50 jobs took as long as one of a single job: 9 to 14 ms on a busy
  laptop, with 10 lanes as with 100,000. A queue that has had lanes claims in this way until it is obliterated.
- `events()` polls every `pollInterval`. To never skip an event that commits late, a stream only reads events from
  transactions older than every running one. A transaction on the server that has written something and stays
  open delays events for every queue until it ends; one that has only read does not. Job processing is not affected.

- **The relay** makes tables of its own (`eq_relay_message`, `eq_relay_counter`, `eq_relay_node`, `eq_relay_retained`,
  `eq_relay_lease`). The first three are `UNLOGGED`: they cost no write to the log, and a crash of the server empties them,
  which subscribers see as a `Gap`. Retained values and leases survive it. Use `PostgresRelay.layer({ prefix })` for others.
- A process with relay subscriptions hears every message of its namespace, not only those it wants. Give topics with much traffic that few processes need a `namespace` of their own.
- What the relay does is never part of your transaction. To tell others about a change, publish after the commit. Inside a
  transaction it needs a second connection of the pool.

### Postgres migrations

By default the library creates and upgrades its tables. To do that with your own tool, for example because the app's role may
not change tables, take the schema as SQL and tell the layer to leave it alone:

```ts
import { writeFileSync } from 'node:fs';
import { PostgresBackend } from 'effect-queue/postgres';

const file = `migrations/0042_effect_queue_v${PostgresBackend.schemaVersion}.sql`;
writeFileSync(file, PostgresBackend.schemaSql()); // schemaSql({ prefix }) for another prefix

const Backend = PostgresBackend.layer({ migrate: false });
```

- The file is plain SQL for Prisma, Drizzle, Flyway, `psql` or anything else that runs files. It may run as a whole, in one
  transaction or not. For tools that send one statement at a time, split it at `--> statement-breakpoint`, as Drizzle does.
- With `migrate: false` the layer never changes a table. It fails to build, and says what is missing, if the tables are
  not there or older than the library needs.
- `schemaVersion` goes up with a release that changes the tables; the changelog says so. Then add a new migration with the new
  `schemaSql()`. The script is always the whole schema: it creates what is missing and can run again. Run it before
  the new version starts. Processes of the version before go on working.
- It is safe while jobs run. It first locks all tables together, for which it waits for transactions that use them. In
  one transaction, jobs then stand still until the script is done, which takes as long as building the new indexes does.
- `PostgresRelay` has the same: `migrate`, `schemaSql` and `schemaVersion`.

## Known limitations

- **On a Redis Cluster, a flow in one store stays in one hash slot.** Its queues need [the same tag, or two
  stores](#clusters-failover-and-other-systems).
- **A thread can only be killed in JavaScript.** One that is inside a long native call ends after it. Its job is settled anyway
  a second after the kill. A process ends at once.
- **Search is by exact values of fields that were indexed at dispatch.** There is no search by payload, prefix or range
  of a field, and none over several states at once.
- **Workflow executions are listed, not searched.** There is no index by status, payload or time.
- **Another store needs a backend of its own.** The contract is the `QueueBackend` service and its
  [conformance suite](#test-a-backend-of-your-own).

## More

[Changelog](../../CHANGELOG.md) · [Versions and releases](../../docs/release.md) · [Design](../../docs/design.md) ·
[NestJS adapter](../nestjs/README.md) · [Examples](examples)
