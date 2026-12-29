# From BullMQ

For BullMQ 6 and 5. If you use `@nestjs/bullmq`, the [NestJS package has a guide of its own](../packages/nestjs/README.md#from-nestjsbullmq),
line by line. What each library has and has not is in the [comparison](comparison.md).

## Two things to know first

- **It is an [Effect](https://effect.website) library.** A handler returns an `Effect` and not a promise, and so does every method of a queue.
  `Effect.tryPromise(() => sendMail(job))` makes one of the other. If you do not want Effect in your code and use NestJS, the
  NestJS package takes promises everywhere.
- **It does not read BullMQ's data.** Its keys and tables are its own, so both can use one Redis or Postgres side by side while you move.

## The same worker in both

```js
// BullMQ
import { Queue, UnrecoverableError, Worker } from 'bullmq';

const connection = { url: 'redis://localhost:6379' };
const queue = new Queue('email', { connection, defaultJobOptions: { attempts: 5, removeOnComplete: 1000 } });
await queue.add('welcome', { to: 'ada@example.com' }, { jobId: 'welcome-ada', delay: 60_000 });

new Worker(
  'email',
  async (job) => {
    if (job.name !== 'welcome') return;
    if (!job.data.to.includes('@')) throw new UnrecoverableError('not an address');
    return await sendMail(job.data.to);
  },
  { connection, concurrency: 10 },
);
```

<!-- check
declare const sendMail: (to: string) => Promise<string>;
-->

```ts
// effect-queue
import { NodeRedis, NodeRuntime } from '@effect/platform-node';
import { Effect, Layer, Schema } from 'effect';
import { JobQueue, JobType, JobWorker, UnrecoverableError } from '@trendcapital/effect-queue';
import { RedisBackend } from '@trendcapital/effect-queue/redis';

const Welcome = JobType.define({
  name: 'welcome',
  payload: Schema.Struct({ to: Schema.String }),
  result: Schema.String,
  defaults: { attempts: 5 },
});
const Email = JobQueue.group({ name: 'email', jobs: [Welcome] });

const send = Email.dispatch(Welcome, { to: 'ada@example.com' }, { jobId: 'welcome-ada', delay: '1 minute' });

const EmailWorker = JobWorker.layerGroup(
  Email,
  {
    welcome: {
      handler: ({ payload }) =>
        payload.to.includes('@')
          ? Effect.tryPromise(() => sendMail(payload.to))
          : Effect.fail(new UnrecoverableError({ message: 'not an address' })),
    },
  },
  { concurrency: 10 },
);

const Backend = RedisBackend.layer().pipe(Layer.provide(NodeRedis.layer({ url: 'redis://localhost:6379' })));

Effect.andThen(send, Layer.launch(EmailWorker)).pipe(Effect.provide(Backend), NodeRuntime.runMain);
```

A queue whose jobs are all of one kind needs no job types: `JobQueue.define({ name, payload, result })`.

## Concepts

| BullMQ                                                         | effect-queue                                                                                                                      |
| -------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| `Queue`, `QueueEvents`, `FlowProducer`, `JobScheduler` objects | one definition, `JobQueue.define` or `JobQueue.group`. It holds no connection and has nothing to close                            |
| the `connection` of each object                                | one backend layer for the program, `RedisBackend.layer()` or `PostgresBackend.layer()`                                            |
| the job's `name`                                               | a [`JobType`](job-types.md) of a group                                                                                            |
| `job.data`, `returnValue`                                      | `payload` and the job's `result`, checked by schemas                                                                              |
| `Worker`                                                       | `JobWorker.layer`, `run` or `make`                                                                                                |
| states `wait`, `paused`, `prioritized`                         | `waiting`. A paused queue is a property of the queue and not a state of its jobs                                                  |
| state `failed` after a cancel                                  | a state of its own, `cancelled`                                                                                                   |
| groups of BullMQ Pro                                           | [lanes](limits-and-lanes.md#lanes-fair-shares-for-tenants). `JobQueue.group` is something else: a queue with several types of job |

## Options of a job

| BullMQ                                                                                                     | effect-queue                                                           | What differs                                                                                                                    |
| ---------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| `attempts` (1)                                                                                             | `attempts` (3)                                                         | **the default**                                                                                                                 |
| `backoff: { type, delay, jitter }`                                                                         | the same, with `maxDelay`                                              | without one, retries wait 1 s, 2 s, 4 s and so on; BullMQ retries at once                                                       |
| `delay: 5000`                                                                                              | `delay: 5000` or `'5 seconds'`                                         | or `at` for a date                                                                                                              |
| `priority`                                                                                                 | `priority`                                                             | the same: 0 first, up to 2,097,151                                                                                              |
| `lifo: true`                                                                                               | `order: 'lifo'`                                                        |                                                                                                                                 |
| `jobId`                                                                                                    | `jobId`, or `idempotencyKey` in the definition                         | numbers and `:` are allowed                                                                                                     |
| `removeOnComplete`, `removeOnFail`: kept forever                                                           | the same names: 1,000 and 5,000 are kept                               | **`age` is a duration**, `'7 days'` or milliseconds. **BullMQ's is in seconds**. No plain number for a count: `{ count: 1000 }` |
| `deduplication: { id }`                                                                                    | `deduplication: { id }`                                                | `mode: 'until-finished'`, the default                                                                                           |
| `deduplication: { id, ttl }`                                                                               | `{ id, mode: 'throttle', ttl }`                                        | with `extend: true` in both                                                                                                     |
| `deduplication: { id, ttl, extend, replace }`                                                              | `{ id, mode: 'debounce' }` with a `delay`                              |                                                                                                                                 |
| `deduplication: { id, keepLastIfActive }`                                                                  | `{ id, mode: 'keep-last' }`                                            |                                                                                                                                 |
| `deduplication: { id, reschedule }`                                                                        | `{ id, mode: 'debounce', payload: 'first' }`                           |                                                                                                                                 |
| `failParentOnFailure`, `ignoreDependencyOnFailure`, `continueParentOnFailure`, `removeDependencyOnFailure` | `onFailure: 'fail'`, `'ignore'`, `'continue'`, `'remove'` on the child | **the default is `fail`**. In BullMQ a parent waits for ever for a failed child that has none of them                           |
| `sizeLimit`                                                                                                | `maxPayloadBytes` in the definition                                    |                                                                                                                                 |
| `keepLogs`                                                                                                 | `keepLogs` (1,000)                                                     |                                                                                                                                 |

## Methods

| BullMQ                                                                     | effect-queue                                                                                                        |
| -------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| `queue.add(name, data, opts)`                                              | `queue.dispatch(payload, options)`, on a group `dispatch(type, payload, options)`                                   |
| `queue.addBulk([{ name, data, opts }])`                                    | `queue.dispatchMany([{ payload, options }])`, on a group with `type`                                                |
| `job.waitUntilFinished(queueEvents)`                                       | `queue.awaitResult(id)`, or `queue.execute(payload)` to dispatch and wait                                           |
| `queue.getJob`, `getJobs(['failed'], 0, 49)`                               | `getJob(id)`, `getJobs(JobState.FAILED, { offset: 0, limit: 50 })`, or `search`                                     |
| `queue.getJobCounts()`                                                     | `getCounts()`                                                                                                       |
| `queue.setGlobalConcurrency(4)`, `setGlobalRateLimit(100, 1000)`           | `setLimits({ concurrency: 4, rate: { max: 100, duration: '1 second' } })`                                           |
| `queue.rateLimit(ms)`, `getRateLimitTtl()`, `removeRateLimitKey()`         | `rateLimit('30 seconds')`, `getRateLimitDelay()`, `clearRateLimit()`                                                |
| `queue.pause()`, `drain`, `clean`, `obliterate`, `retryJobs`, `trimEvents` | the same names                                                                                                      |
| `queue.promoteJobs()`                                                      | `promoteAll()`                                                                                                      |
| `job.promote()`, `changeDelay`, `changePriority`, `remove`                 | the same names on the queue, with the job's id                                                                      |
| `job.retry()`                                                              | `queue.retryJob(id)`                                                                                                |
| `job.updateData(data)`                                                     | `queue.updatePayload(id, payload)`. Not while the job runs                                                          |
| `job.updateProgress`, `job.log`                                            | `updateProgress` and `log` of the handler's argument                                                                |
| `queue.getJobLogs(id)`, `job.stacktrace`                                   | `getLogs(id)`, `getAttempts(id)`                                                                                    |
| `queue.getWorkers()`, `getMetrics('completed')`                            | `getWorkers()`, `getMinuteCounts()` after `keepMinuteCounts('14 days')`                                             |
| `queue.exportPrometheusMetrics()`                                          | `QueueMonitor.prometheus()`, for all queues at once                                                                 |
| `queue.upsertJobScheduler(id, { pattern, tz }, { name, data })`            | `JobScheduler.upsert(queue, { id, cron, timeZone, payload })`                                                       |
| `queue.getJobSchedulers()`, `removeJobScheduler(id)`                       | `JobScheduler.list(queue)`, `JobScheduler.remove(queue, id)`                                                        |
| `flow.add({ name, queueName, data, children })`                            | `JobFlow.dispatch(JobFlow.job(queue, payload, { children }))`                                                       |
| `job.getChildrenValues()`                                                  | `JobFlow.getChildren(queue, id, childQueue)`, with the failed ones                                                  |
| `moveToWaitingChildren` with a step in the data                            | [`JobFlow.runChildren(job, key, children)`](flows.md#add-children-from-a-handler)                                   |
| `moveToDelayed` and `DelayedError`                                         | fail with `new RetryLaterError({ delay })`                                                                          |
| `worker.rateLimit(ms)` and `RateLimitError`                                | fail with `new RateLimitedError({ delay })`                                                                         |
| `worker.cancelJob(id)`, for jobs of that worker                            | `queue.cancel(id)`, for a job in any state and any process                                                          |
| `worker.getNextJob(token)`                                                 | [`JobWorker.take(queue)`](workers.md#take-jobs-by-hand), which renews the lock and looks for stalled jobs by itself |
| `queueEvents.on('completed', ...)`                                         | `queue.events()`, a `Stream`                                                                                        |
| `new QueueEvents(...)`, `await queueEvents.waitUntilReady()`               | `queue.subscribe()`: once it ends, it listens                                                                       |
| `Relay`                                                                    | [`Relay`](relay.md)                                                                                                 |

## Options of a worker

| BullMQ                                | effect-queue                                       | What differs                                                     |
| ------------------------------------- | -------------------------------------------------- | ---------------------------------------------------------------- |
| `concurrency`, `limiter`, `name`      | the same                                           | `concurrency` can also be shared by several workers              |
| `lockDuration`, `lockRenewTime`       | `lockDuration`, `lockRenewInterval`                | renewed at a third and not at half                               |
| `stalledInterval`, `maxStalledCount`  | the same                                           |                                                                  |
| `maxStartedAttempts`                  | `maxAttemptsStarted`                               |                                                                  |
| `drainDelay` in seconds               | `blockTimeout`                                     |                                                                  |
| `autorun: false`                      | `startPaused: true`                                |                                                                  |
| `settings.backoffStrategy`            | `backoff`, a function                              | returns a duration, or undefined for the job's own               |
| `useWorkerThreads`, a file as handler | [`@trendcapital/effect-queue/sandbox`](sandbox.md) | the entry file calls `Sandbox.serve`                             |
| `telemetry`                           | any tracer and meter of Effect                     | [names of spans and metrics](observability.md)                   |
| `worker.close()`                      | the end of the layer or the scope                  | jobs that take longer than `shutdownTimeout` (30 s) are put back |
| none                                  | `timeout`                                          | per attempt, and the handler is really stopped if it yields      |

## What behaves differently

- **A finished job is not kept for ever.** 1,000 completed and 5,000 failed ones are, unless you say otherwise.
- **A job is tried three times**, with a backoff.
- **`failed` is for good.** An attempt that is tried again gives the event `retrying`.
- **Reasons have a name**: `failedReason` is `Error: refused`, not `refused`.
- **A dispatch checks the payload**, and a worker checks it again. A stored job that no longer fits its schema fails at once.
- **`retryJob` does not throw.** It answers `'retried'`, `'unfinished'`, `'failed-by-child'` or `'not-found'`, and so do the others.
- **Redis needs `maxmemory-policy noeviction`**, as it does with BullMQ.

## Move over

1. Put the new workers next to the old ones, on the same Redis if you like. They do not see each other.
2. Dispatch to the new queues. Schedules: `JobScheduler.sync` the new ones, and remove BullMQ's job schedulers in the same deploy.
   Otherwise both run.
3. Let the old workers finish. Delayed jobs may take long: read them with `queue.getDelayed()`, dispatch each with
   `at: new Date(job.timestamp + job.delay)`, and remove the old one. Give them the old `jobId`, so that doing it twice does no harm.
4. A `jobId` or a deduplication key holds in its own library only. While both run, a job can exist once in each.
5. When `getJobCounts()` of the old queues shows nothing left, `obliterate()` them.
