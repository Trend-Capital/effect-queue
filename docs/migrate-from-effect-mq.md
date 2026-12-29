# From effect-mq

Written for effect-mq 0.8. Both are Effect libraries with typed jobs, workers as layers and named stores, so most code changes its names and
keeps its shape. What each library has and has not is in the [comparison](comparison.md).

Neither reads the other's data. The tables of both can be in one database while you move.

## The same job in both

```js
// effect-mq
class SendEmail extends Job.make('SendEmail', {
  payload: { to: Schema.String, subject: Schema.String },
  success: Schema.String,
  idempotencyKey: ({ to, subject }) => `${to}:${subject}`,
  metadata: ({ to }) => ({ to }),
  queue: 'email',
  defaults: { attempts: 3, backoff: { type: 'exponential', delay: '1 second' } },
}) {}

const jobId = yield* SendEmail.enqueue({ to: 'ada@example.com', subject: 'hi' });

const EmailWorker = SendEmail.toLayer((payload) => send(payload), { concurrency: 5 }).pipe(
  Layer.provideMerge(Worker.layer()),
  Layer.provideMerge(MemoryJobStore.layer),
);
```

<!-- check
declare const send: (payload: { readonly to: string }) => Effect.Effect<string>;
-->

```ts
// effect-queue
import { Effect, Layer, Schema } from 'effect';
import { JobQueue, JobWorker, MemoryBackend } from '@trendcapital/effect-queue';

const SendEmail = JobQueue.define({
  name: 'email',
  payload: Schema.Struct({ to: Schema.String, subject: Schema.String }),
  result: Schema.String,
  idempotencyKey: ({ to, subject }) => `${to}:${subject}`,
  metadata: ({ to }) => ({ to }),
  index: ['to'], // the metadata that `search` can find jobs by
  defaults: { attempts: 3, backoff: { type: 'exponential', delay: '1 second' } },
});

const dispatch = SendEmail.dispatch({ to: 'ada@example.com', subject: 'hi' });

const EmailWorker = JobWorker.layer(SendEmail, ({ payload }) => send(payload), { concurrency: 5 }).pipe(
  Layer.provideMerge(MemoryBackend.layer),
);
```

**A queue is what you define, not a job.** In effect-mq a job names its queue. Here a queue has one kind of job, or it is a
[group](job-types.md) of job types that share its workers, their concurrency and its order. If several effect-mq jobs had one `queue`, make a
`JobType` of each and a `JobQueue.group` of them.

## Names

| effect-mq                                            | effect-queue                                                                                |
| ---------------------------------------------------- | ------------------------------------------------------------------------------------------- |
| `Job.make(name, …)`                                  | `JobQueue.define({ name, … })`, or `JobType.define` in a `JobQueue.group`                   |
| `payload: { … }`                                     | `payload: Schema.Struct({ … })`                                                             |
| `success`, `error`                                   | `result`, `error`                                                                           |
| `idempotencyKey`, `retryable`, `metadata`            | the same. Metadata is only found by if it is in the `index`                                 |
| `dedupe: { key, ttl, extend, replace }`              | `deduplication: { id, mode }` of a dispatch, see below                                      |
| `keep: { completed, failed, cancelled }`             | `removeOnComplete`, `removeOnFail`, `removeOnCancel`                                        |
| `historyTtl` of the store                            | none: `defaults` of each queue, or the worker's `removeOnComplete` and `removeOnFail`       |
| `enqueue`, `enqueueMany`, `execute`, `awaitResult`   | `dispatch`, `dispatchMany`, `execute`, `awaitResult`                                        |
| `poll`, `attempts`                                   | `getJob`, `getAttempts`                                                                     |
| `retry`, `cancel`, `cancelByKey`, `promote`          | `retryJob`, `cancel`, `cancelByDeduplication`, `promote`                                    |
| `schedule(key, …)`, `unschedule(key)`                | `JobScheduler.upsert(queue, { id: key, … })`, `JobScheduler.remove(queue, key)`             |
| `tz`                                                 | `timeZone`                                                                                  |
| `Job.unrecoverable(error)`                           | `new UnrecoverableError({ message, cause: error })`                                         |
| `toLayer(handler)` and `Worker.layer(options)`       | `JobWorker.layer(queue, handler, options)`, a worker for each queue                         |
| `Worker.CurrentJob`                                  | the handler's argument: `({ id, attempt, payload, log, updateProgress })`                   |
| `queues: { email: { concurrency: 5 } }`              | `concurrency` of each worker, or one `JobWorker.sharedConcurrency` for several              |
| `onJobFailure`                                       | `onSettled`                                                                                 |
| `JobStore`, `JobStore.named('durable')`              | `QueueBackend`, `QueueStore.named('durable')`                                               |
| `store.list({ name, states, metadata, cursor })`     | `queue.search({ name, state, metadata, after })`                                            |
| `store.counts()`, `pause`, `resume`                  | `queue.getCounts()`, `pause()`, `resume()`                                                  |
| `Flow.make(…).toLayer({ fanOut, collect })`          | [`JobFlow.runChildren`](flows.md#add-children-from-a-handler) in the parent's handler       |
| `flows: [DigestFlow]` of the children's worker       | [`StoreLink.layer([…])`](several-stores.md#flows-over-several-stores), once, in any program |
| `DrizzleJobStore`, `RedisJobStore`, `MemoryJobStore` | `PostgresBackend`, `RedisBackend`, `MemoryBackend`                                          |
| `TestJobStore.enqueuedOf(SendEmail)`                 | `TestQueue.dispatched(SendEmail)`, and `TestQueue.run` to run them through the handler      |
| `jobStoreConformance`                                | `testQueueBackend`                                                                          |

## What behaves differently

- **Priority is the other way round.** In effect-mq a higher number goes first, here a lower one. 0 is the first and the default, so what
  has to come before the usual needs the usual to have a number above it.
- **Finished jobs are kept by count**, 1,000 completed and 5,000 failed ones for each queue, unless you say otherwise.
- **Deduplication** is by a mode and not by a combination of fields. The key is the queue's, also across the job types of a group:

  | effect-mq                    | effect-queue                                                                                              |
  | ---------------------------- | --------------------------------------------------------------------------------------------------------- |
  | `{ key }`                    | `{ id }`                                                                                                  |
  | `{ key, ttl }`               | `{ id, mode: 'throttle', ttl }`                                                                           |
  | `{ key, ttl, extend: true }` | `{ id, mode: 'throttle', ttl, extend: true }`                                                             |
  | `{ key, replace: true }`     | `{ id, mode: 'debounce' }`, which also replaces a job that waits in line and not only one that is delayed |

- **Postgres without Drizzle.** The tables belong to the library: it makes them itself, or you run
  [its SQL](postgres.md#migrations) with your own tool, Drizzle's included. They are not a part of your Drizzle schema, so there are no typed
  queries, no foreign keys and no columns of your own on them. Use `metadata` and `search`, or join your own table by the job's id.
- **Dispatch in a transaction** works by `sql.withTransaction` of the same `SqlClient`. With Drizzle that is the client that its Effect driver
  was made with.
- **A flow's parent handler runs again from its start** once its children are done, in place of the two functions `fanOut` and `collect`. What comes
  before `runChildren` has to be safe to repeat.
- **Traces**: a job links to the trace of its dispatch. `trace: 'parent'` of the worker continues it, also for delayed jobs.
- **Test clock**: a store takes its time from its server and not from Effect's `Clock`. In memory it is the `Clock`.

## Move over

1. Add the new layer next to the old one, and the new workers next to the old workers.
2. Dispatch to the new queues, and move the schedules in the same deploy: `unschedule` the old key where you `upsert` the new one.
3. Let the old workers finish, delayed jobs included.
4. Drop the old tables with a migration.
