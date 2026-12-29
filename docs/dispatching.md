# Dispatching jobs

`dispatch` returns once the store has the job. What it does not say comes from the queue's `defaults`, and then from the
[library's](../packages/effect-queue/README.md#options-of-a-job).

<!-- check run -->

```ts
const { id, isDuplicate } = yield* EmailQueue.dispatch(
  { to: 'ada@example.com', subject: 'Welcome' },
  {
    jobId: 'welcome:ada', // if a job with this id is there, nothing is added
    delay: '10 minutes', // or `at`: a Date or DateTime
    priority: 0, // 0 to 2,097,151; the lowest runs first
    order: 'fifo', // or 'lifo': in front of the waiting jobs of its priority
    attempts: 3,
    backoff: { type: 'exponential', delay: 1_000, maxDelay: 60_000, jitter: 0.25 },
    removeOnComplete: { count: 1_000 },
    removeOnFail: { age: '7 days' },
    removeOnCancel: true, // without it, cancelled jobs are kept as removeOnFail says
    timeout: '1 minute', // of one attempt; if the worker has a `timeout` too, the shorter one applies
    metadata: { campaign: 'spring' }, // strings that are stored with the job
    lane: 'tenant-42', // lanes are served in turn
  },
);

yield* EmailQueue.dispatchMany(users.map((user) => ({ payload: { to: user.email, subject: 'Hi' } }))); // all of them or none
```

- `id` is the job's, and `isDuplicate` tells whether it was there already. A `jobId` is 1 to 512 characters without a NUL character.
- `at` is a time of the store's clock. One that has passed means no delay.
- A `lifo` job goes in front of every waiting job of its priority, so the one dispatched last runs first. That holds
  within a `dispatchMany` too: the last `lifo` job of the batch runs first. A job keeps the place it was dispatched to
  when it is delayed, retried or put back.
- See also [metadata](jobs.md#metadata-and-search) and [lanes](limits-and-lanes.md#lanes-fair-shares-for-tenants).
- **Upgrade every process of the queue before you use `lifo` or `at`.** An earlier version cannot read a `lifo` job on
  Redis, and does not wait for the time of a flow's parent or of a job that `keep-last` kept.

## One job per key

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

## Deduplication

Give dispatches a key, and those that share it become one job while a job holds the key:

<!-- check run -->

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
  [cancels](jobs.md#cancel) the job that holds it.
- `retryJob` does not take the key back: the retried job can run next to a newer one with the same key.
- An absorbed dispatch emits a `deduplicated` event.

## Wait for the result

<!-- check run
yield* JobWorker.make(ScoreQueue, () => Effect.succeed({ score: 1 }));
-->

```ts
const { score } = yield* ScoreQueue.execute({ leadId }, { waitTimeout: '10 seconds' }); // dispatch, and wait

const { id } = yield* ScoreQueue.dispatch({ leadId });
const later = yield* ScoreQueue.awaitResult(id, { timeout: '10 seconds' }); // from any process, before or after it ends
```

Both succeed with the decoded result, or fail with what became of the job:

| Error                                                                            | The job                                                                |
| -------------------------------------------------------------------------------- | ---------------------------------------------------------------------- |
| one of the definition's [`error` schema](workers.md#typed-errors)                | failed for good with that error                                        |
| `JobFailedError`                                                                 | failed for good with anything else; `message` is its `failedReason`    |
| `JobCancelledError`                                                              | was [cancelled](jobs.md#cancel), with the `reason` that was given      |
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
  they wait for: use a [flow](flows.md).
- **Upgrade every worker before you use it.** A worker of a version without `awaitResult` does not answer. Waits find out by
  themselves within about 30 s, but if the job was deleted as it ended, they get a `JobNotFoundError`.
