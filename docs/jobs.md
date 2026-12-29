# Look at jobs and change them

<!-- check run -->

```ts
yield* EmailQueue.getJob(id); // Option<Job>: decoded payload and result, state, attempts, timestamps, progress
yield* EmailQueue.getJobs(JobState.FAILED, { offset: 0, limit: 50, order: 'asc' }); // { jobs, unreadable }
yield* EmailQueue.search({ state: JobState.FAILED, createdAfter: yesterday }); // also by metadata
yield* EmailQueue.getCounts(); // { waiting, delayed, active, completed, failed, cancelled, 'waiting-children' }
yield* EmailQueue.getOverview(); // the counts, settings and longest wait in one read
yield* EmailQueue.getCountsByPriority(); // of the waiting jobs, the first to run first: [{ priority, count }]
yield* EmailQueue.pause(); // no worker starts a job, until resume(). isPaused() tells
yield* EmailQueue.obliterate(); // deletes every job and setting of the queue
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
- There is more to read of a queue as a whole: [counts per minute](observability.md#counts-per-minute), and its
  [settings, longest wait and workers](observability.md#every-queue-at-once).

## Events

A stream of what happens to the jobs of a queue, from now on:

```ts
yield* EmailQueue.events().pipe(Stream.runForEach(Effect.log)); // added, active, progress, completed, failed, ...
```

With `subscribe` you know when it has started. So whatever you do next, you see all of it:

<!-- check run
…
yield* JobWorker.make(EmailQueue, sendEmail);
yield* program;
-->

```ts
const program = Effect.scoped(
  Effect.gen(function* () {
    const events = yield* EmailQueue.subscribe(); // it listens once this returns, and until the scope closes
    const { id } = yield* EmailQueue.dispatch({ to, subject });
    yield* events.pipe(
      Stream.filter((event) => event.jobId === id),
      Stream.takeUntil((event) => event.type === QueueEventType.COMPLETED || event.type === QueueEventType.FAILED),
      Stream.runForEach(Effect.log),
    );
  }),
);
```

- An event has a `type`, the `jobId`, a `timestamp` and a `detail`, such as the reason of a failure. Its `id` is for `events({ after: id })`,
  which goes on from there.
- A stream that loses its connection logs the error, reconnects and resumes after the last event it delivered, so nothing is
  skipped or repeated. It fails only if the store cannot be reached when it starts, or for an `after` that is not an event id.
- `publishEvent(detail, { jobId })` adds an event of your own, of the type `custom`. `detail` is any text, such as JSON.
- Events are for looking on. The store drops the oldest ones, and on Redis keeps about 10,000 for each queue. To wait for one job, use
  [`awaitResult`](dispatching.md#wait-for-the-result).
- On Redis each stream has a connection of its own while it runs.

## Change, retry and remove jobs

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

## Cancel

<!-- check run -->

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

## Metadata and search

<!-- check run -->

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
  yield* ReportQueue.search({ metadata: { tenant: 'acme' }, state: JobState.FAILED, limit: 50, after: page.next });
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

## Attempts

<!-- check run -->

```ts
yield* EmailQueue.getAttempts(id);
// [{ number: 1, outcome: 'retried', startedAt, endedAt, worker: '0Vf9…', count: 1,
//    error: { tag: 'MailError', message: 'refused', stack: 'at send (email.queue.ts:12:9)\nat send-mail (…)', cause: {…} } }]
```

- **Every run that did not complete is recorded**, in the same atomic step that ends it: `retried` and `failed` (also by a
  `timeout`, with the tag `JobTimeoutError`), `released` (`RetryLaterError`, `RateLimitedError`, a shutdown), `stalled` and
  `cancelled`. A job that completes the first time stores nothing. The option `recordAttempts: 'all'` also records completed runs, and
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

## Logs

<!-- check run -->

```ts
const handler = ({ log, payload }: JobContext<Email>) =>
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
