# Workers

A worker claims jobs from one queue and runs your handler for each. Start as many as you like, in any number of processes.

```ts
import { NodeRuntime } from '@effect/platform-node';
import { Effect, Layer } from 'effect';
import { JobWorker } from '@trendcapital/effect-queue';

const EmailWorker = JobWorker.layer(
  EmailQueue,
  ({ payload, attempt, updateProgress }) =>
    Effect.gen(function* () {
      yield* updateProgress({ step: 'sending' });
      return { messageId: yield* mailer.send(payload) };
    }),
  { concurrency: 10, limiter: { max: 100, duration: '1 second' }, timeout: '30 seconds' },
);

// A program that is only a worker. It runs until SIGTERM or SIGINT, and then lets its jobs end.
Layer.launch(EmailWorker).pipe(Effect.provide(Backend), NodeRuntime.runMain);
```

The job that a handler gets has its `id`, `payload`, `attempt` (from 1), `maxAttempts` and `record`, all that is stored of it, and
`updateProgress` and `log`. What becomes of the job:

| Outcome                                                                                  | Job                                                                                          |
| ---------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------- |
| success                                                                                  | completed; the result is encoded with the result schema and stored                           |
| `UnrecoverableError`                                                                     | failed at once                                                                               |
| a failure that `retryable` turns down                                                    | failed at once                                                                               |
| `RetryLaterError({ delay })`                                                             | put back after `delay` **without counting the attempt** (rate limits, open circuit breakers) |
| `WaitForChildrenError`, by [`JobFlow.runChildren`](flows.md#add-children-from-a-handler) | put aside until its children are done, **without counting the attempt**                      |
| `RateLimitedError({ delay })`                                                            | put back like that, and **no worker starts a job of the queue** for `delay`                  |
| `RateLimitedError({ delay, scope: 'lane' })`                                             | the same, for the jobs of its [lane](limits-and-lanes.md#lanes-fair-shares-for-tenants) only |
| interrupted (shutdown, `Effect.interrupt`)                                               | put back at once without counting the attempt                                                |
| anything, after `cancel`                                                                 | cancelled                                                                                    |
| a payload or result its schema rejects                                                   | failed at once                                                                               |
| any other failure, defect, or `timeout`                                                  | retried with backoff; failed once `attempts` are used up                                     |

`JobWorker.run` is the same worker as an Effect that runs until interrupted, and `JobWorker.make` starts it in the current
scope and returns a [handle](#control-a-running-worker). Whichever it is, shutdown is graceful:

1. The worker stops claiming.
2. In-flight jobs get `shutdownTimeout` (30 s) to finish, with their locks still renewed.
3. Anything still running is then interrupted and put back. If the store does not answer within 5 seconds, the worker
   stops anyway, with a warning, and the stalled sweep recovers the jobs it left. A handler that has finished by then keeps its
   result: a schema that takes its time to encode it has another 5 seconds.

## Options

| Option                             | Default  |                                                                                                                                                       |
| ---------------------------------- | -------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `name`                             |          | what to call the worker, as `workerName` in its logs                                                                                                  |
| `concurrency`                      | 1        | jobs at once: a number, or a `sharedConcurrency`                                                                                                      |
| `startPaused`                      | `false`  | claim nothing until `resume`                                                                                                                          |
| `timeout`                          | none     | longest that an attempt may run                                                                                                                       |
| `backoff`                          |          | see [Custom retry delays](#custom-retry-delays)                                                                                                       |
| `onSettled`                        |          | called with the job, its new state and the cause of a failure after each run, for logs and alerts                                                     |
| `limiter`                          | none     | `{ max, duration }`: claims per window, across the queue's workers                                                                                    |
| `maxAttemptsStarted`               | none     | fail a job that was started more often, also if it never failed: releases and stalls count here, runs before a `retryJob` do not                      |
| `removeOnComplete`, `removeOnFail` | by job   | what to keep, for jobs whose dispatch and definition do not say (or say the library's [default](../packages/effect-queue/README.md#options-of-a-job)) |
| `lockDuration`                     | 30 s     | how long a job stays locked if its worker is gone                                                                                                     |
| `lockRenewInterval`                | a third  | how often the locks are renewed                                                                                                                       |
| `stalledInterval`                  | 30 s     | how often the queue's workers look for jobs whose lock has lapsed                                                                                     |
| `heartbeatInterval`                | 10 s     | how often it tells the store that it is alive, for `getWorkers`; `false` keeps it off that list                                                       |
| `maxStalledCount`                  | 1        | how often a job may stall before it fails                                                                                                             |
| `shutdownTimeout`                  | 30 s     | how long a shutdown waits for jobs before it interrupts them                                                                                          |
| `blockTimeout`                     | 5 s      | longest wait before an idle worker asks again                                                                                                         |
| `captureLogs`                      | `false`  | what a handler logs with `Effect.log` goes to the job's [log](jobs.md#logs) too                                                                       |
| `trace`                            | `'link'` | see [Observability](observability.md)                                                                                                                 |

## Control a running worker

`JobWorker.make`, or `JobWorker.makeGroup` for [several job types](job-types.md), returns the worker as
soon as it runs. It stops when the scope closes.

<!-- check run -->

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
- `yield* EmailQueue.getWorkers()` lists the [workers that are alive](observability.md#every-queue-at-once), in every process.

Several workers of one process can share their concurrency, whatever their queues. They take turns while they all have
jobs waiting:

<!-- check run -->

```ts
const concurrency = JobWorker.sharedConcurrency(20);
yield* JobWorker.make(EmailQueue, sendEmail, { concurrency });
yield* JobWorker.make(ReportQueue, makeReport, { concurrency });
```

## Take jobs by hand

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
  `removeOnFail` and those of locks and stalls [as a worker does](#options). It recovers stalled jobs too, so a
  queue needs no worker besides. There is no span around the work, since it is yours.
- `lease.log` writes to the job's [log](jobs.md#logs), as in a handler.
- While it waits it holds a connection to the store, like an idle worker.
- `JobWorker.takeGroup(group)` takes a job of any type of a group: `lease.name` tells which, and narrows the rest.

## Typed errors

A failed job always has its `failedReason`, as text. With an `error` schema on the queue or the job type it also has the
error itself:

<!-- check run -->

```ts
class CardDeclinedError extends Schema.TaggedError<CardDeclinedError>()('CardDeclinedError', {
  code: Schema.String,
}) {}

const ChargeQueue = JobQueue.define({
  name: 'charge',
  payload: Schema.Struct({ orderId: Schema.String, amount: Schema.Number }),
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
- In a [flow](flows.md), `getChildren` gives the parent its failed children's errors.
  [`awaitResult`](dispatching.md#wait-for-the-result) fails with them.

## Custom retry delays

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

## With a circuit breaker

When a provider is down, a circuit breaker turns calls away at once. Put the job back then, or each rejection counts as an attempt and
jobs fail without ever reaching the provider:

```ts
const handler = ({ payload }: JobContext<Email>) =>
  callProvider(payload).pipe(
    breaker.execute({ key: 'provider' }),
    Effect.catchReason('CircuitBreakerError', 'CircuitOpen', (open) =>
      Effect.fail(new RetryLaterError({ delay: open.retryAfter, reason: 'circuit open' })),
    ),
  );
```

`breaker` is one of Effect's `CircuitBreaker`s.
