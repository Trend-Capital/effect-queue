# Testing

`TestQueue` takes the place of the store in the tests of a program that uses queues. It is the memory backend, with a clock
that moves only when a test says so. A test sees what was dispatched, and runs it through the real handler:

<!-- check run
const signUp = (to: string) => EmailQueue.dispatch({ to, subject: 'Welcome' }, { delay: '1 hour' });
-->

```ts
import { TestQueue } from '@trendcapital/effect-queue/testing';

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
    yield* JobScheduler.upsert(ReportQueue, { id: 'daily', cron: '0 9 * * *', timeZone: 'UTC', payload: { month: 'current' } });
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
days of a `DurableClock.sleep` pass, up to where the execution waits for something from outside. It waits for jobs that are in
the store, not for a fiber that is about to add one. So start an execution with `{ discard: true }` before it, or run
`Workflow.execute` with `fastForward`, but do not fork it and call `awaitIdle` right after.

**NestJS** apps have [helpers for it](../packages/nestjs/README.md#test) that need no Effect.

**Several stores.** `TestQueue.layerFor(ReportStore, …)` has a store for each of these besides the default one.

Two things differ from a worker in production. Unless its options say otherwise, a worker renews locks, sweeps and polls once
an hour, so that months pass in a moment. And it does not wait for its jobs when it stops.

## Test a backend of your own

A store that the library has no backend for needs an implementation of the `QueueBackend` service. The suite that defines
what one has to do comes with the package, and the library's own backends run through the same:

<!-- check
const MyBackend = { layer: Backend };
-->

```ts
// my-store.spec.ts
import { testQueueBackend } from '@trendcapital/effect-queue/testing/conformance';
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
