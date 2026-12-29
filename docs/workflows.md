# Workflows

`QueueWorkflowEngine` runs Effect's own workflows (`effect/workflow`) on the queue: long-running, multi-step
processes that survive restarts, in the style of Temporal, with nothing to operate but the Redis or Postgres the
queue already uses. The `effect` package has two engines for these workflows: an in-memory one for tests, and
`ClusterWorkflowEngine`, which needs an `effect/cluster` deployment (runners, shards, SQL message storage). This is
another. A workflow does not know which engine runs it.

<!-- check
class PaymentDeclined extends Schema.TaggedError<PaymentDeclined>()('PaymentDeclined', {}) {}
const charge = (_orderId: string, _amount: number) => Effect.succeed('charge-1');
const refund = (_chargeId: string) => Effect.void;
const ship = (_chargeId: string, _weightGrams: number) => Effect.succeed('track-1');
-->

```ts
import { Effect, Layer, Schema } from 'effect';
import { QueueWorkflowEngine } from '@trendcapital/effect-queue/workflow';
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

<!-- check
const OrderWorkflow = Workflow.make('Order', {
  payload: { orderId: Schema.String, amount: Schema.Number },
  success: Schema.Struct({ trackingCode: Schema.String }),
  idempotencyKey: ({ orderId }) => orderId,
});
const Packed = DurableDeferred.make('packed', { success: Schema.Struct({ weightGrams: Schema.Number }) });
-->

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
over RPC). [`examples/order`](../packages/effect-queue/examples/order) is a complete program.

## How it runs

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

## Steps that run as jobs

An activity runs inside the workflow's own run, in whichever process has it.
`JobStep.run` dispatches a job to one of your queues instead, and suspends the workflow until that job has finished:

<!-- check
const InvoiceQueue = JobQueue.define({
  name: 'invoice-create',
  payload: Schema.Struct({ orderId: Schema.String }),
  result: Schema.Struct({ invoiceUrl: Schema.String }),
});
const InvoiceWorkflow = Workflow.make('Invoice', {
  payload: { orderId: Schema.String, email: Schema.String },
  error: JobStepError,
  idempotencyKey: ({ orderId }) => orderId,
});
-->

```ts
import { JobStep } from '@trendcapital/effect-queue/workflow';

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
  [flow](flows.md)). That one shows up as `waiting-children` in the engine's counts.

## Listing executions

`QueueWorkflowEngine.listExecutions` streams an engine's executions, newest first. It reads a
page at a time as the stream is consumed and needs only the backend, so an admin process can call it without the
engine:

<!-- check run
const OrderWorkflow = Workflow.make('Order', { payload: {}, idempotencyKey: () => 'o' });
-->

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
every execution it rejects, and there is no search by payload or time.

## Options

Of `QueueWorkflowEngine.layer(options)`:

| Option           | Default    | Meaning                                                                                                                                                                                                                                                                            |
| ---------------- | ---------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `name`           | `workflow` | The engine's queue and state. Engines with one name on one backend share their executions.                                                                                                                                                                                         |
| `concurrency`    | 100        | Runs in progress at once in this process.                                                                                                                                                                                                                                          |
| `retention`      | forever    | How long a completed execution is kept. After that, executing the same payload starts over. A parent keeps its children's results itself. An `execute` that still waits when the result is deleted dies with a message that says so. Keep it longer than your callers can be away. |
| `defectAttempts` | 3          | Tries of a run that dies (see below) before the execution completes with the defect.                                                                                                                                                                                               |
| `worker`         |            | `lockDuration`, `lockRenewInterval`, `stalledInterval`, `heartbeatInterval`, `maxStalledCount`, `blockTimeout`, `shutdownTimeout` of the worker. `maxStalledCount` defaults to no limit.                                                                                           |

## What to know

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

## Effect's own tests on it

Effect's own engine tests (`WorkflowEngine.test.ts` and `DurableQueue.test.ts` of effect 4.2.2) are copied unchanged
into `packages/effect-queue/test/upstream` and run on this engine, over the memory backend, with every `bun run test`. Of 51, **44 pass**,
6 fail on purpose and run as expected failures, and 1 is skipped by Effect itself under Bun (it measures garbage
collection inside the in-memory engine). Effect's in-memory engine passes 50 and skips the same one
(`bun run test:upstream:baseline`). The six pin behaviour of a single process: two expect a suspended run's
finalizers to be kept until completion, two expect a defect to reach the caller at once, one expects shutdown to run
compensations, and one needs a timer's wake-up to land inside an activity that the replay here never has to wait
for. They are listed with reasons in `upstream-suite.util.ts` there.

## The state store

The engine is built on five `QueueBackend` methods that any code can use to remember something between jobs:

<!-- check run
const nextBatchJob = {} as NewJob;
-->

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
