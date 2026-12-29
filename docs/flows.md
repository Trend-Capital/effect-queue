# Flows: a job that waits for other jobs

`JobFlow` dispatches a job together with the jobs it waits for, on any queues, in one atomic step:

<!-- check run -->

```ts
import { JobFlow } from '@trendcapital/effect-queue';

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
  children carry on. A child that is [cancelled](jobs.md#cancel), or removed before it finished, counts as failed. `onFailure` on
  a child says otherwise:

  | `onFailure`      | when the child fails for good                                                                   |
  | ---------------- | ----------------------------------------------------------------------------------------------- |
  | `fail` (default) | the parent fails at once. If it runs just then, it fails when it next waits for children        |
  | `ignore`         | the parent runs once every child has finished, and finds the failure among them                 |
  | `continue`       | the parent runs at once, while its other children go on                                         |
  | `remove`         | the parent forgets the child: it runs once the others have finished, and does not find this one |

- **To retry a flow, retry the child that failed** (`ExportQueue.retryJob(id)`): the parents that failed because of it wait
  again. `retryJob` on such a parent answers `'failed-by-child'`. If the child is gone, removed by hand or by its
  retention, it retries the parent, which then finds the failure among its children, as with `ignore`. `retryJobs` leaves such a
  parent out.
- A completed child can be retried too. A parent that still waits, or has finished, gets the new outcome in place of the
  old one. A parent that is in line or runs keeps the result it was given.
- The children's results are stored with the parent, so they are there even if the children themselves are deleted.
- Dispatching a flow whose root id exists is a no-op with `isDuplicate: true`. If only a child's id exists, nothing is
  added and the dispatch fails with `InvalidJobOptionsError`.
- `JobFlow.dispatchMany(flows)` adds many flows in one step, or none of them if one conflicts like that.
- Removing a parent does not remove its children, unless you say `remove(id, { children: true })`. That removes nothing if
  one of them is running. `cancel(id, { children: true })` stops a whole flow, running or not.

## Add children from a handler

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
  with `ChildResultMissingError`. `{ mode: 'outcomes' }` returns how each child ended instead.
- For thousands of children use `{ mode: 'discard' }`, which returns nothing, and `JobFlow.streamChildren` to read them.
- `JobFlow.waitForChildren(job, key)` waits without adding any. A parent that runs because a child with
  `onFailure: 'continue'` failed can wait for the others with it.
- If the id of a child exists already, no child is added and the attempt fails. A deduplication key is refused.
- With `JobWorker.take`, pass the error to `lease.fail(error)`.

For timers, signals, or steps too costly to run again, use a [workflow](workflows.md).

## Read and change a flow

<!-- check run -->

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
