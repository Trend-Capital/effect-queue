# Several job types in one queue

A queue normally holds one kind of job. When many kinds should share workers, one concurrency limit and one priority
order, define each as a `JobType` and put them in a group:

<!-- check run -->

```ts
import { JobQueue, JobType, JobWorker } from '@trendcapital/effect-queue';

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
    'lead-process': { handler: ({ payload }) => processLead(payload.leadId), backoff: ({ attempt }) => 5_000 * 3 ** attempt },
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
- Metrics carry the type's name as `job`, except the counts of stalled jobs and of jobs cancelled before they ran; logs carry it as
  `jobName` and spans as `effect_queue.job.name`.
- A worker puts back a job whose type it does not know for 5 seconds, without counting an attempt, and logs a warning.
  So during a rolling deploy an old worker does not fail a new type's jobs. A type that no worker handles any more is
  put back until its jobs are removed. `getJob` fails on such a job, and `getJobs` lists it as
  [unreadable](jobs.md).
- With `indexName: true` a group's jobs can be [searched](jobs.md#metadata-and-search) by the name of their type. A `JobType` can
  have a `metadata` function like a queue's, and the group has the `index`.
- The name is stored inside the job's payload, so a group and a plain queue cannot share a queue name.
- To run the handlers in threads or processes, see [sandboxed groups](sandbox.md#a-group-in-a-sandbox).
