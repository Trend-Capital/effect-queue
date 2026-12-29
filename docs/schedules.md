# Schedules

A schedule is stored in the queue, and the workers of the queue run it. No other process has to be alive for that.

<!-- check run
const ReportQueue = JobQueue.define({
  name: 'report-render',
  payload: Schema.Struct({ kind: Schema.Literals(['daily', 'ping']) }),
});
-->

```ts
import { JobScheduler } from '@trendcapital/effect-queue';

yield* JobScheduler.upsert(ReportQueue, {
  id: 'nightly-report',
  cron: '0 3 * * *', // 5 fields, or 6 with seconds
  timeZone: 'Europe/Berlin', // optional; defaults to UTC
  payload: { kind: 'daily' },
  options: { attempts: 5 }, // optional, any dispatch option except jobId, delay and at
});

```

In the handler, `job.schedule` has the `id` of the schedule and `dueAt`: when this run was due, however late it is.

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

<!-- check run -->

```ts
yield* JobScheduler.get(ReportQueue, 'nightly-report'); // Option of { payload, timing, dueAt, runs, isPaused, ... }
yield* JobScheduler.list(ReportQueue, { limit: 100 }); // { schedules, unreadable, next }: `after: next` is the next page
yield* JobScheduler.trigger(ReportQueue, 'nightly-report'); // a job now; the next run stays when it is
yield* JobScheduler.pause(ReportQueue, 'nightly-report'); // until it is resumed; an upsert does not
yield* JobScheduler.resume(ReportQueue, 'nightly-report'); // from the next due time on
yield* JobScheduler.remove(ReportQueue, 'nightly-report'); // jobs that it added stay
```

For a `JobQueue.group`, pass the group to all of these but `upsert`, which takes `Work.producer(ReportSend)`.

## Schedules declared in code

`sync` makes the stored schedules of a named group the ones that you pass. It adds, changes and removes in one step, so
one that you delete from the code is gone with the next deploy. Schedules outside the group are not touched.

<!-- check run
const ReportQueue = JobQueue.define({
  name: 'report-render',
  payload: Schema.Struct({ kind: Schema.Literals(['daily', 'ping']) }),
});
-->

```ts
yield* JobScheduler.sync(ReportQueue, 'app', [
  { id: 'nightly-report', cron: '0 3 * * *', payload: { kind: 'daily' } },
  { id: 'heartbeat', every: '30 seconds', payload: { kind: 'ping' } },
]);
```

On a `JobQueue.group` each one also has the `type` of its jobs. During a rolling deploy the process that calls `sync`
last wins, so an old one that restarts late puts its own schedules back. To rule that out, pass a number that grows with
every deploy: `{ version: BUILD_NUMBER }`. A lower one than the last does nothing and returns `isOutdated: true`.

## Without storing anything

`JobScheduler.layer` (or `run`) is a scheduler that lives in your process. Use it if the payload has to be computed for each
run, or if the schedule should end with the process. Otherwise use a stored schedule.

```ts
const NightlyReport = JobScheduler.layer(ReportQueue, {
  id: 'nightly-report',
  cron: '0 3 * * *',
  payload: (firesAt) => ({ month: firesAt.toISOString().slice(0, 7) }), // or a fixed payload
});
```

- It dispatches each run as a delayed job one fire time ahead, with the id `<scheduler id>:<fire time in epoch ms>`.
- Run it in as many processes as you like: dispatching an existing id is a no-op, so each run happens once. With
  `removeOnComplete: true` a run can repeat, if a scheduler starts within a round trip of it.
- Fire times that pass while no scheduler runs are skipped, not caught up.
