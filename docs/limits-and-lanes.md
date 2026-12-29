# Limits and lanes

## Limits of a queue

A worker's `concurrency` is its own, and its `limiter` is fixed in its code. The limits of a queue are stored with it, hold
on all workers together, and can be changed while they run:

<!-- check run -->

```ts
yield* EmailQueue.setLimits({ concurrency: 50, rate: { max: 100, duration: '1 second' } });
yield* EmailQueue.getLimits(); // { concurrency: 50, rate: { max: 100, duration: 1000 } }
yield* EmailQueue.setLimits({}); // no limits

yield* EmailQueue.rateLimit('30 seconds'); // no worker starts a job for that long
yield* EmailQueue.getRateLimitDelay(); // milliseconds until one may start: 0 if now
yield* EmailQueue.clearRateLimit(); // go on now
```

A handler that is told to slow down stops the queue in the same step that puts its job back:

```ts
if (response.status === 429) {
  return yield* new RateLimitedError({ delay: retryAfter, reason: 'status 429' });
}
```

- `concurrency` is the most jobs that are `active` at once. The jobs of a worker that crashed count until the stalled
  sweep recovers them.
- `rate` lets `max` jobs start in each window of `duration`. A window begins with the first job after the last window. So
  around the end of one, up to twice `max` can start in a short time.
- Every limit that applies has to have room: these two, a stop by `rateLimit`, and the worker's `concurrency` and
  `limiter`. A refused claim uses up none of them.
- `setLimits` replaces all limits of the queue. Jobs that run already go on, and count. Waiting workers notice a change at once, or
  within about 100 ms if a rate limit held them. It holds for the claims that begin after it: on Postgres, one that was under way
  as a queue got its first limits can still take the jobs it asked for.
- A second stop can make the first one longer, not shorter. `clearRateLimit` ends a stop and also starts a new window of
  the queue's `rate`. It leaves the workers' `limiter` alone.
- A release by `RateLimitedError` counts for `attemptsStarted` and not for `attempts`, so a job can be released any number
  of times. Use `RetryLaterError` when only this job has to wait.
- **Upgrade every worker before you use them.** A worker of an earlier version does not know the limits and claims past them.

## Lanes: fair shares for tenants

Without lanes a queue is one line, so a tenant that adds 100,000 jobs holds up everybody after it. Give each job a `lane`,
and the workers serve the lanes in turn:

<!-- check run -->

```ts
const ReportQueue = JobQueue.define({
  name: 'report-render',
  payload: Schema.Struct({ tenantId: Schema.String, reportId: Schema.String }),
  lane: ({ tenantId }) => tenantId, // of every job, also of schedules and flows
});

yield* ReportQueue.dispatch({ tenantId: 'big-tenant', reportId: 'r1' }, { lane: 'big-tenant' }); // or for one job; it wins over the definition's
```

**Once a lane has a job that may run, no other lane is served twice before it is served.** So with 100 busy tenants, a new
one waits for at most 100 jobs to start, however many are waiting.

A lane is any string of 1 to 512 characters without a NUL character: a tenant, an account, a host. Nobody has to create or delete one. It
is not the job's type, which says how to run it, nor a [deduplication key](dispatching.md#deduplication), which drops jobs.

Each lane can have a concurrency and a rate of its own, next to those of the queue:

<!-- check run -->

```ts
yield* ReportQueue.setLimits({
  concurrency: 50, // of the queue
  perLane: { concurrency: 5, rate: { max: 100, duration: '1 minute' } }, // of each lane
});
yield* ReportQueue.setLimits({ concurrency: 20 }, { lane: 'big-tenant' }); // of this one, in place of `perLane`
yield* ReportQueue.setLimits(undefined, { lane: 'big-tenant' }); // `perLane` holds again

yield* ReportQueue.pause({ lane: 'big-tenant' }); // until it is resumed
yield* ReportQueue.rateLimit('30 seconds', { lane: 'big-tenant' });
yield* ReportQueue.clearRateLimit({ lane: 'big-tenant' });

yield* ReportQueue.getLane('big-tenant');
// { lane, waiting: 1200, active: 5, isPaused: false, limits: undefined, rateLimitDelay: 0 }
const { lanes, next } = yield* ReportQueue.listLanes({ limit: 100 }); // those with waiting jobs, by name
yield* ReportQueue.listLanes({ after: next }); // the next page
```

A handler that is told to slow down for one tenant stops only the lane of its job:

```ts
return yield* new RateLimitedError({ delay: retryAfter, scope: 'lane' }); // a job without a lane waits by itself
```

- **Inside a lane** `priority`, `lifo` and age count as in a queue without lanes. **Between lanes they do not**: an urgent job of one
  tenant does not go before the turn of another.
- **Jobs without a lane** are one more lane together. `perLane` does not hold for it, and it cannot be paused or limited by itself.
- A delayed or retried job is in no lane until it is due. A flow's parent joins its lane when its children are done. A lane that had no
  job to run joins behind all others when it gets one, or when its limit, stop or pause is over.
- **A lane that is at its limit costs nothing** until it has room again: it is not looked at by a claim, and holds up no other lane.
- `setLimits` for a lane replaces both of its limits. `{}` is no limit at all for it, whatever `perLane` says. A longer `duration` holds from
  a lane's next window on.
- Limits and pauses of a lane stay until they are taken back, also while it has no jobs. Of any other lane nothing stays stored once its last
  job has ended and its rate's window is over.
- Lanes share what the workers can do, and `concurrency` of the queue and of the workers comes on top. A lane does not get slots that long jobs
  of other lanes hold, so use `perLane` if one tenant could fill them all.
- **Upgrade every process before you use lanes.** A worker of an earlier version does not find jobs with a lane, or takes them past
  their limits. Queues without lanes are not affected.
- A claim costs more once a queue has lanes, whatever their number: see the notes on [Redis](redis.md) and
  [Postgres](postgres.md).
