# effect-queue design

An Effect-native job queue, and a durable workflow engine built on it. The platform-specific parts (the Redis
client, the thread used for sandboxed processing) are ordinary Effect layers, so they can be swapped without touching
application code.

Research behind these decisions: [`research/README.md`](../research/README.md).

## Goals

- **Typed end to end.** A queue is defined once with an Effect `Schema` for its payload and result. `dispatch` and
  the worker's handler both use those types.
- **Swappable parts.** The library depends only on Effect's portable services:

  | Part              | Service the library needs                             | Bun                     | Node                                   | Tests                 |
  | ----------------- | ----------------------------------------------------- | ----------------------- | -------------------------------------- | --------------------- |
  | Storage           | `QueueBackend`, implemented on `effect` `Redis.Redis` | `BunRedis.layer`        | `NodeRedis.layer`                      | `MemoryBackend.layer` |
  | Sandboxed handler | `effect` `Worker.WorkerPlatform` + `Worker.Spawner`   | `BunWorker.layer`       | `NodeWorker.layer` (threads or `fork`) | run inline            |
  | Worker entrypoint | `WorkerRunner.WorkerRunnerPlatform`                   | `BunWorkerRunner.layer` | `NodeWorkerRunner.layer`               | n/a                   |

  The backends are memory, Redis and Postgres. A new one implements the `QueueBackend` service and passes the conformance suite,
  which the package exports as `effect-queue/testing/conformance`. For tests of applications there is `effect-queue/testing`.

- **Production-grade correctness core:**
  - at-least-once delivery;
  - locks with a fencing token on every claim;
  - lock renewal;
  - stalled-job recovery;
  - retries with backoff;
  - delayed jobs;
  - priorities;
  - a rate limiter, and limits on concurrency and rate that are stored with the queue;
  - lanes that are served in turn, with limits of their own;
  - pause and resume;
  - retention;
  - progress;
  - an event stream;
  - graceful shutdown.

- **Durable workflows without a cluster.** Effect's `WorkflowEngine` service, implemented on `QueueBackend`, so
  `effect/workflow` programs get Temporal-style durability from the queue's own Redis or Postgres.

## Architecture

```
JobQueue.define({ name, payload, result, defaults })  -- typed definition, no runtime state
  ├─ dispatch / dispatchMany / getJob / search / getCounts / pause / resume / setLimits / cancel / events
  ├─ promote / changeDelay / changePriority / updatePayload / retryJob / remove, and promoteAll / retryJobs / drain / clean
  ├─ execute / awaitResult: every wait of a process shares one mailbox in the store, and one connection for it
  │    encode or decode with Schema, then call QueueBackend
JobWorker.make(queue, handler, options)               -- scoped; returns a handle; run and layer are made of it
  ├─ claim loop (one claim fills every free concurrency slot; blocking wait for work)
  ├─ lock renewal fiber (extends every held lock; interrupts a handler whose lock was lost)
  ├─ lock lapse fiber (interrupts a handler whose lock must have lapsed, when the store does not answer)
  ├─ stalled-job sweep fiber (throttled across workers by the backend)
  ├─ cancel check fiber (asks once a second which running jobs are to be cancelled; interrupts their handlers)
  ├─ schedule fiber (sleeps until the first schedule is due, then fires; every claim tells it when that is)
  └─ settles each job: complete / retry / fail, from the handler's Exit; the store answers what the job became
QueueBackend (service)
  ├─ MemoryBackend   -- process-local, Clock-driven (works with TestClock)
  ├─ RedisBackend    -- effect-queue/redis; atomic Lua per transition, Redis TIME for all timestamps
  └─ PostgresBackend -- effect-queue/postgres; SqlClient; SKIP LOCKED claims, LISTEN/NOTIFY wake-ups, clock_timestamp()
JobScheduler.upsert / sync / get / list / remove / trigger / pause / resume -- schedules in the store, run by the workers
JobScheduler.run(queue, { id, cron | every, payload }) -- scoped; dispatches each fire time as a delayed job
  └─ fire times from the store clock (QueueBackend.time); run id `<id>:<fire time>` dedupes across processes
Sandbox                                                -- effect-queue/sandbox; run the handler in a thread or process pool
  ├─ Sandbox.layerPool({ size })      -- worker side; starts, recycles, kills and replaces threads (`pool.sandbox.ts`)
  ├─ Sandbox.handler / make / layer   -- worker side; a handler that hands its job to a thread, and a worker with it
  └─ Sandbox.serve / serveGroup       -- thread side; layer for the entry file
QueueWorkflowEngine.layer({ name })                    -- effect-queue/workflow; Effect's WorkflowEngine on a QueueBackend
  ├─ one queue `<name>`: run jobs (`run/<generation>/<workflow>/<execution>`), timers (delayed `clock/...` jobs),
  │    `step/...` jobs that wait for a `JobStep`'s job on another queue, and retention (`expire/...`), processed by a
  │    JobWorker that starts with the first registered workflow
  └─ one state group per execution (`<workflow>/<execution>`) in QueueBackend's state store:
       `execution` (parents, pending wake, run token, generation, latest result), `payload`,
       `activity/<name>/<attempt>`, `deferred/<name>`, `child/<child group>`
Relay.layer({ namespace })                             -- effect-queue/relay; messages and leases between processes
  ├─ publisher (what comes while a publish is under way goes out together in the next)
  ├─ hub (one connection for all subscriptions of the process, open while there are any) -> a buffer for each subscriber
  └─ leases (renewed at a third of their time, given up at nine tenths)
RelayStore (service): MemoryRelay, RedisRelay (effect-queue/redis), PostgresRelay (effect-queue/postgres)
```

### Code layout

A feature of the store is a slice through the layers, so that features meet in as few files as possible. `cancel` is the
example to copy:

| File                                  | What it has                                              |
| ------------------------------------- | -------------------------------------------------------- |
| `backend/contract/cancel.type.ts`     | the operations every backend has, with what they promise |
| `backend/redis/cancel.redis.ts`       | its scripts, and `cancelOperations(internals)`           |
| `backend/postgres/cancel.postgres.ts` | the same on Postgres                                     |
| `backend/memory/cancel.memory.ts`     | the same in memory                                       |
| `queue/cancel.queue.ts`               | the methods that `JobQueue` and `JobQueueGroup` both get |
| `worker/cancel.worker.ts`             | what a worker does for it, if anything                   |
| `test/backend/cancel.spec.ts`         | the behaviour of the operations, once for every backend  |

`limits`, `lanes`, `flow`, `counts`, `workers` and `overview` are laid out in the same way (`worker/registry.worker.ts`
is the heartbeat). `monitor/` reads many queues at once and turns that into metrics. What the transitions of a backend
share is in `backend/<store>/internal.<store>.ts`, and for Redis in the `PRELUDE` of `redis.lua.ts`. The `*.backend.ts`
files have the core operations and spread the slices in.

The worker is split by what it does. `worker/job.worker.ts` puts the parts together and shuts them down, and
`lease.worker.ts` puts them together for a single job. `claim.worker.ts` claims and starts jobs, and is paused and resumed;
`slot.worker.ts` counts those that run, for one worker or several; `process.worker.ts` reads one job and runs its handler,
which `group.worker.ts` picks by the job's type; `history.worker.ts` sends what the handler logs; `settle.worker.ts` tells
the store the job's outcome, `lock.worker.ts` keeps the locks, and `stalled.worker.ts` recovers other workers' jobs. What
they share is in `internal.worker.ts`; options are in `job-worker.type.ts` and `worker-options.util.ts`.

`redis/` has the clients for more than one server. `node.redis.ts` is what they share: a client per server, sending again what
was refused, and a `Redis` service that finds the server for each command. `redis-cluster.service.ts` finds it by the hash slot
(`hash-slot.util.ts`), and `redis-failover.redis.ts` for `redis-sentinel.service.ts` and `redis-endpoint.service.ts`.

`link/` takes flows from one store to another: `store-link.service.ts` is the layer, `delivery.link.ts` starts a `send.link.ts` and a
`report.link.ts` for each two stores and looks after what crashes leave, `internal.link.ts` has the loop that both run in, and
`stand-in.util.ts` says what is stored.

The relay is all in `relay/`: `relay-store.service.ts` is what a store has to do, and `relay-store.<store>.ts` do it, for
Redis with the scripts in `relay.lua.ts`. On top are `publish.relay.ts`, `hub.relay.ts` and `lease.relay.ts`, which
`relay.service.ts` puts together. `relay-buffer.util.ts` decides what a slow or interrupted subscriber gets.

The dashboard is a package of its own, `packages/dashboard`. `src/dashboard.definition.ts` has the handler, `read.api.ts` and
`action.api.ts` what it answers, and `api.type.ts` the shapes that the page is compiled against. The page is in `page/`, one
`*.view.ts` for each view, and `page/build.ts` bundles it into `src/page.asset.ts`.

### State transitions

Every row is one atomic step of the store. A job is held by the token of its claim. Whatever settles it checks that
token first, and is refused with `LockLostError` if the lock has lapsed or belongs to another claim.

| From                                     | By                                                                                             | To                                                     |
| ---------------------------------------- | ---------------------------------------------------------------------------------------------- | ------------------------------------------------------ |
| (none)                                   | dispatch                                                                                       | `waiting`, `delayed`, `waiting-children`               |
| `delayed`                                | its due time, seen by a claim                                                                  | `waiting`                                              |
| `waiting`                                | claim                                                                                          | `active`                                               |
| `waiting-children`                       | the last pending child ends                                                                    | `waiting`, or `delayed` if it has a delay              |
| `waiting-children`                       | a child with `onFailure: 'fail'` fails                                                         | `failed`                                               |
| `waiting-children`                       | a child with `onFailure: 'continue'` fails                                                     | `waiting`, or `delayed` if it has a delay              |
| `waiting-children`                       | its last pending child fails with `onFailure: 'remove'`, is detached or removed as unprocessed | `waiting`, or `delayed` if it has a delay              |
| `active`, held, no cancel request        | complete / fail                                                                                | `completed` / `failed`                                 |
| `active`, held, no cancel request        | retry, release                                                                                 | `waiting`, or `delayed` if it has a delay              |
| `active`, held, no cancel request        | suspend, with a child pending                                                                  | `waiting-children`                                     |
| `active`, held, no cancel request        | suspend, with none pending                                                                     | `waiting`                                              |
| `active`, held, no cancel request        | suspend, after a child with `onFailure: 'fail'` failed                                         | `failed`                                               |
| `active`, held, with a cancel request    | complete, fail, retry, release, suspend                                                        | `cancelled`                                            |
| `active`, lock lapsed, no request        | stalled sweep                                                                                  | `waiting`, or `failed` over `maxStalledCount`          |
| `active`, lock lapsed, with a request    | stalled sweep                                                                                  | `cancelled`                                            |
| `waiting`, `delayed`, `waiting-children` | cancel                                                                                         | `cancelled`                                            |
| `active`, held or not                    | cancel                                                                                         | `active`, with a cancel request                        |
| `completed`, `failed`, `cancelled`       | cancel                                                                                         | unchanged                                              |
| `delayed`                                | `promote`, `promoteAll`                                                                        | `waiting`                                              |
| `waiting`, `delayed`                     | `changeDelay`                                                                                  | `delayed`, or `waiting` without a delay                |
| `waiting-children`                       | `changeDelay`                                                                                  | unchanged; the delay is for when its children end      |
| `waiting`, `delayed`, `waiting-children` | `changePriority`, `updatePayload`                                                              | unchanged, with another place in line or payload       |
| `completed`, `failed`, `cancelled`       | `updatePayload`                                                                                | unchanged, with another payload                        |
| `completed`, `failed`, `cancelled`       | `retryJob`, `retryJobs`                                                                        | `waiting`, or `waiting-children` if a child is pending |
| `failed`, by a child                     | `retryJob`, `retryJobs`                                                                        | unchanged                                              |
| `failed`, by one child only              | that child is retried                                                                          | `waiting-children`                                     |
| `waiting`; with `delayed` also `delayed` | `drain`                                                                                        | (none)                                                 |
| any but `active`                         | `remove`, `removeMany`, `clean`                                                                | (none)                                                 |
| any                                      | `copyJob`                                                                                      | unchanged; a new job is `waiting`                      |
| `completed`, `failed`, `cancelled`       | retention                                                                                      | (none)                                                 |
| `active`                                 | any of these operations                                                                        | unchanged, and the answer says so                      |
| stand-in, claimed before, not ended      | `cancel`                                                                                       | `waiting`, with the reason noted                       |
| reporter, ended, or its child has failed | its child is retried                                                                           | `waiting-children`                                     |

The last two rows are for the jobs of a [link between stores](#flows-across-stores).

A release can also stop the queue's claims for a time (`RateLimitedError`). That is part of the same step, also when the job
is to be cancelled.

A run that ends leaves an entry in the job's attempts in the same step: `retried`, `failed`, `released`, `stalled` or
`cancelled`, and `completed` if the job asks for all of them. A step that finds the job not running leaves none. The step
that deletes a job, whichever it is, deletes its attempts and its log.

What follows from it:

- **The first step to end a job wins**, because each step looks at the state that the last one left. A completion before
  the cancellation stands, and `cancel` answers `finished`. A completion after it ends the job as cancelled.
- **A settlement answers the state it really left the job in.** The worker takes its metrics, its reports and its
  search for a lost answer from that, never from what it asked for. So a new rule for how a job ends needs no change in
  the worker's settling.
- **A batch behaves like its settlements one by one, in order.** Each has its own answer, and retention keeps the same
  jobs. Redis trims once at the end of the script, so a limit there grows by one with each job that finishes after the
  one that set it.
- **Whatever takes a job out of `active` calls `wakeFreed`**, unless it claims next in the same step. Workers that found
  the queue at its `concurrency` wait for that. It does nothing on a queue without one.
- **Every way to end a job for good does the same five things** in the same step: it emits the event, answers whoever waits
  for the job, applies the retention, settles the deduplication key (adding what `keep-last` put aside), and tells the
  parent. They are in one
  function per backend: `endJob` in Lua and in memory, `settleEnded` on Postgres, and completing next to them.

### Schedules

A schedule is a row of its own, not a job. It has a `revision`, a number that the queue never uses twice and that
everything that happens to the schedule changes, its runs too. A worker fires in two calls: it reads what is due, works
out in TypeScript when each is due next, and sends both back. The store acts only if the schedule still has the
revision and the due time that the worker saw.

| From        | By                                        | To                                                       |
| ----------- | ----------------------------------------- | -------------------------------------------------------- |
| due         | firing, with its revision and due time    | due at the next time, or ended; its job is added         |
| due         | the same, later than `maxLateness`        | due at the next time, or ended; no job                   |
| any         | firing, with another revision or due time | unchanged, `refused`                                     |
| any or none | upsert, sync, resume, with its revision   | due at the time that was worked out, or paused, or ended |
| any or none | the same with another revision            | unchanged, `Conflict`: the caller reads again            |
| any         | pause                                     | paused, without a due time                               |
| any         | remove, or a sync of its group without it | (none)                                                   |

- **One job per due time** follows from the revision and not from the job's id, so it holds when the job is long gone. A
  worker that dies before the second call has done nothing, and one that dies after it has done all.
- **A schedule that is removed and made again cannot repeat a run.** Its revision is new, and a due time is only
  accepted if it is in the future by the store's clock or is the one that the schedule has.

### Lock order on Postgres

A transaction takes its row locks in this order, and one kind only after the kinds above it. Two transactions that both
do cannot wait for each other.

1. **Schedules**: first the row of the group, then the schedules by id. Firing takes them with `SKIP LOCKED`, and adds its
   jobs after. Nothing that holds a queue, job, key or child ever takes a schedule.
2. **The queue's row**, for a claim of a queue with limits or lanes, for a release that stops the queue, and for the
   dispatch of the first job with a lane. **Rows of lanes** are locked only by who holds it.
3. **Jobs.** Several jobs of one flow by `abs(sequence)`, from the highest to the lowest. A child is always added after its
   parent, so that is from child to parent, which is also the order in which ending a child reaches its parents. The
   sequence of a LIFO job is negative, hence `abs`. What locks several jobs at once and is not a claim (which skips locked
   rows) says `ORDER BY abs(sequence) DESC FOR UPDATE`.
4. **Deduplication keys**, sorted. A job of a flow has none, so no step has to go from a key to a parent.
5. **Records of children**, only with the parent locked.
6. **Index rows**, only with their job locked or added in the same transaction. No two jobs share one.
7. **Waits for a job**, only with the job locked, or the key that keeps a dispatch for later. What deletes waits by their
   mailbox says `SKIP LOCKED`.
8. **Log lines**, only with their job locked, or deleted just before. Nothing locks one first.

- What a dispatch or a settlement does to a lane is a row that it inserts (`lane_change`), so it waits for no claim, and
  two of them for no lane. The next claim books these rows while it has the queue's row: all of them, or a lane would lose turns to
  one with many changes before its own, but at most 100,000, which took 0.3 s.
- A claim with a worker's `limiter` on a queue without limits goes the other way round: it has locked waiting jobs when it
  comes to the queue's row. Nobody waits for those jobs while they hold the row, as claims skip locked jobs.
- A transaction ends jobs on one path to the root only. If a call ends several jobs, as a sweep does, each gets a
  transaction, or all of them are locked first, as `cancel` with `children: true` does.
- A dispatch has its keys before it knows the job that holds one, so it goes the other way round. It takes that job with
  `SKIP LOCKED`, and rolls back and waits without its keys if it is locked.
- Dispatches that share job ids insert them by id, but one with keys goes job by job and one of flows by queue first. Two of them
  can wait for each other, so what adds jobs runs again if Postgres ends such a deadlock (`retryDeadlock`). In a transaction of
  the caller's it fails, because all of that has to be done again.
- The counts per minute take part in no order: what counts skips the rows that others have, and never waits.
- Retention is the last step of a settlement: it deletes jobs in no order, and skips those that are locked, so nothing may
  be waited for after it.
- A job locks its parent only if the parent still has a record of it. Another job can have the parent's id by now, and
  that one is not above this job in any order.
- What locks a whole tree of jobs (`cancel` and `remove` with `children: true`) reads the tree, locks it in this order, and
  reads it again: a handler may have added children meanwhile. If there are more, it rolls back and starts over. If there
  are fewer, because one was detached, it goes by the second look.
- One case is left to Postgres's deadlock detection: a child that ends and is deleted at once (`removeOnComplete: true`)
  while its parent, which runs after a `continue`, adds a job with the same id. The child wants the parent, and the parent
  waits to see whether the id becomes free. One of the two is rolled back after a second, and its worker tries again.
- **An upgrade of the schema locks whole tables, so each of its statements is a transaction of its own.** In one transaction it
  held one table while it waited for the next, against jobs that use the same tables in another order: with four loops of
  dispatches and claims, 29 of 30 upgrades ended in a deadlock, and now none of 15. Each statement can run again, so a start that
  is cut short is finished by the next. A start that waited for another looks again first, and mostly finds nothing to do.
  The script for migration tools may have to run in one transaction. So its first statement locks all the tables at once, or
  gives them all back after 200 ms and tries again.
  It locks the jobs first, and so does every transaction (`begin`) and the statement of the batches. When those came to the jobs from the
  queue or the keys, the script held the one and waited for the other: with four loops of jobs with keys 6 of 12 tries took over 8 s, now all take 2 to 6 ms.
- **The statement that completes jobs in batches and claims the next waits for no lock**, so it is in no order. It skips
  jobs that are locked, and those with a key, a parent or a request to cancel, which need more rows. Each of those is
  settled in a transaction of its own, in the order above. (Settling jobs of several kinds in one statement deadlocked
  before.) The keys of a `debounce` that it frees as it claims are the exception: it locks them sorted, as everything does.
  Only a dispatch holds one of those, and it does not wait for a job meanwhile.
- `obliterate` takes everything in this order too, and deletes the jobs last: what is added while it waits then goes as a
  whole. The queue's row, its counts and its events have statements of their own after that, since a claim or a settlement can
  hold one of them while it waits for a job. Jobs that are added while it deletes are in no order, so it starts over after a
  deadlock.
- No transaction is open in two stores. A link does one step in one store, then one in the other.
- A row that was locked is found again by its key, not by its `ctid`, if the lock can have waited. After the wait that is the place of
  a newer version, which the rest of the statement does not see.
- What was read before a lock is taken may be old once it is. So the statement that takes the lock has the condition in
  it (Postgres checks it again after the wait), or the transaction reads again.

### Decisions (and why)

- **A full Redis is a store to be emptied.** Redis refuses a script only at its first write, and only if that write could take memory.
  So every script that settles, claims or recovers starts with a write that frees some or takes none (`insist`), and then runs
  to its end. What adds starts with one that may be refused, so it is refused as a whole.
- **What is gathered is bounded by its size too**, not only by its count (`MAX_BATCH_SIZE`): 200 results of 1 MB in one
  command block a Redis for as long as it takes to read them, and are over what some proxies let through.
- **Postgres must be `READ COMMITTED` by default.** Every statement here takes a lock and then goes by what is true after the
  wait, which a snapshot from before the wait cannot tell. Setting the level for each transaction instead would cost a round trip,
  and statements of their own have no place to say it. So the layer fails to build where the default is another one.
- **A cancellation is a request that stays with the job**, and not a message to a worker. A running job cannot be ended
  from outside: its handler may be anywhere, and only its worker can stop it. So `cancel` stores a request on the job,
  and from then on whatever would end its run ends it as cancelled: its completion, failure or retry, its worker's
  shutdown, or the stalled sweep if the worker is gone. No message can be lost, because none is needed for the outcome.
- **A busy worker asks once a second which of its jobs are to be cancelled.** That is one command per second for each
  worker with jobs running, however many there are, and none when it is idle. The alternatives were worse: renewing the
  locks could bring it along, but at the default of 10 s that is late, and renewing every second costs a write per job.
  A message needs a connection that a busy worker does not have (it listens only when idle), and would still need the
  question as a fallback, as pub/sub loses what is sent while a client reconnects.
- **An interrupted handler is settled as one that is put back**, cancelled or not. The store knows of the request, and
  makes it a cancellation. So the worker need not know why it was interrupted, and one that acts on an old answer puts a
  job back in place of losing it.
- **A cancelled child counts as a failed one**, with the reason `cancelled`, or `cancelled: <reason>`. A parent's policy
  is about not getting a result, and it does not get one. The parent of a cancelled job is failed, not cancelled:
  nobody asked for that.
- **Every operation on a stored job answers with what it did**, and none fails for an ordinary race: the caller cannot know
  the state a job is in by the time the store sees the call. So `retryJob` answers a word where it used to answer a
  boolean, which could not tell a job that is gone from one that runs.
- **A running job is never edited.** Its handler has the payload it was claimed with, and a retry must run the same one, or
  one job would have done half of each. A change and a claim are both one step of the store, so one comes first. On
  Postgres a claim skips a row that is locked by a change, and may go back to sleep: the change wakes a worker as it
  commits, also when it leaves the job in line or changes nothing.
- **A LIFO job has a negative sequence number**, from a counter of its own that goes down (on Postgres the one sequence,
  negated). The score stays `priority * 2^32 + sequence`, so it is in front of its priority and behind every lower one,
  the last dispatched first. The claim has nothing to know of it, and a FIFO job is stored in the same bytes. So the
  jobs of a priority have scores from `priority * 2^32` minus the LIFO jobs there have been, up to `priority * 2^32` plus
  the others. A batch behaves like dispatches one by one, so its last LIFO job runs first. The place belongs to the job:
  a delay, a retry or a new priority does not make it newer.
- **An operation on many jobs is a walk in short steps**, each an atomic script or transaction: 250 jobs on Redis (1,000 for
  `clean` of finished jobs, which has less to do for each), 500 on Postgres. One script for a whole queue would stop
  every queue of the server: at 100,000 jobs, for more than a second. The state of the walk is with the caller, so
  one that dies leaves nothing behind, and the next call does the rest.
- **A walk deals with the jobs that were there as it began**, or it might never end. It takes its bearings in its first
  step: the counters of the sequence numbers, so that a job dispatched later is left alone, and for `retryJobs` the
  last job to have ended, so that one that fails again is not retried again. It goes on from the last job that it left
  where it was, by its place in the order and not by an offset, so jobs that come and go do not make it miss any. On
  Redis it also reads only where such jobs can be: up to the last due time there was, and in each priority the scores
  between its two counters. Otherwise a queue that is dispatched to faster than a walk reads would keep it going.
- **`drain` repeats its walk until it finds nothing.** Removing a child can put its parent in line behind the walk, and a
  drained queue must not start a job that was there before. For the same reason it drops what `keep-last` had put aside
  for a job it removes, where `remove` adds it: `remove` is about that one job, and `drain` about the queue.
- **`clean` treats a finished job as retention does, and any other as `remove` does.** Nobody waits for a finished job, so
  its deletion is no event. 100,000 of them would only push the others out of the stream.
- **A parent that has been given its children's results keeps them.** When a completed child is retried, a parent that
  still waits has to wait for it again. One that is in line or runs may be reading the result, so its record stays as
  it is, whatever the new run comes to. A parent that has finished gets the new outcome, for when it is retried itself.
- **The attempts are written by the settlement, from a note of the worker.** The worker knows the error and itself, the
  store knows the run's number, its times and how it really ended. So the note travels with the settlement and the store
  makes the entry. A completion has no note, so the usual job sends and stores nothing for this.
- **Attempts are bounded by number and by bytes**: 20 entries of at most 8,000 bytes of error. Runs released in a row are
  one entry, because a rate-limited job can be released thousands of times, and would push out the failure that somebody
  is looking for. A stalled run has no worker on any backend: the sweep does not know it, and storing it with each claim
  would cost every job for the few that stall.
- **An error is stored by a list of what to keep**, its tag, message, stack and causes. A list of what to leave out would
  miss the next client that hangs a request on its error. Texts are not searched for secrets: that would find some of
  them, and be trusted to find all. The stack ends where Effect's run loop starts. Bun's stacks have those frames, and
  they would take the room of the ones that matter.
- **A log line does not wait for the store.** One call is under way at a time, and what is logged meanwhile goes in the next,
  so the number of calls follows the round trip and not the number of lines. The settlement waits for the last call,
  which is why no line is lost when a handler fails. The lines are not in the settlement itself: they can be many, and a
  settlement is retried. The buffer holds twice `keepLogs` at most, and counts what it leaves out.
- **Appending checks the lock token**, unlike BullMQ's `addLog`, so a run that was taken over cannot write into the log
  of the next. `getLogs` says for each line which run wrote it.
- **On Redis a queue notes that it has a history** (`hasHistory` in its `meta`). Until it does, removing a job does not look
  for the two keys that few jobs have. The mark stays until the queue is obliterated.
- **On Postgres attempts are a column and log lines are rows.** There are few attempts, always read together and written with
  the job's row. A log can be long, and is read by the page. It has an id of its own on the job (`log_id`), so a job that
  reuses an id never finds the lines of the one before it.
- **Job options that only some jobs have are stored by name.** The packed form on Redis has six places that never
  change, and then `name=value` for each option that is set. Nothing depends on how many there are, a version that does
  not know one leaves it out, and a job without any takes the same bytes as before.

- **A typed error is stored next to the reason, not in place of it.** `failedReason` is what every job has, whoever
  failed it: a sweep and a failed child have no error to encode. `error` is a second, optional string, encoded with the
  definition's schema where the handler ran. A failure that does not fit is not a mistake of the handler, and a stored
  one that no longer fits does not make the job unreadable, because the text is still there. The backends do not look
  into it, and a job without one stores nothing.
- **The `error` schema does not limit what a handler may fail with.** Making its error channel the schema's type would
  turn every library error into a conversion at the end of each handler, and defects and timeouts come through anyway.
- **An idempotency key is a job id.** Both promise one job while it is stored, so a second record would only be another
  thing to keep in step with the job. What a key may be and an id may not is hashed, and a group puts the type's name
  before it, since two types may well use the same order number.
- **`retryable`, `idempotencyKey` and `maxPayloadBytes` belong to the definition**, not to the job: they are functions or
  rules of the code. Only a job's `timeout` is stored, because the dispatch may choose it.

- **Whoever waits for a job leaves an address on it, and what ends the job sends the outcome there.** A process that waits
  has a _mailbox_ in the store. `awaitResult` reads the job's state and registers the wait in one atomic step, and every
  step that ends or removes a job puts the outcome in the mailboxes that are registered. So there is no moment in which an
  outcome could be missed, and it outlives a job that retention deletes in the same step. The alternatives: the event
  stream does not carry results and is trimmed; keeping every outcome for a while costs each job something, though hardly
  any is waited for; polling the job misses one that is deleted at once.
- **A job that nobody waits for pays nothing.** On Redis the address is a field of the job, which a settlement reads along
  with the others it needs. On Postgres it is a row in `eq_wait` and a flag on the job, `is_awaited`, that is null until
  somebody waits; settling returns it with the row and asks for no more. Commands, CPU and bytes per job did not change.
- **Pub/sub only says that there is something in the mailbox.** It may be lost, so nothing depends on it: a process looks
  into its mailbox when it is told to, when it has just subscribed, every 5 seconds, and every half second while it cannot
  listen. Answers stay in the store until they have been collected. From a settlement to its answer took 0.3 ms on Redis
  and 2.4 ms on Postgres (medians, on one machine), where the settlement itself took 0.1 and 1.4 ms.
- **All waits of a process share one mailbox and one connection**, on every queue. 5,000 that start together are registered
  in ten calls. The mailbox is there from the first wait until 5 seconds after the last. One whose process is gone is
  deleted after 5 minutes: by its expiry on Redis, by the next process that renews its own on Postgres.
  That one also deletes waits that have no mailbox any more: closing one skips the waits that are just being answered.
- **A wait has a number, and an answer is for the waits up to that number.** A job can fail, be retried by hand and be waited
  for again before the first answer has been collected. The number keeps the old outcome from the new wait. It also tells
  a dispatch that comes to another job's id which answers may be for it.
- **Waits are registered again after a failure and every 30 seconds.** The store may have forgotten one (a failover that
  lost the last writes), a worker of an older version answers nobody, and a process may have slept. A job that is then
  gone counts as not found only if there is no answer in the mailbox either.
- **`execute` adds the job and the wait in one step**, or on Postgres the wait first, under the id that the job will have.
  With `cancelOnInterrupt` it cannot be interrupted between the two, so there is no job that nobody knows of. It cancels
  only a job that it added itself.
- **What removes a job that has not ended has to answer it**, as `remove`, `removeMany`, `clean`, `drain` and
  `obliterate` do (`answer(..., 'removed')`). Retention need not: it deletes only jobs that have ended, and those have
  answered.

- **The sandbox speaks a protocol of its own, not Effect RPC** (`sandbox-message.type.ts`). RPC over `RpcClient` took 50 to 75 µs
  a job, most of it for streams, request ids and schemas that a private protocol between two halves of one library has no use
  for: 9 to 11 µs is what a message there and back costs. Now a job takes 13 to 25 µs, with the payload, the result and the
  error still encoded by the queue's schemas. It also hid what the pool has to know: when a thread is gone, and why. The
  thread is still made by Effect's `Worker.Spawner` and served by its `WorkerRunner`, so any platform with a worker layer works.
- **A thread has one job at a time.** Then a message need not say which job it is about, a crash costs exactly one job, and
  killing a thread for one job never harms another. More at once is what `size` is for.
- **The pool is callbacks on plain state, not fibers.** Every job passes through it twice, on the thread that the sandbox is there
  to relieve. The worker does not decode payloads for the same reason, unless its `backoff` looks at them, and stores the
  result as the thread encoded it.
- **A job is settled only once its thread has ended or answered.** After a kill the pool waits for the exit, or the next attempt
  could run next to the last one. The exception is a thread in a native call, which no runtime can end: after a second its job
  is settled anyway, with a warning, and the thread no longer counts. For a process, the last message can come after its exit,
  so the pool waits for the channel to close as well, or it would take a finished job for a crash.
- **An attempt starts when a thread takes the job**, so `timeout` does not count the time a job waits for one. With `concurrency` over
  `size`, or while threads start, a job would otherwise time out without having run.
- **The first thread has to start, or the layer fails.** A wrong path is a mistake in the program, and the time to say
  so is at its start: BullMQ finds out with the first job, and spends the attempts of every job on it. If a thread does
  not start later on, the pool pauses for longer each time. Jobs that have no thread at all go back with a
  `RetryLaterError`, since they have not run.
- **`killAfter` is an option and not Effect's `Worker.CloseTimeout`.** That is about closing a worker; this is also about one that goes
  on. BullMQ does not kill a handler that ignores its signal: the job stays active and the child stays busy.
- **A sandbox process ignores `SIGINT` and `SIGTERM`.** A terminal or a supervisor sends them to the whole process
  group. The worker then lets its jobs end, which it cannot if their processes are gone. The process ends when the
  worker closes its channel.
- **A sandbox process watches its parent from a thread of its own.** A closed channel ends an idle process and one that waits, but
  not one that never yields: it would run for ever after the worker was killed. The watcher compares `process.ppid` once a second.
  It costs 5 to 9 ms and MB at the start, and nothing per job.
- **What the thread threw is told by the thread.** `uncaughtExceptionMonitor` sends it before the thread ends, so that
  the history of the job says `Error: …` with its stack and not only an exit code. For what a thread cannot tell
  (`SIGKILL`, out of memory) there are the signal and the runtime's own error.
- **Memory is looked at after a job, not during one.** A limit that stops a job has to come from the runtime (`resourceLimits`,
  `--max-old-space-size`), as nothing else can stop a loop that allocates. What the pool can do is replace a thread that has
  grown. It measures the heap of a thread, because the resident memory is that of the whole process.
- **Progress from the sandbox is acknowledged**, so that `updateProgress` fails in the thread as it does inline: with
  `LockLostError` if the job is no longer ours. BullMQ sends and forgets. Log lines wait in the thread until the last ones are
  dealt with, so that a loop that logs fills neither the channel nor the memory.
- **Optional parts are subpath exports.** The root `effect-queue` is the core (queue, worker, scheduler, metrics, the
  memory backend, the `QueueBackend` contract, errors and types) and never imports the rest. `effect-queue/redis`,
  `effect-queue/postgres`, `effect-queue/sandbox` and `effect-queue/workflow` each pull in one area of `effect` (`persistence`,
  `sql`, `workers` and `workflow`), and `effect-queue/relay` and `effect-queue/testing` are only for who uses them. So an app
  only loads and type checks what it uses. A type checker reads every declaration file it reaches; with
  one entry, a memory-only app would check the Postgres backend's against its own `effect` and TypeScript.
  `packages/effect-queue/test/queue/public-api.spec.ts` walks the root's import graph to keep it that way.
- **An error has one name, and it is not in a namespace.** An application meets an error in a `catchTag` or a signature, often
  far from the module that fails with it. So the entry exports each by its own name, and never as `JobQueue.SomeError` too.
- **`subscribe` waits until it hears, and `events` does not.** `events()` is a stream, and a stream has no moment at which its
  reader knows that it has begun: on Postgres it first takes a connection and sends `LISTEN`, and what happened until then was
  missed. `subscribe()` is an effect in a scope that ends once the store listens, and gives the stream. So does the relay's.
- **The repo runs the TypeScript source, and npm gets a build.** `exports` lead to `src` here and to `dist` in the tarball, whose
  `package.json` is written when it is packed. effect-mq does the same, but swaps the file in place and back, so a failed
  pack leaves the wrong one behind; ours is written in a copy. The alternatives: `publishConfig.exports`, which Effect uses, is a
  feature of pnpm that npm and Bun ignore. A `bun` condition that leads to the source would give Bun users another program than
  the one that was checked. A condition of our own would have to be set for every tool that runs in the repo.
- **The compiled build is as fast as the source** (Redis, 30,000 jobs, 6 runs each, medians): 13.9 µs of CPU per job
  against 14.1 on Node and 15.1 against 14.9 on Bun, within the spread of the runs. On Node it takes 276 MB against 391,
  as Node does not have to compile TypeScript.
- **What a tarball does is checked where it is used**: installed, outside the repo, by an app (`consumer/`) that is compiled as
  a user's is. The same app is type checked against the source with the other packages, so it cannot fall behind.
- **`effect` is imported by module where its barrel is much bigger than the need.** `effect/http` for two small functions made every
  app load 47 more modules.
- **Time comes from the store.** Redis scripts read `TIME`, never the client clock. Effect's PersistedQueue scores
  delays with the client clock, so clock skew between hosts shifts delivery.
- **Every claim gets a fresh lock token.** Complete, retry, fail, progress and lock extension all check it, so a
  handler whose lock lapsed cannot settle a job another worker has re-claimed. Effect fixed exactly this bug in
  PersistedQueue after 4.0.5.
- **One claim fills every free slot.** A worker claims sequentially, so its throughput would be capped at one job per
  round trip whatever its `concurrency`. So the worker waits for one free slot, takes every other free slot, and claims
  that many jobs in one atomic call (one Lua script, one Postgres transaction). The batch adapts to load: the longer a
  claim takes, the more slots free up meanwhile. A batch shares the claim's lock token, which is safe because every
  settlement checks the job id and the token together. Under a limiter a batch gets what is left of the window.
- **A completed job leaves its slot before the store confirms it**, so the next claim does not wait a round trip for
  that answer. At most `concurrency` completions are unconfirmed at a time; beyond that a job keeps its slot, so a slow
  store holds the worker up instead of piling up. Its lock is renewed until the answer is in, and a shutdown waits for
  it. Retried and failed jobs keep their slot until they are settled.
- **A worker that is told of work and will not claim passes that on.** Redis wakes one worker per job, and a claim that
  finds nothing tells one worker when the next delayed job is due. If that worker was paused, filled its shared slots
  with another queue's jobs, or stops, nobody else would know until their `blockTimeout`. So it calls `wake`, which puts
  the token back. Postgres tells every worker, so there `wake` does nothing. A paused worker also gives its blocking
  connection back.
- **`pause` lets the claim under way run its jobs**, and waits for it. The other way, putting them back, costs a write
  per job and moves them in the order. Either way none is left behind locked.
- **`awaitIdle` sends a claim to find out.** That nothing runs here says nothing about a job that was dispatched just
  before. So an idle worker's wait is ended, and it is idle if a claim sent after the question finds nothing ready.
- **A handler may close its own worker's scope.** The shutdown would wait for the handler, which waits for the shutdown.
  So it leaves out the job that it is called from, which a fiber knows from its context (`CurrentRun`). That job's
  outcome is settled as usual, by its own fiber, if it returns before its lock lapses: nothing renews it any more.
- **Workers share a concurrency by sharing the count of free slots**, not by one loop over several queues. Each still has
  its own claims, its own wait for work and its own lock renewal, so one queue's trouble does not hold up another's. They
  stand in line for a free slot, and one that got it goes to the back.
- **A lease is a worker without a handler.** `take` reads, holds and settles its job with the same parts as a worker, so
  that a job fares the same with either: renewal, lapse watch, cancel check, retry rules, what happens to a payload that
  does not decode. What looks after a lease ends as soon as the job is settled, so a loop may take any number of jobs in
  one scope. If the store fails to settle a job, the lease goes on: the caller can try again, and learns if the first try
  had worked after all. A taker that is interrupted while its claim is under way waits for the answer, 5 seconds at most,
  and whenever it comes the job is put back. BullMQ's `getNextJob` leaves the stalled check, the renewal and the token to
  its caller; without them a job that takes longer than its lock runs twice.
- **A worker's `removeOnComplete` is only a default.** The dispatch and the definition know the job better. Stored
  options do not tell a retention that was chosen from the library's own default, and to store the difference would cost every
  job bytes; so a job that asks for exactly the default counts as not asking.
- **Postgres adds jobs in batches as well, but only those that can hold nobody up.** A dispatch waits for its commit, so with
  one statement each the disk sets the pace. Calls that find two statements of their queue under way gather behind them. After
  20 ms they go anyway, as one of the two may be stuck. An insert waits for another transaction only over the same id,
  so a job takes part if its id was made up for it (`hasOwnId`) and it has no deduplication key. What the server refuses together is
  sent again one by one, so no dispatch fails because of another. One that got no answer is not, because it may have gone
  through. A lone dispatch runs on its caller's fiber and costs what it did.
- **A claim waits for its commit to reach the disk, though it would be faster without.** `synchronous_commit = off` for claims that
  settle nothing took 1.2 ms off the 5 ms from a dispatch to the start of its job. But a crash of the server could then forget
  the claim of a job that runs, and another worker would start it at once instead of after its lock has expired.
- **Redis settles in batches, together with the next claim.** Settlements that arrive at about the same time go out in
  one script, and a claim sent meanwhile rides along at its end. So a worker with one slot runs one script per job, and
  one with twenty slots about one per twenty jobs. It is a detail of that backend: a settlement is still its own call
  with its own answer, only the jobs whose lock was lost are refused, and the script is one atomic step as before.
- **A script on Redis deals with plain jobs first, and loads the rest only for others.** Redis creates every function of a
  script anew on each call, called or not. With all features the shared functions took 11 µs per call, more than the
  commands of a job. So `add` and `settleAndClaim` start with a short path for plain jobs (`plain.lua.ts`), and
  the script with every feature sits in one function that is only called for what is not plain: a function that is not
  called costs next to nothing. Plain are a dispatch without delay, deduplication key, tags or `lifo`, and the completion of a
  job that belongs to no flow and that nobody awaits, on a queue without limits, index or cancel requests. A job
  that is not plain gives its place to the whole script, which goes on from there in the same atomic step. The two must do
  the same, so `redis-plain.spec.ts` runs random operations through both and compares every key they leave.
  Keep functions out of the plain path. It took a job from 60 µs of Redis time to 36 at a concurrency of 1.
- **Redis takes the jobs of dispatches made in the same moment in one script**, up to 100, each call with its own answer. A
  dispatch on its own waits for nobody: what is collected is sent when the current microtasks are done. If that script fails, all
  of its calls fail, as each could have by itself.
- **A worker with a single slot claims in the turn of the event loop in which it was answered.** With more slots, or slots
  shared by several workers, others get a turn first, which is what makes sharing fair.
- **A worker has up to four claims under way at once.** The loop sends one and waits for its answer. Slots that get free meanwhile
  are filled by another claim, as long as the last answer had a job for every slot. With one claim at a time such a slot waited
  for that answer and then for its own, 1.5 round trips on average, and its job was settled by a script without a claim. At a
  round trip of 2 ms, 20 slots and jobs of 1 ms, that made a worker 30% slower than one claim per job. It also halves the
  scripts where jobs trickle in, as from a sandbox. Jobs that end together still share one claim. Any other answer than a full one
  leaves it to the loop alone, which knows how to wait. A shutdown stops them all at once, and does not wait for the loop: that ends
  with the answer to its claim, and the slots of interrupted jobs would have been filled until then.
- **A job on Redis is stored small.** A new job is a hash of two fields: its payload, and one string with its priority,
  sequence, creation time and packed options. Counters appear once they are not zero, a waiting job has no `state`,
  and ids are 22 characters instead of the 36 of a UUID, because Redis keeps each id in several places. That took a job
  with a 200-byte payload from about 1,500 bytes to 670. The options are packed as in `job-options-codec.util.ts`.
- **Retry decisions are made in TypeScript, settlements in the store**: the worker computes the backoff
  and the backend applies the move atomically. So a worker can also take a `backoff` function, for curves the stored
  options cannot express. It is a worker option and not a job option because a function cannot be stored with a job.
- **Payloads are opaque strings in the store.** They are JSON-encoded with `Schema.toCodecJson` and never parsed in
  Lua (Redis cjson rejects lone surrogates). Custom job ids must be well-formed UTF-16 strings.
- **A group is a plain queue whose payload carries the job type's name.** `JobQueue.group` stores
  `{"name": ..., "payload": ...}`, so several job types share a queue's workers and priority order with no change to any
  backend and no Postgres migration. The cost: a store cannot count by type without reading the jobs, and finds jobs by
  type only for a group with `indexName`, which has the name in its index as well.
- **Search finds jobs by exact values that were declared.** `index` names the metadata fields to index, so a queue without
  it pays nothing, and a search by another field is a type error and not a slow scan. Metadata that is not indexed is
  stored and returned, and nothing more.
- **An index is a list per value, in the order of creation.** Creation time and sequence number never change, so an entry
  is written once and deleted once, whatever states the job goes through, and claims and settlements that keep the job
  cost nothing more. A list per value and state would answer "failed jobs of a tenant" faster and move an entry with every
  transition. Instead, a search reads the shortest list that applies (that of one of the values, or of the state) and
  checks the rest on the jobs. It looks at 1,000 jobs per call at the most, and returns where it stopped. On 200,000 jobs a
  page took 0.3 ms on Redis and 0.4 to 2.7 ms on Postgres (medians).
- **A cursor is the last place looked at, never an offset**: creation time and sequence number, or the sort key of the
  state's list. A job that stays keeps its place, so pages neither skip nor repeat it. It is checked before use, and names
  its order, so a cursor of another kind of search is refused.
- **Redis keeps a job's tags inside its `meta` string**, as the last optional part, with a plus for what is indexed. So
  they go wherever the options go (flows, `debounce`, what `keep-last` puts aside) with no argument more, and deleting a job
  needs no list of the fields that the queue indexes now. An index is a sorted set `index:<field>:<value>`; the score is the
  creation time and the member the sequence number and id. `hasIndex` in the queue's `meta` is set with its first entry;
  without it, deleting a job looks no further. A search checks each entry against the job itself, so what an older worker
  left behind is never returned, also if the id is in use again.
- **Postgres has a table for the index**, `eq_index`, with one row per value and its primary key as the only index. A GIN
  index on the job row would be written again by each update of a job, since its state changes; expression indexes would
  need a migration per field. The candidates are read from it first, and their jobs looked up by primary key, with the
  other conditions outside that lookup: inside it, a table without statistics made Postgres read every job of the state
  for each candidate (1.3 s instead of 2 ms).
- **Adapters are packages of their own.** The repository is a workspace, so the library keeps `effect` as its only
  dependency and `@effect-queue/nestjs` brings Nest.
- **One module of the NestJS adapter starts and stops everything that a Nest app does with its queues.** Nest starts
  modules by their distance from the root, the furthest first, and destroys them the other way round and one after
  another. So by default the services of the root module are destroyed while jobs still use them, and one worker claims
  jobs while the app waits for another. `QueueHooksModule` is given distance 0: it starts last and stops first, with
  all workers at once. Since 12.8 Nest puts global modules before all others, and with them every module that they inject
  from. So nothing injects from this one, and what others need of the workers is in `QueueRuntimeModule`. Nest promises no
  place that is before the root module's own hooks, so this leans on `distance`, which is not documented. The package
  check runs an app that is told to stop during a job on Nest 11.0.0, 12.7.6 and the newest. It checks every worker before it starts any. The connections are in a module of their own, which
  is given the greatest distance, so Nest destroys it last, after the global modules too. Workers start paused and go on
  once all are there: if one cannot start, the app does not, and no job has been done. Streams end between the workers
  and the server, since the server waits for the responses that they feed.
- **The NestJS adapter finds processors by the job type in their decorator**, over all modules of the app, as
  `@nestjs/bullmq` does, rather than by a list in the worker's options. A list had to name every class twice, and the
  check that every job type has exactly one processor needs no list. `processors` remains, to choose between two.
- **Injection tokens in the adapter are sentences**, `EffectQueueModule.forFeature(["work"])`, because Nest puts the
  token that it cannot find into its error. So the message says what to import. The connection of a store is a provider
  like any other, on which its queues and workers depend: that gives the order in which they start, and the error for a
  store that nobody connected.
- **`@OnWorkerEvent` is told by `onSettled` of the worker, not by the wrapper around the processor.** Around the processor, `completed`
  would come before the store has it, and nothing there knows whether a failure is retried.
- **What an app does not use of the NestJS adapter it does not load.** Redis, Postgres, the relay, the dashboard,
  sandboxes and helpers for tests are subpaths, and their packages optional peers. The root takes any layer as a
  `backend`, and `redis()` and `postgres()` only make the usual ones. They allow 100 connections to Redis, where the
  client has 10: each idle worker holds one, and an app with 11 workers would wait for ever without a word.
- **Payloads without Effect are `json<T>()` or a Standard Schema.** Both store what `JSON.stringify` makes of the value.
  `json` checks nothing at runtime, so its type refuses what JSON would change, such as a `Date`. A Standard Schema only
  goes one way, from input to output. So it is asked about the JSON of the value, at the dispatch and at the run, and
  what it returns at the dispatch is thrown away.
- **The dashboard in a Nest app is a controller, not middleware**, so that the app's guards decide who sees it. A module
  without guards and without `authorize` is a type of mistake that nobody notices, so it throws. Express and Fastify
  write the rest of a path differently, and Nest reads it when it starts: the controller gets its routes from the
  factory of a provider, which knows the adapter.
- **A sandbox thread of a Nest app is a Nest app**, made of the module that `serveProcessors` is given. Processors keep
  their constructors and hooks, also those that are request-scoped. A module that also has workers or listeners starts
  none there: they would take jobs of the queue in each thread, which would start threads of their own.
- **A worker puts back a job type it does not know**, instead of failing it like any payload it cannot decode. In a
  rolling deploy, new producers and old workers run side by side.
- **Single ready set ordered by `priority * 2^32 + sequence`.** Lower priority values run first; equal priorities are
  FIFO, unless a job is dispatched as LIFO. Priority is an integer in `[0, 2^21 - 1]`, default `0`. That is the most a
  double can hold exactly next to 2^32 sequence numbers, and it is BullMQ's limit too.
- **Deduplication keys are records of their own, not job ids.** A key names the job that holds it and how it is let go
  (`until-finished`, `throttle`, `debounce`, `keep-last`), so it can be freed before the job is gone and can outlive it.
  Every decision is made inside the store's own transition: the claim frees a `debounce` key, and whatever ends a job
  (completing, failing, cancelling, removal, the stalled sweep) frees its key and adds the dispatch that `keep-last` put aside. A
  crash cannot come between the two, so the last dispatch is never lost. Replacing a job that has not started changes it
  in place, so it keeps its id and its place in line; adding a new one would let a busy key push its own job back for
  ever.
- **On Postgres a dispatch locks its keys first, and never waits for a job while it holds one.** Settling a job locks
  the job and then its key. A dispatch goes the other way round, so it takes the job with `SKIP LOCKED`. A locked job
  that has not started may be about to, or not: a claim also locks delayed jobs that only came due, and jobs its rate
  limit has no room for. So the dispatch rolls back, waits for the job while it holds no key, and decides again. A bulk
  dispatch locks its keys in sorted order. Dispatches without a key are still one statement, which inserts its jobs by
  id, so that two of them with the same ids do not wait for each other.
- **A flow's parent keeps its own record of its children.** Whatever ends a child (completing, failing, cancelling,
  removal, the stalled sweep, obliterating its queue) also writes the outcome to the parent, in the same atomic step, on
  whichever queue the parent is. So a parent is never left waiting by a crash, and the results outlive the children,
  whose retention is their own. On Redis this needs one script to touch the keys of several queues, so on a cluster the
  queues of a flow [share a slot](#redis-on-several-servers), or the flow [goes over two stores](#flows-across-stores).
  The record is checked against the child's id and state before it changes, so a parent id that was used again is not
  mistaken for the old one.
- **A child is what gets retried, not its parent.** A parent waits only while a child is pending, and every pending child
  exists. If a failed parent could be put back to waiting for a child that had failed, and that child was then removed
  by its retention, it would wait for ever. So `retryJob` on the child reopens the parents above it, and on a parent
  that a child failed it does nothing and answers `failed-by-child`. Only once every such child is gone can the parent be
  retried itself. Its record of them then says `ignore`, so its handler sees the failures and nobody takes them for results.
  A retry of many leaves such parents out: whoever asks for one knows that its children are gone, and here nobody would.
- **A handler adds children by ending its run**, and runs again when they are done. It could also have kept its slot while
  it waits, but then a queue whose parents and children share their slots stops once every slot has a parent. So a
  suspension is a settlement like the others: one step checks the token, adds the children, records them with the
  parent and ends the claim. There is no moment at which children exist that the parent does not know of, or the other way
  round, whatever crashes.
- **A wait has a key, and the job remembers its waits** (`JobRecord.waits`: the key, and which children it added). That is
  how the handler tells which round it is in, and what makes adding the same children again do nothing: a run after a
  crash, a retry or `retryJob` finds the key and reads the results. BullMQ has the handler store a step in the job's data
  and call `moveToWaitingChildren` in a loop. There, adding the children, noting the step and waiting are three calls, and
  each gap between them is the handler's to deal with.
- **`runChildren` fails the handler with a typed error, and the worker settles it.** So it works wherever a handler's error
  is taken: in a plain worker, a group, a lease, a sandbox thread (the error is JSON) and a Nest processor (a rejection).
  The alternative was to park the handler's fiber and go on where it stopped, which needs a slot or a second handler
  function for what comes after. A handler that starts again and reads what is done is what workflows do here too, with
  the difference that only waits are remembered: everything else in the handler runs again.
- **A child whose id is taken fails the attempt.** That job may belong to another parent or have ended long ago, so there is
  no outcome to wait for. The store refuses the whole suspension and the job stays held, so the worker settles it as any
  failed attempt.
- **A wait counts neither as an attempt nor for `maxAttemptsStarted`.** Both are there for jobs that do not get on, and a
  job that has waited did. `attemptsStarted` does count each run, as it is what tells one claim from the next, so the
  limit is compared with the runs that did not end in a wait.
- **The failure of a child with `fail` counts whenever the parent waits**, not only at that moment. A `continue` can have the
  parent running when a `fail` comes in. Ending the running parent from outside is not possible (see cancellation), and
  forgetting the failure would make the result depend on a race. So it is recorded, and the parent fails when it next
  waits. A parent that never waits again has no use for its children, and may complete.
- **The place of a child among its siblings never changes.** Children that a handler adds get the next places, and one that
  is forgotten (`remove`, `detach`) leaves its place empty. So a wait is just its first place and a count, and results
  are read by place.
- **Results of an earlier wait are kept when one of those children is retried.** The handler has used them, and may have
  added other children because of them. For children of the latest wait the rule is the one for all flows (see
  above).
- **On Redis a big flow is put in place by several scripts, though it is added by one.** 10,000 jobs in one script would
  stop the server for more than 100 ms. So the jobs are staged in a list that nothing reads; one short script checks the
  token and decides; then the jobs are put in place, 200 per script. From the deciding script on, the parent counts all
  of them as pending, so it cannot run too early, and the lot is in the set `spawns`, from which the stalled sweep goes on
  if the process is gone. A cancellation in between marks the parent, and its children are not put in place any more. Up
  to 200 jobs it is one script.
- **`cancel` and `remove` with `children: true` stay one script on Redis**, 125 to 210 ms for 10,000 children. Their
  promise is all or nothing: `remove` does nothing if one job of the tree is running, and a parent that is to be cancelled
  must not get the results of some of its children on the way. In steps, that would need a mark on the tree that every
  claim looks at. `removeUnprocessedChildren` promises less, and goes in steps.
- **On Postgres a flow's rows are locked from child to parent** (see the lock order above). The stalled sweep used to
  fail all its jobs in one transaction; failing jobs of one flow that way deadlocked with failures of other jobs in it,
  4 times out of 4 in a test. Jobs that have a parent now get a transaction each.
- **Blocking wake-ups, not polling.** Producers push a token onto a marker list. Idle workers block on it with `BLPOP`
  over a connection from `Redis.reserve`, so the shared connection is never stalled. The workers of a client share four
  such connections (`waiter.redis.ts`). With one each, ten idle workers took the whole pool, and the eleventh never heard of
  a job. Up to four queues have a connection to themselves, and then a wait is one command. Past that a `BLPOP` is on the
  markers of several queues, and to add one, a token on a key of the connection's own makes it start over. A token for
  a queue whose worker has stopped waiting meanwhile goes back to the store. A claim that leaves more work
  re-arms the marker, so one wake-up chains through every idle worker. It also does when it leaves a delayed job that no
  idle worker was told to wait for: the queue remembers the due time it last gave a worker with nothing to claim. A
  reply that is 5 s overdue means the connection is dead, and it is replaced.
- **A lost lock interrupts the handler**, rather than letting it run on with only its result rejected, because
  another worker may already own the job. The store may be out of reach when that happens, so the worker also counts
  for itself: a lock must have lapsed `lockDuration` after its claim, or its last confirmed renewal, was sent, by the
  monotonic clock. A lapsed lock cannot be renewed in any backend, so nothing is lost by giving it up.
- **A store that went silent holds nothing up for good.** A connection can stay open and never answer. Claims and
  settlements are not interrupted, because one that is answered has to be acted on. So each runs in a fiber of its own,
  and the worker stops waiting for it: a settlement when its lock lapses, and in a shutdown either of them after 5
  seconds. What the store did with it is then unknown, and the stalled sweep recovers the job if need be. A renewal
  without an answer does not delay the next one, and an idle wait that the store does not end gets a new connection.
  A settlement is sent a second time if there is no answer after `lockDuration` although its lock is still renewed, over other
  connections. A job does not start if its claim was so slow that its lock may have lapsed and the renewal has no answer, or got one as late.
  A worker that runs on gives a claim up after `lockDuration` (at least 5 seconds) and sends another. Whatever the lost one
  claimed has lapsed by then, so it takes nothing from anybody. If its answer comes after all, the jobs go back in line.
  After twice that time the call is interrupted, for clients that then replace the connection: `PgClient` does, the Redis
  clients have one connection for everything and don't. `RedisEndpoint`, `RedisSentinel` and `RedisCluster` send a `PING`
  every so often and connect anew if it goes 10 seconds without an answer. An error is an answer.
  A handler that closes its own worker is still to be settled when nothing of the worker is left to look after that, so each of
  its calls then has a timer of its own. Otherwise one without an answer would keep a shared slot for good.
- **An outage is one line in the log.** Everything that asks the store in a loop reports to one record per store
  (`outage.util.ts`), not per worker or loop. The first failure is logged as an error, then one a minute with the number that was
  not logged, and one line once the loops that failed work again. The others are there at `Debug`. A failure that
  concerns a job, such as a settlement that did not arrive, is still logged each time.
- **Release without spending an attempt.** A handler can fail with `RetryLaterError({ delay })` (rate limited, circuit
  open), and shutdown interrupts in-flight jobs. Both put the job back without counting an attempt. This is the
  `CircuitBreaker` integration pattern verified in `research/effect-circuit-breaker.md`.
- **A queue's limits are part of the queue, not of a worker.** They have to hold over processes that know nothing of each
  other, and change without a deploy. The worker's `limiter` stays, for a limit that belongs to the code. Both apply, so
  the stricter one wins. In BullMQ a stored rate replaces the workers' own.
- **Concurrency counts the jobs in `active`**, and nothing else. A counter of its own would drift from the truth with each
  way to lose a job. So a crashed worker's jobs hold their slots until the stalled sweep, which is right: they may still
  run. On Redis it is one `SCARD`. On Postgres it is a count over the index of active jobs, so it costs as much as jobs
  are allowed to run.
- **A queue without limits pays nothing.** On Redis one more field comes with the `HMGET` of the queue's `meta` that a claim
  makes anyway, and on Postgres the limits are columns of the queue's row, which it reads anyway. Only if they are set
  does a claim read more, or lock the row.
- **On Postgres a claim looks before it locks.** Claims of a limited queue go one at a time, or two of them would both take
  the last slot. When the queue is full, every claim would line up only to be refused. So it looks without the lock first,
  and again with it.
- **A rate is a fixed window, stored by its beginning.** The end follows from the duration that is set when it is asked, so a
  changed rate applies to the window under way. A sliding window would need the time of each start.
- **A stop by `RateLimitedError` is in the same step as the release, before the claim that travels with it.** Otherwise that
  claim starts the next job, which gets the same answer. When a batch on Redis takes several scripts, the stops go in the
  last one, with the claim.
- **A worker listens while the queue's limits hold it**, for they can change. For a rate it waits 100 ms before it does,
  because each new job wakes it and would cost a refused claim. A worker held by its own `limiter` sleeps instead: only
  time helps it, and a wake-up token it took would be missing for a worker that has room.
- **Lanes are served by turns that are numbers.** Each lane with a job that may run has the number of its turn, and a claim takes the
  lowest, which then gets a new highest one. So a claim is one step in an ordered index, whatever the number of lanes, and the promise
  is easy to state: once a lane has a job that may run, no other is served twice before it. It is called a lane and not a group or a
  key, because `JobQueueGroup` and deduplication have these words.
- **A lane at its limit is not in that index.** It comes back by an event: a slot that gets free, a resume, new limits, or a
  time that a second index has. BullMQ Pro does the same with sets of limited, paused and full groups.
- **Priority counts inside a lane only.** Between lanes it would let one tenant's urgent jobs starve the others, which
  is what lanes are to prevent. Weights would go into the number a lane gets as its next turn.
- **Jobs without a lane are one lane more**, and keep their place while there are none. Their line is the queue's own,
  so a queue without lanes has nothing new in it, and one that begins to use them has nothing to move.
- **Limits of a lane are looked up and not copied to it.** Only a lane that has some of its own has a record of them. A
  change of `perLane` has to look at each lane that waits, because any may have to come or go. On Redis that takes
  several scripts of 500 lanes each, and a cursor in the queue's `meta`, so that claims finish what a caller leaves
  undone.
- **On Redis each lane has a sorted set for its waiting jobs, and `laneTurn` in `meta` says that the queue has lanes.**
  A claim takes the field away once no lane has a job, so the short path is open again. All of it is in `lanes.lua.ts`,
  whose functions are only made if a script needs them.
- **The window of a lane's rate has an end that is stored**, unlike that of a queue. The record of a lane goes once nothing is left of
  it, so a longer rate cannot bring a window back that was over. Clearing a stop or a window is a call of its own.
- **On Postgres a job that waits in a lane has the state `laned`** in its row, and `waiting` everywhere else. So the
  statements for queues without lanes do not find it, and their index has not grown. Its numbers are kept by claims
  alone, from the rows that adds and settlements leave in `lane_change`. Counters that these update themselves would
  make every dispatch of a tenant wait for the one before it to commit.
- **What a lane's books say is compared with the jobs** in `differential.spec.ts`: random steps on a store and in memory have to
  give the same answers, and after them each count and place of a lane has to be what a scan of all jobs gives.
- **Stored schedules are fired by every worker, without a lease.** A lease would save calls, but a holder that crashes
  would delay every run by the rest of it. All workers sleep until the due time and the store lets one through; when many
  are due at once, a worker that finds most of its page taken goes on at a random place among the rest. Claims
  carry the next due time (a field of the queue's hash on Redis, an index lookup on Postgres), so nobody polls: a queue
  without schedules costs no call, and one with schedules two per worker and due time.
- **The next run is a due time, not a job that waits.** BullMQ keeps it as a delayed job and makes the one after when it is
  processed. So a chain can end when that job is removed or its id is taken, and a queue that stands still
  stops its schedules. Here they add jobs also while the queue is paused or limited.
- **Cron is worked out in the worker**, not in the store: neither Lua nor SQL knows time zones as Effect's `Cron` does.
  A worker that cannot read a schedule, such as an old one with a newer kind, logs that and leaves it to others.
- **An expression for every hour goes through a clock change without a hole.** `Cron` leaves out the second pass of an hour
  that comes twice. That is right for a time of day and wrong for every 15 minutes, so those get `onDstOverlap: 'both'`.
- **`JobScheduler.run` stays what it was**, a process on top of dispatch that stores nothing but the next job. It can compute
  a payload for each run, which a store cannot, and it ends with its process. It computes fire times from the store
  clock and dispatches each run as a delayed job with the id `<id>:<fire time>`, one fire time ahead. The cost: missed
  fire times are not caught up, and with `removeOnComplete: true` a run can repeat if a scheduler starts within a round
  trip of it.
- **Observability is Effect's, not ours.** Spans, `Metric`s and `ErrorReporter` reports go wherever the app's exporters
  send them. If a tracer is installed, the dispatch span is stored on the job as a W3C `traceparent` (an opaque string
  to the backend) and each attempt's span links to it, the OpenTelemetry convention for messaging; `trace: 'parent'`
  makes it a child instead. Span names and attributes are those of the semantic conventions for messaging (checked
  against 1.45), and times are in seconds, as OpenTelemetry and Prometheus have them. The metrics have names of our own,
  not `messaging.process.duration`: the conventions have none for most of them. Only failures that end a job are
  reported, with the original cause, so error trackers group them by the handler's own error.
- **Counts per minute are kept by the store, in the step that ends a job.** BullMQ's workers ask for theirs, so the jobs
  settled by a worker without the option are missing, and so are minutes in which nothing ends. Here the queue has the
  setting (`keepCounts` in `meta`, `counts_keep_ms` in its row), which each settlement reads together with what it reads
  anyway, and the reader fills the gaps from the store's clock and says which minutes are partial. The rule on every
  backend: one count per `completed`, `failed` or `cancelled` event.
  - On Redis a batch adds up its outcomes and writes them once, to a hash per hour that expires by itself, so nothing has
    to be trimmed. An hour per hash keeps it a listpack, and a read of an hour touches two keys.
  - On Postgres a row per queue and minute would make all settlements of a queue wait for each other. So a settlement
    adds to any row of the minute that no other transaction holds (`SKIP LOCKED`), or else adds a row: as many rows as
    settle at once. The first of a new minute merges the rows of those before into one each, adds them to the row that has
    the total (minute 0), and deletes what is too old. The parts of the statement that count are only sent for queues that
    this process has seen counting; as each settlement returns the setting, the one that finds out counts in a statement
    of its own, in the same transaction.
- **Workers say that they are alive with a heartbeat of their own**, every 10 seconds, and are dead after three missed ones by
  the store's clock. BullMQ names its Redis connections and reads `CLIENT LIST`, which shows the clients of a proxy instead
  of the workers, is refused by some hosts, and has no equal on Postgres. The renewal of locks could carry it, but an idle
  worker holds none. The heartbeat is not part of the claims, so it costs the same however many jobs there are. A failure to
  report is logged once per outage and stops nothing. What is left of dead workers goes with the next report on the queue, or
  expires (Redis).
- **A store keeps a list of its queues.** On Redis a queue is added in the step that gives out its first sequence number, or
  first sets something, so an `add` later on pays only a comparison. Queues from before the list are found with one scan per
  store. On Postgres the list is the table of queues.
- **The oldest waiting job is searched for, not stored.** The line is sorted by priority and sequence, and a job that was put back
  keeps its place, so the first one has not always waited the longest. An overview looks at jobs from the front of each
  priority until one was created after the best so far began to wait, which is the second one unless jobs were retried or delayed.
  Redis stops after 1,000 jobs, because a script blocks it, and Postgres after 1,000 for each of 20 priorities.
- **Metrics about the store have other names than those about a process.** `effect_queue_finished_jobs_total` is what
  the store counted over all workers, and `effect_queue_jobs_settled_total` what one process did, so that adding up
  either is right on its own and nobody adds the two.
- **Postgres `add` joins the caller's transaction.** It is one statement on the `SqlClient` in context, with
  `pg_notify` for the wake-up, so a dispatch inside `sql.withTransaction` is committed or rolled back with the
  caller's writes, and workers are only woken on commit. It never locks the queue row, so a long caller transaction
  does not hold up claims.
- **Postgres events are read by transaction age, not id.** Concurrent transactions commit their `bigserial` ids out
  of order, so a reader polling `id > last` would skip events. Event ids are `<xid>-<id>`, and a stream reads only
  events from transactions older than every running one (`pg_snapshot_xmin`). Nothing is skipped; a long
  transaction anywhere on the server that has written something delays events until it ends.
  A transaction can be older than the job it writes about: one that began first and then waited for a row. Its own `xid`
  would sort its events before those that it waited for. So an event takes the `xid` to sort by from the newest transaction that its
  statement can see, if that is newer, and the column `writer` has the transaction that decides if it can be read yet.
- **A Postgres statement that changes some jobs finds them first, in a subquery that runs once**
  (`ctid = ANY(ARRAY(SELECT ... FOR UPDATE SKIP LOCKED))`). The planner's statistics know nothing of a queue that is new
  or was empty until now, and with `id IN (SELECT ...)` it then read the whole queue on every claim, or ran the
  subquery once for each job: with 20,000 jobs waiting, a sweep of 500 stalled ones took 1.9 s, and now takes 12 ms.
- **On Postgres jobs are completed in batches, and the claim for the next ones goes along**, as on Redis: one statement, one
  round trip and one commit. A completion waits a few turns of the event loop for others and for a claim. Before, each
  completion was a transaction of three round trips and each claim one of six. With 5,000 jobs of 1 kB and 20 slots, that
  took the client from 140 to about 45 us per job, the server from 238 to 80 us, and the drain from 5,000 to 10,000 jobs/s
  (without waiting for the disk). The parts:
  - One job must not hold up or fail the others: see the lock order above, and if the server refuses the statement each job is
    settled by itself.
  - With a `concurrency`, a job that ends hands its slot to the claim in the same statement. No other claim has to be kept
    away for that, so it does not lock the queue's row. All other claims under limits still do.
  - It notifies other workers only if it leaves due jobs that it had locked, or frees slots that it does not fill. A claim used
    to notify whenever jobs were left, and commits that notify go one at a time on the whole server.
- **Postgres keeps index entries of deleted jobs while any transaction that could see them is open**, and a queue deletes at
  the end where it looks. With a transaction open elsewhere the drain fell from 3,000 to 540 jobs/s in 30 s. So
  once a look from the start of an index takes over 5 ms, the next ones start where the last one found something, and
  looks from the start take a twentieth of the time (`scan-start.util.ts`). And no lookup by id may use the small index of the
  active jobs (`isActive`). Now it stays between 7,900 and 9,500 jobs/s for as long as measured, 50 s.
- **Prepared statements are planned again when one turns slow** (`plan.util.ts`). Postgres keeps the plan it made while a table
  was small, until the table is analyzed: after 100,000 jobs were added to an empty queue, a claim and a completion took
  17 to 29 ms, now 1.6 ms.
- **Whatever listens on one Postgres client shares a connection** (`listen.postgres.ts`). `PgClient.listen` reserves one for each
  channel, so ten idle workers held the whole pool of ten, and every later statement of the program waited for ever. The
  first to listen now reserves a connection, the others add their channels to it, and the last gives it back. If it is lost, all of
  them hear of it and listen anew. `PgClient` has no public way to put several channels on one connection, so this
  finds the one inside by duck typing, and goes back to `PgClient.listen` if a later version hides it. Before it is used,
  another connection notifies it once: behind a pooler in transaction mode nothing would arrive, and workers have to poll.
- **The columns of the job table are ordered by how often they change.** An update writes what differs between the old
  and the new row to the log, as one stretch from the first to the last difference. With the state in front of the
  payload that was the payload each time: 4,200 bytes for each job of 1 kB that is run, and with what changes at the end
  1,650. A tenth of each page is left free (`fillfactor`), so that more updates stay on their page: 1,190. Tables from
  before keep their order.
- **Events are in an `UNLOGGED` table with one index.** They were a fifth of all that a job writes to the log, and nobody
  needs them after a crash of the server. Someone who publishes the table for logical replication keeps it as it was.
- **The Postgres schema has a version**, in a comment on the queue table, and one list of statements that leads to it from nothing
  and from every version before (`schema.postgres.ts`). A start runs the list if the version is too low or a table, column or
  index is missing. `schemaSql` is the same list as a script, so there is no second way to get to a schema that could differ;
  a test compares them. A list of numbered steps would need the state of each step to be known in databases that never stored one.
- **On Postgres a retention count is approximate.** Finding the jobs past the limit means reading those within it, and
  doing so after every job took three quarters of the database's time at the default of 1,000. A process now trims once
  in every tenth of the limit, after the settlement and without waiting for the disk. Keeping the exact number in a counter would
  make the settlements of a queue wait for each other's commits. With a history of 100,000 jobs, a trim every 5,000 jobs instead
  of every 500 took the drain from about 7,500 to 10,500 jobs/s.
- **Workflows implement Effect's `WorkflowEngine`, not an API of our own.** `effect/workflow` already has the
  authoring model (`Workflow`, `Activity`, `DurableClock`, `DurableDeferred`) and treats the engine as a service:
  `WorkflowEngine.makeUnsafe` (`workflow/WorkflowEngine.ts:516`) turns a small encoded contract into the typed one.
  Effect ships an in-memory engine (`:742`), `ClusterWorkflowEngine` and a Cloudflare one. The cluster engine is the
  one "advertised as Temporal", and it cannot be reused piecemeal: runs, activities and deferreds are persisted
  entity messages (`cluster/ClusterWorkflowEngine.ts`, `Sharding`, `MessageStorage`), so it needs runners, shard
  assignment and SQL message storage. The Cloudflare engine (`platform/cloudflare/src/internal/workflowRuntime.ts`)
  shows the contract fits a plain store: an execution row, activity and deferred results, timers and a pending-wake
  flag. This engine has that shape, with a job where Cloudflare has a Durable Object alarm.
- **A keyed state store in `QueueBackend`, written atomically with jobs.** `getState` / `putState` / `removeState`:
  versioned string values in named groups under a queue, where one `putState` applies several writes, each optionally
  conditional on its key's version, and adds jobs, all or nothing. The engine needs exactly this: "store the deferred's
  result" and "add the job that wakes its workflow" must not be separable by a crash, and every change to an
  execution is a read, a decision in TypeScript and a conditional write that starts over on conflict. It is generic
  rather than workflow-shaped so the three backends stay small (one Lua script, one transaction under an advisory
  lock, one synchronous block) and the conformance suite can pin it down. The Lua for adding jobs is shared between
  `add` and `putState`.
- **A state write can also check keys that it does not change, by value.** `checks` in `putState` and the last argument
  of `removeState` name a value that a key must have (`undefined`: the key must not be there). Versions are not enough
  for this: they start at 1 again when a group is removed and written anew, so the first version of a restarted
  execution looks like the first of the one that was forgotten. The engine's record has a unique id in it, so its value
  is never the same for two executions.
- **Listing executions is a scan of the state store, newest first.** `listState` pages through the groups that have a
  key, so the engine keeps no second list that could disagree with the records. The order is that of creation, which
  never changes, so a page boundary stays put while executions run and new ones start; ordering by last change would
  move them between pages. Redis already had an index of groups (for `obliterate`) scored by a counter, and one script
  looks at no more than 1,000 of them, which is why a page may be short. Postgres gets a `sequence` column and an
  index; groups from before the column are listed last. Statuses are worked out from the record on reading. An index
  by status would add a write to every transition, for a query a dashboard makes now and then.
- **One job per execution and generation; the wake request lives in the state.** A wake sets `wake` on the execution
  record and adds the job `run/<generation>/…` in the same write. Custom-id dedup makes any number of wakes one job.
  The job's handler takes the request (and marks a run token), runs the workflow, stores the result, and runs again
  if a request arrived meanwhile. When it ends with nothing requested it moves the generation on in the write that
  stores the result, so a wake that arrives after that write gets a job with a new id instead of being deduplicated
  against the one about to be removed. That closes the lost-wake window without a "re-run if active" mode in every
  backend's `complete`. Two processes cannot replay one execution at once
  short of a lost lock, and a run that was taken over finds another token on the record and discards its result.
- **A wake that depends on a state write re-checks the record; one that does not may skip it.** Completing a
  deferred always writes the execution record, even when it already asks for a run, so the write fails and starts
  over if a run picked the request up in between: that run may have looked for the deferred before it was stored.
  A plain wake (resume, a finished child) leaves an existing request alone, because the state it announces was
  written before it read the record.
- **Completion is stored first, parents are woken second, the job completes last.** The process can stop between
  any two of these. The job is at-least-once, so a retry finds the execution complete and wakes the parents again,
  which is idempotent. A parent that registers concurrently either is on the list the completing write returned or
  reads the result. The job that forgets a completed execution wakes the parents too before it deletes anything, because
  with a short `retention` it can come before the retry. It deletes only the record that it read, so a late one leaves an
  execution alone that was started again in between.
- **Once the body of a workflow is over, what it has not seen stays unseen.** Compensations and finalizers cannot be taken
  back, and one of them may wait, and then the workflow is replayed. If the signal, the timer or the child that an
  interrupted workflow was waiting for has come meanwhile, the replay would go on past the wait and could even succeed,
  with half of its steps compensated. The same goes for the loser of an `Effect.race` that was not recorded. So before the
  first of them runs, the engine stores in the record the names of the results that the body had looked for in vain
  (`withheld`), and a replay is not told of them. It ends where the first run ended. This costs a write only when there is
  something to compensate or finalize, and something was missing.
- **A caller that waits does not start an execution again.** `execute` looks at the store until the execution is
  complete. If it is gone, it completed and its `retention` passed between two looks. Starting it anew, as a first
  `execute` would, runs the whole workflow a second time (with a very short retention again and again), so the caller gets
  a defect that says that the result is no longer stored.
- **Activities run inline in the run's job**, as in all three of Effect's engines: an `Activity`'s effect is a
  closure in the workflow body, so it can only run inside a replay. A finished activity's exit is stored with
  `ifVersion: 0`; a run that lost the race (it was taken over while still executing) adopts the stored exit, so every
  replay sees one result. The write also checks the execution's record. A process that was frozen while its execution
  completed, was forgotten and started again would otherwise leave its old results in the new execution, which would take
  them for its own. For the same reason a run that finds itself taken over or forgotten starts no further steps.
- **A step can be a job on a queue: `JobStep.run`, not an option of `Activity`.** Per-activity rate limits,
  concurrency and sandboxing are what a queue already has, but an activity's effect cannot leave the process its run is
  in, so the work has to be a handler that a worker has, named by a queue and a payload. Effect's `DurableQueue` has the
  same split, with a `PersistedQueue` of its own that has none of those features; a failed item there never completes
  its deferred, so the workflow waits for ever.
  - It is a flow: the user's job is the child of a `step/...` job on the engine's queue, with `onFailure: 'ignore'`. The
    parent runs once the child has finished, failed for good or been removed, on any process with the engine, and
    completes a deferred the way a timer does. So the user's worker needs no knowledge of workflows, and there is no
    window in which the outcome of a job can be lost: that was the reason to build flows first.
  - Both jobs have an id made of the execution record's id, the step's name and the attempt. A replay adds the flow
    again, which does nothing while either exists, and the outcome is stored before the parent is removed. No note of
    "dispatched" is kept: it would save a write on replay, and strand the workflow if the job was ever lost.
  - If someone detaches the user's job from its parent, or removes the parent, nothing will tell the workflow how that job
    ends. The step then fails with a `JobStepError`: at once if the parent is still there, and otherwise when a replay
    finds the job without it.
  - `run` needs a `JobStepRunner`, which only this engine's layer provides, so using it with another engine does not
    compile. The engine's contract has no place for it.
  - Dispatching counts as a running activity (`Workflow.wrapActivityResult`), so a sibling that suspends the run waits
    for it. Otherwise the second of two concurrent steps would only start once the first had finished.
- **A replay reads its history in one call.** Before a run that is not the first, the engine reads the execution's whole
  state group and answers finished steps from it. Results never change once stored, so what is found there is right;
  what is not found is looked for in the store, as it may have been stored since.
- **An activity right after another write begins without a read.** What a run asks the store before an activity is whether
  it has a result, and whether the execution is still its own and not interrupted. The write that began the run or stored
  the result before has just answered both, as it checks the record. So nothing is asked if that was less than 50 ms ago:
  an interrupt that came in this time is seen one step later, as if it had come in the middle of the activity. A row of
  activities is one round trip each and not two: with 1 ms of network delay, 1,000 that take no time went from 4.7 to 2.3 s
  (`bench:workflow --scenario replay --netem 1`). Where the store is on the same host, it makes no difference.
- **A parent does not hold its job while a child runs.** `execute` from inside a workflow registers the parent on the
  child and reports `Suspended`; the child's completion wakes it. So the run worker needs only
  ordinary concurrency.
- **A parent notes its children in its own state.** `child/<child group>` in the parent's group holds "started",
  then the child's result, and a replay reads the note before it looks at the child. Without it a parent that replays
  after a child's `retention` has passed would find no child and start it again. A child that completes writes its
  result into the note together with the wake, so the parent has it however late it looks: it may be suspended on
  something else, busy, or without a process to run it.
- **A suspended run is closed as abandoned.** Its scope is closed at once, marked as abandoned, which releases
  process-local resources and skips `Workflow.addFinalizer` callbacks and compensations; the run that completes the
  execution rebuilds them by replaying. Effect's in-memory engine keeps every suspended run's scope until completion,
  which cannot hold when the next run may be in another process; the cluster engine does the same as this one whenever
  an entity is passivated or moved (`closeRuns(pending, true)`, `cluster/ClusterWorkflowEngine.ts:543`). The same flag
  is set when a job is taken away (shutdown, a lost lock), so stopping a process compensates nothing.
- **Store failures inside a run are retried forever; outside, a few times.** The engine contract has no error
  channel, so a failed read would otherwise become a defect that `Workflow.intoResult` records as the workflow's
  failure. `ClusterWorkflowEngine` makes the same split (`retryPersistence`, `cluster/ClusterWorkflowEngine.ts:1060`).
- **Callers wait on runs through the queue's events.** A run ends as a completed job, so one `events()` stream per
  engine tells a caller in any process to look at the store again; this is what makes `execute` return promptly
  from a client-only process. The caller also looks by itself, after 10 ms and then half as long again each time, up to
  every 5 seconds. So it waits at most about half as long again as the run took, whatever becomes of the event: on
  Postgres events are polled every 500 ms, and held back while any long transaction that has written something is open
  on the server. `LISTEN` would not help with the second, and a `NOTIFY` for each finished run would add to the lock
  that already limits Postgres (see the measurements below).
- **A run that completes its own deferred asks for no replay.** `DurableDeferred.raceAll` and `into` record their
  result as a deferred of the running execution; treating that like a completion from outside made every such
  workflow replay once more at its next suspension. The wake is skipped only when the caller is the run's own
  instance and neither it nor one of its activities waits on that name (activity waits are noted on the run for
  this), which is the rule `ClusterWorkflowEngine` applies (`completedDeferreds`, `activityAwaits`).
- **A timer belongs to one execution record.** The record gets an id when it is first stored; a timer's job id and
  payload carry it, and a timer that fires for a completed, forgotten or restarted execution stores nothing. Before
  this, a timer that outlived its execution's `retention` shortened, or ended at once, the same sleep of the next
  execution of that payload. Timers are still not removed when their execution ends: that needs the engine to keep
  a list of them, and a leftover timer is now only a delayed job that does nothing.
- **A busy run looks in the store for the deferreds it waits on.** A completion in the run's own process interrupts
  it at once (`makeDeferredState`). One from another process, the usual case for a signal, only reaches the store,
  and a run racing it against an activity, or against `Effect.never`, would finish the activity first or never
  finish. So a run notes the names it looked for and did not find, and reads them every 250 ms while it has any.
  Every interruption of this kind is followed by a wake: the request stored with the deferred may already have
  been taken by the very run being interrupted.
- **A try that will be retried is thrown away whole.** `Workflow.intoResult` closes a dying run's scope with the
  defect, which would run compensations once per try. The engine marks such a run's scope as abandoned first, so
  only the try whose defect is recorded compensates. It marks the scope and not the instance, because
  `DurableDeferred.into` and `raceAll` give what runs inside them a copy of the instance.
- **Finalizers and compensations stop at the first that waits durably.** `Scope.close` would go on to the others, ahead
  of their turn and again in every replay until the wait is over. So they are skipped, the run is stored as suspended,
  and the replay closes up to the next wait.
- **Exits are stored as their schemas left them.** Activity and deferred values reach the engine already encoded,
  so they are stored with `Schema.Any` (a union with `Schema.Undefined` turned a typed error of `null` into
  `undefined` on the way back), activity defects with `Schema.Defect`, and deferred defects untouched, because the
  deferred's own schema has encoded them. An activity returns its exit as read back from that form, so a workflow
  that inspects a defect takes the same path on the first run as on a replay.
- **A state transaction survives losing its own answer.** A write can be applied and its answer lost, and the
  retry then reads the record the first attempt wrote. Deciding again from that record is wrong in the cases that
  matter most: a run that stored its final result finds itself "no longer running" and would skip waking the parents;
  one that stored "suspended, run again" finds its request gone and would stop. So the engine remembers the record
  of a write that got no answer, and reading back exactly that record means the first decision stands. The other keys of
  that write must be there too: two deferreds completed at once for a parked execution ask for the same wake and so write
  the same record, and the second would be lost if its write was refused.
- **A run that was taken over does not finalize.** A process whose lock lapsed without its noticing (its host was
  suspended) keeps running after another job has taken the execution. Its result was already ignored; as it exits it
  now also sees that the record names another run, and is thrown away like a try that will be retried, so a workflow
  that fails compensates once, in the run that replaced it.
- **Jobs the engine adds carry the trace context** of the span that started, woke or scheduled, as dispatched jobs
  do, so a run's `process` span links back to it. They are added with state writes and not through
  `dispatch`, so they do not count in `effect_queue_jobs_dispatched_total`.
- **Tests run on Vitest, on the Bun runtime.** `@effect/vitest` is what Effect documents and tests itself with
  (`it.effect` with `TestClock`, `it.live`), and Effect's CI runs its Bun package the same way
  (`bun run --bun vitest run`, `.github/workflows/check.yml`). Bun is required because `BunRedis` and `BunWorker`
  are under test. The queue's own test files run one at a time: measured on them, running files in parallel takes
  37 s instead of 280 s, but 3 of 18 parallel runs had one failure each, in two tests that measure short real
  intervals (a 200 ms lock renewed every 67 ms, a 100 ms retention age), and 3 of 3 sequential runs had none. The
  workflow tests were written to wait on state instead, and run in parallel as a second project (113 s instead of
  about 9 minutes; 3 of 3 runs clean after two order-dependent assertions were fixed). Everything in parallel at
  once takes 166 s and failed 5 of the queue's timing tests in the one run measured, so there is no script for it.
- **A queue names its store with the key of a service**, so the types say which layers a program needs. The default store is
  `QueueBackend` itself, and `JobQueue<P, R, E>` still means a queue in it. The store is in the types of a handler's job as
  well: `runChildren` reads what the job waited for, and would otherwise look in the default store, where another job
  may have that queue and id. A worker never provides its own store as `QueueBackend`, as a handler that dispatches to
  a queue of the default store has to reach that one.
- **The dashboard is a web handler over `QueueBackend`**, `(request) => Promise<Response>`, because that is the one shape that Bun,
  Hono, Elysia, Effect and, with a small translation, Node's servers all take. It knows queues by name only, so it sees every
  queue of the store, and shows stored values and not decoded ones.
- **It finds its path by itself.** The API is what follows the last `/queue-api/` of the path (a dashboard at
  `/api/queues` took itself for a part of its `/api/`), and names of queues and jobs are only in the query, so it does
  not matter where it is mounted or whether the framework takes the prefix off. The page's own places are after the `#`,
  which a server never sees.
- **No dashboard is open by mistake.** `authorize` is required and has to say `true` or give a `DashboardAccess`; an object with any
  other field is refused, as all fields of `DashboardAccess` are optional and a session would pass for one. BullMQ's boards leave this
  to the reader of their documentation.
- **All browsers share one read** (`shared-read.util.ts`): a result is given to whoever asks for the same within the interval, and one
  that took long is kept for ten times as long. A failure is shared too. Polling was chosen over a stream: a stream needs every
  proxy in between not to buffer, holds a connection for each tab, and would save nothing, as the store is asked just as often.
  What is shared is read for everyone alike, and what somebody may not see is taken out for each answer.
- **The page is bundled ahead and committed**, as a TypeScript module with the document in a string. So the packages still build
  with `tsc` alone, there are no files to find at run time (which bundlers of apps break), and `Bun.build` is the only tool. The page
  has no framework: some functions that make DOM nodes, and `morph`, which brings what is there up to date and so
  keeps focus, selection and scroll position. `test/page.spec.ts` compares a digest of the sources, not the bundle, which differs
  between versions of Bun.
- **Script in a job cannot run, by two means that do not depend on each other.** The page only makes text nodes, and the browser is
  told to run one script by its hash and to refuse HTML from strings (Trusted Types). `test/browser.spec.ts` puts markup in every
  text that a job, a schedule or a worker can have, and looks at every view with a real Chrome.
- **`copyJob` is an operation of the backend.** A dashboard has no definition to dispatch with, and what it shows is redacted and
  decoded, so the copy is made where the stored job is.
- **Defaults** (the library's call; override per queue or per job):
  - `attempts: 3`;
  - exponential backoff from 1 s, capped at 5 min, with jitter;
  - keep the last 1000 completed jobs;
  - keep the last 5000 failed jobs;
  - lock 30 s, renewed every 10 s;
  - stalled sweep every 30 s;
  - `maxStalledCount: 1`.

## Testing

- **One conformance suite defines a backend, and the package exports it.** `src/testing/conformance` has a part for each file
  in `src/backend/contract`, and `core`. It runs unchanged on memory, Redis over BunRedis and NodeRedis, and Postgres with and
  without `LISTEN`, through the same `testQueueBackend` that others call, so it cannot rot; `conformance.spec.ts` fails when a
  file of the contract has no part, when we do not run one, or when a test for all backends is somewhere else. What only one
  store has (key layout, transactional dispatch, dropped connections, schema upgrades) has a spec of its own in
  `test/backend`.
  - It takes `describe`, `it` and `expect` from the caller. An optional peer on Vitest would have been less work, but Bun's,
    Jest's and Node's users would have had to install it. It uses only matchers that all of their `expect`s have.
  - Three parts are required, because every worker calls them. The rest can be left out by name, which a reader of the test
    file sees.
  - The suite waits in real time, because a store has a clock of its own. effect-mq's asks a store to take its time from
    Effect's `Clock`, which no database does.
- **`TestQueue` is the memory backend with a clock that knows when to move.** A test of an application should not say by how much
  to move it, since that repeats what the options say. So the layer has a `Supervisor`, by which it knows of every fiber
  whether it can run and what it waits for. Once none can, the clock goes to the first time that somebody waits for: the end
  of a sleep in a handler, a delayed job or the end of a rate limit that a worker will see to, a lock that will lapse. If there
  is none, the queue is idle. effect-mq's `TestJobStore` lists what was enqueued, and leaves the rest to the test.
  - Effect marks `Supervisor` as experimental. Only this entry loads it, so a change of it would not reach an application.
  - A fiber that waits for a promise looks like one that waits for ever. It gets a second of real time. A wait inside the worker
    is none of these, so each `Effect.callback` there says so with `WITHIN_PROGRAM`; one that does not costs a test a second.
  - A worker does its housekeeping once an hour in a test, and looks for cancellations only when there are some (`WorkerTuning`).
    Otherwise a day of test time is 30,000 polls, which took most of a second.
  - It sees what happens in the store from outside, through `MemoryQueueObserver` and a wrapper around the operations, so the
    memory backend does nothing for it otherwise. Failures come from the wrapper too.
  - An endless test is worse than a wrong one: 10,000 jobs started without an end, or a handler that nothing can wake, die with
    the reason.
- **Random operations are compared between the stores.** `differential.spec.ts` runs the same random steps on memory and on
  Redis or Postgres, at the same times, and compares every answer, all that can be read, and the events. A failure gives the
  fewest steps it found that show it. The stores' clocks are set by the test: a Lua prelude answers `TIME` and keeps expiries
  on Redis, and on Postgres a `clock_timestamp()` in the schema comes before the real one. Settlements that a store takes in
  batches are sent together, and have to come to the same as one by one in memory. It runs 40 seeds per store; to look for
  longer, set `DIFFERENTIAL_SEEDS`. An operation that is added to the contract belongs in `differential-step.util.ts`.
  What the contract leaves open is kept out of it, with the reason there: mostly the order in which one step changes many jobs.
- **The same random operations also run at once**, in `concurrent.spec.ts`, on Redis and Postgres: eight callers on two queues with a few jobs. Answers
  cannot be compared then. So it asks that no call fails, a deadlock above all, and that jobs, flows, lanes and counts agree in
  the end.
- **Chaos runs look at what no single test sets up.** `test/chaos` starts processes on Bun and Node that dispatch, work, take
  leases, run flows with dynamic children, lanes, limits, schedules and sandboxes, cancel, retry and wait for results on the same queues, all at once.
  Meanwhile they are killed, stopped for longer than their locks last, asked to stop, cut off from the store or left with
  silent connections, and their clocks are off by up to an hour. Each writes a journal of what it is about to do and what came of
  it. The check goes by the journals, the events and the store: each job ended once, no two runs of one settled, no limit was
  exceeded, no parent is stuck, whoever waited got the right answer, every process stopped in time, nothing is left in the
  store that should not be, and the logs are short. The seed decides on the jobs and the faults, but not on when they meet. The suite
  has ten seconds of it on Redis and Postgres. For more: `bun run test:chaos --store postgres --seconds 60 --seeds 1-20`, and with
  `--container` the store is killed too.
- **The index is tested with a model.** The `search` part runs random operations on every backend, counts the index entries
  against a scan of all jobs, and compares what searches find with the same scan. An operation that adds, replaces or
  deletes jobs belongs in its list.
- **Queue and workflow scenarios run on every backend**, except those that need `TestClock` or an injected store failure,
  which run on memory.
- **Scenarios come from the tests of mature systems.** The queue's from BullMQ 6.3.15, for every behaviour the two
  share. The workflow engine's from Temporal's TypeScript SDK (v1.27.0) and Effect's own durable engines, plus what
  those leave out: retention, a host taking over after a crash, one run at a time, compensation order, and a store that
  fails before or after each write.
- **Effect's own engine tests run on this engine**, unchanged. Six fail on purpose, because they pin the behaviour of a
  single process; `test/upstream/README.md` and the list it points to say which and why.
- **The examples in the docs are programs.** `bun run check:docs`, a part of `lint`, compiles every TypeScript block of the READMEs
  and `docs/`, and follows every link. What a block leaves out to stay short is in `docs/prelude/`, or in a comment before the
  block: `<!-- check -->`, with `…` where the block goes. Those with `<!-- check run -->` also run, in `scripts/docs.util.spec.ts`,
  on `TestQueue`. The quick start runs on Redis.
- **Failures seen once become a test.** Most early bugs had one of two causes, and these are the defences: a Redis script
  that errors partway is not rolled back, so options are validated at the edges and numbers rounded before they reach
  one; and a write can be applied while its answer is lost, so everything that is retried recognises its own work.

## The workflow engine across hosts (2026-12-22)

`bun run bench:workflow`, results in `packages/effect-queue/bench/result/workflow-2026-12-22.md`. Every host is a
container with one CPU and its own network stack, so faults between hosts are real, but they share one machine, disk
and kernel: the throughput is not that of a real cluster.

**Losing a host.** Three hosts, 1,000 executions of four activities and a sleep; one host is killed, frozen for 9 s or
cut off the network for 9 s, and another host's clock is an hour fast. In every run each execution completed, and every
later step saw the values its execution ended with. Up to 5 of 4,000 activities ran twice, which at-least-once allows.

**Load** (three activities per execution):

| Backend  | Hosts | Completed / s | With 1 ms packet delay |
| -------- | ----- | ------------- | ---------------------- |
| Redis    | 1     | 2,843         | 2,402                  |
| Redis    | 2     | 5,186         |                        |
| Redis    | 4     | 7,679         | 5,829                  |
| Postgres | 1     | 622           |                        |
| Postgres | 2     | 767           |                        |
| Postgres | 4     | 620           | 455                    |

What it showed:

- **Postgres does not scale with hosts.** Commits that call `pg_notify` take one lock for the whole server, held while
  the commit reaches the disk; sampling showed up to 25 commits queued on it.
- **`execute` was slow to return on Postgres**: p50 262 ms at 100 a second, against 4 ms on Redis, because callers
  waited for events that are polled every 500 ms. Fixed since: callers also look by themselves, soon at first. Now p50
  is 13 ms on Postgres, in three pairs of runs, and unchanged on Redis.
- **Replay time grew with the activities**, one read after another. Fixed since: a replay reads the execution's whole
  state once. With 1 ms packet delay, replaying 1,000 finished activities went from 3.1 s to 0.08 s on Redis, and from
  5.0 s to between 0.14 and 0.23 s on Postgres.
- **A host frozen inside a Postgres claim kept its transaction open**, and the jobs it was claiming locked, until it
  came back or Postgres dropped the connection: with the default TCP keepalive two hours for a host that vanishes.
  Fixed since: the first statement of each transaction that the backend opens sets
  `idle_in_transaction_session_timeout` for that transaction, so Postgres ends the session after 30 s, or for a claim
  once the lock it would take has run out (at least 1 s). Tested with a stopped process and with a proxy that goes
  silent. A timeout that the connection already has is kept, and a transaction of the caller's is not touched.
- **`obliterate` on Redis blocked the server.** It scanned every key of the database in one script: 110 ms at 546,000
  keys, even for an empty queue. Fixed since: it deletes in batches of 500 from the queue's own indexes. With 945,000 keys in
  the database an empty queue now takes 1.4 ms, and deleting 200,000 jobs delays other clients by 4.2 ms at most.

Not measured: hosts on different machines, and runs of more than half a minute.

## Flows across stores

What it promises is in [Several stores](several-stores.md#flows-over-several-stores). No step can change two stores, so
between them there is an outbox. It is made of what was there already: **the outbox is a queue, and an entry is a job of the flow.**

| In the store of the parent P                                                                             | In the store of the child X                                                                  |
| -------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------- |
| P waits for the **stand-in** of X, a job on `~to/<store of X>` that has X, and all below it, as its data | X has as its parent a **reporter**, a job on `~for/<store of P>` with the id of the stand-in |

1. A dispatch adds P and the stand-in, in one step.
2. A sender claims the stand-in, puts it off, and adds the reporter with X as its child, in one step there.
3. X ends, however that is, which puts the reporter in line.
4. A reporter's holder claims the stand-in and ends it as X has ended. In that step P learns of it. Then it ends the reporter.

What follows from it:

- **P is a parent like any other.** The four policies, `suspend`, cancelling, removing and retrying are what they are in one store,
  in the same atomic steps, and the backends have no code for a second kind of child. There are three rules for stand-ins and
  reporters, in `contract/link.type.ts`, and one more operation, `claimJobs`.
- **The id of the stand-in is the incarnation.** It is random, with the queue and id of X behind it. So the outcome of X
  cannot get to a later job with the id of X or of P. (effect-mq derives the id of the child from the parent's, and has
  nothing that tells two uses of it apart.)
- **X is added once because its reporter is.** A second attempt finds the reporter. A sender that stopped for so long that the
  reporter has gone cannot add it either: `addFlows` takes a point in time after which the store refuses it (`notAfter`, a minute
  after the claim), and the reporter is kept for ten.
- **A stand-in is put off before X is sent, not after.** So the outcome of a fast child finds it free, and if the sender
  dies in between it comes up again: after a minute, then two, up to 30. That second look costs one call that finds the
  reporter.
- **Only what never came can be refused.** If X's id is taken, or P is cancelled, a reporter without a child is added in place of the
  real one. If that finds the real one, X was sent after all. If not, nobody can send it any more.
- **The stand-in of a child that is cancelled ends when that was passed on**, not when the child has ended. P is over by then.
- **What a user sees names the child, not the stand-in.** The `failedReason` of P has the queue and id of X, as it would in one store.
- **Nothing is claimed for a store that is down.** Each batch asks the other store for its time first. So the outbox waits in line,
  untouched, and its length costs nothing: there is no scan, only claims. (effect-mq reads its outbox from the start on
  each pass, those for a store that is down included.)
- **Each store has an identity**, a random word that goes with its data. When the children's store has another one, all
  that had not ended is sent again. When the parents' store has, the reporters of the new one get a queue of their own: those of
  before stay on the old queue, for nobody. `obliterate` it if they bother you.
- **Anyone delivers.** The queues have locks, waiters and the sweep, so there is no leader and nothing polls, apart from one look every
  five seconds. The reporter is a parent, so no worker has to know that its job is to be reported. (With effect-mq a worker
  that does not have the `flows` option leaves its reports to a sweep every 30 seconds.)
- **No outcome goes with the child.** Reporters are not removed before they have ended, whatever becomes of X: its retention and
  `obliterate` of its queue are ends like any other. (effect-mq adds a child again that it does not find, so one that was
  removed before it was reported runs twice.)
- **The dispatch cannot tell of an id that is taken**, as it would have to ask the other store. The failure comes later.
- **`retryJob` of a failed X takes the reporter from its holder**, in the same step. So no reporter ends with an outcome that X no
  longer has, and P hears of the next one. Reading X again after the report left a gap for a crash.

`delivery-faults.spec.ts` has each call that a link makes go wrong in turn, in five ways: refused, answered and the answer
lost, a store that goes down, a program that stops and goes on, and one that goes on after everything about it is forgotten.
That is in memory. On Redis and Postgres it does so with the second and the fourth. All five
also passed between two slots of a Redis 7 cluster, in a run by hand.
`delivery-process.spec.ts` kills and stops real processes, and cuts connections.

Measured (2026-12-28; one busy machine, Redis 7 and Postgres in containers, one program):

| From, to           | Dispatch to start of the child, p50 / p99 | End of the child to start of the parent, p50 / p99 | The same in one store, p50 | 10,000 children in one flow | in one store |
| ------------------ | ----------------------------------------- | -------------------------------------------------- | -------------------------- | --------------------------- | ------------ |
| Redis, Redis       | 2.6 / 7.4 ms                              | 2.4 / 6.2 ms                                       | 0.7 ms                     | 3.0 s                       | 0.3 s        |
| Postgres, Redis    | 11 / 121 ms                               | 12 / 69 ms                                         | 6.2 ms                     | 12 s                        | 4.8 s        |
| Redis, Postgres    | 5.2 / 9.9 ms                              | 4.5 / 9.4 ms                                       | 0.6 ms                     | 12 s                        | 0.3 s        |
| Postgres, Postgres | 11 / 20 ms                                | 9.8 / 24 ms                                        | 3.7 ms                     | 14 s                        | 5.1 s        |

## The relay

What it promises is in [Relay](relay.md).

- **It is a service of its own**, not a part of `QueueBackend`. The two share no data and no step, a queue does not need it, and
  a store can have one without the other.
- **A gap is an event in the stream, at its place.** A store that keeps everything for everybody grows without bound, so
  something has to give. BullMQ tells the relay as a whole that it `recovered`, and does not give the retained values
  again, so whoever follows a value has a stale one until it next changes. Here the subscriber hears of it, and gets the
  retained values that it missed. `relay-buffer.util.ts` has these rules without any store, and is tested against a model with
  20,000 random runs.
- **Retained values and live messages are put in one order by the store.** The answer to a subscription has the id of the last
  message it includes. On Redis it goes through the same inbox as the messages, on Postgres it waits until the messages up
  to that id have come.
- **On Redis every process has an inbox**, a stream that a publish adds to if the process listens to the topic. Its entries
  are numbered without holes, so a missing one shows. The time to live of the inbox is the registration of the process: it cannot
  be registered and have no inbox, or the other way round. Pub/sub would lose what is sent while a connection is down.
- **On Postgres every process hears every message.** A notification wakes all backends that listen in the database, whatever their
  channel, so one channel for each process costs the server as much and needs a notification for each. Many messages
  share a notification, of up to 7,900 bytes. A bigger message is only announced, and read from the table.
- **Publishes of a namespace take turns on Postgres**, on the row with its last id. So ids have no holes and are in the
  order of the commits, and a process that was away reads on from its last id. Batches make up for it.
- **Messages on Postgres are in `UNLOGGED` tables.** A commit that writes nothing else does not wait for the disk, not even
  while it holds the lock on notifications that all commits share. Publishing a retained value does wait.
- **A wildcard costs by the shape of patterns, not by their number.** Topics are looked up in a hash, once as they are and
  once for each combination of wildcards that is in use, such as `-*-` for `jobs.*.progress`.
- **How long to retain is a part of the topic**, not of each publish. After a gap a subscriber is given what is retained; if some
  messages of a topic were and some not, it could not tell whether it has the last.
- **A lease holder counts from before it asked**, by whichever of its two clocks has moved further, and stops at nine tenths. So
  it has stopped before the store lets the next one in, unless the process itself stood still. Only the token helps then.
- **A lease token on Postgres is taken under an advisory lock.** A sequence alone is not enough: an `INSERT` takes its number, then
  waits for a release, and comes in with a number lower than that of a holder who came and went in between. A test found
  that.
- **Each attempt to get a lease has an id**, so one whose answer was lost is granted again, and one that was interrupted is taken
  back.

Measured against BullMQ 6.9.3 (2026-12-28; one process, one machine, Redis 7 and Postgres in containers; the ranges of three
runs; messages of 100 bytes, 100 published at a time):

| Received by all, messages/s     | Redis, ours (BunRedis) | Redis, BullMQ    | Postgres, ours     | Postgres, BullMQ |
| ------------------------------- | ---------------------- | ---------------- | ------------------ | ---------------- |
| One process                     | 104,000 to 107,000     | 39,000 to 49,000 | 113,000 to 121,000 | 663 (one run)    |
| Ten processes, all listening    | 26,000 to 28,000       | 9,000 to 10,000  | 37,000 to 39,000   | 182 (one run)    |
| 1,000 topics                    | 70,000 to 74,000       | 39,000 to 41,000 | 83,000 to 90,000   | not finished     |
| 500 wildcard patterns           | 39,000 to 43,000       | 2,100 to 2,300   | 58,000 to 66,000   | not finished     |
| One after another, each awaited | 6,200 to 8,700         | 6,500 to 9,800   | 5,600 to 5,900     | 622 (one run)    |
| From publish to receipt, p50    | 0.14 ms                | 0.26 to 0.34 ms  | 0.19 to 0.21 ms    | 3.3 to 21 ms     |

BullMQ on Postgres waits for the disk with every message, and the machine was busy, hence the spread. One publish after another on
Redis is one round trip for both, and neither is faster. BullMQ checks that the process is still registered before it
hands out a batch, which is the difference in latency.

## Speed on Postgres (2026-12-29)

The [comparison](comparison.md#speed) has the finished code, on a machine with nothing else to do. These are earlier, with larger jobs.

One process that runs 5,000 jobs of 1 kB, 20 at a time, on a Postgres 17 that waits for the disk (1 ms). Medians of
three runs that took turns, on a busy machine, so only the comparison counts:

| Per job                        | Ours, Node     | BullMQ 6.9.3, Node | effect-mq, Node | Ours, Bun      | BullMQ, Bun  | effect-mq, Bun |
| ------------------------------ | -------------- | ------------------ | --------------- | -------------- | ------------ | -------------- |
| Jobs run per second            | 5,418          | 720                | 517             | 3,340          | 811          | 557            |
| Range of that                  | 4,045 to 5,479 | 591 to 1,156       | 394 to 1,004    | 2,103 to 4,197 | 440 to 1,103 | 508 to 792     |
| CPU of the process, µs         | 63             | 143                | 639             | 98             | 180          | 779            |
| Log written, bytes             | 1,206          | 4,050              | 4,513           | 1,204          | 3,915        | 4,512          |
| Added per second, 500 a call   | 26,087         | 26,423             | 22,376          | 30,123         | 27,001       | 21,082         |
| CPU to add one, µs             | 15.8           | 5.8                | 16.6            | 16.2           | 8.1          | 20.6           |
| Stored for a job that waits, B | 1,955          | 1,737              | 1,814           | 1,955          | 1,738        | 1,814          |

The CPU to add a job falls to 5 µs once the process is warm, after some 20,000 jobs.

## Speed on Redis (2026-12-29)

The numbers of the finished code, on a machine with nothing else to do, are in the [comparison](comparison.md#speed). Those below are from the
development, and have what is not measured there.

One process and Redis 7 in containers on one machine that was busy with other work, so only the comparison counts. Jobs have
200 bytes of payload and a handler that does nothing, and the newest 1,000 are kept. Medians of three runs that took turns.

| Jobs run per second | Ours, Node | BullMQ 6.9.3, Node | Ours, Bun | BullMQ, Bun |
| ------------------- | ---------- | ------------------ | --------- | ----------- |
| `concurrency` 1     | 8,307      | 9,704              | 8,953     | 8,948       |
| 2                   | 11,744     | 11,054             | 13,022    | 12,602      |
| 6                   | 17,325     | 13,113             | 21,367    | 13,405      |
| 20                  | 26,926     | 11,705             | 27,251    | 16,465      |
| 100                 | 33,201     | 18,029             | 33,594    | 22,023      |

| At a `concurrency` of 20                    | Ours, Node | BullMQ, Node | Ours, Bun | BullMQ, Bun |
| ------------------------------------------- | ---------- | ------------ | --------- | ----------- |
| CPU of the process per job, µs              | 20         | 38           | 22        | 24          |
| CPU of Redis per job, µs (at 1: 48 and 51)  | 19         | 54           | 19        | 41          |
| Added per second, many a call               | 86,165     | 36,427       | 97,759    | 43,244      |
| Dispatches per second, 50 at once           | 38,904     | 24,739       | 65,233    | 34,374      |
| Dispatches per second, one after another    | 9,607      | 14,096       | 16,057    | 15,789      |
| 99 of 100 start within, at 8,000 jobs/s, ms | 6.9        | 9.7          | 5.4       | 8.3         |

What a job takes in Redis, in bytes, as `MEMORY USAGE` counts all keys but the stream of events:

| Payload                   | Ours: waiting, active, finished | BullMQ: waiting, active, finished |
| ------------------------- | ------------------------------- | --------------------------------- |
| 20 bytes                  | 305, 404, 418                   | 252, 356, 410                     |
| 200 bytes                 | 626, 884, 946                   | 748, 884, 1,178                   |
| 200 bytes and two of tags | 666, 924, 985                   | 844, 980, 1,274                   |

- **BullMQ is faster where a Node process does one thing at a time**: up to 15% with one slot here, 5% on the quiet machine, and 30 to 45% for dispatches that
  wait for each other. There is nothing to put in a batch then, and a round trip with node-redis takes 10 µs more than with BullMQ's
  ioredis. On Bun, whose own client is quicker, both are level. Redis itself has less to do with ours in every case.
- **With two slots and empty jobs BullMQ is ahead on the quiet machine**, by 28% on Bun. Jobs that were claimed together end together, are
  settled together, and so stay in step: one round trip for two jobs, where BullMQ has two under way. Two of our own would cost
  more CPU here and in Redis, for jobs that do nothing only: with 1 ms of work ours runs 5% more. So it stays.
- **A small waiting job takes 50 bytes more.** Ours wait in a sorted set, which has priorities, `lifo` and pages in order, at 114
  bytes each. BullMQ's wait in a list, at 4, and move to a sorted set with a priority.
- **Over 64 bytes in one field, Redis stores a job as a hash table**, which takes about 150 bytes more. A payload of that size
  does it, and so do tags. That is `hash-max-listpack-value`, for whoever has many jobs of a little more than that.
- **The process does not grow.** Over a million jobs its heap stayed at 45 MB on Node and 13 on Bun, against 12 and 8
  for BullMQ. That is the code of Effect: 30 MB are there after the imports. Garbage collection takes 2 µs per job for
  both, and our longest pause was 10 ms.
- **A sandbox** with 8 threads or processes runs 80 to 110% of BullMQ's jobs per second, where it was 70 to 90%. The
  main thread is level. What is left is the thread's own 20 µs for schemas, a span and a fiber.

Tried and left out: trimming finished jobs in groups of a twentieth (no gain, and `removeOnComplete` would be
approximate), claiming ahead of a free slot (a job would be taken by a worker that cannot run it), a second and an
eighth claim under way in place of four, one fiber less per script, fewer Effects per dispatch, and leaving out the
stored finish score, which keeps the order when the clock is set back.

## Redis on several servers

- **Every script declares one key: the prefix of its queue.** The keys that it uses depend on what it finds, so it cannot declare
  them all, and most of the time that would cost bytes and time for nothing: a cluster only needs the slot, and all keys of a
  queue share one. Without a declared key, a cluster does not know where to send a script, and Dragonfly either refuses it or
  locks the whole store for it (`allow-undeclared-keys`: adding was about 20 times slower). `test/support/redis.util.ts` fails
  every test whose script declares none.
- **There is never a key of that name, and that is on purpose.** While a slot is moved key by key, both servers have some of the
  queue's keys. A server that lacks a declared key answers `ASK`, so a script with a key that does not exist runs on neither of
  them. With a key that does exist, it would run on half a queue and take the other half for deleted. The client sends the
  script again until the slot has moved.
- **The clients are made of the platform's own.** Bun's client and `NodeRedis.layer` know one server. Wrapping the cluster
  clients of ioredis or node-redis would be a dependency for everybody, and work on one of the two. A layer that is given a
  way to connect to an address needs neither, and keeps credentials, TLS and pools where they are.
  - The state of the cluster comes from `CLUSTER INFO` once a second and `CLUSTER SLOTS` when its epoch has changed, a command
    has failed or was sent elsewhere. Without the poll, nothing tells a worker that waits on a silent server.
  - What waits for an answer of a server that was given up fails at once. Bun's client does not do that: commands to a server
    that had died hung until our own timeout of 30 seconds, and with them the worker.
  - Only replies that say that a command was not carried out are repeated: `MOVED`, `ASK`, `TRYAGAIN`, `CLUSTERDOWN`,
    `LOADING`, `MASTERDOWN` and `READONLY`. A lost connection is an error for the caller, as it is on one server.
- **A flow's queues share a slot by a tag, or the flow is refused.** Redis 7 does not stop a script that touches another slot which
  happens to be on the same server, so it would work until somebody moves a slot. The backend compares the slots itself.
- **The list of queues is a key of its own slot.** Scripts add to it where they can. On a cluster the process does that, once a
  minute for a queue, before it writes.
- **Scores become text in Lua with `textOf`.** Redis gives them to scripts as text, Dragonfly as numbers, which Lua prints with
  14 digits.
- **A flow over several slots is a flow over several stores**, each in a slot. No script can do both sides, so it needs an outbox,
  and [flows across stores](#flows-across-stores) have one. Slots of one store are not linked by themselves: every parent's queue
  would need a sender and a connection of its own, and a dispatch would no longer say that an id is taken.
- **`checkTogether` in `internal.redis.ts` refuses what is not in one slot**, with an error that `isPermanent`. If a sender gets such
  an error, the child fails with it. Any other error is tried again.
- **The failover specs are in `test/redis-system`** and stop, freeze and swap servers under load. Which jobs a replica has is
  known from `WAIT` after a write: those must all survive. They run in containers, by `bun run test:redis-systems`, with the
  rest of the Redis specs against the same system.

## Next

A first release. The packages are compiled and checked, and not published: [`release.md`](release.md). Before it:

- Checks that run by themselves on GitHub. The branch `github-actions` has the workflows; none has run yet.

Left for later, as each would be a feature and nothing depends on it:

- `retryJob` with a delay, or with a new payload.
- Lanes in the workflow engine's own queues.
