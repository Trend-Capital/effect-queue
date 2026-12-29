# Sandboxed handlers

Run handlers in worker threads or child processes, for CPU-heavy or crash-prone work. The handler code is unchanged.

It takes two files. The entry file runs in each thread, and has the handler:

```ts
// email-sandbox.entry.ts
import { NodeRuntime, NodeWorkerRunner } from '@effect/platform-node';
import { Layer } from 'effect';
import { Sandbox } from '@trendcapital/effect-queue/sandbox';
import { EmailQueue, sendEmail } from './email.queue.ts';

Sandbox.serve(EmailQueue, sendEmail).pipe(Layer.provide(NodeWorkerRunner.layer), Layer.launch, NodeRuntime.runMain);
```

The worker starts the threads, and runs its jobs in them:

```ts
import { NodeWorker } from '@effect/platform-node';
import WorkerThreads from 'node:worker_threads';

const entry = new URL('./email-sandbox.entry.ts', import.meta.url);
const EmailWorker = Sandbox.layer(EmailQueue, { size: 4, timeout: '1 minute' }).pipe(
  Layer.provide(NodeWorker.layer(() => new WorkerThreads.Worker(entry))),
);
```

For processes in place of threads, use `NodeWorker.layer(() => ChildProcess.fork(fileURLToPath(entry)))`. On Bun it is
`BunWorker.layer(() => new globalThis.Worker(entry.href))`, with `BunWorkerRunner.layer` and `BunRuntime` in the entry file.

`size` is the most threads there are, each with one job at a time, and the worker's `concurrency` unless you set another. The
options are those of the worker and:

| Option               | Default  | Meaning                                                                                                     |
| -------------------- | -------- | ----------------------------------------------------------------------------------------------------------- |
| `minSize`            | 1        | threads to start with and to keep. The others start when jobs need them                                     |
| `idleTimeout`        | 1 minute | how long a thread over `minSize` is kept without a job                                                      |
| `killAfter`          | 5 s      | how long an interrupted handler may take to end before its thread is killed and replaced                    |
| `startTimeout`       | 30 s     | how long an entry file may take until it calls `serve`                                                      |
| `maxJobsPerThread`   | no limit | replaces a thread after so many jobs                                                                        |
| `maxMemoryPerThread` | no limit | replaces a thread that uses more bytes than this after a job: the heap of a thread, all memory of a process |

What a handler can do inline it can do in the sandbox:

- progress, log lines, `captureLogs`, `RetryLaterError`, `RateLimitedError`, `UnrecoverableError`, `JobFlow.runChildren` and failures
  that fit the `error` schema cross the boundary, and so do the tag, stack and causes of any error, for `getAttempts`.
  `updateProgress` returns once the progress is stored, and fails if it is not. The trace goes on in the thread;
- `runChildren` reads the results of the children from the store, so the thread needs a `QueueBackend` layer of its own. With
  `{ mode: 'discard' }` it needs none. For children in another store give it `StoreLink.layerDispatchOnly`;
- what the `error` schema does not have fails as a `SandboxError`, whose `thrown` says what it was. `backoff` gets that too;
- `cancel`, `timeout`, a lost lock and a shutdown interrupt the handler. It runs its finalizers and keeps its thread. If it has
  not ended after `killAfter`, because it never yields for example, the thread is killed. The job is settled only once the
  handler has ended. A timeout counts from when a thread takes the job.

What goes wrong costs only the job that ran on the thread:

- a crash (an uncaught exception, `process.exit`, running out of memory, a signal) fails the attempt with a `SandboxError` whose
  `reason` is `crashed`, such as `sandbox thread failed: exited with code: 1: Error: …`, and the thread is replaced;
- if the first thread does not start, because of a wrong path or an exception at import, the layer fails with what was wrong. If
  a later one does not, it is tried again after a pause that grows from 0.1 to 30 seconds. Jobs run on the threads that are left.
  If there are none, jobs are put back for a while, which does not count as an attempt;
- a worker that is killed leaves no process behind: a sandbox process ends with it, within 3 seconds even if its handler never
  yields. `SIGINT` and `SIGTERM`, which a terminal sends to the whole process group, are left to the worker, so that running
  jobs can end.

To stop a job that uses too much memory, set a limit where the thread is made. Bun has none for threads:

<!-- check
const entry = new URL('./email-sandbox.entry.ts', import.meta.url);
-->

```ts
NodeWorker.layer(() => new WorkerThreads.Worker(entry, { resourceLimits: { maxOldGenerationSizeMb: 256 } }));
NodeWorker.layer(() => ChildProcess.fork(fileURLToPath(entry), { execArgv: ['--max-old-space-size=256'] }));
```

A sandbox adds some 15 to 30 µs to a job, most of it the time that a thread takes to wake up. A thread costs less than a process, but
only a process can crash in native code, or be ended in it, without the worker. A thread can only be killed in JavaScript: one that is
inside a long native call ends after it, though its job is settled a second after the kill.

`Sandbox.make` returns the handle of the worker, like `JobWorker.make`. Both it and `Sandbox.handler`, the handler alone for
`JobWorker.take` or a worker of your own, take their threads from `Sandbox.layerPool({ size })`, which several workers can share.
Its service `Sandbox.SandboxPool` has a `state`: how many threads there are, how many are busy, and how many jobs wait.

## A group in a sandbox

`serveGroup` and `layerGroup` (or `makeGroup`) do the same for a [group](job-types.md):

```ts
// In the entry file:
Sandbox.serveGroup(MailQueue, { 'send-email': { handler: sendEmail }, 'send-digest': { handler: sendDigest } });

// In the worker's:
Sandbox.layerGroup(MailQueue, { size: 4, backoff: { 'send-email': (job, error) => '1 minute' } });
```

`backoff` runs in the worker, so it is given there. To run only some of the types in the sandbox, mix its handlers with others:

```ts
const sandboxed = yield* Sandbox.handlerGroup(MailQueue);
yield* JobWorker.makeGroup(MailQueue, { ...sandboxed, 'send-email': { handler: sendEmail } });
```
