# @effect-queue/nestjs

[effect-queue](../effect-queue/README.md) in a NestJS app: injectable queues with promises, a class per job type, and
workers that start and stop with the app. For Nest 11 and 12, with Effect 4.

```sh
npm install @effect-queue/nestjs effect-queue effect @effect/platform-node redis
```

It is an ES module with type declarations, for Node 22.19 and later and for Bun. A CommonJS app can `require` it on these versions
of Node.

## Define the jobs

```ts
// work.queue.ts
import { Schema } from 'effect';
import { JobQueue, JobType } from 'effect-queue';

export const LeadProcess = JobType.define({
  name: 'lead-process',
  payload: Schema.Struct({ leadId: Schema.Number }),
  defaults: { attempts: 4, priority: 100 },
});

export const Work = JobQueue.group({ name: 'work', jobs: [LeadProcess] });
```

The adapter works with groups. For a single kind of job, make a group of one.

## Connect and dispatch

```ts
import { EffectQueueModule, InjectQueue } from '@effect-queue/nestjs';
import type { PromiseQueue } from '@effect-queue/nestjs';
import { NodeRedis } from '@effect/platform-node';
import { RedisBackend } from 'effect-queue/redis';

@Module({
  imports: [
    EffectQueueModule.forRootAsync({
      imports: [ConfigModule],
      inject: [ConfigService],
      useFactory: (config: ConfigService) => ({
        backend: RedisBackend.layer().pipe(Layer.provide(NodeRedis.layer({ url: config.redisUrl }))),
      }),
    }),
    EffectQueueModule.forFeature([Work]),
  ],
  providers: [LeadService],
})
export class AppModule {}

@Injectable()
export class LeadService {
  constructor(@InjectQueue(Work) private readonly queue: PromiseQueue<typeof Work>) {}

  public async submit(leadId: number): Promise<void> {
    await this.queue.dispatch(LeadProcess, { leadId }, { jobId: `lead-${leadId}` });
  }
}
```

`forRoot({ backend })` takes the options directly. `forRootAsync` also takes a class that makes them, with `useClass` or
`useExisting`: one with a method `createEffectQueueOptions`. The app connects as it starts, and fails to start if it cannot.
Both are global: import one of them once, in the root module.

### Several stores

Import `forRoot` once for each store, and name the ones besides the default:

```ts
// The definition of the queue says where it is kept.
export const Emails = QueueStore.named('emails');
export const EmailQueue = JobQueue.group({ name: 'email', jobs: [EmailSend], store: Emails });

EffectQueueModule.forRoot({ backend: jobs }),
EffectQueueModule.forRoot({ store: Emails, backend: emails }), // forRootAsync takes `store` too
```

Everything else stays the same, as `forFeature`, `worker` and the decorators go by the store of their queue. `MonitorService` is
about the default store, and `monitor.in(Emails)` about another.

To get a job's result where it was dispatched, wait for it:

```ts
@Post('leads/:id')
public async process(@Param('id') id: string, @Req() request: Request): Promise<void> {
  const controller = new AbortController();
  request.once('close', () => controller.abort());
  await this.queue.execute(
    LeadProcess,
    { leadId: Number(id) },
    { waitTimeout: '10 seconds', signal: controller.signal, cancelOnInterrupt: true },
  );
}
```

`awaitResult(LeadProcess, jobId, { timeout, signal })` does the same for a job that is there already. Both reject with the
error of the processor if it fits the `error` schema of the type, and else with an error whose `_tag` says what happened:
`JobFailedError`, `JobCancelledError`, `JobRemovedError`, `JobNotFoundError` or `AwaitTimeoutError`. The library's README
has the details.

## Process

```ts
import { Processor } from '@effect-queue/nestjs';
import type { AnyJobType, JobProcessor, JobWrapper, ProcessorJob } from '@effect-queue/nestjs';

@Injectable()
@Processor(LeadProcess)
export class LeadProcessor implements JobProcessor<typeof LeadProcess> {
  constructor(private readonly leads: LeadService) {}

  public async process({ payload, signal }: ProcessorJob<typeof LeadProcess>): Promise<void> {
    await this.leads.process(payload.leadId, { signal });
  }

  // Optional: how long to wait before a retry. Undefined uses the job's own backoff.
  public backoff({ attempt }: ProcessorJob<typeof LeadProcess>): number {
    return 5_000 * 3 ** attempt;
  }
}

@Module({
  imports: [EffectQueueModule.worker(Work, { around: JobLogger, concurrency: 6 })],
  providers: [LeadProcessor, JobLogger],
})
export class WorkerModule {}
```

- Resolving completes the job and rejecting retries it. Throw `UnrecoverableError` to fail it at once,
  `RetryLaterError` to put it back without counting the attempt, or `RateLimitedError` to do that and stop the whole
  queue for a while, as when a provider answers 429.
- `job.log('...')` adds a line to the job's log. It returns at once, and the job is settled once its last line is stored.
  `queue.getLogs(id)` reads the log, and `queue.getAttempts(id)` the runs that went wrong, each with its error and stack.
- The worker finds the processors of its job types among the providers of every module. The app does not start if a type has none,
  or has two. For an app that has several on purpose, `processors: [LeadProcessor]` says which ones a worker uses.
- A request-scoped processor, or one that injects something request-scoped, is made anew for each attempt. Injecting
  `REQUEST` gives it the `ProcessorJob`, and `job.record.metadata` has what the dispatcher noted, such as a tenant.
- `around` is an injectable class that wraps every job, for shared logging and the like:

  ```ts
  @Injectable()
  export class JobLogger implements JobWrapper {
    private readonly logger = new Logger(JobLogger.name);

    public async around<Result>(job: ProcessorJob<AnyJobType>, next: () => Promise<Result>): Promise<Result> {
      const startedAt = Date.now();
      try {
        return await next();
      } finally {
        this.logger.log(`${job.name} ${job.id} took ${Date.now() - startedAt} ms`);
      }
    }
  }
  ```

- The other worker options (`name`, `lockDuration`, `limiter`, `timeout`, ...) are those of `JobWorker`. `defaultWorkerOptions` of
  `forRoot` are for all workers of the app on that store, and those of a worker win over them, one by one.
- `EffectQueueModule.workerAsync(Work, { imports, inject, useFactory })` takes the options from a factory, such as a `concurrency` from
  the configuration.
- To run workers in some processes only, import their module there, or with `ConditionalModule.registerWhen` of `@nestjs/config`.

### Listen

```ts
@Processor(LeadProcess)
export class LeadProcessor implements JobProcessor<typeof LeadProcess> {
  // This worker, and the jobs of this type. In the class of `around`: all jobs of the worker.
  @OnWorkerEvent('failed')
  public onFailed(job: ProcessorJob<typeof LeadProcess>, error: unknown): void {
    this.alerts.send(`lead ${job.payload.leadId} failed for good`, error);
  }
}

@Injectable()
export class Audit {
  // Every worker of the queue, in any process. On any provider or controller.
  @OnQueueEvent(Work, 'completed')
  public async onCompleted({ jobId }: QueueEvent): Promise<void> { ... }
}
```

`@OnWorkerEvent` knows `active`, `completed` (with the result), `retrying` and `failed` (with the error) and `cancelled`. It is called once
the store has the outcome. `@OnQueueEvent` knows every event of a queue; each instance of the app gets each of them, one after another.
Both are for logs, metrics and notices: an event is lost if no process is there to hear it. What must happen belongs in the
processor or in a job of its own. What a method throws is logged.

### Control a running worker

The module that imports a worker can inject it, to pause it, change its concurrency or see what it does:

```ts
constructor(@InjectWorker(Work) private readonly worker: PromiseWorker) {}

await this.worker.pause(); // this worker only; `queue.pause()` stops all of them
await this.worker.setConcurrency(20);
await this.worker.activeJobs(); // [{ id, name, attempt, startedAt }]
await this.worker.cancel(id); // aborts the job's signal at once if it runs here
await this.worker.awaitIdle();
for await (const { status, active, concurrency } of this.worker.changes()) { ... } // until it has stopped
```

It starts once the app has, and calls before that are rejected: `startPaused: true` makes it wait for `resume()`. Of two
workers for one group, give one a `name`, and inject it with `@InjectWorker(Work, 'name')`.

## Take jobs by hand

For a loop of your own, `take` gives one job, held until it is settled:

```ts
await using lease = await this.queue.take({ waitFor: '10 seconds' }); // undefined if none came
if (lease?.name === 'lead-process') {
  await this.leads.process(lease.payload.leadId, { signal: lease.signal });
  await lease.complete(); // or lease.fail(error), or lease.release({ delay: '1 minute' })
}
```

A job that is not settled by the end of the block, or when the app closes, is put back without counting the attempt.
Without `await using`, call `lease[Symbol.asyncDispose]()` for that. If the work throws, call `fail` for it to count.

## Flows

`FlowService` is injectable everywhere. It dispatches a job together with the jobs it waits for:

```ts
constructor(private readonly flows: FlowService) {}

await this.flows.dispatch(
  JobFlow.job(Work.producer(ReportSend), { month }, {
    children: leadIds.map((leadId) => JobFlow.job(Work.producer(LeadProcess), { leadId })),
  }),
);

// In the processor of ReportSend:
const leads = await this.flows.getChildren(Work, job.id, Work);
```

A processor that only knows at runtime what has to be done adds the children itself, and waits for them:

```ts
async process(job: ProcessorJob<typeof OrderShip>) {
  const labels = await this.flows.runChildren(
    job,
    'labels',
    job.payload.parcels.map((parcel) => JobFlow.job(Work.producer(LabelPrint), { parcel })),
  );
  return { labels };
}
```

`runChildren` waits by ending the run: the first time it throws `WaitForChildrenError`, which the processor must not catch.
The job then takes no slot. Once the children are done `process` runs again **from its start**, and the call with this key
returns their results. So what comes before it has to be safe to repeat.

`FlowService` also has `dispatchMany`, `waitForChildren`, `getChildrenPage`, `getFlow`, `detach` and
`removeUnprocessedChildren`. The library's README describes them, and what happens when a child fails.

## Schedules

Schedules are stored in the queue, and its workers run them: once per due time, however many instances the app has.
There is no need for `@nestjs/schedule`. Declare the ones that the code knows when the app starts:

```ts
@Injectable()
export class Schedules implements OnApplicationBootstrap {
  constructor(@InjectQueue(Work) private readonly queue: PromiseQueue<typeof Work>) {}

  public async onApplicationBootstrap(): Promise<void> {
    // Also removes the ones that an earlier version of the app declared here and this one does not.
    await this.queue.syncSchedules('app', [
      { type: ReportSend, id: 'nightly', cron: '0 3 * * *', timeZone: 'Europe/Berlin', payload: { kind: 'daily' } },
      { type: LeadProcess, id: 'poll', every: '30 seconds', payload: { leadId: 0 } },
    ]);
  }
}
```

`upsertSchedule`, `getSchedule`, `listSchedules`, `pauseSchedule`, `resumeSchedule`, `triggerSchedule` and
`removeSchedule` are for schedules that come from users or an admin page. A processor finds the time that its run was
due in `job.schedule`. The library's README has the options and what happens to missed runs.

## Observe

`queue.getOverview()`, `getWorkers()`, `keepMinuteCounts()` and `getMinuteCounts()` are about one queue. `MonitorService` is
injectable everywhere and reads all queues in the store, or those you name:

```ts
@Controller()
export class MetricsController {
  constructor(private readonly monitor: MonitorService) {}

  @Get('metrics')
  @Header('content-type', QueueMonitor.PROMETHEUS_CONTENT_TYPE) // from 'effect-queue'
  public async metrics(): Promise<string> {
    return await this.monitor.prometheus();
  }

  @Get('queues')
  public async queues(): Promise<ReadonlyArray<QueueOverview>> {
    return await this.monitor.getOverviews(); // also getQueues, getWorkers and getMinuteCounts(name)
  }
}
```

The library's README lists the metrics and says what each number means.

## Health

`QueueHealthService` is injectable everywhere. `check()` asks every store for a sign of life and every worker of this app what it
does, and does not reject. With `@nestjs/terminus`:

```ts
@Get('health')
@HealthCheck()
public async health() {
  return await this.terminus.check([
    async () => {
      const { isHealthy, stores, workers } = await this.queues.check({ timeout: '2 seconds' });
      const indicator = this.indicators.check('queues'); // HealthIndicatorService
      return isHealthy ? indicator.up({ stores, workers }) : indicator.down({ stores, workers });
    },
  ]);
}
```

A paused worker is healthy, and one that has stopped for good is not. Think twice before you use this for a liveness probe: a store that is
down for a minute is no reason to restart every process that uses it. The workers go on by themselves once it is back.

## Shutdown

Call `app.enableShutdownHooks()` for this to happen on a signal. The app's workers are the first thing to stop, all at
once and before any module's `onModuleDestroy`, so jobs in progress keep their database. They claim no more jobs and
wait up to `shutdownTimeout` (30 s). Set that below the time your platform gives a process to exit: Kubernetes' default
is 30 s too.

A promise cannot be stopped from outside. When `shutdownTimeout` or `timeout` runs out, the job is cancelled
(`queue.cancel(id)`), or its lock is lost, the job is put back, retried or cancelled and `signal` is aborted, but code that ignores the signal runs on.

The connection closes last: services can dispatch in their own shutdown hooks. Loops over `queue.events()` end then, and
later calls to a queue are rejected.

## Test

`TestQueue` is a store for tests whose clock moves only when the test says so. The library's README has all it does. Give the
app the store of a test, and run its functions on the same:

```ts
import { TestQueue } from 'effect-queue/testing';

const context = await Effect.runPromise(Effect.scoped(Layer.build(TestQueue.layer)));
const run = Effect.runPromiseWith(context);
// in the module under test: EffectQueueModule.forRoot({ backend: Layer.succeedContext(context) })

await service.signUp('ada');
expect(await run(TestQueue.dispatched(Work, Remind))).toMatchObject([{ payload: { user: 'ada' }, delayMs: 604_800_000 }]);
await run(TestQueue.awaitIdle); // a week passes at once, and the app's own processors run
expect(await run(TestQueue.ended(Work))).toMatchObject([{ state: 'completed' }]);
```

To replace a queue alone: `overrideProvider(getQueueToken(Work)).useValue(stub)`.

## Good to know

- `queue.setLimits({ concurrency, rate })` limits the queue over all workers and can be changed while they run. So can
  `queue.rateLimit(duration)`, which stops the queue for a while. The library's README has the details.
- `getJobs` resolves to `{ jobs, unreadable }`: jobs whose payload or result no longer matches its schema are in
  `unreadable`, with their stored record and the error. `getJob` rejects for such a job.
- What a processor throws is stored as the job's `error` if it fits the `error` schema of its type.
- `search` finds jobs by state, creation time and what the group indexes: `index` for metadata fields, `indexName` for
  the names of job types. Pass a page's `next` as the `cursor` of the next search. The library's README has the rules.
- The library's own logs go to Nest's `Logger`, under the context `EffectQueue`.
- For what has no promise here, `QueueRuntime` is injectable: `runtime.run(effect)` runs any Effect of the library with the stores
  of the app.
- Dispatches are not linked to spans made with OpenTelemetry outside Effect.
- To keep jobs with the same subject from piling up, dispatch with `deduplication: { id, mode }`. The library's README
  describes the modes.
- `queue.obliterate()` deletes the schedules too.

[Changelog](../../CHANGELOG.md) · [Versions and releases](../../docs/release.md)
