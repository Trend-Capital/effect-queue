# @trendcapital/effect-queue-nestjs

[effect-queue](../effect-queue/README.md) in a NestJS app: injectable queues with promises, a class per job type, and
workers that start and stop with the app. Also a relay for messages between processes, a dashboard, processors in threads and
helpers for tests. For Nest 11 and 12.

You don't need to know [Effect](https://effect.website), which it is made with: everything here takes and returns plain values and
promises, and an error is an exception. Coming from `@nestjs/bullmq`? There is [a guide](#from-nestjsbullmq). Before
you deploy, read [In production](../../docs/production.md).

```sh
npm install @trendcapital/effect-queue-nestjs @trendcapital/effect-queue effect
npm install @effect/platform-node redis # for queues in Redis or Valkey
npm install @effect/sql-pg              # for queues in Postgres
```

It is an ES module with type declarations, for Node 22.19 and later and for Bun. A CommonJS app can `require` it on these versions
of Node. TypeScript has to read `exports`: set `moduleResolution` to `nodenext`, `node20` or `bundler`.

| Import                                        | What it has                                                              | Needs                                  |
| --------------------------------------------- | ------------------------------------------------------------------------ | -------------------------------------- |
| `@trendcapital/effect-queue-nestjs`           | `EffectQueueModule`, the decorators, `FlowService`, `MonitorService`     |                                        |
| `@trendcapital/effect-queue-nestjs/redis`     | `redis(...)` and `redisRelay(...)`, to connect                           | `@effect/platform-node`, `redis`       |
| `@trendcapital/effect-queue-nestjs/postgres`  | `postgres(...)` and `postgresRelay(...)`, to connect                     | `@effect/sql-pg`                       |
| `@trendcapital/effect-queue-nestjs/relay`     | [`RelayModule`](#messages-between-processes), `RelayService`, `@OnTopic` |                                        |
| `@trendcapital/effect-queue-nestjs/sandbox`   | [`sandbox(...)` and `serveProcessors(...)`](#threads-and-processes)      | `@effect/platform-node`                |
| `@trendcapital/effect-queue-nestjs/dashboard` | [`DashboardModule`](#dashboard)                                          | `@trendcapital/effect-queue-dashboard` |
| `@trendcapital/effect-queue-nestjs/testing`   | [`useTestStore`, `getTestQueues`, `makeTestJob`](#test)                  |                                        |

## Define the jobs

```ts
// work.queue.ts
import { json } from '@trendcapital/effect-queue-nestjs';
import { JobQueue, JobType } from '@trendcapital/effect-queue';

export const LeadProcess = JobType.define({
  name: 'lead-process',
  payload: json<{ readonly leadId: number }>(),
  defaults: { attempts: 4, priority: 100 },
});

export const Work = JobQueue.group({ name: 'work', jobs: [LeadProcess] });
```

A queue holds one or more types of jobs. The definition is what a dispatch, a processor and the dashboard have in common, and gives
all of them the types of the payload and the result. These are the ways to say what is in a `payload` or a `result`:

- `json<Lead>()` is a type and no more: nothing is checked at runtime. A type that JSON would change, such as one with a `Date`, does not
  compile.
- `fromStandardSchema(schema)` takes a schema of zod, valibot, arktype or whatever has a [Standard Schema](https://standardschema.dev).
  It checks a payload when it is dispatched, and again before a processor gets it. What is checked is JSON, so a date is
  `z.coerce.date()`. A schema has to take what it makes: `z.string().transform(Number)` does not compile.
- `Schema` of `effect` can also store what JSON cannot: `Schema.Struct({ leadId: Schema.Number, dueAt: Schema.Date })`.

A constant with the name of its queue (`Work`) and a parameter with another (`queue`) keep TypeScript from mistaking one for the other in
`constructor(@InjectQueue(Work) private readonly queue: PromiseQueue<typeof Work>)`.

## Connect and dispatch

```ts
import { EffectQueueModule, InjectQueue } from '@trendcapital/effect-queue-nestjs';
import type { PromiseQueue } from '@trendcapital/effect-queue-nestjs';
import { redis } from '@trendcapital/effect-queue-nestjs/redis';

@Injectable()
export class LeadService {
  constructor(@InjectQueue(Work) private readonly queue: PromiseQueue<typeof Work>) {}

  public async submit(leadId: number): Promise<void> {
    await this.queue.dispatch(LeadProcess, { leadId }, { jobId: `lead-${leadId}` });
  }
}

@Module({
  imports: [
    EffectQueueModule.forRootAsync({
      imports: [ConfigModule],
      inject: [ConfigService],
      useFactory: (config: ConfigService) => ({ backend: redis({ url: config.getOrThrow('REDIS_URL') }) }),
    }),
    EffectQueueModule.forFeature([Work]),
  ],
  providers: [LeadService],
})
export class AppModule {}
```

`forRoot({ backend })` takes the options directly. `forRootAsync` also takes a class that makes them, with `useClass` or
`useExisting`: one with a method `createEffectQueueOptions`. The app connects as it starts, and fails to start if it cannot.
Both are global: import one of them once, in the root module.

`redis` takes what `createClient` of [`redis`](https://github.com/redis/node-redis) does, and a `prefix` for the keys. More than one server:

```ts
redis({ cluster: ['10.0.0.1:6379', '10.0.0.2:6379'], password }); // the other servers are found through these
redis({ sentinel: { nodes: ['10.0.0.1:26379', '10.0.0.2:26379'], name: 'main' }, password });
redis({ url, hasFailover: true }); // a managed service, whose address leads to another server after a failover
```

[Redis](../../docs/redis.md#clusters-failover-and-other-systems) says what a cluster asks of flows, and what a failover can lose.
`postgres({ url })` is for Postgres: it takes what a pool of `pg` does, and creates its tables when the app starts. With `migrate: false` it leaves that to
your migrations. `backend` can also be any backend of the library, such as `MemoryBackend.layer` for an app that runs alone.

To get a job's result where it was dispatched, wait for it:

<!-- check
@Controller()
class LeadController {
  constructor(@InjectQueue(Work) private readonly queue: PromiseQueue<typeof Work>) {}

  …
}
-->

```ts
@Post('leads/:id')
public async process(@Param('id') id: string, @Res({ passthrough: true }) response: Response): Promise<void> {
  // Of the response: a request is closed as soon as it has been read.
  const controller = new AbortController();
  response.once('close', () => controller.abort());
  await this.queue.execute(
    LeadProcess,
    { leadId: Number(id) },
    { waitTimeout: '10 seconds', signal: controller.signal, cancelOnInterrupt: true },
  );
}
```

`awaitResult(LeadProcess, jobId, { timeout, signal })` does the same for a job that is there already. Both reject with the
error of the processor if it fits the `error` schema of the type, and else with an error whose `_tag` says what happened:
`JobFailedError`, `JobCancelledError`, `JobRemovedError`, `JobNotFoundError` or `AwaitTimeoutError`. [More on
it](../../docs/dispatching.md#wait-for-the-result).

### Several stores

Import `forRoot` once for each store, and name the ones besides the default:

```ts
// The definition of the queue says where it is kept.
export const Emails = QueueStore.named('emails');
export const EmailQueue = JobQueue.group({ name: 'email', jobs: [EmailSend], store: Emails });

const stores = [
  EffectQueueModule.forRoot({ backend: postgres({ url: DATABASE_URL }) }), // the default store
  EffectQueueModule.forRoot({ store: Emails, backend: redis({ url: REDIS_URL }) }), // forRootAsync takes `store` too
];
```

Everything else stays the same, as `forFeature`, `worker` and the decorators go by the store of their queue. `MonitorService` is
about the default store, and `monitor.in(Emails)` about another.

A job can [wait for jobs in another store](../../docs/several-stores.md#flows-over-several-stores). For that import
`EffectQueueModule.link(Emails)` once, next to the `forRoot`s. An app that only dispatches such flows, and does not reach the other store
itself, imports `EffectQueueModule.linkDispatchOnly(Emails)`.

## Process

```ts
import { Processor } from '@trendcapital/effect-queue-nestjs';
import type { AnyJobType, JobProcessor, JobWrapper, ProcessorJob } from '@trendcapital/effect-queue-nestjs';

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

A method of a processor hears of the jobs of its type in this worker, and one of the class of `around` of all jobs of the worker:

<!-- check
@Injectable()
class LeadProcessor {
  constructor(private readonly alerts: Alerts) {}

  …
}
-->

```ts
@OnWorkerEvent('failed')
public onFailed(job: ProcessorJob<typeof LeadProcess>, error: unknown): void {
  this.alerts.send(`lead ${job.payload.leadId} failed for good`, error);
}
```

A method of any provider or controller hears of every worker of a queue, in any process:

<!-- check
@Injectable()
class Audit {
  constructor(private readonly audit: AuditLog) {}

  …
}
-->

```ts
@OnQueueEvent(Work, 'completed')
public async onCompleted({ jobId }: QueueEvent): Promise<void> {
  await this.audit.add(`${jobId} is done`);
}
```

`@OnWorkerEvent` knows `active`, `completed` (with the result), `retrying` and `failed` (with the error) and `cancelled`. It is called once
the store has the outcome. `@OnQueueEvent` knows every event of a queue; each instance of the app gets each of them, one after another.
Both are for logs, metrics and notices: an event is lost if no process is there to hear it. What must happen belongs in the
processor or in a job of its own. What a method throws is logged.

To read the events in a loop, take `queue.subscribe()`. It resolves once it listens, so nothing is missed of what you do next:

<!-- check
@Controller()
class LeadController {
  constructor(@InjectQueue(Work) private readonly queue: PromiseQueue<typeof Work>) {}

  public async follow(leadId: number): Promise<void> {
…
  }
}
-->

```ts
await using events = await this.queue.subscribe();
const { id } = await this.queue.dispatch(LeadProcess, { leadId });
for await (const event of events) {
  if (event.jobId === id && event.type === QueueEventType.COMPLETED) break;
}
```

### Threads and processes

Work that keeps the CPU busy blocks the app, and with it the worker's own timers. Have it done in threads:

```ts
// image.entry.ts: the file that each thread runs
import 'reflect-metadata';
import { serveProcessors } from '@trendcapital/effect-queue-nestjs/sandbox';

await serveProcessors(ImageModule, Images);
```

```ts
import { sandbox } from '@trendcapital/effect-queue-nestjs/sandbox';

EffectQueueModule.worker(Images, {
  // In CommonJS: path.join(__dirname, 'image.entry.js')
  sandbox: sandbox({ entry: new URL('./image.entry.js', import.meta.url), size: 4 }),
});
```

- Each thread starts a Nest app of `ImageModule`, without a server, and runs its `@Processor` classes with all they inject. Keep that module
  small: it needs what the processors need, and its connections are opened once for each thread. If it imports workers of the queue, they do not start there.
- `useProcesses: true` makes them processes. They take longer to start, and survive what would end the app, such as a crash in native code.
- `types: [ImageResize]`, on both sides, has only these types done there. The others keep their processors in the app.
- `concurrency` is the `size` unless you set it, or some types stay in the app. `maxJobsPerThread`, `minSize` and
  the other options are [those of the library](../../docs/sandbox.md).
- `job.log`, `updateProgress`, `signal`, `around` and the errors work there as in the app. A `backoff` method and `@OnWorkerEvent` do not, since the
  worker is in the app, and are refused: use the `backoff` of the job type, and `@OnQueueEvent` in the app.
- A job whose thread dies is retried like one that threw. If no thread can start, the app does not either.

### Control a running worker

The module that imports a worker can inject it, to pause it, change its concurrency or see what it does:

<!-- check
@Injectable()
class WorkerControl {
  …
}
-->

```ts
constructor(@InjectWorker(Work) private readonly worker: PromiseWorker) {}
```

<!-- check
@Injectable()
class WorkerControl {
  constructor(@InjectWorker(Work) private readonly worker: PromiseWorker) {}

  public async control(id: string): Promise<void> {
…
  }
}
-->

```ts
await this.worker.pause(); // this worker only; `queue.pause()` stops all of them
await this.worker.setConcurrency(20);
await this.worker.activeJobs(); // [{ id, name, attempt, startedAt }]
await this.worker.cancel(id); // aborts the job's signal at once if it runs here
await this.worker.awaitIdle();
for await (const { status, active, concurrency } of this.worker.changes()) {
  // now, and after every change until it has stopped
}
```

It starts once the app has, and calls before that are rejected: `startPaused: true` makes it wait for `resume()`. Of two
workers for one group, give one a `name`, and inject it with `@InjectWorker(Work, 'name')`.

## Take jobs by hand

For a loop of your own, `take` gives one job, held until it is settled:

<!-- check
@Injectable()
class Loop {
  constructor(
    @InjectQueue(Work) private readonly queue: PromiseQueue<typeof Work>,
    private readonly leads: LeadService,
  ) {}

  public async step(): Promise<void> {
…
  }
}
-->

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

<!-- check
@Injectable()
class Reports {
  constructor(private readonly flows: FlowService) {}

  public async send(month: string, leadIds: ReadonlyArray<number>): Promise<void> {
…
  }
}
-->

```ts
await this.flows.dispatch(
  JobFlow.job(
    Work.producer(ReportSend),
    { month },
    { children: leadIds.map((leadId) => JobFlow.job(Work.producer(LeadProcess), { leadId })) },
  ),
);
```

The processor of `ReportSend` reads what they returned with `await this.flows.getChildren(Work, job.id, Work)`.

A processor that only knows at runtime what has to be done adds the children itself, and waits for them:

<!-- check
@Injectable()
class OrderShipper {
  constructor(private readonly flows: FlowService) {}

  …
}
-->

```ts
public async process(job: ProcessorJob<typeof OrderShip>) {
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
`removeUnprocessedChildren`. [Flows](../../docs/flows.md) describes them, and what happens when a child fails.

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
      { type: ReportSend, id: 'nightly', cron: '0 3 * * *', timeZone: 'Europe/Berlin', payload: { month: 'last' } },
      { type: LeadProcess, id: 'poll', every: '30 seconds', payload: { leadId: 0 } },
    ]);
  }
}
```

`upsertSchedule`, `getSchedule`, `listSchedules`, `pauseSchedule`, `resumeSchedule`, `triggerSchedule` and
`removeSchedule` are for schedules that come from users or an admin page. A processor finds the time that its run was
due in `job.schedule`. [Schedules](../../docs/schedules.md) has the options and what happens to missed runs.

## Messages between processes

A queue has one worker do each job. To tell every process something, such as that a cache is out of date or how far a job is, publish it to
a topic:

```ts
import { redisRelay } from '@trendcapital/effect-queue-nestjs/redis';
import { OnTopic, OnTopicGap, RelayModule, RelayService } from '@trendcapital/effect-queue-nestjs/relay';
import { Topic } from '@trendcapital/effect-queue/relay';

export const PriceChanged = Topic.make('price.{sku}.changed', { payload: json<number>() });

@Module({
  imports: [RelayModule.forRoot({ store: redisRelay({ url: REDIS_URL }) })], // or postgresRelay, or forRootAsync
  providers: [Prices],
})
export class PriceModule {}
```

<!-- check
const PriceChanged = Topic.make('price.{sku}.changed', { payload: json<number>() });
-->

```ts
@Controller()
export class Prices {
  constructor(
    private readonly relay: RelayService,
    private readonly cache: PriceCache,
  ) {}

  public async change(sku: string, price: number): Promise<void> {
    await this.relay.publish(PriceChanged.with({ sku }), price);
  }

  @OnTopic(PriceChanged)
  public onChanged({ params, payload }: RelayMessage<{ readonly sku: string }, number>): void {
    this.cache.set(params.sku, payload);
  }

  @OnTopicGap(PriceChanged) // messages may have been lost, as after a while without the store
  public onGap(): void {
    this.cache.clear();
  }

  // The browser gets them too: `observe` is an Observable, and `subscribe` something to loop over with `for await`.
  @Sse('prices/:sku')
  public watch(@Param('sku') sku: string): Observable<MessageEvent> {
    return this.relay.observe(PriceChanged.with({ sku })).pipe(map((event) => ({ data: event })));
  }
}
```

`relay.withLease('report', { wait: '10 seconds' }, async ({ signal }) => ...)` runs something in one process at a time.
[The relay](../../docs/relay.md) has the rest: retained messages, what is lost when, and what a lease promises. It works without
`EffectQueueModule` too.

## Dashboard

```ts
import { DashboardModule } from '@trendcapital/effect-queue-nestjs/dashboard';

const AdminQueues = DashboardModule.forRoot({
  path: 'admin/queues',
  guards: [AdminGuard], // and `imports` for the modules with what they inject
  // Optional: what whoever got past the guards may do. The request is that of Express or Fastify.
  authorize: ({ user }: AdminRequest) => (user.isAdmin ? { user: user.email } : { user: user.email, actions: [] }),
});
```

This is [the dashboard](../dashboard/README.md) as a controller of the app, on Express or Fastify: the global prefix, middleware, guards and
filters apply to it. Without `guards` or `authorize` the app does not start, so that it is never open by mistake. `forRootAsync` takes
the options from a factory, and `store` is for one that is not the default.

## Observe

`queue.getOverview()`, `getWorkers()`, `keepMinuteCounts()` and `getMinuteCounts()` are about one queue. `MonitorService` is
injectable everywhere and reads all queues in the store, or those you name:

```ts
@Controller()
export class MetricsController {
  constructor(private readonly monitor: MonitorService) {}

  @Get('metrics')
  @Header('content-type', QueueMonitor.PROMETHEUS_CONTENT_TYPE) // from '@trendcapital/effect-queue'
  public async metrics(): Promise<string> {
    return await this.monitor.prometheus();
  }

  @Get('queues')
  public async queues(): Promise<ReadonlyArray<QueueOverview>> {
    return await this.monitor.getOverviews(); // also getQueues, getWorkers and getMinuteCounts(name)
  }
}
```

[Observability](../../docs/observability.md#prometheus) lists the metrics and says what each number means.

## Health

`QueueHealthService` is injectable everywhere. `check()` asks every store for a sign of life and every worker of this app what it
does, and does not reject. With `@nestjs/terminus`:

<!-- check
@Controller()
class HealthController {
  constructor(
    private readonly terminus: HealthCheckService,
    private readonly indicators: HealthIndicatorService,
    private readonly queues: QueueHealthService,
  ) {}

  …
}
-->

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
(`queue.cancel(id)`), or its lock is lost, the job is put back, retried or cancelled and `signal` is aborted, but code that ignores
the signal runs on.

Loops over `queue.events()`, relay subscriptions and responses with `relay.observe()` end after the workers, in `beforeApplicationShutdown`, since
the server waits for its responses before it closes. The connection closes last: services can dispatch in their own shutdown hooks. Later calls
to a queue are rejected.

## Test

`useTestStore` has an app use a store in memory instead of its own. Its clock moves only when the test says so:

```ts
import { getTestQueues, makeTestJob, useTestStore } from '@trendcapital/effect-queue-nestjs/testing';

const module = await useTestStore(Test.createTestingModule({ imports: [AppModule] })).compile();
const app = await module.init();
const queues = getTestQueues(app);

await app.get(SignUpService).signUp('ada');
expect(await queues.dispatched(Work, Remind)).toMatchObject([{ payload: { user: 'ada' }, delayMs: 604_800_000 }]);
await queues.awaitIdle(); // a week passes at once, and the app's own processors run
expect(await queues.ended(Work)).toMatchObject([{ state: 'completed' }]);
await app.close();
```

- `awaitIdle` runs all there is to run, `advance('1 hour')` moves the clock on, and `fastForward(() => service.report())` does so until a call
  that waits for a job is done.
- `failNext('add')` and `whileDown(call)` show what the app does without its store.
- The options of `forRoot` are not used and factories not called, so neither are the `defaultWorkerOptions` there.
- Name the stores that the app has besides the default: `useTestStore(builder, Emails)`. `EffectQueueModule.link` links them.
- A processor alone is a class: `await processor.process(makeTestJob(LeadProcess, { leadId: 1 }, { attempt: 2 }))`. The job that
  `makeTestJob` returns has what it was told in `logs` and `progress`.
- Jest loads ES modules, which this package and Nest 12 are, with `NODE_OPTIONS=--experimental-vm-modules`. Vitest, `node --test` and
  `bun test` do so as they are.

To replace a queue alone: `overrideProvider(getQueueToken(Work)).useValue(stub)`.

## Good to know

- `queue.setLimits({ concurrency, rate })` limits the queue over all workers and can be changed while they run. So can
  `queue.rateLimit(duration)`, which stops the queue for a while. [Limits](../../docs/limits-and-lanes.md) has the details.
- With `dispatch(LeadProcess, payload, { lane: tenantId })`, or `lane` on the definition, tenants are served in turn. `queue.setLimits({ perLane })`,
  `queue.pause({ lane })`, `queue.getLane(lane)` and `queue.listLanes()` are about these lanes, and
  `new RateLimitedError({ delay, scope: 'lane' })` stops only that of the job. [More on
  them](../../docs/limits-and-lanes.md#lanes-fair-shares-for-tenants).
- `getJobs` resolves to `{ jobs, unreadable }`: jobs whose payload or result no longer matches its schema are in
  `unreadable`, with their stored record and the error. `getJob` rejects for such a job.
- What a processor throws is stored as the job's `error` if it fits the `error` schema of its type.
- `search` finds jobs by state, creation time and what the group indexes: `index` for metadata fields, `indexName` for
  the names of job types. Pass a page's `next` as the `after` of the next search. [The rules](../../docs/jobs.md#metadata-and-search).
- The library's own logs go to Nest's `Logger`, under the context `EffectQueue`.
- For what has no promise here, `QueueRuntime` is injectable: `runtime.run(effect)` runs any Effect of the library with the stores
  of the app.
- Dispatches are not linked to spans made with OpenTelemetry outside Effect. A tracer or a logger that is merged into the layer that `backend`
  takes is there for all of the library's effects.
- To keep jobs with the same subject from piling up, dispatch with `deduplication: { id, mode }`. These are
  [the modes](../../docs/dispatching.md#deduplication).
- `queue.obliterate()` deletes the schedules too.

## From @nestjs/bullmq

The modules, decorators and hooks are much alike. What is different is that a queue is a constant with typed jobs, and not a string.
Jobs in BullMQ's Redis keys are not read: let the old workers finish them while the app adds new ones here.

### Line by line

| `@nestjs/bullmq`                                                    | Here                                                                                                                                  |
| ------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| `BullModule.forRoot({ connection: { host, port }, prefix })`        | `EffectQueueModule.forRoot({ backend: redis({ url, prefix }) })`                                                                      |
| `forRootAsync` with `useFactory`, `useClass`, `useExisting`         | The same. The method of the class is `createEffectQueueOptions`                                                                       |
| `defaultJobOptions` of `forRoot` or `registerQueue`                 | `defaults` of `JobType.define`, for each type                                                                                         |
| `defaultWorkerOptions`                                              | The same, in `forRoot`. A worker's own options are merged with them, rather than replace them                                         |
| `registerQueue({ name: 'audio' })`                                  | `const Audio = JobQueue.group({ name: 'audio', jobs: [Transcode] })`, and `forFeature([Audio])`                                       |
| `registerQueueAsync`                                                | Not there: a queue is a constant. What depends on the environment is `redis({ prefix })`, `workerAsync`, or `queue.setLimits`         |
| `registerFlowProducer`, `@InjectFlowProducer('albums')`             | `FlowService`, injectable everywhere                                                                                                  |
| `forRoot('other', ...)` with `configKey: 'other'`                   | `forRoot({ store, backend })`, and `store` in the definition of the queue                                                             |
| `@InjectQueue('audio') audio: Queue`                                | `@InjectQueue(Audio) queue: PromiseQueue<typeof Audio>`                                                                               |
| `getQueueToken('audio')`                                            | `getQueueToken(Audio)`                                                                                                                |
| `queue.add('transcode', data, { jobId, delay, priority })`          | `queue.dispatch(Transcode, data, { jobId, delay, priority })`                                                                         |
| `queue.addBulk([{ name, data, opts }])`                             | `queue.dispatchMany([{ type, payload, options }])`                                                                                    |
| `queue.upsertJobScheduler(id, { pattern, tz }, { name, data })`     | `queue.upsertSchedule(Transcode, { id, cron, timeZone, payload })`, or `syncSchedules` for all that the code declares                 |
| `job.waitUntilFinished(queueEvents)`                                | `queue.awaitResult(Transcode, id)`, or `queue.execute(...)` to dispatch and wait. No `QueueEvents` is needed                          |
| `queue.getJobCounts()`, `getJob`, `pause`, `drain`, `clean`         | `getCounts()`, and the others by the same names                                                                                       |
| `@Processor('audio', { concurrency: 3 })` with `extends WorkerHost` | `@Processor(Transcode)` with `implements JobProcessor<typeof Transcode>`, and `EffectQueueModule.worker(Audio, { concurrency: 3 })`   |
| `switch (job.name)` in `process`                                    | A class for each type. The app does not start if one is missing                                                                       |
| `job.data`, `job.returnvalue`                                       | `job.payload`, `job.result`                                                                                                           |
| `job.attemptsMade` in `process`, from 0                             | `job.attempt`, from 1                                                                                                                 |
| `job.updateProgress(50)`, `await job.log('...')`                    | `await job.updateProgress(50)`, `job.log('...')`                                                                                      |
| `throw new UnrecoverableError('...')`                               | `throw new UnrecoverableError({ message: '...' })`                                                                                    |
| `moveToDelayed` and `DelayedError`                                  | `throw new RetryLaterError({ delay })`                                                                                                |
| `worker.rateLimit(ms)` and `Worker.RateLimitError()`                | `throw new RateLimitedError({ delay })`                                                                                               |
| `job.getChildrenValues()`                                           | `flows.getChildren(Audio, job.id, Audio)`, which also has the ones that failed                                                        |
| `moveToWaitingChildren`                                             | `flows.runChildren(job, key, children)`                                                                                               |
| `limiter: { max, duration }` of the worker                          | The same, over all workers too. `queue.setLimits({ rate, concurrency })` can be changed while they run                                |
| Groups of BullMQ Pro: `group: { id }`, their limits and pauses      | `{ lane }`, `queue.setLimits({ perLane })`, `queue.pause({ lane })`                                                                   |
| `settings.backoffStrategy`                                          | The method `backoff` of the processor                                                                                                 |
| `@OnWorkerEvent('completed')`                                       | The same, on the processor for its type, or on the class of `around` for all                                                          |
| `@QueueEventsListener('audio')` with `@OnQueueEvent('completed')`   | `@OnQueueEvent(Audio, 'completed')` on a method of any provider                                                                       |
| `processors: [join(__dirname, 'audio.js')]`, `useWorkerThreads`     | [`sandbox({ entry })`](#threads-and-processes), with a Nest app in the thread. `useProcesses` is what BullMQ does by default          |
| `processors: [callback]`                                            | `{ provide: X, useValue }` has no decorator to be found by: use a class                                                               |
| `scope: Scope.REQUEST` in `@Processor`                              | `@Injectable({ scope: Scope.REQUEST })`, as for any provider. `REQUEST` is the job                                                    |
| `extraOptions: { manualRegistration: true }`, `BullRegistrar`       | `startPaused: true` for the worker, and `worker.resume()` with `@InjectWorker`                                                        |
| `autorun: false`                                                    | `startPaused: true`                                                                                                                   |
| `worker.pause()`, `worker.concurrency = 5`                          | `@InjectWorker(Audio) worker: PromiseWorker`, with `pause()` and `setConcurrency(5)`                                                  |
| `forceDisconnectOnShutdown`                                         | Not there: `shutdownTimeout` is how long a worker waits for its jobs, and connections always close                                    |
| `sharedConnection`                                                  | Always so: an app has one pool for each store                                                                                         |
| `extraProviders` of `forRootAsync`                                  | `imports` with a module that exports them                                                                                             |
| `queueClass`, `workerClass`, `flowProducerClass`                    | Not there, as there are no classes to extend. `around` wraps every job, and `overrideProvider(getQueueToken(Audio))` replaces a queue |
| `telemetry`                                                         | A tracer in the layer of `backend`. [Its spans and metrics](../../docs/observability.md)                                              |
| `@bull-board/nestjs`                                                | [`DashboardModule`](#dashboard)                                                                                                       |

### What behaves differently

- **Keeping jobs.** BullMQ keeps finished jobs until you say otherwise. Here a queue keeps its newest 1000 completed and 5000 failed ones. As
  in BullMQ, `removeOnComplete` and `removeOnFail` change that, and a `jobId` is only refused while its job is there.
- **`failed` means for good.** BullMQ's worker emits `failed` for every attempt that throws. Here that is `retrying`, and `failed` comes once, after
  the last one. An alert that checked `job.attemptsMade >= job.opts.attempts` needs no check any more.
- **Reasons have a name.** `failedReason` is `Error: codec crashed`, not `codec crashed`.
- **Unknown jobs.** A queue takes only jobs of its types. Two apps that share a queue share its definition, or each has a queue of its own.
- **Invalid payloads.** With a schema, a dispatch rejects with a `SchemaError`, and a stored job that no longer fits fails with one.
- **Nothing is there until it is imported.** `forFeature` makes a queue injectable, and `worker` runs its jobs. A module that has a processor but
  not the worker runs nothing, so an API and its workers can have one module of processors. The log says so, at the level `debug`.
- **Shutdown.** Workers stop before the first `onModuleDestroy`, and the store closes after the last hook. A job that takes longer than
  `shutdownTimeout` is put back at once, and does not wait to be found stalled.
- **The start.** The app connects when it starts, and does not start without its store. With BullMQ it starts, and the first `add` waits. After
  that both go on by themselves once a lost store is back. A dispatch rejects in the meantime, at once or after
  the next try to connect.
- **Redis** has to be 6.2 or later, and 7 for `redisRelay`. On a cluster the braces are there already: `prefix: '{bull}'` is not needed.

[Changelog](../../CHANGELOG.md) · [Versions and releases](../../docs/release.md)
