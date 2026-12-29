import { NodeRedis } from '@effect/platform-node';
import { afterEach, describe, expect, it, vi } from '@effect/vitest';
import { Inject, Injectable, Logger, Module } from '@nestjs/common';
import type { DynamicModule, OnModuleDestroy, OnModuleInit, Provider } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { InvalidLimitsError } from '@trendcapital/effect-queue';
import { InvalidMinuteCountsError } from '@trendcapital/effect-queue';
import {
  AttemptOutcome,
  JobFlow,
  JobQueue,
  JobState,
  JobType,
  MemoryBackend,
  QueueBackend,
  QueueBackendError,
  RateLimitedError,
  RetryLaterError,
  UnrecoverableError,
} from '@trendcapital/effect-queue';
import type { JobQueueGroup } from '@trendcapital/effect-queue';
import { RedisBackend } from '@trendcapital/effect-queue/redis';
import { Effect, Layer, Schema } from 'effect';
import {
  EffectQueueModule,
  FlowService,
  getQueueToken,
  InjectQueue,
  InjectWorker,
  MonitorService,
  Processor,
} from '../src/index.ts';
import type { AnyJobType, JobProcessor, JobWrapper, ProcessorJob, PromiseQueue, PromiseWorker } from '../src/index.ts';

class LeadRejectedError extends Schema.TaggedError<LeadRejectedError>()('LeadRejectedError', {
  buyer: Schema.String,
}) {}

const LeadProcess = JobType.define({
  name: 'lead-process',
  payload: Schema.Struct({ leadId: Schema.Number, kind: Schema.optional(Schema.String) }),
  result: Schema.String,
  error: LeadRejectedError,
  defaults: { attempts: 3, backoff: { type: 'fixed', delay: 10 } },
});
const ClickCheck = JobType.define({ name: 'click-check', payload: Schema.Struct({ clickId: Schema.String }) });

const REDIS_URL = process.env['REDIS_URL'] ?? 'redis://localhost:56390';
const BACKENDS = {
  memory: MemoryBackend.layer,
  NodeRedis: RedisBackend.layer().pipe(Layer.provide(NodeRedis.layer({ url: REDIS_URL }))),
} as const;
const FAST = { blockTimeout: '200 millis', stalledInterval: '100 millis' } as const;

const makeWork = () => JobQueue.group({ name: `nest-${crypto.randomUUID()}`, jobs: [LeadProcess, ClickCheck] });
type Work = ReturnType<typeof makeWork>;

const LOG = Symbol('log');
type Log = Array<string>;

@Injectable()
@Processor(LeadProcess)
class LeadProcessor implements JobProcessor<typeof LeadProcess> {
  constructor(@Inject(LOG) private readonly log: Log) {}

  public async process(job: ProcessorJob<typeof LeadProcess>): Promise<string> {
    const { attempt, payload } = job;
    this.log.push(`lead ${payload.leadId} attempt ${attempt} of ${job.maxAttempts}`);
    switch (payload.kind) {
      case 'flaky':
        job.log(`attempt ${attempt}`);
        if (attempt < 3) {
          throw new Error('flaky');
        }
        break;
      case 'broken':
        throw new UnrecoverableError({ message: 'broken for good' });
      case 'rejected':
        throw new LeadRejectedError({ buyer: 'acme' });
      case 'later':
        if (this.log.filter((line) => line.startsWith('lead')).length === 1) {
          throw new RetryLaterError({ delay: 10 });
        }
        break;
      case 'limited':
        if (this.log.filter((line) => line.startsWith('lead')).length === 1) {
          throw new RateLimitedError({ delay: '300 millis' });
        }
        break;
      case 'slow':
        await new Promise((resolve) => setTimeout(resolve, 400));
        break;
      case 'stuck':
        await new Promise<void>((resolve) => job.signal.addEventListener('abort', () => resolve()));
        this.log.push('aborted');
        break;
    }
    job.log(`selling ${payload.leadId}`);
    await job.updateProgress({ sold: payload.leadId });
    this.log.push(`lead ${payload.leadId} done`);
    return `sold ${payload.leadId}`;
  }

  public backoff(job: ProcessorJob<typeof LeadProcess>, error: unknown): number {
    this.log.push(`backoff ${job.attempt} ${error instanceof Error ? error.message : ''}`);
    return 5;
  }
}

@Injectable()
@Processor(ClickCheck)
class ClickProcessor implements JobProcessor<typeof ClickCheck> {
  public async process(): Promise<void> {}
}

@Injectable()
class JobLogger implements JobWrapper {
  constructor(@Inject(LOG) private readonly log: Log) {}

  public async around<Result>(job: ProcessorJob<AnyJobType>, next: () => Promise<Result>): Promise<Result> {
    try {
      return await next();
    } finally {
      this.log.push(`around ${job.name} of ${job.queue.slice(0, 5)}`);
    }
  }
}

type WorkerConfig = NonNullable<Parameters<typeof EffectQueueModule.worker>[1]>;

type App = { readonly close: () => Promise<void> };
const apps: Array<App> = [];

afterEach(async () => {
  await Promise.all(apps.splice(0).map(async (app) => await app.close()));
});

/** An app with the lead and click processors as providers of one module, next to `imports` and `providers`. */
async function startApp(options: {
  readonly backend?: Layer.Layer<QueueBackend, unknown>;
  readonly imports: ReadonlyArray<DynamicModule>;
  readonly providers?: ReadonlyArray<Provider>;
}) {
  const log: Log = [];
  class AppModule {}
  Module({
    imports: [EffectQueueModule.forRoot({ backend: options.backend ?? MemoryBackend.layer }), ...options.imports],
    providers: [
      { provide: LOG, useValue: log },
      LeadProcessor,
      ClickProcessor,
      JobLogger,
      ...(options.providers ?? []),
    ],
  })(AppModule);
  const module = await Test.createTestingModule({ imports: [AppModule] })
    .setLogger(new Logger())
    .compile();
  const app = await module.init();
  apps.push(app);
  return { app, log, queueOf: (work: Work) => app.get<PromiseQueue<Work>>(getQueueToken(work), { strict: false }) };
}

function workerOf(work: Work, options: WorkerConfig = {}): DynamicModule {
  return EffectQueueModule.worker(work, { processors: [LeadProcessor, ClickProcessor], ...FAST, ...options });
}

type Claim = QueueBackend['Service']['claim'];

/** The memory backend, with the effect of every claim replaced by what `change` makes of it. */
function memoryWithClaim(change: (claim: ReturnType<Claim>) => ReturnType<Claim>) {
  return Layer.effect(
    QueueBackend,
    Effect.map(QueueBackend, (backend) =>
      QueueBackend.of({ ...backend, claim: (queue, options) => change(backend.claim(queue, options)) }),
    ),
  ).pipe(Layer.provide(MemoryBackend.layer));
}

for (const [backendName, backend] of Object.entries(BACKENDS)) {
  describe(`EffectQueueModule on ${backendName}`, () => {
    async function start(options: WorkerConfig = {}) {
      const work = makeWork();
      const started = await startApp({
        backend,
        imports: [EffectQueueModule.forFeature([work]), workerOf(work, options)],
      });
      return { ...started, work, queue: started.queueOf(work) };
    }

    async function settled(queue: PromiseQueue<Work>, id: string) {
      return await vi.waitFor(async () => {
        const job = await queue.getJob(id);
        expect([JobState.COMPLETED, JobState.FAILED]).toContain(job?.state);
        return job;
      }, 5_000);
    }

    it('runs a dispatched job in its injected processor and stores the result and progress', async () => {
      const { log, queue } = await start();
      const { id } = await queue.dispatch(LeadProcess, { leadId: 1 });
      const click = await queue.dispatch(ClickCheck, { clickId: 'c' });
      const job = await settled(queue, id);
      expect(job).toMatchObject({ name: 'lead-process', result: 'sold 1', progress: { sold: 1 }, attemptsMade: 1 });
      expect((await settled(queue, click.id))?.state).toBe(JobState.COMPLETED);
      expect(log).toEqual(['lead 1 attempt 1 of 3', 'lead 1 done']);
      expect(await queue.getJob('nobody')).toBeUndefined();
    });

    it('waits for the result of a job, or rejects with why there is none', async () => {
      const { queue } = await start();
      const result: string = await queue.execute(LeadProcess, { leadId: 1 }, { jobId: 'a' });
      expect(result).toBe('sold 1');
      expect(await queue.awaitResult(LeadProcess, 'a')).toBe('sold 1');
      const rejected = queue.execute(LeadProcess, { leadId: 2, kind: 'rejected' }, { attempts: 1 });
      await expect(rejected).rejects.toBeInstanceOf(LeadRejectedError);
      const broken = queue.execute(LeadProcess, { leadId: 3, kind: 'broken' });
      await expect(broken).rejects.toMatchObject({ _tag: 'JobFailedError' });
      await expect(queue.awaitResult(LeadProcess, 'nobody')).rejects.toMatchObject({ _tag: 'JobNotFoundError' });
      const slow = queue.execute(LeadProcess, { leadId: 4, kind: 'slow' }, { waitTimeout: '50 millis' });
      await expect(slow).rejects.toMatchObject({ _tag: 'AwaitTimeoutError' });
    });

    it('stops waiting when its signal aborts, and cancels the job if that is asked for', async () => {
      const { log, queue } = await start();
      const controller = new AbortController();
      const reason = new Error('the client left');
      const executed = queue.execute(
        LeadProcess,
        { leadId: 1, kind: 'stuck' },
        { jobId: 'a', signal: controller.signal, cancelOnInterrupt: true },
      );
      const awaited = queue.awaitResult(LeadProcess, 'a', { signal: controller.signal, timeout: '10 seconds' });
      const outcomes = Promise.allSettled([executed, awaited]);
      await vi.waitFor(() => expect(log).toHaveLength(1), 5_000);
      controller.abort(reason);
      const rejected = { status: 'rejected', reason };
      expect(await outcomes).toEqual([rejected, rejected]);
      await vi.waitFor(() => expect(log).toContain('aborted'), 5_000);
      const late = queue.execute(LeadProcess, { leadId: 2 }, { jobId: 'late', signal: controller.signal });
      await expect(late).rejects.toBe(reason);
      expect(await queue.getJob('late')).toBeUndefined();
    });

    it('rejects whoever still waits for a result when the app closes', async () => {
      const { app, queue } = await start();
      await queue.dispatch(LeadProcess, { leadId: 1 }, { jobId: 'a', delay: '1 hour' });
      const outcomes = Promise.allSettled([queue.awaitResult(LeadProcess, 'a')]);
      await app.close();
      expect(await outcomes).toMatchObject([{ status: 'rejected', reason: { _tag: 'QueueBackendError' } }]);
    });

    it("retries a rejection with the processor's backoff, and follows the library's errors", async () => {
      const { log, queue } = await start({ around: JobLogger });
      const flaky = await queue.dispatch(LeadProcess, { leadId: 1, kind: 'flaky' });
      expect((await settled(queue, flaky.id))?.attemptsMade).toBe(3);
      expect(log.filter((line) => line.startsWith('backoff'))).toEqual(['backoff 1 flaky', 'backoff 2 flaky']);
      expect(log.filter((line) => line === 'around lead-process of nest-')).toHaveLength(3);

      const broken = await settled(queue, (await queue.dispatch(LeadProcess, { leadId: 2, kind: 'broken' })).id);
      expect(broken).toMatchObject({ state: JobState.FAILED, attemptsMade: 1 });
      expect(broken?.failedReason).toContain('broken for good');
    });

    it('gives a rejection that fits the error schema back typed', async () => {
      const { queue } = await start();
      const { id } = await queue.dispatch(LeadProcess, { leadId: 1, kind: 'rejected' });
      const job = await settled(queue, id);
      expect(job?.name === 'lead-process' ? job.error : undefined).toEqual(new LeadRejectedError({ buyer: 'acme' }));
    });

    it("reads and clears a job's log, and reads its attempts", async () => {
      const { queue } = await start();
      const { id } = await queue.dispatch(LeadProcess, { leadId: 1, kind: 'flaky' });
      await settled(queue, id);
      const { lines, total } = await queue.getLogs(id);
      expect(lines.map(({ text }) => text)).toEqual(['attempt 1', 'attempt 2', 'attempt 3', 'selling 1']);
      expect(total).toBe(4);
      expect((await queue.getLogs(id, { offset: 3, limit: 1 })).lines).toMatchObject([
        { text: 'selling 1', attempt: 3 },
      ]);
      await queue.clearLogs(id);
      expect(await queue.getLogs(id)).toMatchObject({ lines: [], total: 0 });

      const attempts = await queue.getAttempts(id);
      expect(attempts).toMatchObject([
        { number: 1, outcome: AttemptOutcome.RETRIED, error: { tag: 'Error', message: 'flaky' } },
        { number: 2, outcome: AttemptOutcome.RETRIED },
      ]);
      // It points at the processor's own code, through the promise.
      expect(attempts[0]?.error?.stack).toContain('effect-queue.module.spec.ts');
    });

    it('puts a job back without counting an attempt on RetryLaterError', async () => {
      const { queue } = await start();
      const { id } = await queue.dispatch(LeadProcess, { leadId: 1, kind: 'later' });
      expect(await settled(queue, id)).toMatchObject({
        state: JobState.COMPLETED,
        attemptsMade: 1,
        attemptsStarted: 2,
      });
    });

    it('stops the queue on RateLimitedError, without counting the attempt', async () => {
      const { queue } = await start();
      const { id } = await queue.dispatch(LeadProcess, { leadId: 1, kind: 'limited' });
      await vi.waitFor(async () => expect(await queue.getRateLimitDelay()).toBeGreaterThan(0), {
        timeout: 5_000,
        interval: 10,
      });
      expect(await settled(queue, id)).toMatchObject({
        state: JobState.COMPLETED,
        attemptsMade: 1,
        attemptsStarted: 2,
      });
      expect(await queue.getRateLimitDelay()).toBe(0);
    });

    it('sets, reads and lifts the limits of a queue', async () => {
      const { queue } = await start();
      expect(await queue.getLimits()).toEqual({});
      await queue.setLimits({ concurrency: 2, rate: { max: 5, duration: '1 second' } });
      expect(await queue.getLimits()).toEqual({ concurrency: 2, rate: { max: 5, duration: 1_000 } });
      await expect(queue.setLimits({ concurrency: 0 })).rejects.toBeInstanceOf(InvalidLimitsError);
      await queue.setLimits({});
      expect(await queue.getLimits()).toEqual({});

      await queue.rateLimit('1 minute');
      const { id } = await queue.dispatch(LeadProcess, { leadId: 1 });
      expect(await queue.getRateLimitDelay()).toBeGreaterThan(50_000);
      expect((await queue.getJob(id))?.state).toBe(JobState.WAITING);
      await queue.clearRateLimit();
      expect((await settled(queue, id))?.state).toBe(JobState.COMPLETED);
    });

    it('limits, stops and pauses the lanes of a queue one by one', async () => {
      const { queue } = await start();
      await queue.setLimits({ perLane: { concurrency: 3 } });
      await queue.setLimits({ concurrency: 1 }, { lane: 'acme' });
      expect(await queue.getLimits()).toEqual({ perLane: { concurrency: 3 } });
      expect((await queue.getLane('acme')).limits).toEqual({ concurrency: 1 });
      await expect(queue.pause({ lane: '' })).rejects.toBeInstanceOf(InvalidLimitsError);

      await queue.pause({ lane: 'acme' });
      await queue.rateLimit('1 minute', { lane: 'globex' });
      const [acme, globex, other] = await Promise.all(
        ['acme', 'globex', 'initech'].map(
          async (lane, leadId) => await queue.dispatch(LeadProcess, { leadId }, { lane }),
        ),
      );
      expect((await settled(queue, other?.id ?? ''))?.state).toBe(JobState.COMPLETED);
      expect(await queue.listLanes({ limit: 1 })).toMatchObject({
        lanes: [{ lane: 'acme', waiting: 1, isPaused: true }],
        next: 'acme',
      });
      expect((await queue.getLane('globex')).rateLimitDelay).toBeGreaterThan(50_000);
      await queue.resume({ lane: 'acme' });
      await queue.clearRateLimit({ lane: 'globex' });
      await queue.setLimits(undefined, { lane: 'acme' });
      expect((await settled(queue, acme?.id ?? ''))?.state).toBe(JobState.COMPLETED);
      expect((await settled(queue, globex?.id ?? ''))?.state).toBe(JobState.COMPLETED);
      expect((await queue.getLane('acme')).limits).toBeUndefined();
    });

    it('tells what a queue has and did, and who works on it', async () => {
      const { app, queue, work } = await start({ name: 'leads', concurrency: 2 });
      const monitor = app.get(MonitorService, { strict: false });
      await queue.keepMinuteCounts('1 hour');
      await expect(queue.getMinuteCounts({ last: '9999 days' })).rejects.toBeInstanceOf(InvalidMinuteCountsError);
      const { id } = await queue.dispatch(ClickCheck, { clickId: 'c' });
      await settled(queue, id);

      expect((await queue.getMinuteCounts())?.total).toEqual({ completed: 1, failed: 0, cancelled: 0 });
      const [worker] = await vi.waitFor(async () => {
        const workers = await queue.getWorkers();
        expect(workers).toHaveLength(1);
        return workers;
      });
      expect(worker).toMatchObject({ queue: work.name, name: 'leads', concurrency: 2, status: 'running' });
      const overview = await queue.getOverview();
      expect(overview).toMatchObject({ queue: work.name, counts: { completed: 1 }, isPaused: false });

      const queues = [work.name];
      expect(await monitor.getQueues()).toContain(work.name);
      expect(await monitor.getOverviews({ queues })).toEqual([overview]);
      expect((await monitor.getWorkers({ queues })).map((found) => found.id)).toEqual([worker?.id]);
      expect((await monitor.getMinuteCounts(work.name))?.total.completed).toBe(1);
      expect(await monitor.prometheus({ queues })).toContain(`effect_queue_workers{queue="${work.name}"} 1\n`);
    });

    it('publishes events of its own', async () => {
      const { queue } = await start();
      await using events = await queue.subscribe();
      await queue.publishEvent('imported', { jobId: 'a' });
      expect(await events[Symbol.asyncIterator]().next()).toMatchObject({
        value: { type: 'custom', detail: 'imported', jobId: 'a' },
      });
    });

    it('waits for the job in progress when the app closes, before anything it uses is destroyed', async () => {
      const work = makeWork();
      @Injectable()
      class Database implements OnModuleDestroy {
        constructor(@Inject(LOG) private readonly log: Log) {}
        public onModuleDestroy(): void {
          this.log.push('database closed');
        }
      }
      const { app, log, queueOf } = await startApp({
        backend,
        imports: [EffectQueueModule.forFeature([work]), workerOf(work)],
        providers: [Database],
      });
      const queue = queueOf(work);
      await queue.dispatch(LeadProcess, { leadId: 1, kind: 'slow' });
      await vi.waitFor(() => expect(log).toHaveLength(1), 5_000);
      await Promise.all([app.close(), app.close()]);
      expect(log.slice(0, 3)).toEqual(['lead 1 attempt 1 of 3', 'lead 1 done', 'database closed']);
    });

    it.each([0, 1])('stops all workers at once when the app closes (%i finishes first)', async (first) => {
      const started: Array<string> = [];
      const release = new Map<string, () => void>();
      const queues = ['a', 'b'].map((name) => {
        const Hold = JobType.define({ name, payload: Schema.Void });
        @Injectable()
        @Processor(Hold)
        class HoldProcessor implements JobProcessor<typeof Hold> {
          public async process(): Promise<void> {
            started.push(name);
            await new Promise<void>((resolve) => release.set(name, resolve));
          }
        }
        return { Hold, HoldProcessor, group: JobQueue.group({ name: `nest-${crypto.randomUUID()}`, jobs: [Hold] }) };
      });
      const { app } = await startApp({
        backend,
        imports: [
          EffectQueueModule.forFeature(queues.map(({ group }) => group)),
          ...queues.map(({ group, HoldProcessor }) =>
            EffectQueueModule.worker(group, { processors: [HoldProcessor], ...FAST }),
          ),
        ],
        providers: queues.map(({ HoldProcessor }) => HoldProcessor),
      });
      for (const { group, Hold } of queues) {
        const queue = app.get<PromiseQueue<typeof group>>(getQueueToken(group), { strict: false });
        await queue.dispatchMany([
          { type: Hold, payload: undefined },
          { type: Hold, payload: undefined },
        ]);
      }
      await vi.waitFor(() => expect(started.toSorted()).toEqual(['a', 'b']), 5_000);
      const closing = app.close();
      await new Promise((resolve) => setTimeout(resolve, 100));
      const names = first === 0 ? ['a', 'b'] : ['b', 'a'];
      for (const name of names) {
        release.get(name)?.();
        // Long enough for a worker that still runs to claim its second job.
        await new Promise((resolve) => setTimeout(resolve, 200));
      }
      expect(started.toSorted()).toEqual(['a', 'b']);
      await closing;
    });

    it('gives a service the handle of a worker', async () => {
      const work = makeWork();
      let early: unknown;
      @Injectable()
      class Operator implements OnModuleInit {
        constructor(
          @InjectWorker(work) public readonly worker: PromiseWorker,
          @InjectWorker(work, 'spare') public readonly spare: PromiseWorker,
        ) {}
        public async onModuleInit(): Promise<void> {
          early = await this.worker.pause().catch((error: unknown) => error);
        }
      }
      const { app, log, queueOf } = await startApp({
        backend,
        imports: [
          EffectQueueModule.forFeature([work]),
          workerOf(work, { startPaused: true }),
          workerOf(work, { startPaused: true, name: 'spare' }),
        ],
        providers: [Operator],
      });
      expect(String(early)).toContain('only starts once the app has');
      const { spare, worker } = app.get(Operator);
      const queue = queueOf(work);
      expect([worker.name, spare.name, spare.queue]).toEqual([undefined, 'spare', work.name]);
      const seen: Array<string> = [];
      const watching = (async () => {
        for await (const { active, concurrency, status } of worker.changes()) {
          seen.push(`${status} ${active}/${concurrency}`);
        }
      })();
      const { id } = await queue.dispatch(LeadProcess, { leadId: 1, kind: 'stuck' });
      await worker.setConcurrency(2);
      await expect(worker.setConcurrency(0)).rejects.toBeInstanceOf(RangeError);
      expect(await worker.state()).toEqual({ status: 'paused', concurrency: 2, active: 0 });
      expect(log).toEqual([]);

      await worker.resume();
      await vi.waitFor(() => expect(log).toHaveLength(1), 5_000);
      expect(await worker.activeJobs()).toMatchObject([{ id, name: 'lead-process', attempt: 1 }]);
      expect(await spare.activeJobs()).toEqual([]);
      await worker.pause();
      expect(await worker.cancel(id)).toBe('requested');
      await vi.waitFor(() => expect(log).toContain('aborted'), 700);
      await worker.awaitIdle();
      expect((await queue.getJob(id))?.state).toBe(JobState.CANCELLED);
      await app.close();
      await watching;
      expect(seen.at(0)).toMatch(/^paused/);
      expect(seen.at(-1)).toBe('stopped 0/2');
    });

    it('takes jobs by hand, and puts back what is not settled', async () => {
      const work = makeWork();
      const { queueOf } = await startApp({ backend, imports: [EffectQueueModule.forFeature([work])] });
      const queue = queueOf(work);
      expect(await queue.take()).toBeUndefined();
      const { id } = await queue.dispatch(LeadProcess, { leadId: 1 });
      {
        await using lease = await queue.take();
        expect(lease).toMatchObject({ id, name: 'lead-process', payload: { leadId: 1 }, queue: work.name });
        await lease?.updateProgress('halfway');
        lease?.log('half of it');
      }
      expect(await queue.getJob(id)).toMatchObject({ state: JobState.WAITING, attemptsMade: 0, progress: 'halfway' });
      expect(await queue.getLogs(id)).toMatchObject({ lines: [{ text: 'half of it', attempt: 1 }] });
      {
        await using lease = await queue.take({ waitFor: '5 seconds' });
        if (lease?.name !== 'lead-process') {
          throw new Error('expected a lead');
        }
        expect(await lease.complete('sold by hand')).toBe(JobState.COMPLETED);
        await expect(lease.fail(new Error('too late'))).rejects.toMatchObject({ _tag: 'LockLostError' });
        expect(lease.signal.aborted).toBe(false);
      }
      expect(await queue.getJob(id)).toMatchObject({ state: JobState.COMPLETED, result: 'sold by hand' });

      const rejected = await queue.dispatch(LeadProcess, { leadId: 2 }, { attempts: 1 });
      expect(await (await queue.take())?.fail(new LeadRejectedError({ buyer: 'acme' }))).toBe(JobState.FAILED);
      expect(await queue.getJob(rejected.id)).toMatchObject({ error: new LeadRejectedError({ buyer: 'acme' }) });
    });

    it('aborts the signal of a job that outlives shutdownTimeout', async () => {
      const { app, log, queue } = await start({ shutdownTimeout: '100 millis' });
      await queue.dispatch(LeadProcess, { leadId: 1, kind: 'stuck' });
      await vi.waitFor(() => expect(log).toHaveLength(1), 5_000);
      await app.close();
      await vi.waitFor(() => expect(log).toContain('aborted'), 1_000);
    });

    it('cancels a job, and aborts the signal of one that runs', async () => {
      const { log, queue } = await start();
      const { id } = await queue.dispatch(LeadProcess, { leadId: 1, kind: 'stuck' });
      await vi.waitFor(() => expect(log).toHaveLength(1), 5_000);
      expect(await queue.cancel(id, { reason: 'sold already' })).toBe('requested');
      await vi.waitFor(async () => expect((await queue.getJob(id))?.state).toBe(JobState.CANCELLED), 5_000);
      expect(log).toContain('aborted');
      expect((await queue.getJob(id))?.failedReason).toBe('sold already');
      await queue.dispatch(LeadProcess, { leadId: 2 }, { delay: '1 minute', deduplication: { id: 'lead-2' } });
      expect(await queue.cancelByDeduplication('lead-2')).toBe('cancelled');
      expect(await queue.cancelByDeduplication('lead-2')).toBe('not-found');
    });

    it('changes, removes and retries jobs', async () => {
      const work = makeWork();
      const { queueOf } = await startApp({ backend, imports: [EffectQueueModule.forFeature([work])] });
      const queue = queueOf(work);
      const at = new Date(Date.now() + 3_600_000);
      const { id } = await queue.dispatch(LeadProcess, { leadId: 1 }, { at });
      expect((await queue.getJob(id))?.processAt).toBe(at.getTime());
      expect(await queue.updatePayload(LeadProcess, id, { leadId: 2 })).toBe('changed');
      expect(await queue.changePriority(id, 3)).toBe('changed');
      expect(await queue.changeDelay(id, '1 minute')).toBe('changed');
      expect(await queue.promote(id)).toBe('promoted');
      expect(await queue.getJob(id)).toMatchObject({ state: 'waiting', payload: { leadId: 2 }, priority: 3 });
      await expect(queue.changePriority(id, -1)).rejects.toThrow(/priority/);

      await queue.cancel(id);
      expect(await queue.retryJobs({ state: JobState.CANCELLED })).toBe(1);
      await queue.cancel(id);
      expect(await queue.retryJob(id)).toBe('retried');
      expect(await queue.retryJob(id)).toBe('unfinished');
      expect(await queue.drain()).toBe(1);

      await queue.dispatch(ClickCheck, { clickId: 'a' }, { jobId: 'a', delay: '1 minute' });
      await queue.dispatch(ClickCheck, { clickId: 'b' }, { jobId: 'b', order: 'lifo' });
      expect(await queue.promoteAll()).toBe(1);
      expect((await queue.getJobs(JobState.WAITING)).jobs.map((job) => job.id)).toEqual(['b', 'a']);
      expect(await queue.remove('a', { children: true })).toBe('removed');
      expect(await queue.removeMany(['a', 'b'])).toEqual(['not-found', 'removed']);
      expect(await queue.clean({ state: JobState.WAITING, olderThan: 0 })).toBe(0);
      expect(await queue.trimEvents(0)).toBeGreaterThan(0);
    });

    it('stores schedules that its workers run, and changes them', async () => {
      const { log, queue } = await start();
      const digest = { id: 'digest', cron: '0 3 * * *', timeZone: 'Europe/Berlin', payload: { leadId: 1 } };
      expect(await queue.upsertSchedule(LeadProcess, digest)).toBe('added');
      expect(await queue.upsertSchedule(LeadProcess, digest)).toBe('unchanged');
      expect(
        await queue.syncSchedules('app', [
          { type: LeadProcess, id: 'once', every: '1 hour', immediately: true, payload: { leadId: 7 } },
          { type: ClickCheck, id: 'clicks', every: '1 day', payload: { clickId: 'c' } },
        ]),
      ).toMatchObject({ added: ['once', 'clicks'], removed: [] });
      await vi.waitFor(() => expect(log).toContain('lead 7 done'), 5_000);

      expect((await queue.listSchedules({ group: 'app' })).schedules.map(({ id, name }) => [id, name])).toEqual([
        ['clicks', 'click-check'],
        ['once', 'lead-process'],
      ]);
      expect(await queue.getSchedule('digest')).toMatchObject({ name: 'lead-process', payload: { leadId: 1 } });
      expect(await queue.pauseSchedule('digest')).toBe(true);
      expect((await queue.getSchedule('digest'))?.dueAt).toBeUndefined();
      expect(await queue.triggerSchedule('digest')).toMatchObject({ isDuplicate: false });
      await vi.waitFor(() => expect(log).toContain('lead 1 done'), 5_000);
      expect(await queue.resumeSchedule('digest')).toBe(true);
      expect(await queue.removeSchedule('digest')).toBe(true);
      expect(await queue.getSchedule('digest')).toBeUndefined();
      expect(await queue.triggerSchedule('digest')).toBeUndefined();
      await expect(queue.upsertSchedule(LeadProcess, { ...digest, cron: 'daily' })).rejects.toMatchObject({
        _tag: 'InvalidScheduleError',
      });
    });

    it("streams the queue's events as an async iterable", async () => {
      const { queue } = await start();
      const seen: Array<string> = [];
      const reading = (async () => {
        for await (const event of queue.events()) {
          seen.push(event.type);
          if (event.type === 'completed') {
            break;
          }
        }
      })();
      await new Promise((resolve) => setTimeout(resolve, 200));
      await queue.dispatch(ClickCheck, { clickId: 'c' });
      await reading;
      expect(seen).toEqual(['added', 'active', 'completed']);
    });

    it('ends the events and rejects calls once the app has closed', async () => {
      const error = vi.spyOn(Logger.prototype, 'error').mockImplementation(() => undefined);
      try {
        const work = makeWork();
        const { app, queueOf } = await startApp({ backend, imports: [EffectQueueModule.forFeature([work])] });
        const queue = queueOf(work);
        const seen: Array<string> = [];
        const reading = (async () => {
          for await (const event of queue.events()) {
            seen.push(event.type);
          }
        })();
        await vi.waitFor(async () => {
          await queue.dispatch(ClickCheck, { clickId: 'c' });
          expect(seen).toContain('added');
        }, 5_000);
        await app.close();
        await reading;
        const dispatching = queue.dispatch(ClickCheck, { clickId: 'c' });
        await expect(dispatching).rejects.toBeInstanceOf(QueueBackendError);
        await expect(dispatching).rejects.toThrow(/the app has closed/);
        await expect(queue.events()[Symbol.asyncIterator]().next()).rejects.toThrow(/the app has closed/);
        expect(error).not.toHaveBeenCalled();
      } finally {
        error.mockRestore();
      }
    });
  });
}

describe('EffectQueueModule', () => {
  it('puts back a job that was taken by hand when the app closes, and ends the wait for one', async () => {
    const work = makeWork();
    const options = { backend: BACKENDS.NodeRedis, imports: [EffectQueueModule.forFeature([work])] };
    const { app, queueOf } = await startApp(options);
    const queue = queueOf(work);
    const { id } = await queue.dispatch(LeadProcess, { leadId: 3 });
    const lease = await queue.take();
    expect(lease?.id).toBe(id);
    const waiting = queue.take({ waitFor: '1 minute' }).catch((error: unknown) => error);
    await app.close();
    expect(lease?.signal.aborted).toBe(true);
    expect(await waiting).toBeInstanceOf(QueueBackendError);
    const later = await startApp(options);
    expect(await later.queueOf(work).getJob(id)).toMatchObject({ state: JobState.WAITING, attemptsMade: 0 });
  });

  it('injects a queue into a service, and rejects with the library error for a bad dispatch', async () => {
    const work = makeWork();
    @Injectable()
    class LeadService {
      constructor(@InjectQueue(work) public readonly queue: PromiseQueue<Work>) {}
    }
    const { app } = await startApp({ imports: [EffectQueueModule.forFeature([work])], providers: [LeadService] });
    const { queue } = app.get(LeadService, { strict: false });
    await queue.dispatchMany([
      { type: LeadProcess, payload: { leadId: 1 }, options: { jobId: 'a' } },
      { type: ClickCheck, payload: { clickId: 'c' }, options: { delay: '1 hour' } },
    ]);
    expect(await queue.dispatch(LeadProcess, { leadId: 1 }, { jobId: 'a' })).toEqual({ id: 'a', isDuplicate: true });
    expect(await queue.getCounts()).toMatchObject({ waiting: 1, delayed: 1 });
    await expect(queue.dispatch(LeadProcess, { leadId: 1 }, { priority: -1 })).rejects.toMatchObject({
      _tag: 'InvalidJobOptionsError',
    });
    // @ts-expect-error -- a lead has no clickId
    await expect(queue.dispatch(LeadProcess, { clickId: 'c' })).rejects.toMatchObject({ _tag: 'SchemaError' });
  });

  it('finds and frees the job that holds a deduplication key', async () => {
    const work = makeWork();
    const { queueOf } = await startApp({ imports: [EffectQueueModule.forFeature([work])] });
    const queue = queueOf(work);
    const deduplication = { id: 'lead-1', mode: 'keep-last' } as const;
    const first = await queue.dispatch(LeadProcess, { leadId: 1 }, { deduplication });
    expect(await queue.dispatch(LeadProcess, { leadId: 1 }, { deduplication })).toEqual({
      id: first.id,
      isDuplicate: true,
    });
    expect(await queue.getDeduplicationJob('lead-1')).toBe(first.id);
    expect(await queue.releaseDeduplication('lead-1')).toBe(true);
    expect(await queue.releaseDeduplication('lead-1')).toBe(false);
    expect(await queue.getDeduplicationJob('lead-1')).toBeUndefined();
  });

  it('lists the jobs it can read, and the ones it cannot with their stored data', async () => {
    const work = makeWork();
    const { app, queueOf } = await startApp({ imports: [EffectQueueModule.forFeature([work])] });
    const queue = queueOf(work);
    const { id } = await queue.dispatch(ClickCheck, { clickId: 'c' });
    // A job of a type that the group no longer has.
    const Legacy = JobType.define({ name: 'legacy', payload: Schema.String });
    const old = JobQueue.group({ name: work.name, jobs: [Legacy] });
    await app.get(FlowService, { strict: false }).dispatch(JobFlow.job(old.producer(Legacy), 'gone'));

    const { jobs, unreadable } = await queue.getJobs(JobState.WAITING);
    expect(jobs).toMatchObject([{ id, name: 'click-check', payload: { clickId: 'c' } }]);
    expect(unreadable).toMatchObject([
      { record: { data: '{"name":"legacy","payload":"gone"}' }, error: { _tag: 'SchemaError' } },
    ]);
  });

  it('searches the jobs of an injected queue by type, metadata and state, and counts them by priority', async () => {
    const work = JobQueue.group({
      name: `nest-${crypto.randomUUID()}`,
      jobs: [LeadProcess, ClickCheck],
      index: ['tenant'],
      indexName: true,
    });
    const { queueOf } = await startApp({ imports: [EffectQueueModule.forFeature([work])] });
    const queue: PromiseQueue<typeof work> = queueOf(work);
    const metadata = { tenant: 'acme' };
    const lead = await queue.dispatch(LeadProcess, { leadId: 1 }, { metadata, priority: 2 });
    const click = await queue.dispatch(ClickCheck, { clickId: 'c' }, { metadata });
    await queue.dispatch(ClickCheck, { clickId: 'd' });

    expect(await queue.search({ name: 'click-check', metadata })).toMatchObject({
      jobs: [{ id: click.id, name: 'click-check', payload: { clickId: 'c' }, metadata }],
      next: undefined,
    });
    const first = await queue.search({ metadata, order: 'asc', limit: 1 });
    expect(first.jobs.map((job) => job.id)).toEqual([lead.id]);
    const second = await queue.search({ metadata, order: 'asc', limit: 1, after: first.next });
    expect(second.jobs.map((job) => job.id)).toEqual([click.id]);
    // @ts-expect-error -- not in the index
    await expect(queue.search({ metadata: { region: 'eu' } })).rejects.toMatchObject({ _tag: 'InvalidSearchError' });
    expect(await queue.getCountsByPriority()).toEqual([
      { priority: 0, count: 2 },
      { priority: 2, count: 1 },
    ]);
    const { jobs } = await queue.getJobs(JobState.WAITING, { order: 'desc', limit: 1 });
    expect(jobs.map((job) => job.id)).toEqual([lead.id]);
  });

  it('dispatches a flow with the injected FlowService, and reads the results of its children', async () => {
    const work = makeWork();
    const { app, queueOf } = await startApp({ imports: [EffectQueueModule.forFeature([work]), workerOf(work)] });
    const queue = queueOf(work);
    await queue.pause();
    const flows = app.get(FlowService, { strict: false });
    const { id } = await flows.dispatch(
      JobFlow.job(
        work.producer(ClickCheck),
        { clickId: 'c' },
        { children: [1, 2].map((leadId) => JobFlow.job(work.producer(LeadProcess), { leadId })) },
      ),
    );
    expect((await queue.getJob(id))?.state).toBe(JobState.WAITING_CHILDREN);
    await queue.resume();
    await vi.waitFor(async () => expect((await queue.getJob(id))?.state).toBe(JobState.COMPLETED), 5_000);
    expect(await flows.getChildren(work, id, work)).toMatchObject([
      { state: 'completed', result: { name: 'lead-process', result: 'sold 1' } },
      { state: 'completed', result: { name: 'lead-process', result: 'sold 2' } },
    ]);
  });

  it('lets a processor add children to its job, and gives it their results when it is processed again', async () => {
    const Campaign = JobType.define({ name: 'campaign', payload: Schema.Array(Schema.Int), result: Schema.String });
    const work = JobQueue.group({ name: `nest-${crypto.randomUUID()}`, jobs: [Campaign, LeadProcess] });
    @Injectable()
    @Processor(Campaign)
    class CampaignProcessor implements JobProcessor<typeof Campaign> {
      constructor(
        @Inject(LOG) private readonly log: Log,
        @Inject(FlowService) private readonly flows: FlowService,
      ) {}

      public async process(job: ProcessorJob<typeof Campaign>): Promise<string> {
        this.log.push(`campaign attempt ${job.attempt}`);
        const sold: ReadonlyArray<string> = await this.flows.runChildren(
          job,
          'leads',
          job.payload.map((leadId) => JobFlow.job(work.producer(LeadProcess), { leadId })),
        );
        await this.flows.waitForChildren(job, 'all');
        const { children, counts } = await this.flows.getChildrenPage(work, job.id, work, { limit: 1 });
        return [...sold, children.length, counts.completed].join(', ');
      }
    }
    // One slot, which the campaign must not keep while it waits.
    const worker = EffectQueueModule.worker(work, {
      processors: [CampaignProcessor, LeadProcessor],
      ...FAST,
      concurrency: 1,
    });
    const { app, log } = await startApp({
      imports: [EffectQueueModule.forFeature([work]), worker],
      providers: [CampaignProcessor],
    });
    const queue = app.get<PromiseQueue<typeof work>>(getQueueToken(work), { strict: false });
    expect(await queue.execute(Campaign, [1, 2], { jobId: 'c' })).toBe('sold 1, sold 2, 1, 2');
    expect(log.filter((line) => line.startsWith('campaign'))).toEqual(Array(3).fill('campaign attempt 1'));
    const flow = await app.get(FlowService, { strict: false }).getFlow(work, 'c');
    expect(flow).toMatchObject({
      id: 'c',
      children: [{ outcome: { state: 'completed' } }, {}],
      counts: { completed: 2 },
    });
  });

  it('dispatches many flows, detaches a child and removes the others, with the injected FlowService', async () => {
    const work = makeWork();
    const { app, queueOf } = await startApp({ imports: [EffectQueueModule.forFeature([work])] });
    const queue = queueOf(work);
    const flows = app.get(FlowService, { strict: false });
    const flow = (jobId: string) =>
      JobFlow.job(
        work.producer(ClickCheck),
        { clickId: jobId },
        {
          options: { jobId },
          children: [1, 2].map((leadId) =>
            JobFlow.job(work.producer(LeadProcess), { leadId }, { options: { jobId: `${jobId}-${leadId}` } }),
          ),
        },
      );
    expect(await flows.dispatchMany([flow('a'), flow('b')])).toEqual([
      { id: 'a', isDuplicate: false },
      { id: 'b', isDuplicate: false },
    ]);
    expect(await flows.detach(work, 'a-1')).toBe('detached');
    expect(await flows.removeUnprocessedChildren(work, 'a')).toBe(1);
    expect((await queue.getJob('a'))?.state).toBe(JobState.WAITING);
    expect((await flows.getFlow(work, 'a'))?.children).toEqual([]);
    expect(await flows.getFlow(work, 'nobody')).toBeUndefined();
  });

  it('takes its backend from a factory with injected providers', async () => {
    const URL = Symbol('url');
    class ConfigModule {}
    Module({ providers: [{ provide: URL, useValue: 'memory' }], exports: [URL] })(ConfigModule);
    const work = makeWork();
    const seen: Array<unknown> = [];
    const root = EffectQueueModule.forRootAsync({
      imports: [ConfigModule],
      inject: [URL],
      useFactory: (url: string) => {
        seen.push(url);
        return { backend: MemoryBackend.layer };
      },
    });
    class AppModule {}
    Module({ imports: [root, EffectQueueModule.forFeature([work])] })(AppModule);
    const app = await (await Test.createTestingModule({ imports: [AppModule] }).compile()).init();
    apps.push(app);
    const queue = app.get<PromiseQueue<Work>>(getQueueToken(work), { strict: false });
    expect((await queue.dispatch(ClickCheck, { clickId: 'c' })).isDuplicate).toBe(false);
    expect(seen).toEqual(['memory']);
  });

  it('fails to start when the store cannot be reached', async () => {
    const error = new QueueBackendError({ message: 'no route', cause: new Error('no store') });
    const backend = Layer.effect(QueueBackend, Effect.fail(error));
    await expect(startApp({ backend, imports: [] })).rejects.toMatchObject({
      message: 'EffectQueueModule.forRoot() cannot connect: no route',
      cause: error,
    });
  });

  it('fails to start when the processors do not cover the job types, or cannot be used', async () => {
    const work = makeWork();
    @Injectable()
    class Unmarked implements JobProcessor<typeof ClickCheck> {
      public async process(): Promise<void> {}
    }
    @Processor(ClickCheck)
    class Unprovided implements JobProcessor<typeof ClickCheck> {
      public async process(): Promise<void> {}
    }
    const starting = async (processors: WorkerConfig['processors']) =>
      await startApp({ imports: [workerOf(work, { processors })], providers: [Unmarked] });
    await expect(starting([LeadProcessor])).rejects.toThrow(/no processor for click-check/);
    await expect(starting([LeadProcessor, ClickProcessor, ClickProcessor])).rejects.toThrow(/second processor/);
    await expect(starting([LeadProcessor, Unmarked])).rejects.toThrow(/Unmarked has no @Processor/);
    await expect(starting([LeadProcessor, Unprovided])).rejects.toThrow(/Unprovided is not in the `providers`/);
  });

  it('starts no worker and disconnects from the store when one of its workers is misconfigured', async () => {
    let claims = 0;
    let isConnected = true;
    const connection = Layer.effectDiscard(
      Effect.addFinalizer(() =>
        Effect.sync(() => {
          isConnected = false;
        }),
      ),
    );
    const counting = memoryWithClaim((claim) => {
      claims++;
      return claim;
    });
    const [before, broken, after] = [makeWork(), makeWork(), makeWork()];
    const starting = startApp({
      backend: Layer.merge(counting, connection),
      imports: [workerOf(before), workerOf(broken, { concurrency: 0 }), workerOf(after)],
    });
    await expect(starting).rejects.toThrow(/concurrency must be an integer/);
    expect({ claims, isConnected }).toEqual({ claims: 0, isConnected: false });
  });

  it("sends the library's logs to the app's logger, with their annotations", async () => {
    const warn = vi.spyOn(Logger.prototype, 'warn').mockImplementation(() => undefined);
    try {
      const name = `nest-${crypto.randomUUID()}`;
      const older = JobQueue.group({ name, jobs: [ClickCheck] });
      const newer = JobQueue.group({ name, jobs: [LeadProcess, ClickCheck] });
      const { queueOf } = await startApp({
        imports: [
          EffectQueueModule.forFeature([newer]),
          EffectQueueModule.worker(older, { processors: [ClickProcessor], ...FAST }),
        ],
      });
      const { id } = await queueOf(newer).dispatch(LeadProcess, { leadId: 1 });
      await vi.waitFor(() => expect(warn).toHaveBeenCalled(), 5_000);
      expect(warn.mock.calls[0]?.[0]).toMatch(/No handler for this type of job.*lead-process/);
      expect(warn.mock.calls[0]?.[0]).toContain(`jobId=${id}`);
    } finally {
      warn.mockRestore();
    }
  });

  it('logs why the store failed', async () => {
    const error = vi.spyOn(Logger.prototype, 'error').mockImplementation(() => undefined);
    try {
      const work = makeWork();
      const readOnly = new QueueBackendError({ message: 'cannot claim', cause: new Error('read only replica') });
      const failing = memoryWithClaim(() => Effect.fail(readOnly));
      await startApp({ backend: failing, imports: [workerOf(work)] });
      await vi.waitFor(() => expect(error.mock.calls[0]?.[0]).toMatch(/cannot claim[^]*read only replica/), 5_000);
    } finally {
      error.mockRestore();
    }
  });

  it('logs that a worker has stopped for good', async () => {
    const fatal = vi.spyOn(Logger.prototype, 'fatal').mockImplementation(() => undefined);
    try {
      const work = makeWork();
      const dying = memoryWithClaim(() => Effect.die(new Error('a bug')));
      await startApp({ backend: dying, imports: [workerOf(work)] });
      await vi.waitFor(() => expect(fatal).toHaveBeenCalled(), 5_000);
      expect(fatal.mock.calls[0]?.[0]).toMatch(/The worker stopped[^]*a bug/);
      expect(fatal.mock.calls[0]?.[0]).toContain(`queue=${work.name}`);
    } finally {
      fatal.mockRestore();
    }
  });

  it('makes several groups injectable at once', async () => {
    const work = makeWork();
    const clicks = JobQueue.group({ name: `nest-${crypto.randomUUID()}`, jobs: [ClickCheck] });
    const { app, queueOf } = await startApp({ imports: [EffectQueueModule.forFeature([work, clicks])] });
    expect(queueOf(work).name).toBe(work.name);
    expect(app.get<PromiseQueue<typeof clicks>>(getQueueToken(clicks), { strict: false }).name).toBe(clicks.name);
  });

  it('types a processor by its job type', () => {
    // @ts-expect-error -- lead-process results in a string
    @Processor(LeadProcess)
    class WrongResult {
      public async process(): Promise<number> {
        return 1;
      }
    }
    // @ts-expect-error -- a lead has no clickId
    @Processor(LeadProcess)
    class WrongPayload {
      public async process(job: ProcessorJob<typeof ClickCheck>): Promise<string> {
        return job.payload.clickId;
      }
    }
    expect([WrongResult, WrongPayload]).toHaveLength(2);
    const group: JobQueueGroup<typeof LeadProcess | typeof ClickCheck> = makeWork();
    expect(group.jobs).toHaveLength(2);
  });
});
