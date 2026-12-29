import { afterEach, describe, expect, it, vi } from '@effect/vitest';
import { Injectable } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { JobFlow, JobQueue, JobType, QueueBackend, QueueStore } from '@trendcapital/effect-queue';
import { Effect, Layer, Schema } from 'effect';
import { EffectQueueModule, FlowService, InjectQueue, Processor } from '../src/index.ts';
import type { EffectQueueOptions, JobProcessor, ProcessorJob, PromiseQueue } from '../src/index.ts';
import { getTestQueues, makeTestJob, useTestStore } from '../src/testing.ts';
import { closeApps, closeLater, makeModule, queueOf } from './support/nest-app.util.ts';

const Emails = QueueStore.named('emails');
const Welcome = JobType.define({
  name: 'welcome',
  payload: Schema.Struct({ to: Schema.String }),
  result: Schema.String,
  defaults: { attempts: 3, backoff: { type: 'fixed', delay: 3_600_000 } },
});
const Report = JobType.define({ name: 'report', payload: Schema.DateFromString });
const Work = JobQueue.group({ name: 'work', jobs: [Report] });
const Mail = JobQueue.group({ name: 'mail', jobs: [Welcome], store: Emails });

@Injectable()
@Processor(Welcome)
class WelcomeProcessor implements JobProcessor<typeof Welcome> {
  public async process(job: ProcessorJob<typeof Welcome>): Promise<string> {
    job.log(`attempt ${job.attempt}`);
    await job.updateProgress(job.attempt / job.maxAttempts);
    if (job.payload.to.startsWith('flaky') && job.attempt < 3) {
      throw new Error('try again');
    }
    await new Promise((resolve) => setTimeout(resolve, 2));
    return `sent to ${job.payload.to}`;
  }
}

@Injectable()
@Processor(Report)
class ReportProcessor implements JobProcessor<typeof Report> {
  public async process(): Promise<void> {}
}

@Injectable()
class SignUp {
  constructor(@InjectQueue(Mail) private readonly queue: PromiseQueue<typeof Mail>) {}

  public async signUp(to: string): Promise<void> {
    await this.queue.dispatch(Welcome, { to }, { delay: '1 day' });
  }
}

const connect = vi.fn<() => EffectQueueOptions>(() => ({
  backend: Layer.effect(QueueBackend, Effect.fail(new Error('a test must not get here'))),
}));

const AppModule = makeModule({
  imports: [
    EffectQueueModule.forRootAsync({ useFactory: connect }),
    EffectQueueModule.forRootAsync({ store: Emails, useFactory: connect }),
    EffectQueueModule.link(Emails),
    EffectQueueModule.forFeature([Work, Mail]),
    EffectQueueModule.worker(Work),
    EffectQueueModule.worker(Mail),
  ],
  providers: [SignUp, WelcomeProcessor, ReportProcessor],
});

async function start() {
  const module = await useTestStore(Test.createTestingModule({ imports: [AppModule] }), Emails).compile();
  const app = closeLater(await module.init());
  return { app, queues: getTestQueues(app) };
}

afterEach(closeApps);

describe('useTestStore', () => {
  it('tells what an app dispatched, and has its workers run it at once', async () => {
    const { app, queues } = await start();
    await app.get(SignUp).signUp('ada@example.com');
    const [welcome] = await queues.dispatched(Mail, Welcome);
    expect(welcome).toMatchObject({ payload: { to: 'ada@example.com' }, delayMs: 86_400_000 });
    expect(await queues.dispatched()).toMatchObject([{ queue: 'mail', payload: {} }]);
    expect(await queues.ended(Mail)).toEqual([]);

    await queues.awaitIdle();
    const [email] = await queues.ended(Mail);
    expect(email).toMatchObject({ result: 'sent to ada@example.com', finishedAt: 86_400_000 });
    expect(await queues.dispatched(Work)).toEqual([]);
    expect(connect).not.toHaveBeenCalled();
  }, 30_000);

  it('is new for each app', async () => {
    const { queues } = await start();
    expect(await queues.dispatched()).toEqual([]);
  });

  it('moves one clock for all stores: for schedules, and for a result that somebody waits for', async () => {
    const { app, queues } = await start();
    const at = new Date(0);
    await queueOf(app, Work).syncSchedules('app', [{ type: Report, id: 'daily', cron: '0 9 * * *', payload: at }]);
    await queues.advance('3 days');
    expect(await queues.ended(Work)).toHaveLength(3);

    const startedAt = performance.now();
    const result = await queues.fastForward(async () => await queueOf(app, Mail).execute(Welcome, { to: 'flaky@x' }));
    expect(result).toBe('sent to flaky@x');
    // Two hours of backoff.
    expect(performance.now() - startedAt).toBeLessThan(10_000);
    expect((await queues.ended(Mail))[0]).toMatchObject({ attemptsMade: 3, finishedAt: 3 * 86_400_000 + 7_200_000 });
    const refused = queues.fastForward(async () => await Promise.reject(new Error('no')));
    await expect(refused).rejects.toThrow('no');
    // It goes past every poll of three days, which takes seconds on a small machine.
  }, 60_000);

  it('runs a flow over two stores that the app links', async () => {
    const { app, queues } = await start();
    const children = [JobFlow.job(Mail.producer(Welcome), { to: 'ada' })];
    await app.get(FlowService).dispatch(JobFlow.job(Work.producer(Report), new Date(0), { children }));
    await queues.awaitIdle();
    expect(await queues.ended(Mail)).toMatchObject([{ result: 'sent to ada' }]);
    expect(await queues.ended(Work)).toMatchObject([{ state: 'completed' }]);
  });

  it('has the store fail', async () => {
    const { app, queues } = await start();
    const signUp = app.get(SignUp);
    await queues.failNext('add');
    await expect(signUp.signUp('a')).rejects.toThrow(/add/);
    await signUp.signUp('b');
    await queues.whileDown(async () => {
      await expect(signUp.signUp('c')).rejects.toThrow(/made to fail/);
    });
    await signUp.signUp('d');
    expect((await queues.dispatched(Mail)).map(({ payload }) => payload.to)).toEqual(['b', 'd']);
  });
});

describe('makeTestJob', () => {
  it('is a job to call a processor with, and says what that did to it', async () => {
    const job = makeTestJob(Welcome, { to: 'flaky' }, { attempt: 2, metadata: { tenant: 'acme' } });
    await expect(new WelcomeProcessor().process(job)).rejects.toThrow('try again');
    expect(job).toMatchObject({ logs: ['attempt 2'], progress: [2 / 3], maxAttempts: 3 });
    expect(job.record.metadata).toEqual({ tenant: 'acme' });
    expect(await new WelcomeProcessor().process(makeTestJob(Welcome, { to: 'ada' }))).toBe('sent to ada');
  });

  it('checks the payload, and gives it as it comes out of a store', () => {
    // @ts-expect-error -- no `to`
    expect(() => makeTestJob(Welcome, {})).toThrow(/Missing key/);
    expect(makeTestJob(Report, new Date(5)).payload).toEqual(new Date(5));
  });
});
