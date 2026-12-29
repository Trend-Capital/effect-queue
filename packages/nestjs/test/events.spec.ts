import { afterEach, describe, expect, it, vi } from '@effect/vitest';
import { Controller, Injectable, Logger, Scope } from '@nestjs/common';
import {
  JobQueue,
  JobType,
  MemoryBackend,
  QueueStore,
  RetryLaterError,
  UnrecoverableError,
} from '@trendcapital/effect-queue';
import type { QueueEvent } from '@trendcapital/effect-queue';
import { Schema } from 'effect';
import { EffectQueueModule, getWorkerToken, OnQueueEvent, OnWorkerEvent, Processor } from '../src/index.ts';
import type { AnyJobType, JobProcessor, JobWrapper, ProcessorJob, PromiseWorker } from '../src/index.ts';
import { closeApps, FAST, queueOf, RedisStore, startApp, uniqueName } from './support/nest-app.util.ts';

const Task = JobType.define({
  name: 'task',
  payload: Schema.String,
  result: Schema.String,
  defaults: { attempts: 2, backoff: { type: 'fixed', delay: 1 } },
});
const makeTasks = () => JobQueue.group({ name: uniqueName(), jobs: [Task] });

const messageOf = (error: unknown) => (error instanceof Error ? error.message : String(error));

/** Resolves when the test lets it. */
function makeGate() {
  const { promise, resolve } = Promise.withResolvers<void>();
  return { opened: promise, open: resolve };
}

@Injectable()
@Processor(Task)
class TaskProcessor implements JobProcessor<typeof Task> {
  public readonly heard: Array<string> = [];
  private released = false;

  public async process({ payload, signal }: ProcessorJob<typeof Task>): Promise<string> {
    switch (payload) {
      case 'bad':
        throw new Error('bad luck');
      case 'broken':
        throw new UnrecoverableError({ message: 'broken for good' });
      case 'later':
        if (!this.released) {
          this.released = true;
          throw new RetryLaterError({ delay: 1 });
        }
        break;
      case 'stuck':
        await new Promise<void>((resolve) => signal.addEventListener('abort', () => resolve()));
        break;
    }
    return `did ${payload}`;
  }

  @OnWorkerEvent('active')
  public onActive({ attempt, payload }: ProcessorJob<typeof Task>): void {
    this.heard.push(`active ${payload} ${attempt}`);
  }

  @OnWorkerEvent('completed')
  public onCompleted({ payload }: ProcessorJob<typeof Task>, result: string): void | Promise<void> {
    this.heard.push(`completed ${payload}: ${result}`);
  }

  @OnWorkerEvent('retrying')
  @OnWorkerEvent('failed')
  @OnWorkerEvent('cancelled')
  public async onTrouble({ attempt, payload }: ProcessorJob<typeof Task>, error: unknown): Promise<void> {
    this.heard.push(`trouble ${payload} ${attempt}: ${messageOf(error)}`);
  }
}

afterEach(async () => {
  await closeApps();
  vi.restoreAllMocks();
});

for (const [backendName, backend] of Object.entries({ memory: MemoryBackend.layer, Redis: RedisStore })) {
  describe(`@OnWorkerEvent on ${backendName}`, () => {
    it('tells a processor what became of each run of its jobs', async () => {
      const tasks = makeTasks();
      const app = await startApp(
        {
          imports: [EffectQueueModule.worker(tasks, FAST), EffectQueueModule.forFeature([tasks])],
          providers: [TaskProcessor],
        },
        backend,
      );
      const queue = queueOf(app, tasks);
      const { heard } = app.get(TaskProcessor);
      const run = async (payload: string, lines: ReadonlyArray<string>, meanwhile = async (_id: string) => {}) => {
        heard.length = 0;
        const { id } = await queue.dispatch(Task, payload);
        await meanwhile(id);
        await vi.waitFor(() => expect(heard).toEqual(lines), 5_000);
      };
      await run('good', ['active good 1', 'completed good: did good']);
      await run('bad', ['active bad 1', 'trouble bad 1: bad luck', 'active bad 2', 'trouble bad 2: bad luck']);
      await run('broken', ['active broken 1', 'trouble broken 1: broken for good']);
      // Put back on purpose, which is no failure.
      await run('later', ['active later 1', 'active later 1', 'completed later: did later']);
      const worker = app.get<PromiseWorker>(getWorkerToken(tasks), { strict: false });
      await run('stuck', ['active stuck 1', 'trouble stuck 1: undefined'], async (id) => {
        await expect.poll(worker.activeJobs).toHaveLength(1);
        await worker.cancel(id);
      });
    });
  });

  describe(`@OnQueueEvent on ${backendName}`, () => {
    it('calls the methods of providers and controllers for the events of a queue, whoever caused them', async () => {
      const tasks = makeTasks();
      const heard: Array<string> = [];
      @Injectable()
      class Audit {
        private readonly by = 'audit';
        @OnQueueEvent(tasks, 'completed')
        @OnQueueEvent(tasks, 'failed')
        public async onEnd({ jobId, type }: QueueEvent): Promise<void> {
          heard.push(`${this.by} ${type} ${jobId}`);
        }
      }
      @Controller()
      class Board {
        @OnQueueEvent(tasks, 'completed')
        public onCompleted({ jobId }: QueueEvent): void {
          heard.push(`board ${jobId}`);
        }
      }
      // The jobs run in another app than the one that listens.
      await startApp(
        { imports: [EffectQueueModule.forFeature([tasks])], providers: [Audit], controllers: [Board] },
        backend,
      );
      const working = {
        imports: [EffectQueueModule.worker(tasks, FAST), EffectQueueModule.forFeature([tasks])],
        providers: [TaskProcessor, Audit],
      };
      const app = await startApp(working, backend);
      const queue = queueOf(app, tasks);
      await queue.dispatch(Task, 'good', { jobId: 'a' });
      await queue.awaitResult(Task, 'a');
      await queue.dispatch(Task, 'broken', { jobId: 'b' });
      await expect(queue.awaitResult(Task, 'b')).rejects.toThrow(/broken/);
      const isShared = backendName === 'Redis';
      const expected = [
        'audit completed a',
        'audit failed b',
        ...(isShared ? ['audit completed a', 'audit failed b', 'board a'] : []),
      ];
      await vi.waitFor(() => expect(heard.toSorted()).toEqual(expected.toSorted()), 5_000);
    });
  });
}

describe('listeners', () => {
  it('logs what a listener throws, and goes on', async () => {
    const logged = vi.spyOn(Logger.prototype, 'error').mockImplementation(() => undefined);
    const tasks = makeTasks();
    const heard: Array<string> = [];
    @Injectable()
    @Processor(Task)
    class Clumsy extends TaskProcessor {
      @OnWorkerEvent('completed')
      public override onCompleted(): void {
        throw new Error('clumsy');
      }
    }
    @Injectable()
    class Audit {
      @OnQueueEvent(tasks, 'completed')
      public async onEnd({ jobId }: QueueEvent): Promise<void> {
        heard.push(jobId ?? '');
        throw new Error('cannot audit');
      }
    }
    const app = await startApp({
      imports: [EffectQueueModule.worker(tasks, FAST), EffectQueueModule.forFeature([tasks])],
      providers: [Clumsy, Audit],
    });
    await queueOf(app, tasks).dispatch(Task, 'one', { jobId: 'a' });
    await queueOf(app, tasks).dispatch(Task, 'two', { jobId: 'b' });
    await vi.waitFor(() => expect(heard).toEqual(['a', 'b']));
    await vi.waitFor(() =>
      expect(logged.mock.calls.map(([message]) => String(message)).toSorted()).toEqual([
        '@OnQueueEvent Audit.onEnd failed',
        '@OnQueueEvent Audit.onEnd failed',
        "@OnWorkerEvent('completed') Clumsy.onCompleted failed",
        "@OnWorkerEvent('completed') Clumsy.onCompleted failed",
      ]),
    );
  });

  it('lets the class in `around` listen to all jobs of the worker', async () => {
    const tasks = makeTasks();
    const heard: Array<string> = [];
    @Injectable()
    class Monitoring implements JobWrapper {
      public async around<Result>(_job: ProcessorJob<AnyJobType>, next: () => Promise<Result>): Promise<Result> {
        return await next();
      }
      @OnWorkerEvent('failed')
      public onFailed({ name }: ProcessorJob<AnyJobType>, error: unknown): void {
        heard.push(`${name}: ${messageOf(error)}`);
      }
    }
    const app = await startApp({
      imports: [
        EffectQueueModule.worker(tasks, { ...FAST, around: Monitoring }),
        EffectQueueModule.forFeature([tasks]),
      ],
      providers: [TaskProcessor, Monitoring],
    });
    await queueOf(app, tasks).dispatch(Task, 'broken');
    await vi.waitFor(() => expect(heard).toEqual(['task: broken for good']));
  });

  it('waits for the methods that were called when the app closes, before what they use is destroyed', async () => {
    const tasks = makeTasks();
    const gate = makeGate();
    const log: Array<string> = [];
    @Injectable()
    class Database {
      public onModuleDestroy(): void {
        log.push('database closed');
      }
    }
    @Injectable()
    @Processor(Task)
    class Slow extends TaskProcessor {
      @OnWorkerEvent('completed')
      public override async onCompleted(): Promise<void> {
        log.push('called');
        await gate.opened;
        log.push('done');
      }
    }
    const app = await startApp({
      imports: [EffectQueueModule.worker(tasks, FAST), EffectQueueModule.forFeature([tasks])],
      providers: [Slow, Database],
    });
    await queueOf(app, tasks).dispatch(Task, 'good');
    await vi.waitFor(() => expect(log).toEqual(['called']));
    const closing = app.close();
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(log).toEqual(['called']);
    gate.open();
    await closing;
    expect(log).toEqual(['called', 'done', 'database closed']);
  });

  it('refuses a request-scoped listener, and one for a store that the app does not have', async () => {
    const tasks = makeTasks();
    @Injectable({ scope: Scope.REQUEST })
    class PerRequest {
      @OnQueueEvent(tasks, 'completed')
      public onEnd(): void {}
    }
    await expect(startApp({ providers: [PerRequest] })).rejects.toThrow(/PerRequest listens .* must be a singleton/);
    const elsewhere = JobQueue.group({ name: uniqueName(), jobs: [Task], store: QueueStore.named('elsewhere') });
    @Injectable()
    class Audit {
      @OnQueueEvent(elsewhere, 'completed')
      public onEnd(): void {}
    }
    await expect(startApp({ providers: [Audit] })).rejects.toThrow(/has no EffectQueueModule\.forRoot\(\{ store/);
  });
});
