import { NodeRedis } from '@effect/platform-node';
import { afterEach, describe, expect, it, vi } from '@effect/vitest';
import { Global, Inject, Injectable } from '@nestjs/common';
import type { INestApplicationContext } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { Test } from '@nestjs/testing';
import { JobQueue, JobType, MemoryBackend, QueueBackend } from '@trendcapital/effect-queue';
import type { QueueEvent } from '@trendcapital/effect-queue';
import { RedisBackend } from '@trendcapital/effect-queue/redis';
import { MemoryRelay } from '@trendcapital/effect-queue/relay';
import { Effect, Layer, Schema } from 'effect';
import { fileURLToPath } from 'node:url';
import {
  EffectQueueModule,
  InjectQueue,
  InjectWorker,
  OnQueueEvent,
  Processor,
  QueueHealthService,
} from '../src/index.ts';
import type { JobProcessor, ProcessorJob, PromiseQueue, PromiseWorker } from '../src/index.ts';
import { RelayModule, RelayService } from '../src/relay.ts';
import type { WorkerSandbox } from '../src/worker-sandbox.type.ts';
import {
  closeApps,
  FAST,
  makeModule,
  queueOf,
  REDIS_URL,
  RedisStore,
  startApp,
  uniqueName,
} from './support/nest-app.util.ts';

const Task = JobType.define({ name: 'task', payload: Schema.String, result: Schema.String });
const makeTasks = () => JobQueue.group({ name: uniqueName(), jobs: [Task] });

@Injectable()
@Processor(Task)
class TaskProcessor implements JobProcessor<typeof Task> {
  public async process({ payload }: ProcessorJob<typeof Task>): Promise<string> {
    return `did ${payload}`;
  }
}

/** A memory store that apps can share, or have one after the other. */
function sharedStore() {
  const claim = vi.fn<() => void>();
  const layer = Layer.effect(
    QueueBackend,
    Effect.map(QueueBackend, (backend) =>
      QueueBackend.of({
        ...backend,
        claim: (queue, options) =>
          Effect.suspend(() => {
            claim();
            return backend.claim(queue, options);
          }),
      }),
    ),
  ).pipe(Layer.provide(MemoryBackend.layer));
  return { claim, layer: Layer.succeedContext(Effect.runSync(Effect.scoped(Layer.build(layer)))) };
}

afterEach(closeApps);

describe('the lifecycle of an app', () => {
  it('starts its workers after every other module, and stops them before any', async () => {
    const [first, second] = [makeTasks(), makeTasks()];
    const log: Array<string> = [];
    const logging = (name: string) => {
      @Injectable()
      class Logging {
        public async onModuleInit(): Promise<void> {
          await new Promise((resolve) => setTimeout(resolve, 5));
          log.push(`${name} ready`);
        }
        public async onApplicationBootstrap(): Promise<void> {
          await new Promise((resolve) => setTimeout(resolve, 5));
          log.push(`${name} started`);
        }
        public async onModuleDestroy(): Promise<void> {
          const { workers } = await app.get(QueueHealthService).check();
          log.push(`${name} closed, workers ${workers.map(({ status }) => status).join(' and ')}`);
        }
      }
      return Logging;
    };
    const seen = new Set<string>();
    const watching = Layer.effect(
      QueueBackend,
      Effect.map(QueueBackend, (backend) =>
        QueueBackend.of({
          ...backend,
          claim: (queue, options) =>
            Effect.suspend(() => {
              if (!seen.has(queue)) {
                seen.add(queue);
                log.push('worker claims');
              }
              return backend.claim(queue, options);
            }),
        }),
      ),
    ).pipe(Layer.provide(MemoryBackend.layer));
    const worker = EffectQueueModule.worker(first);
    const deep = makeModule({ imports: [worker], providers: [logging('leaf')] });
    // Since 12.8 Nest puts the modules that a global one injects from before all others.
    @Injectable()
    class Operator {
      constructor(
        @InjectWorker(first) public readonly worker: PromiseWorker,
        @InjectQueue(first) public readonly queue: PromiseQueue<typeof first>,
        @Inject(QueueHealthService) public readonly health: QueueHealthService,
        @Inject(RelayService) public readonly relay: RelayService,
      ) {}
    }
    const everywhere = makeModule({
      imports: [worker, EffectQueueModule.forFeature([first])],
      providers: [Operator, logging('global')],
    });
    Global()(everywhere);
    const app: INestApplicationContext = await startApp(
      {
        imports: [
          everywhere,
          RelayModule.forRoot({ store: MemoryRelay.layer }),
          makeModule({ imports: [deep] }),
          EffectQueueModule.worker(second),
        ],
        providers: [TaskProcessor, logging('root')],
      },
      watching,
    );
    await vi.waitFor(() => expect(seen.size).toBe(2));
    await app.close();
    expect(log).toEqual([
      'global ready',
      'leaf ready',
      'root ready',
      'global started',
      'leaf started',
      'root started',
      'worker claims',
      'worker claims',
      'root closed, workers stopped and stopped',
      'leaf closed, workers stopped and stopped',
      'global closed, workers stopped and stopped',
    ]);
  });

  it('finishes the job in progress on SIGTERM, claims no other, and exits by the signal', async () => {
    const tasks = makeTasks();
    const child = Bun.spawn(['bun', fileURLToPath(new URL('support/signal-app.ts', import.meta.url)), tasks.name], {
      stdout: 'pipe',
      stderr: 'inherit',
      // Where the settings for decorators are.
      cwd: fileURLToPath(new URL('..', import.meta.url)),
      env: { ...process.env, REDIS_URL },
    });
    let output = '';
    const decoder = new TextDecoder();
    for await (const chunk of child.stdout) {
      output += decoder.decode(chunk, { stream: true });
      if (output === 'job started\n') {
        child.kill('SIGTERM');
      }
    }
    await child.exited;
    expect(output.trim().split('\n')).toEqual(['job started', 'job done', 'job stored', 'database closed']);
    expect(child.signalCode).toBe('SIGTERM');

    const app = await startApp({ imports: [EffectQueueModule.forFeature([tasks])] }, RedisStore);
    expect(await queueOf(app, tasks).getCounts()).toMatchObject({ waiting: 1, active: 0, completed: 1 });
  });

  it('has the store until every other module is done, also those that are global', async () => {
    const tasks = makeTasks();
    const { layer } = sharedStore();
    @Injectable()
    class Audit {
      constructor(@InjectQueue(tasks) private readonly queue: PromiseQueue<typeof tasks>) {}
      public async onApplicationShutdown(): Promise<void> {
        await this.queue.dispatch(Task, 'closed');
      }
    }
    const audit = makeModule({ imports: [EffectQueueModule.forFeature([tasks])], providers: [Audit] });
    Global()(audit);
    const root = makeModule({ imports: [audit, EffectQueueModule.forRoot({ backend: layer })] });
    const app = await NestFactory.createApplicationContext(root, { logger: false });
    await app.close();
    const other = await startApp({ imports: [EffectQueueModule.forFeature([tasks])] }, layer);
    expect((await queueOf(other, tasks).getCounts()).waiting).toBe(1);
  });

  it('does no job if one of its workers cannot start', async () => {
    const [tasks, others] = [makeTasks(), makeTasks()];
    const { layer } = sharedStore();
    const first = await startApp({ imports: [EffectQueueModule.forFeature([tasks])] }, layer);
    await queueOf(first, tasks).dispatch(Task, 'one');
    const process = vi.fn<(payload: string) => void>();
    @Injectable()
    @Processor(Task)
    class Eager implements JobProcessor<typeof Task> {
      public async process({ payload }: ProcessorJob<typeof Task>): Promise<string> {
        process(payload);
        return await Promise.resolve(payload);
      }
    }
    const broken: WorkerSandbox = {
      size: 1,
      types: undefined,
      start: () => Effect.andThen(Effect.sleep('100 millis'), Effect.fail(new Error('no threads left'))),
    };
    const starting = startApp(
      {
        imports: [EffectQueueModule.worker(tasks, FAST), EffectQueueModule.worker(others, { sandbox: broken })],
        providers: [Eager],
      },
      layer,
    );
    await expect(starting).rejects.toThrow('no threads left');
    expect(process).not.toHaveBeenCalled();
  });

  it('starts no more once it is being closed', async () => {
    const tasks = makeTasks();
    const { claim, layer } = sharedStore();
    const [isStarting, mayStart] = [Promise.withResolvers<void>(), Promise.withResolvers<void>()];
    const slow: WorkerSandbox = {
      size: 1,
      types: undefined,
      start: () =>
        Effect.promise(async () => {
          isStarting.resolve();
          await mayStart.promise;
          return { task: { handler: () => Effect.succeed('done') } };
        }),
    };
    const root = makeModule({
      imports: [
        EffectQueueModule.forRoot({ backend: layer }),
        EffectQueueModule.worker(makeTasks(), { sandbox: slow }),
        EffectQueueModule.worker(tasks, FAST),
      ],
      providers: [TaskProcessor],
    });
    const app = await Test.createTestingModule({ imports: [root] }).compile();
    const initialised = app.init();
    await isStarting.promise;
    const closed = app.close();
    mayStart.resolve();
    await Promise.all([initialised, closed]);
    expect(claim).not.toHaveBeenCalled();
  });

  it('hears of the jobs that its workers find when it starts', async () => {
    const tasks = makeTasks();
    const parts = { imports: [EffectQueueModule.forFeature([tasks])] };
    const first = await startApp(parts, RedisStore);
    const { id } = await queueOf(first, tasks).dispatch(Task, 'one');
    const heard = vi.fn<(id: string | undefined) => void>();
    @Injectable()
    class Audit {
      @OnQueueEvent(tasks, 'completed')
      public onEnd({ jobId }: QueueEvent): void {
        heard(jobId);
      }
    }
    await startApp({ imports: [EffectQueueModule.worker(tasks, FAST)], providers: [TaskProcessor, Audit] }, RedisStore);
    await vi.waitFor(() => expect(heard).toHaveBeenCalledWith(id), 5_000);
    await queueOf(first, tasks).obliterate();
  });

  it('can be closed at once, and twice', async () => {
    const tasks = makeTasks();
    const app = await NestFactory.createApplicationContext(
      makeModule({
        imports: [
          EffectQueueModule.forRoot({ backend: MemoryBackend.layer }),
          EffectQueueModule.worker(tasks, FAST),
          EffectQueueModule.forFeature([tasks]),
        ],
        providers: [TaskProcessor],
      }),
      { logger: false },
    );
    await Promise.all([app.close(), app.close()]);
    await app.close();
    await expect(queueOf(app, tasks).dispatch(Task, 'late')).rejects.toThrow(/closed its connection/);
  });

  it('fails to start, soon and with the reason, when nothing listens where Redis should be', async () => {
    const backend = RedisBackend.layer().pipe(Layer.provide(NodeRedis.layer({ url: 'redis://localhost:1' })));
    const starting = NestFactory.createApplicationContext(
      makeModule({ imports: [EffectQueueModule.forRoot({ backend })] }),
      { logger: false, abortOnError: false },
    );
    await expect(starting).rejects.toThrow(/forRoot\(\) cannot connect: .*ECONNREFUSED/);
  });

  it('leaves no connection behind when it is started and closed again and again, as a hot reload does', async () => {
    const tasks = makeTasks();
    const name = uniqueName();
    const backend = RedisBackend.layer().pipe(Layer.provide(NodeRedis.layer({ url: REDIS_URL, name })));
    @Injectable()
    class Audit {
      @OnQueueEvent(tasks, 'completed')
      public onEnd(): void {}
    }
    const countConnections = async () => {
      const list = String(await new Bun.RedisClient(REDIS_URL).send('CLIENT', ['LIST']));
      return list.split('\n').filter((line) => line.includes(`name=${name}`)).length;
    };
    for (let round = 0; round < 5; round++) {
      const app = await startApp(
        {
          imports: [EffectQueueModule.worker(tasks, FAST), EffectQueueModule.forFeature([tasks])],
          providers: [TaskProcessor, Audit],
        },
        backend,
      );
      expect(await queueOf(app, tasks).execute(Task, `${round}`)).toBe(`did ${round}`);
      expect(await countConnections()).toBeGreaterThan(0);
      await app.close();
      await vi.waitFor(async () => expect(await countConnections()).toBe(0));
    }
  });

  it('keeps several apps in one process apart', async () => {
    const tasks = makeTasks();
    const parts = {
      imports: [EffectQueueModule.worker(tasks, FAST), EffectQueueModule.forFeature([tasks])],
      providers: [TaskProcessor],
    };
    // The very same modules and queue, over a store each.
    const [one, other] = [await startApp(parts), await startApp(parts)];
    await queueOf(one, tasks).execute(Task, 'one');
    expect((await queueOf(other, tasks).getCounts()).completed).toBe(0);
    await one.close();
    expect(await queueOf(other, tasks).execute(Task, 'other')).toBe('did other');
    expect((await other.get(QueueHealthService).check()).isHealthy).toBe(true);
  });
});
