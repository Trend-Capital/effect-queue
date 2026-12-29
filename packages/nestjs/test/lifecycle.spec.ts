import { NodeRedis } from '@effect/platform-node';
import { afterEach, describe, expect, it, vi } from '@effect/vitest';
import { Injectable } from '@nestjs/common';
import type { INestApplicationContext } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { Effect, Layer, Schema } from 'effect';
import { JobQueue, JobType, MemoryBackend, QueueBackend } from 'effect-queue';
import { RedisBackend } from 'effect-queue/redis';
import { fileURLToPath } from 'node:url';
import { EffectQueueModule, OnQueueEvent, Processor, QueueHealthService } from '../src/index.ts';
import type { JobProcessor, ProcessorJob } from '../src/index.ts';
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
    const deep = makeModule({ imports: [EffectQueueModule.worker(first)], providers: [logging('leaf')] });
    const app: INestApplicationContext = await startApp(
      {
        imports: [makeModule({ imports: [deep] }), EffectQueueModule.worker(second)],
        providers: [TaskProcessor, logging('root')],
      },
      watching,
    );
    await vi.waitFor(() => expect(seen.size).toBe(2));
    await app.close();
    expect(log).toEqual([
      'leaf ready',
      'root ready',
      'leaf started',
      'root started',
      'worker claims',
      'worker claims',
      'root closed, workers stopped and stopped',
      'leaf closed, workers stopped and stopped',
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

  it('can be closed while it starts, and twice', async () => {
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
