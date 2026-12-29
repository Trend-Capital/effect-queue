import { afterEach, describe, expect, it, vi } from '@effect/vitest';
import { Injectable } from '@nestjs/common';
import { JobQueue, JobType, MemoryBackend, QueueBackend, QueueBackendError } from '@trendcapital/effect-queue';
import { Effect, Layer, Schema } from 'effect';
import { EffectQueueModule, getWorkerToken, Processor, QueueHealthService } from '../src/index.ts';
import type { JobProcessor, ProcessorJob, PromiseWorker } from '../src/index.ts';
import { closeApps, FAST, queueOf, RedisStore, startApp, uniqueName } from './support/nest-app.util.ts';

const Task = JobType.define({ name: 'task', payload: Schema.String });
const makeTasks = () => JobQueue.group({ name: uniqueName(), jobs: [Task] });

@Injectable()
@Processor(Task)
class TaskProcessor implements JobProcessor<typeof Task> {
  public async process({ signal }: ProcessorJob<typeof Task>): Promise<void> {
    await new Promise<void>((resolve) => signal.addEventListener('abort', () => resolve()));
  }
}

/** A memory store that a test can take down. */
function fragileStore() {
  const state: { failure: Effect.Effect<never, QueueBackendError> | undefined } = { failure: undefined };
  const layer = Layer.effect(
    QueueBackend,
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      return QueueBackend.of({
        ...backend,
        time: (queue) => Effect.suspend(() => state.failure ?? backend.time(queue)),
      });
    }),
  ).pipe(Layer.provide(MemoryBackend.layer));
  return { state, layer };
}

afterEach(closeApps);

describe('QueueHealthService', () => {
  it('reports the store and each worker of the app', async () => {
    const tasks = makeTasks();
    const app = await startApp(
      {
        imports: [
          EffectQueueModule.worker(tasks, { ...FAST, shutdownTimeout: 0 }),
          EffectQueueModule.forFeature([tasks]),
        ],
        providers: [TaskProcessor],
      },
      RedisStore,
    );
    const health = app.get(QueueHealthService);
    await queueOf(app, tasks).dispatch(Task, 'one');
    await vi.waitFor(
      async () =>
        expect(await health.check()).toEqual({
          isHealthy: true,
          stores: [{ name: 'default', isReachable: true, latencyMs: expect.any(Number) as unknown }],
          workers: [{ queue: tasks.name, name: undefined, status: 'running', concurrency: 1, active: 1 }],
        }),
      5_000,
    );
    await app.get<PromiseWorker>(getWorkerToken(tasks), { strict: false }).pause();
    expect(await health.check()).toMatchObject({ isHealthy: true, workers: [{ status: 'paused' }] });
  });

  it('says why a store is not reachable, and gives up on one that does not answer', async () => {
    const { layer, state } = fragileStore();
    const app = await startApp({}, layer);
    const health = app.get(QueueHealthService);
    expect((await health.check()).isHealthy).toBe(true);
    state.failure = Effect.fail(new QueueBackendError({ message: 'connection refused' }));
    expect(await health.check()).toMatchObject({
      isHealthy: false,
      stores: [{ isReachable: false, error: 'connection refused' }],
    });
    state.failure = Effect.never;
    expect(await health.check({ timeout: 10 })).toMatchObject({
      isHealthy: false,
      stores: [{ isReachable: false, error: 'no answer within 10ms' }],
    });
    state.failure = undefined;
    expect((await health.check()).isHealthy).toBe(true);
  });

  it('is not healthy with a worker that has stopped for good, or once the app is closed', async () => {
    const tasks = makeTasks();
    const defect = Layer.effect(
      QueueBackend,
      Effect.map(QueueBackend, (backend) =>
        QueueBackend.of({ ...backend, claim: () => Effect.die(new Error('a bug in the store')) }),
      ),
    ).pipe(Layer.provide(MemoryBackend.layer));
    const app = await startApp(
      { imports: [EffectQueueModule.worker(tasks, FAST)], providers: [TaskProcessor] },
      defect,
    );
    const health = app.get(QueueHealthService);
    await vi.waitFor(async () =>
      expect(await health.check()).toMatchObject({ isHealthy: false, workers: [{ status: 'stopped' }] }),
    );
    await app.close();
    expect(await health.check()).toMatchObject({ isHealthy: false, stores: [{ isReachable: false }] });
  });
});
