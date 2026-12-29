import { afterEach, describe, expect, it, vi } from '@effect/vitest';
import { Injectable } from '@nestjs/common';
import { JobFlow, JobQueue, JobType } from '@trendcapital/effect-queue';
import type { JobQueueGroup } from '@trendcapital/effect-queue';
import { Schema } from 'effect';
import { EffectQueueModule, FlowService, OnQueueEvent, Processor, QueueHealthService } from '../src/index.ts';
import type { JobProcessor, ProcessorJob } from '../src/index.ts';
import { postgres } from '../src/postgres.ts';
import { redis } from '../src/redis.ts';
import { closeApps, FAST, POSTGRES_URL, queueOf, REDIS_URL, startApp, uniqueName } from './support/nest-app.util.ts';

const Task = JobType.define({ name: 'task', payload: Schema.String, result: Schema.String });

@Injectable()
@Processor(Task)
class TaskProcessor implements JobProcessor<typeof Task> {
  public async process({ payload }: ProcessorJob<typeof Task>): Promise<string> {
    return `did ${payload}`;
  }
}

afterEach(closeApps);

const prefix = 'nest';
const [postgresUrl, redisUrl] = [new URL(POSTGRES_URL), new URL(REDIS_URL)];
const STORES = {
  'redis()': redis({ url: REDIS_URL, prefix }),
  'redis() without a URL': redis({ socket: { host: redisUrl.hostname, port: Number(redisUrl.port) }, prefix }),
  'redis() behind an address that fails over': redis({ url: REDIS_URL, prefix, hasFailover: true }),
  'postgres()': postgres({ url: POSTGRES_URL, prefix: `${prefix}_` }),
  'postgres() without a URL': postgres({
    host: postgresUrl.hostname,
    port: Number(postgresUrl.port),
    username: postgresUrl.username,
    password: postgresUrl.password,
    database: postgresUrl.pathname.slice(1),
    prefix: `${prefix}_`,
  }),
};

for (const [name, store] of Object.entries(STORES)) {
  describe(name, () => {
    it('is enough for an app with more workers than its client has connections by default', async () => {
      const queues = Array.from({ length: 15 }, () => JobQueue.group({ name: uniqueName(), jobs: [Task] }));
      const [first] = queues;
      const heard = vi.fn<(type: string) => void>();
      @Injectable()
      class Audit {
        @OnQueueEvent(first ?? { name: '' }, 'completed')
        public onCompleted({ type }: { readonly type: string }): void {
          heard(type);
        }
      }
      const app = await startApp(
        {
          imports: [
            ...queues.map((queue) => EffectQueueModule.worker(queue, FAST)),
            EffectQueueModule.forFeature(queues),
          ],
          providers: [TaskProcessor, Audit],
        },
        store,
      );
      const results = queues.map(async (queue, i) => await queueOf(app, queue).execute(Task, `${i}`));
      expect(await Promise.all(results)).toEqual(queues.map((_, i) => `did ${i}`));
      await vi.waitFor(() => expect(heard).toHaveBeenCalledWith('completed'));
      expect((await app.get(QueueHealthService).check()).isHealthy).toBe(true);
      await Promise.all(queues.map(async (queue) => await queueOf(app, queue).obliterate()));
    });
  });
}

describe('redis()', () => {
  const node = redisUrl.host;

  it('passes on what is for the backend', async () => {
    const [first, second] = [0, 1].map(() => JobQueue.group({ name: uniqueName(), jobs: [Task] })) as [
      JobQueueGroup<typeof Task>,
      JobQueueGroup<typeof Task>,
    ];
    const app = await startApp({}, redis({ url: REDIS_URL, isCluster: true }));
    const flow = JobFlow.job(first.producer(Task), 'a', { children: [JobFlow.job(second.producer(Task), 'b')] });
    await expect(app.get(FlowService).dispatch(flow)).rejects.toThrow(/slot/);
  });

  it('asks the servers it is given for the cluster, or for the primary', async () => {
    // One server alone, which is neither.
    await expect(startApp({}, redis({ cluster: [node] }))).rejects.toThrow(/cluster/i);
    await expect(startApp({}, redis({ sentinel: { nodes: [node], name: 'main' } }))).rejects.toThrow(/sentinel/i);
  });
});

describe('postgres()', () => {
  it('leaves the tables to a migration when it is told to', async () => {
    const store = postgres({ url: POSTGRES_URL, prefix: 'nowhere_', migrate: false });
    await expect(startApp({}, store)).rejects.toThrow(/forRoot\(\) cannot connect: .*(schemaSql|nowhere_)/);
  });
});
