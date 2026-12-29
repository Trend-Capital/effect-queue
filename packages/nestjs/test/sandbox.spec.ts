import { afterEach, describe, expect, it, vi } from '@effect/vitest';
import { Injectable } from '@nestjs/common';
import { MemoryBackend } from '@trendcapital/effect-queue';
import { EffectQueueModule, getWorkerToken, Processor, QueueHealthService } from '../src/index.ts';
import type { JobProcessor, ProcessorJob, PromiseWorker } from '../src/index.ts';
import { sandbox } from '../src/sandbox.ts';
import { ImageList, ImageResize, makeImages, place } from './support/image.queue.ts';
import { closeApps, FAST, queueOf, RedisStore, startApp, uniqueName } from './support/nest-app.util.ts';

const entry = new URL('support/image.entry.ts', import.meta.url);

@Injectable()
@Processor(ImageList)
class ListProcessor implements JobProcessor<typeof ImageList> {
  public async process({ payload }: ProcessorJob<typeof ImageList>): Promise<string> {
    return await Promise.resolve(`${payload} by ${place()}`);
  }
}

afterEach(closeApps);

for (const [kind, useProcesses] of [
  ['threads', false],
  ['processes', true],
] as const) {
  describe(`sandbox in ${kind}`, () => {
    it(
      'runs some types of a queue with the processors of its entry file, and the others here',
      { timeout: 20_000 },
      async () => {
        const images = makeImages(uniqueName());
        const app = await startApp(
          {
            imports: [
              EffectQueueModule.forFeature([images]),
              EffectQueueModule.worker(images, {
                ...FAST,
                concurrency: 2,
                sandbox: sandbox({ entry, size: 2, types: [ImageResize], useProcesses }),
              }),
            ],
            providers: [ListProcessor],
          },
          useProcesses ? RedisStore : MemoryBackend.layer,
        );
        const queue = queueOf(app, images);
        expect(await queue.execute(ImageList, 'listed')).toBe(`listed by ${place()}`);

        const { id } = await queue.dispatch(ImageResize, { width: 4 });
        const { by, width } = await queue.awaitResult(ImageResize, id);
        expect(width).toBe(8);
        expect(by).not.toBe(place());
        expect(by.startsWith(`${process.pid}/`)).toBe(!useProcesses);
        const { lines } = await queue.getLogs(id);
        expect(lines.map(({ text }) => text)).toEqual(['around', 'is the request: true, ready: true']);
        expect((await queue.getJob(id))?.progress).toBe(0.5);

        await expect(queue.execute(ImageResize, { width: 1, kind: 'broken' })).rejects.toThrow(/not an image/);
        await expect(queue.execute(ImageResize, { width: 1, kind: 'crash' })).rejects.toThrow(/sandbox thread failed/);
        expect((await queue.execute(ImageResize, { width: 2 })).width).toBe(4);

        const stuck = await queue.dispatch(ImageResize, { width: 3, kind: 'stuck' });
        const worker = app.get<PromiseWorker>(getWorkerToken(images), { strict: false });
        await vi.waitFor(async () => expect(await worker.activeJobs()).toHaveLength(1), 5_000);
        await worker.cancel(stuck.id);
        await vi.waitFor(async () => expect((await queue.getJob(stuck.id))?.state).toBe('cancelled'), 5_000);
        expect((await app.get(QueueHealthService).check()).isHealthy).toBe(true);
        await queue.obliterate();
        await closeApps();
        expect(isRunning(Number(by.split('/')[0]))).toBe(!useProcesses);
      },
    );
  });
}

function isRunning(pid: number): boolean {
  try {
    return process.kill(pid, 0);
  } catch {
    return false;
  }
}

describe('sandbox', () => {
  it('says so when the two sides disagree on the types', { timeout: 20_000 }, async () => {
    const images = makeImages(uniqueName());
    const app = await startApp({
      imports: [
        EffectQueueModule.forFeature([images]),
        EffectQueueModule.worker(images, { ...FAST, sandbox: sandbox({ entry, size: 1 }) }),
      ],
    });
    await expect(queueOf(app, images).execute(ImageList, 'x', { attempts: 1 })).rejects.toThrow(
      /does not serve image-list: `types` of serveProcessors and of sandbox differ/,
    );
  });

  it('takes as many jobs at once as it has threads', async () => {
    const images = makeImages(uniqueName());
    const starting = startApp({
      imports: [EffectQueueModule.worker(images, { ...FAST, sandbox: sandbox({ entry, size: 3, minSize: 0 }) })],
    });
    const { workers } = await (await starting).get(QueueHealthService).check();
    expect(workers).toMatchObject([{ concurrency: 3, status: 'running' }]);
  });

  it('has no processor in a thread with what only works next to the worker', { timeout: 20_000 }, async () => {
    const images = makeImages(uniqueName());
    const threadOptions = { env: { ...process.env, WITH_BACKOFF: 'yes' }, stderr: true };
    const starting = startApp({
      imports: [EffectQueueModule.worker(images, { sandbox: sandbox({ entry, size: 1, threadOptions }) })],
    });
    await expect(starting).rejects.toThrow(/LogAround\.onFailed, ResizeProcessor\.backoff would never be called/);
  });

  it('stops the app from starting, and says why, when a thread does not start', { timeout: 20_000 }, async () => {
    const images = makeImages(uniqueName());
    const nowhere = new URL('support/nowhere.entry.ts', import.meta.url);
    const starting = startApp({
      imports: [EffectQueueModule.worker(images, { sandbox: sandbox({ entry: nowhere, size: 1 }) })],
    });
    await expect(starting).rejects.toThrow(/nowhere\.entry/);
  });
});
