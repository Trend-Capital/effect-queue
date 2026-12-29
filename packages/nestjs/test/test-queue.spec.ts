import { describe, expect, it } from '@effect/vitest';
import { Injectable, Module } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { JobQueue, JobType } from '@trendcapital/effect-queue';
import { TestQueue } from '@trendcapital/effect-queue/testing';
import { Effect, Layer, Schema } from 'effect';
import { EffectQueueModule, getQueueToken, Processor } from '../src/index.ts';
import type { JobProcessor, ProcessorJob, PromiseQueue } from '../src/index.ts';

const Remind = JobType.define({
  name: 'remind',
  payload: Schema.Struct({ user: Schema.String }),
  result: Schema.String,
  defaults: { attempts: 2, backoff: { type: 'fixed', delay: 3_600_000 } },
});
const Work = JobQueue.group({ name: 'work', jobs: [Remind] });

@Injectable()
@Processor(Remind)
class RemindProcessor implements JobProcessor<typeof Remind> {
  public async process({ attempt, payload }: ProcessorJob<typeof Remind>): Promise<string> {
    await new Promise((resolve) => setTimeout(resolve, 5));
    if (attempt === 1) {
      throw new Error('busy');
    }
    return `reminded ${payload.user}`;
  }
}

describe('an app on TestQueue', () => {
  it('runs its processors until idle, from a test that knows nothing of Effect', async () => {
    const context = await Effect.runPromise(Effect.scoped(Layer.build(TestQueue.layer)));
    const run = Effect.runPromiseWith(context);
    class AppModule {}
    Module({
      imports: [
        EffectQueueModule.forRoot({ backend: Layer.succeedContext(context) }),
        EffectQueueModule.forFeature([Work]),
        EffectQueueModule.worker(Work, { processors: [RemindProcessor] }),
      ],
      providers: [RemindProcessor],
    })(AppModule);
    const app = await (await Test.createTestingModule({ imports: [AppModule] }).compile()).init();
    const queue = app.get<PromiseQueue<typeof Work>>(getQueueToken(Work), { strict: false });
    await queue.dispatch(Remind, { user: 'ada' }, { delay: '7 days' });
    expect(await run(TestQueue.dispatched(Work, Remind))).toMatchObject([
      { payload: { user: 'ada' }, delayMs: 7 * 24 * 3_600_000 },
    ]);
    await run(TestQueue.awaitIdle);
    expect(await run(TestQueue.ended(Work))).toMatchObject([
      { name: 'remind', result: 'reminded ada', attemptsMade: 2, finishedAt: 169 * 3_600_000 },
    ]);
    await queue.dispatch(Remind, { user: 'bob' });
    await app.close();
  });
});
