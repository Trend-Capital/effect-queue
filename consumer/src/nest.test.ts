// The test of a NestJS app as it would write one, on Node's test runner, which Bun has too. No store is needed.
import 'reflect-metadata';
import { Injectable, Module } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { JobQueue, JobType } from '@trendcapital/effect-queue';
import { EffectQueueModule, InjectQueue, Processor } from '@trendcapital/effect-queue-nestjs';
import type { JobProcessor, ProcessorJob, PromiseQueue } from '@trendcapital/effect-queue-nestjs';
import { redis } from '@trendcapital/effect-queue-nestjs/redis';
import { getTestQueues, makeTestJob, useTestStore } from '@trendcapital/effect-queue-nestjs/testing';
import { Schema } from 'effect';
import assert from 'node:assert/strict';
import { it } from 'node:test';

const Remind = JobType.define({ name: 'remind', payload: Schema.String, result: Schema.String });
const Work = JobQueue.group({ name: 'work', jobs: [Remind] });

@Injectable()
class SignUp {
  constructor(@InjectQueue(Work) private readonly queue: PromiseQueue<typeof Work>) {}

  public async signUp(user: string): Promise<void> {
    await this.queue.dispatch(Remind, user, { delay: '7 days' });
  }
}

@Injectable()
@Processor(Remind)
class RemindProcessor implements JobProcessor<typeof Remind> {
  public async process({ payload }: ProcessorJob<typeof Remind>): Promise<string> {
    return await Promise.resolve(`reminded ${payload}`);
  }
}

@Module({
  imports: [
    EffectQueueModule.forRoot({ backend: redis({ url: 'redis://nowhere.invalid' }) }),
    EffectQueueModule.forFeature([Work]),
    EffectQueueModule.worker(Work),
  ],
  providers: [SignUp, RemindProcessor],
})
class AppModule {}

await it('reminds a week after signing up', async () => {
  const module = await useTestStore(Test.createTestingModule({ imports: [AppModule] })).compile();
  const app = await module.init();
  const queues = getTestQueues(app);
  await app.get(SignUp).signUp('ada');
  const dispatched = await queues.dispatched(Work);
  assert.deepEqual(
    dispatched.map(({ delayMs, payload }) => [payload, delayMs]),
    [['ada', 604_800_000]],
  );
  await queues.awaitIdle();
  const ended = await queues.ended(Work);
  assert.deepEqual(
    ended.map(({ result, state }) => [state, result]),
    [['completed', 'reminded ada']],
  );
  await app.close();
});

await it('calls a processor alone', async () => {
  assert.equal(await new RemindProcessor().process(makeTestJob(Remind, 'grace')), 'reminded grace');
});
