import 'reflect-metadata';
import { Injectable, Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { JobQueue, JobState, JobType } from '@trendcapital/effect-queue';
import { EffectQueueModule, InjectQueue, Processor } from '@trendcapital/effect-queue-nestjs';
import type { JobProcessor, ProcessorJob, PromiseQueue } from '@trendcapital/effect-queue-nestjs';
import { Schema } from 'effect';
import assert from 'node:assert/strict';
import { setTimeout as sleep } from 'node:timers/promises';
import { env } from './env.ts';
import { Store } from './nest-store.ts';

const Greet = JobType.define({
  name: 'greet',
  payload: Schema.Struct({ name: Schema.String }),
  result: Schema.String,
});
const Work = JobQueue.group({ name: `consumer-nest-${env('RUN')}`, jobs: [Greet] });

@Injectable()
class Greeting {
  public of(name: string): string {
    return `hello ${name}`;
  }
}

@Injectable()
@Processor(Greet)
class GreetProcessor implements JobProcessor<typeof Greet> {
  // Injected by its type, which needs the decorator metadata of a compiled app.
  constructor(private readonly greeting: Greeting) {}

  public async process({ payload }: ProcessorJob<typeof Greet>): Promise<string> {
    return await Promise.resolve(this.greeting.of(payload.name));
  }
}

@Injectable()
class GreetService {
  constructor(@InjectQueue(Work) private readonly queue: PromiseQueue<typeof Work>) {}

  public async greet(name: string): Promise<string | undefined> {
    const { id } = await this.queue.dispatch(Greet, { name });
    for (const deadline = Date.now() + 20_000; Date.now() < deadline; await sleep(20)) {
      const job = await this.queue.getJob(id);
      if (job?.state === JobState.COMPLETED) {
        await this.queue.obliterate();
        return job.result;
      }
    }
    throw new Error('The job did not complete');
  }
}

@Module({
  imports: [
    EffectQueueModule.forRoot({ backend: Store }),
    EffectQueueModule.forFeature([Work]),
    EffectQueueModule.worker(Work),
  ],
  providers: [Greeting, GreetProcessor, GreetService],
})
class AppModule {}

const app = await NestFactory.createApplicationContext(AppModule, { logger: ['error', 'warn'] });
assert.equal(await app.get(GreetService).greet('Ada'), 'hello Ada');
await app.close();
