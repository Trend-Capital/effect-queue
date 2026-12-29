// A NestJS app that is told to stop while it does a job, by the job itself: it has to finish that first.
import 'reflect-metadata';
import { EffectQueueModule, getQueueToken, InjectQueue, Processor } from '@effect-queue/nestjs';
import type { JobProcessor, PromiseQueue } from '@effect-queue/nestjs';
import { Injectable, Module } from '@nestjs/common';
import type { OnModuleDestroy } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { Schema } from 'effect';
import { JobQueue, JobType } from 'effect-queue';
import process from 'node:process';
import { setTimeout as sleep } from 'node:timers/promises';
import { env } from './env.ts';
import { Store } from './nest-store.ts';

const Stop = JobType.define({ name: 'stop', payload: Schema.Void });
const Work = JobQueue.group({ name: `consumer-nest-signal-${env('RUN')}`, jobs: [Stop] });
const say = (line: string) => process.stdout.write(`${line}\n`);

@Injectable()
@Processor(Stop)
class StopProcessor implements JobProcessor<typeof Stop>, OnModuleDestroy {
  public async process(): Promise<void> {
    process.kill(process.pid, 'SIGTERM');
    await sleep(300);
    say('job done');
  }

  public onModuleDestroy(): void {
    say('module destroyed');
  }
}

@Injectable()
class Farewell {
  constructor(@InjectQueue(Work) private readonly queue: PromiseQueue<typeof Work>) {}

  // The store is still there.
  public async beforeApplicationShutdown(signal: string): Promise<void> {
    const { completed } = await this.queue.getCounts();
    await this.queue.obliterate();
    say(`${signal}, ${completed} job completed`);
  }
}

@Module({
  imports: [
    EffectQueueModule.forRoot({ backend: Store }),
    EffectQueueModule.forFeature([Work]),
    EffectQueueModule.worker(Work),
  ],
  providers: [StopProcessor, Farewell],
})
class SignalModule {}

const app = await NestFactory.createApplicationContext(SignalModule, { logger: ['error', 'warn'] });
app.enableShutdownHooks();
await app.get<PromiseQueue<typeof Work>>(getQueueToken(Work), { strict: false }).dispatch(Stop, undefined);
