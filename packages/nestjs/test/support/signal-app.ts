// Run by `lifecycle.spec.ts` in a process of its own, which it sends a signal.
import { Injectable, Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { JobQueue, JobType } from '@trendcapital/effect-queue';
import { Schema } from 'effect';
import { EffectQueueModule, OnWorkerEvent, Processor } from '../../src/index.ts';
import type { JobProcessor } from '../../src/index.ts';
import { FAST, queueOf, RedisStore } from './nest-app.util.ts';

const Task = JobType.define({ name: 'task', payload: Schema.String });
const Tasks = JobQueue.group({ name: process.argv[2] ?? '', jobs: [Task] });

const say = (line: string) => process.stdout.write(`${line}\n`);

@Injectable()
class Database {
  public onModuleDestroy(): void {
    say('database closed');
  }
}

@Injectable()
@Processor(Task)
class TaskProcessor implements JobProcessor<typeof Task> {
  public async process(): Promise<void> {
    say('job started');
    await new Promise((resolve) => setTimeout(resolve, 300));
    say('job done');
  }
  @OnWorkerEvent('completed')
  public onCompleted(): void {
    say('job stored');
  }
}

class AppModule {}
Module({
  imports: [
    EffectQueueModule.forRoot({ backend: RedisStore }),
    EffectQueueModule.forFeature([Tasks]),
    EffectQueueModule.worker(Tasks, FAST),
  ],
  providers: [Database, TaskProcessor],
})(AppModule);

const app = await NestFactory.createApplicationContext(AppModule, { logger: ['error', 'warn'] });
app.enableShutdownHooks();
await queueOf(app, Tasks).dispatch(Task, 'one');
await queueOf(app, Tasks).dispatch(Task, 'one');
