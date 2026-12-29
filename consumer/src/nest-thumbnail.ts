import { Injectable, Module } from '@nestjs/common';
import { JobQueue, JobType } from '@trendcapital/effect-queue';
// The jobs that `nest-server.ts` has done in a thread, and the module that does them there.
import { json, Processor } from '@trendcapital/effect-queue-nestjs';
import type { JobProcessor, ProcessorJob } from '@trendcapital/effect-queue-nestjs';
import process from 'node:process';
import { isMainThread } from 'node:worker_threads';
import { env } from './env.ts';

export const Thumbnail = JobType.define({
  name: 'thumbnail',
  payload: json<{ readonly url: string }>(),
  result: json<{ readonly name: string; readonly isMainThread: boolean; readonly pid: number }>(),
});
export const Images = JobQueue.group({ name: `consumer-nest-images-${env('RUN')}`, jobs: [Thumbnail] });

@Injectable()
class Names {
  public of(url: string): string {
    return `${url}.small`;
  }
}

@Injectable()
@Processor(Thumbnail)
class ThumbnailProcessor implements JobProcessor<typeof Thumbnail> {
  constructor(private readonly names: Names) {}

  public async process({ payload }: ProcessorJob<typeof Thumbnail>) {
    return await Promise.resolve({ name: this.names.of(payload.url), isMainThread, pid: process.pid });
  }
}

@Module({ providers: [Names, ThumbnailProcessor] })
export class ThumbnailModule {}
