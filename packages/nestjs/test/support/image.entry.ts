// The entry file of the sandboxes in `sandbox.spec.ts`. Its decorators are called as functions, since a thread of the test
// runner does not read the settings of this package.
import { Inject, Injectable, Module, Scope } from '@nestjs/common';
import { REQUEST } from '@nestjs/core';
import { MemoryBackend, UnrecoverableError } from '@trendcapital/effect-queue';
import { EffectQueueModule, OnWorkerEvent, Processor } from '../../src/index.ts';
import type { AnyJobType, JobWrapper, ProcessorJob } from '../../src/index.ts';
import { serveProcessors } from '../../src/sandbox.ts';
import { ImageResize, makeImages, place } from './image.queue.ts';

class Resizer {
  public ready = false;
  public async onModuleInit(): Promise<void> {
    await Promise.resolve();
    this.ready = true;
  }
}
Injectable()(Resizer);

class ResizeProcessor {
  constructor(
    private readonly resizer: Resizer,
    private readonly request: ProcessorJob<typeof ImageResize>,
  ) {}

  public async process(job: ProcessorJob<typeof ImageResize>): Promise<{ width: number; by: string }> {
    const { kind, width } = job.payload;
    switch (kind) {
      case 'crash':
        return process.exit(3);
      case 'broken':
        throw new UnrecoverableError({ message: 'not an image' });
      case 'stuck':
        await new Promise<void>((resolve) => job.signal.addEventListener('abort', () => resolve()));
        break;
    }
    job.log(`is the request: ${this.request === job}, ready: ${this.resizer.ready}`);
    await job.updateProgress(0.5);
    return { width: width * 2, by: place() };
  }
}
Injectable({ scope: Scope.REQUEST })(ResizeProcessor);
Inject(Resizer)(ResizeProcessor, undefined, 0);
Inject(REQUEST)(ResizeProcessor, undefined, 1);
Processor(ImageResize)(ResizeProcessor);

class LogAround implements JobWrapper {
  public async around<Result>(job: ProcessorJob<AnyJobType>, next: () => Promise<Result>): Promise<Result> {
    job.log('around');
    return await next();
  }
}
Injectable()(LogAround);

// For the test that these are refused.
if (process.env['WITH_BACKOFF'] !== undefined) {
  Object.assign(ResizeProcessor.prototype, { backoff: () => 1 });
  Object.assign(LogAround.prototype, { onFailed: () => {} });
  OnWorkerEvent('failed')(LogAround.prototype as never, 'onFailed', {
    value: Reflect.get(LogAround.prototype, 'onFailed') as never,
  });
}

/** As much of an app as there may be: with a store, and a worker that must not start here. */
class ImageModule {}
Module({
  imports: [
    EffectQueueModule.forRoot({ backend: MemoryBackend.layer }),
    EffectQueueModule.worker(makeImages('of-the-thread')),
  ],
  providers: [Resizer, ResizeProcessor, LogAround],
})(ImageModule);

await serveProcessors(ImageModule, makeImages(), { types: [ImageResize], around: LogAround });
