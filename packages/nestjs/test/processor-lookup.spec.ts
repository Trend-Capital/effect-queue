import { afterEach, describe, expect, it, vi } from '@effect/vitest';
import { Inject, Injectable, Logger, Scope } from '@nestjs/common';
import { REQUEST } from '@nestjs/core';
import { Test } from '@nestjs/testing';
import { JobQueue, JobType, MemoryBackend } from '@trendcapital/effect-queue';
import { Schema } from 'effect';
import { AsyncLocalStorage } from 'node:async_hooks';
import { EffectQueueModule, OnWorkerEvent, Processor } from '../src/index.ts';
import type { AnyJobType, JobProcessor, JobWrapper, ProcessorJob, QueueWorkerConfig } from '../src/index.ts';
import { closeApps, closeLater, FAST, makeModule, queueOf, startApp, uniqueName } from './support/nest-app.util.ts';

const Greet = JobType.define({ name: 'greet', payload: Schema.String, result: Schema.String });
const Part = JobType.define({ name: 'part', payload: Schema.String, result: Schema.String });

const makePeople = () => JobQueue.group({ name: uniqueName(), jobs: [Greet] });

@Injectable()
@Processor(Greet)
class Greeter implements JobProcessor<typeof Greet> {
  public async process({ payload }: ProcessorJob<typeof Greet>): Promise<string> {
    return `hello ${payload}`;
  }
}

@Injectable()
@Processor(Greet)
class RudeGreeter implements JobProcessor<typeof Greet> {
  public async process({ payload }: ProcessorJob<typeof Greet>): Promise<string> {
    return `oi ${payload}`;
  }
}

afterEach(closeApps);

describe('a worker of an app', () => {
  it('finds the processors of its job types in every module of the app', async () => {
    const people = makePeople();
    const parts = JobQueue.group({ name: uniqueName(), jobs: [Greet, Part] });
    @Processor(Part)
    class Parter implements JobProcessor<typeof Part> {
      public async process({ payload }: ProcessorJob<typeof Part>): Promise<string> {
        return `bye ${payload}`;
      }
    }
    // Two modules list the greeter, which makes two instances of one class and is no conflict.
    const feature = makeModule({ imports: [makeModule({ providers: [Greeter] })], providers: [Parter] });
    const app = await startApp({
      imports: [
        EffectQueueModule.worker(people, FAST),
        EffectQueueModule.worker(parts, FAST),
        EffectQueueModule.forFeature([people, parts]),
        feature,
      ],
      providers: [Greeter],
    });
    expect(await queueOf(app, people).execute(Greet, 'ann')).toBe('hello ann');
    expect(await queueOf(app, parts).execute(Greet, 'bob')).toBe('hello bob');
    expect(await queueOf(app, parts).execute(Part, 'bob')).toBe('bye bob');
  });

  it('says of which processors no worker runs the jobs', async () => {
    const debug = vi.spyOn(Logger.prototype, 'debug').mockReturnValue();
    @Injectable()
    @Processor(Part)
    class Parter implements JobProcessor<typeof Part> {
      public async process(): Promise<string> {
        return 'bye';
      }
    }
    await startApp({ imports: [EffectQueueModule.worker(makePeople(), FAST)], providers: [Greeter, Parter] });
    const told = debug.mock.calls.map(([line]: ReadonlyArray<unknown>) => line);
    debug.mockRestore();
    expect(told).toEqual([expect.stringMatching(/^Parter gets no jobs: no EffectQueueModule\.worker\(\)/)]);
  });

  it('asks which of two processors to use for a type, and takes the one that is chosen', async () => {
    const people = makePeople();
    const start = async (config: QueueWorkerConfig) =>
      await startApp({
        imports: [EffectQueueModule.worker(people, { ...FAST, ...config }), EffectQueueModule.forFeature([people])],
        providers: [Greeter, RudeGreeter],
      });
    await expect(start({})).rejects.toThrow(
      /both Greeter and RudeGreeter for greet\. Choose with the option `processors`/,
    );
    const app = await start({ processors: [RudeGreeter] });
    expect(await queueOf(app, people).execute(Greet, 'ann')).toBe('oi ann');
  });

  it('refuses a processor for a type that its group does not have', async () => {
    const parts = JobQueue.group({ name: uniqueName(), jobs: [Part] });
    const worker = EffectQueueModule.worker(parts, { processors: [Greeter] });
    await expect(startApp({ imports: [worker], providers: [Greeter] })).rejects.toThrow(
      /Greeter is for greet, which is not a job type of the group/,
    );
  });

  it('uses what takes the place of a processor, as a stub in a test does', async () => {
    const people = makePeople();
    const root = makeModule({
      imports: [
        EffectQueueModule.forRoot({ backend: MemoryBackend.layer }),
        EffectQueueModule.worker(people, FAST),
        EffectQueueModule.forFeature([people]),
      ],
      providers: [Greeter],
    });
    const stub: JobProcessor<typeof Greet> = { process: async ({ payload }) => `stubbed ${payload}` };
    const module = await Test.createTestingModule({ imports: [root] })
      .overrideProvider(Greeter)
      .useValue(stub)
      .compile();
    const app = closeLater(await module.init());
    expect(await queueOf(app, people).execute(Greet, 'ann')).toBe('stubbed ann');
  });

  it('makes a request-scoped processor for each job, which can inject the job as its request', async () => {
    const people = makePeople();
    const heard: Array<string> = [];
    let made = 0;
    @Injectable({ scope: Scope.REQUEST })
    class Tenant {
      public readonly name: string;
      constructor(@Inject(REQUEST) job: ProcessorJob<AnyJobType>) {
        made++;
        this.name = job.record.metadata?.['tenant'] ?? 'nobody';
      }
    }
    // Request-scoped because of what it depends on.
    @Injectable()
    @Processor(Greet)
    class TenantGreeter implements JobProcessor<typeof Greet> {
      constructor(@Inject(Tenant) private readonly tenant: Tenant) {}
      public async process(job: ProcessorJob<typeof Greet>): Promise<string> {
        if (job.payload === 'flaky' && job.attempt === 1) {
          throw new Error('flaky');
        }
        return `hello ${job.payload} of ${this.tenant.name}`;
      }
      public backoff(): number {
        heard.push(`backoff of ${this.tenant.name}`);
        return 0;
      }
      @OnWorkerEvent('completed')
      public onCompleted(_job: ProcessorJob<typeof Greet>, result: string): void {
        heard.push(`${this.tenant.name}: ${result}`);
      }
    }
    @Injectable()
    class TenantScope implements JobWrapper {
      constructor(@Inject(Tenant) private readonly tenant: Tenant) {}
      public async around<Result>(_job: ProcessorJob<AnyJobType>, next: () => Promise<Result>): Promise<Result> {
        heard.push(`around ${this.tenant.name}`);
        return await next();
      }
    }
    const app = await startApp({
      imports: [
        EffectQueueModule.worker(people, { ...FAST, around: TenantScope }),
        EffectQueueModule.forFeature([people]),
      ],
      providers: [Tenant, TenantGreeter, TenantScope],
    });
    const queue = queueOf(app, people);
    expect(await queue.execute(Greet, 'ann', { metadata: { tenant: 'acme' } })).toBe('hello ann of acme');
    // The processor and the wrapper of a job share one.
    expect(made).toBe(1);
    expect(await queue.execute(Greet, 'flaky', { attempts: 2, metadata: { tenant: 'corp' } })).toBe(
      'hello flaky of corp',
    );
    expect(made).toBe(3);
    await expect
      .poll(() => heard)
      .toEqual([
        'around acme',
        'acme: hello ann of acme',
        'around corp',
        'backoff of corp',
        'around corp',
        'corp: hello flaky of corp',
      ]);
  });

  it('fails a job whose request-scoped processor cannot be made', async () => {
    const people = makePeople();
    @Injectable({ scope: Scope.REQUEST })
    @Processor(Greet)
    class Broken extends Greeter {
      constructor(@Inject(REQUEST) job: ProcessorJob<typeof Greet>) {
        super();
        if (job.payload === 'nobody') {
          throw new Error('no such person');
        }
      }
    }
    const app = await startApp({
      imports: [EffectQueueModule.worker(people, FAST), EffectQueueModule.forFeature([people])],
      providers: [Broken],
    });
    const queue = queueOf(app, people);
    await expect(queue.execute(Greet, 'nobody')).rejects.toThrow(/no such person/);
    expect(await queue.execute(Greet, 'ann')).toBe('hello ann');
  });

  it('keeps the async context that the wrapper sets for the processor and what that calls', async () => {
    const people = makePeople();
    const tenants = new AsyncLocalStorage<string>();
    @Injectable()
    @Processor(Greet)
    class ContextGreeter implements JobProcessor<typeof Greet> {
      public async process({ payload }: ProcessorJob<typeof Greet>): Promise<string> {
        await new Promise((resolve) => setTimeout(resolve, 5));
        return `hello ${payload} of ${tenants.getStore()}`;
      }
    }
    @Injectable()
    class TenantContext implements JobWrapper {
      public async around<Result>(job: ProcessorJob<AnyJobType>, next: () => Promise<Result>): Promise<Result> {
        return await tenants.run(job.record.metadata?.['tenant'] ?? 'nobody', next);
      }
    }
    const app = await startApp({
      imports: [
        EffectQueueModule.worker(people, { ...FAST, around: TenantContext, concurrency: 2 }),
        EffectQueueModule.forFeature([people]),
      ],
      providers: [ContextGreeter, TenantContext],
    });
    const greet = async (name: string, tenant: string) =>
      await queueOf(app, people).execute(Greet, name, { metadata: { tenant } });
    expect(await Promise.all([greet('ann', 'acme'), greet('bob', 'corp')])).toEqual([
      'hello ann of acme',
      'hello bob of corp',
    ]);
  });
});
