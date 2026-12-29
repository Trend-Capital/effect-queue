import { afterEach, describe, expect, it, vi } from '@effect/vitest';
import { Global, Inject, Injectable } from '@nestjs/common';
import type { DynamicModule } from '@nestjs/common';
import { ConditionalModule, ConfigModule, ConfigService } from '@nestjs/config';
import { Test } from '@nestjs/testing';
import {
  JobFlow,
  JobQueue,
  JobState,
  JobType,
  MemoryBackend,
  QueueBackend,
  QueueStore,
} from '@trendcapital/effect-queue';
import { MemoryRelay } from '@trendcapital/effect-queue/relay';
import { Effect, Layer, Schema } from 'effect';
import { DashboardModule } from '../src/dashboard.ts';
import {
  EffectQueueModule,
  FlowService,
  getOptionsToken,
  InjectQueue,
  InjectWorker,
  MonitorService,
  Processor,
  QueueHealthService,
  QueueRuntime,
} from '../src/index.ts';
import type {
  EffectQueueOptions,
  EffectQueueOptionsFactory,
  JobProcessor,
  ProcessorJob,
  PromiseQueue,
  PromiseWorker,
} from '../src/index.ts';
import { RelayModule } from '../src/relay.ts';
import {
  closeApps,
  closeLater,
  FAST,
  makeModule,
  queueOf,
  startApp,
  startModule,
  uniqueName,
} from './support/nest-app.util.ts';

const Emails = QueueStore.named('emails');
const EmailSend = JobType.define({ name: 'email-send', payload: Schema.String, result: Schema.String });
const OrderShip = JobType.define({ name: 'order-ship', payload: Schema.Int });

const makeEmails = () => JobQueue.group({ name: uniqueName(), jobs: [EmailSend], store: Emails });
const makeOrders = (name = uniqueName()) => JobQueue.group({ name, jobs: [OrderShip] });

@Injectable()
@Processor(EmailSend)
class EmailProcessor implements JobProcessor<typeof EmailSend> {
  public async process({ payload }: ProcessorJob<typeof EmailSend>): Promise<string> {
    return `sent ${payload}`;
  }
}

const OrderBundle = JobType.define({
  name: 'order-bundle',
  payload: Schema.String,
  result: Schema.Array(Schema.String),
});
const makeBundles = () => JobQueue.group({ name: uniqueName(), jobs: [OrderBundle] });

/** An app whose orders wait for emails, which are in another store. */
async function startLinkedApp(...links: ReadonlyArray<DynamicModule>) {
  const emails = makeEmails();
  const orders = makeBundles();
  @Injectable()
  @Processor(OrderBundle)
  class BundleProcessor implements JobProcessor<typeof OrderBundle> {
    constructor(@Inject(FlowService) private readonly flows: FlowService) {}
    public async process(job: ProcessorJob<typeof OrderBundle>): Promise<ReadonlyArray<string>> {
      const [second] = await this.flows.runChildren(job, 'second', [JobFlow.job(emails.producer(EmailSend), 'second')]);
      const [first] = await this.flows.getChildren(orders, job.id, emails);
      return [first?.state === 'completed' ? first.result.result : 'nothing', second];
    }
  }
  const app = await startApp({
    imports: [
      EffectQueueModule.forRoot({ store: Emails, backend: MemoryBackend.layer }),
      ...links,
      EffectQueueModule.forFeature([orders, emails]),
      EffectQueueModule.worker(orders, FAST),
      EffectQueueModule.worker(emails, FAST),
    ],
    providers: [BundleProcessor, EmailProcessor],
  });
  return { app, emails, orders };
}

/** A memory store that says when it is let go. */
function watchedStore() {
  const state = { isOpen: false };
  const watch = Layer.effectDiscard(
    Effect.acquireRelease(
      Effect.sync(() => {
        state.isOpen = true;
      }),
      () =>
        Effect.sync(() => {
          state.isOpen = false;
        }),
    ),
  );
  const layer: Layer.Layer<QueueBackend> = Layer.merge(MemoryBackend.layer, watch);
  return { state, layer };
}

afterEach(closeApps);

describe('EffectQueueModule.forRootAsync', () => {
  @Injectable()
  class Settings implements EffectQueueOptionsFactory {
    public made = 0;
    public createEffectQueueOptions() {
      this.made++;
      return { backend: MemoryBackend.layer };
    }
  }

  it('takes its options from a class that it makes, with what that injects', async () => {
    const orders = makeOrders();
    @Injectable()
    class FromConfig implements EffectQueueOptionsFactory {
      constructor(@Inject(ConfigService) private readonly config: ConfigService) {}
      public async createEffectQueueOptions() {
        expect(this.config.get('STORE')).toBe('memory');
        return { backend: MemoryBackend.layer };
      }
    }
    const app = await startModule(
      makeModule({
        imports: [
          EffectQueueModule.forRootAsync({
            imports: [ConfigModule.forFeature(() => ({ STORE: 'memory' }))],
            useClass: FromConfig,
          }),
          EffectQueueModule.forFeature([orders]),
        ],
      }),
    );
    expect(await queueOf(app, orders).getCounts()).toMatchObject({ waiting: 0 });
  });

  it('takes them from a provider that is there', async () => {
    const settings = makeModule({ providers: [Settings], exports: [Settings] });
    const app = await startModule(
      makeModule({ imports: [EffectQueueModule.forRootAsync({ imports: [settings], useExisting: Settings })] }),
    );
    expect(app.get(Settings, { strict: false }).made).toBe(1);
  });
});

describe('getOptionsToken', () => {
  it('lets a test put another store in the place of what the app connects to', async () => {
    const orders = makeOrders();
    const backend = Layer.effect(QueueBackend, Effect.fail(new Error('no such host')));
    const connect = vi.fn<() => EffectQueueOptions>(() => ({ backend }));
    const root = makeModule({
      imports: [EffectQueueModule.forRootAsync({ useFactory: connect }), EffectQueueModule.forFeature([orders])],
    });
    const module = await Test.createTestingModule({ imports: [root] })
      .overrideProvider(getOptionsToken())
      .useValue({ backend: MemoryBackend.layer })
      .compile();
    const app = closeLater(await module.init());
    expect(await queueOf(app, orders).getCounts()).toMatchObject({ waiting: 0 });
    expect(connect).not.toHaveBeenCalled();
  });
});

describe('EffectQueueModule with several stores', () => {
  it('keeps each queue in the store that it is bound to, also under one name', async () => {
    const emails = makeEmails();
    const orders = makeOrders(emails.name);
    @Injectable()
    class Shop {
      constructor(
        @InjectQueue(orders) public readonly ordersQueue: PromiseQueue<typeof orders>,
        @InjectQueue(emails) public readonly emailsQueue: PromiseQueue<typeof emails>,
        @InjectWorker(emails) public readonly worker: PromiseWorker,
      ) {}
    }
    const app = await startApp({
      imports: [
        EffectQueueModule.forRootAsync({ store: Emails, useFactory: () => ({ backend: MemoryBackend.layer }) }),
        EffectQueueModule.forFeature([orders, emails]),
        EffectQueueModule.worker(emails, FAST),
      ],
      providers: [Shop, EmailProcessor],
    });
    const shop = app.get(Shop);
    await shop.ordersQueue.dispatch(OrderShip, 1);
    expect(await shop.emailsQueue.execute(EmailSend, 'hello')).toBe('sent hello');
    expect(await shop.ordersQueue.getCounts()).toMatchObject({ waiting: 1, completed: 0 });
    expect(await shop.emailsQueue.getCounts()).toMatchObject({ waiting: 0, completed: 1 });
    expect((await shop.worker.state()).status).toBe('running');

    const monitor = app.get(MonitorService);
    expect((await monitor.getOverviews())[0]?.counts.waiting).toBe(1);
    expect((await monitor.in(Emails).getOverviews())[0]?.counts.completed).toBe(1);
    const health = await app.get(QueueHealthService).check();
    expect(health.stores.map(({ name }) => name).toSorted()).toEqual(['default', 'emails']);
  });

  it('has flows in a store that is not the default one', async () => {
    const Letter = JobType.define({ name: 'letter', payload: Schema.String, result: Schema.Array(Schema.String) });
    const emails = JobQueue.group({ name: uniqueName(), jobs: [EmailSend, Letter], store: Emails });
    const send = (to: string) => JobFlow.job(emails.producer(EmailSend), to);
    @Injectable()
    @Processor(Letter)
    class LetterProcessor implements JobProcessor<typeof Letter> {
      constructor(@Inject(FlowService) private readonly flows: FlowService) {}
      public async process(job: ProcessorJob<typeof Letter>): Promise<ReadonlyArray<string>> {
        const added = await this.flows.runChildren(job, 'more', [send('later')]);
        const children = await this.flows.getChildren(emails, job.id, emails);
        return [...added, `${children.length} in all`];
      }
    }
    const app = await startApp({
      imports: [
        EffectQueueModule.forRoot({ store: Emails, backend: MemoryBackend.layer }),
        EffectQueueModule.forFeature([emails]),
        EffectQueueModule.worker(emails, FAST),
      ],
      providers: [EmailProcessor, LetterProcessor],
    });
    const flows = app.get(FlowService);
    const { id } = await flows.dispatch(JobFlow.job(emails.producer(Letter), 'x', { children: [send('first')] }));
    expect(await queueOf(app, emails).awaitResult(Letter, id)).toEqual(['sent later', '2 in all']);
    expect((await flows.getFlow(emails, id))?.children).toHaveLength(2);
    expect((await flows.getChildrenPage(emails, id, emails)).counts).toMatchObject({ completed: 2 });
  });

  it('runs a flow over two stores, from a dispatch and from a processor', async () => {
    const { app, emails, orders } = await startLinkedApp(EffectQueueModule.link(Emails));
    const flows = app.get(FlowService);
    const { id } = await flows.dispatch(
      JobFlow.job(orders.producer(OrderBundle), 'x', { children: [JobFlow.job(emails.producer(EmailSend), 'first')] }),
    );
    expect(await queueOf(app, orders).awaitResult(OrderBundle, id)).toEqual(['sent first', 'sent second']);
    expect((await flows.getFlow(orders, id))?.children.map(({ store }) => store)).toEqual(['emails', 'emails']);
  });

  it('says so when a flow needs a link that the app does not have', async () => {
    const { app, emails, orders } = await startLinkedApp();
    const flow = JobFlow.job(orders.producer(OrderBundle), 'x', {
      children: [JobFlow.job(emails.producer(EmailSend), 'first')],
    });
    await expect(app.get(FlowService).dispatch(flow)).rejects.toThrow(/in the store emails .*no StoreLink links/);
  });

  it('dispatches a flow into a store that the app does not reach', async () => {
    const orders = makeBundles();
    const app = await startApp({
      imports: [EffectQueueModule.linkDispatchOnly(Emails), EffectQueueModule.forFeature([orders])],
    });
    const children = [JobFlow.job(makeEmails().producer(EmailSend), 'first')];
    await app.get(FlowService).dispatch(JobFlow.job(orders.producer(OrderBundle), 'x', { children }));
    expect(await queueOf(app, orders).getCounts()).toMatchObject({ 'waiting-children': 1 });
    expect(await app.get(MonitorService).getQueues()).toEqual(['~to/emails', orders.name].sort());
  });

  it('does not take a queue in one store for one in another, whatever their names', async () => {
    const archive = QueueStore.named('archive');
    const odd = makeOrders('orders in archive');
    const ordinary = JobQueue.group({ name: 'orders', jobs: [OrderShip], store: archive });
    const app = await startApp({
      imports: [
        EffectQueueModule.forRoot({ store: archive, backend: MemoryBackend.layer }),
        EffectQueueModule.forFeature([odd, ordinary]),
      ],
    });
    await queueOf(app, odd).dispatch(OrderShip, 1);
    expect((await queueOf(app, odd).getCounts()).waiting).toBe(1);
    expect((await queueOf(app, ordinary).getCounts()).waiting).toBe(0);
  });

  it('says which store is missing, and which one is there twice', async () => {
    const emails = makeEmails();
    const orders = makeOrders();
    await expect(startApp({ imports: [EffectQueueModule.forFeature([emails])] })).rejects.toThrow(
      /EffectQueueModule\.forRoot\(\{ store: emails \}\)/,
    );
    await expect(startModule(makeModule({ imports: [EffectQueueModule.forFeature([orders])] }))).rejects.toThrow(
      /EffectQueueModule\.forRoot\(\)/,
    );
    const first = watchedStore();
    const twice = EffectQueueModule.forRoot({ backend: MemoryBackend.layer });
    await expect(startApp({ imports: [twice] }, first.layer)).rejects.toThrow(/forRoot\(\) is imported twice/);
    expect(first.state.isOpen).toBe(false);

    const app = await startApp({ imports: [EffectQueueModule.forFeature([orders])] });
    const flow = JobFlow.job(emails.producer(EmailSend), 'hello');
    await expect(app.get(FlowService).dispatch(flow)).rejects.toThrow(/has no EffectQueueModule\.forRoot\(\{ store/);
    await expect(app.get(MonitorService).in(Emails).getQueues()).rejects.toThrow(/has no EffectQueueModule\.forRoot/);
  });

  it('lets go of the stores that did connect when something else of ours cannot start', async () => {
    for (const [broken, message] of [
      [RelayModule.forRoot({ store: MemoryRelay.layer, namespace: 'not a namespace' }), /namespace must be/],
      [DashboardModule.forRootAsync({ useFactory: () => ({}) }), /say who may see it/],
      [
        EffectQueueModule.forRootAsync({ store: Emails, useFactory: () => ({}) as EffectQueueOptions }),
        /store: emails \}\): the options have no `backend`/,
      ],
    ] as const) {
      const { layer, state } = watchedStore();
      await expect(startApp({ imports: [broken] }, layer)).rejects.toThrow(message);
      expect(state.isOpen).toBe(false);
    }
  });

  it('lets go of the stores that did connect when one does not', async () => {
    const { layer, state } = watchedStore();
    const broken = Layer.effect(QueueBackend, Effect.fail(new Error('no route to host')));
    const starting = startApp({ imports: [EffectQueueModule.forRoot({ store: Emails, backend: broken })] }, layer);
    await expect(starting).rejects.toThrow(/no route to host/);
    expect(state.isOpen).toBe(false);
  });
});

describe('EffectQueueModule.forFeature', () => {
  it('says what to import when a queue or a worker is injected that the module does not have', async () => {
    const orders = makeOrders();
    @Injectable()
    class Shop {
      constructor(@InjectQueue(orders) public readonly ordersQueue: PromiseQueue<typeof orders>) {}
    }
    @Injectable()
    class Operator {
      constructor(@InjectWorker(orders, 'night') public readonly worker: PromiseWorker) {}
    }
    await expect(startApp({ providers: [Shop] })).rejects.toThrow(`EffectQueueModule.forFeature(["${orders.name}"])`);
    await expect(startApp({ providers: [Operator] })).rejects.toThrow(
      `EffectQueueModule.worker("${orders.name}", { name: "night" })`,
    );
  });

  it('can be exported by a module of the app, also by a global one', async () => {
    const orders = makeOrders();
    @Injectable()
    class Shop {
      constructor(@InjectQueue(orders) public readonly ordersQueue: PromiseQueue<typeof orders>) {}
    }
    const queues = makeModule({ imports: [EffectQueueModule.forFeature([orders])], exports: [EffectQueueModule] });
    Global()(queues);
    const shop = makeModule({ providers: [Shop] });
    const app = await startApp({ imports: [queues, shop] });
    expect(app.get(Shop, { strict: false }).ordersQueue.name).toBe(orders.name);
  });

  it('is the way to Effect for what has no promise', async () => {
    const orders = makeOrders();
    const app = await startApp({ imports: [EffectQueueModule.forFeature([orders])] });
    const { id } = await app.get(QueueRuntime).run(orders.dispatch(OrderShip, 1));
    expect((await queueOf(app, orders).getJob(id))?.state).toBe(JobState.WAITING);
  });
});

describe('EffectQueueModule.workerAsync', () => {
  it('takes the options of a worker from the configuration, over the defaults of the app', async () => {
    const emails = JobQueue.group({ name: uniqueName(), jobs: [EmailSend] });
    const root = EffectQueueModule.forRoot({
      backend: MemoryBackend.layer,
      defaultWorkerOptions: { ...FAST, concurrency: 3, startPaused: true },
    });
    const app = await startModule(
      makeModule({
        imports: [
          root,
          EffectQueueModule.worker(emails, { concurrency: undefined }),
          EffectQueueModule.workerAsync(emails, {
            name: 'busy',
            imports: [ConfigModule.forFeature(() => ({ CONCURRENCY: 7 }))],
            inject: [ConfigService],
            useFactory: async (config: ConfigService) => ({ concurrency: config.getOrThrow<number>('CONCURRENCY') }),
          }),
        ],
        providers: [EmailProcessor],
      }),
    );
    const { workers } = await app.get(QueueHealthService).check();
    expect(workers.toSorted((a, b) => a.concurrency - b.concurrency)).toEqual([
      { queue: emails.name, name: undefined, status: 'paused', concurrency: 3, active: 0 },
      { queue: emails.name, name: 'busy', status: 'paused', concurrency: 7, active: 0 },
    ]);
  });

  it('runs only where a condition says so', async () => {
    const emails = JobQueue.group({ name: uniqueName(), jobs: [EmailSend] });
    const start = async (role: string) => {
      process.env['NEST_SPEC_ROLE'] = role;
      try {
        const app = await startApp({
          imports: [
            ConfigModule.forRoot({ ignoreEnvFile: true }),
            ConditionalModule.registerWhen(
              makeModule({ imports: [EffectQueueModule.worker(emails, FAST)], providers: [EmailProcessor] }),
              (env) => env['NEST_SPEC_ROLE'] === 'worker',
            ),
          ],
        });
        return (await app.get(QueueHealthService).check()).workers.length;
      } finally {
        delete process.env['NEST_SPEC_ROLE'];
      }
    };
    expect([await start('web'), await start('worker')]).toEqual([0, 1]);
  });
});
