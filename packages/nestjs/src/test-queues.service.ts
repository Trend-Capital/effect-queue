import type { INestApplicationContext } from '@nestjs/common';
import { QueueBackend, QueueStore } from '@trendcapital/effect-queue';
import type { GroupJob, JobQueueGroup } from '@trendcapital/effect-queue';
import { TestQueue } from '@trendcapital/effect-queue/testing';
import type {
  DispatchedJob,
  FailureOptions,
  GroupDispatchedJob,
  StoreOperation,
} from '@trendcapital/effect-queue/testing';
import { Context, Deferred, Effect, Exit, Layer, Scope } from 'effect';
import type { Duration } from 'effect';
import type { AnyJobType } from './job-processor.type.ts';
import { QueueRuntime } from './queue-runtime.service.ts';
import { getOptionsToken } from './token.util.ts';

type AnyStore = QueueStore.QueueStore<unknown>;
type Group<T extends AnyJobType, Store> = JobQueueGroup<T, never, never, Store>;
type TestServices = Context.Context<TestQueue.TestQueue | QueueBackend>;

/** What `Test.createTestingModule` returns, as far as it is used here: `@nestjs/testing` is the app's. */
type ModuleBuilder = {
  readonly overrideProvider: (token: string) => { readonly useValue: (value: unknown) => unknown };
};

/**
 * Has an app use a store in memory in the place of its own, with a clock that only moves when the test says so. What `forRoot` was
 * given is not used, nor is a factory of `forRootAsync` called, but for `defaultWorkerOptions`, which are gone too.
 *
 * ```ts
 * const module = await useTestStore(Test.createTestingModule({ imports: [AppModule] })).compile();
 * const app = await module.init();
 * const queues = getTestQueues(app);
 * ```
 *
 * `stores` are the ones that the app has besides the default one.
 */
export function useTestStore<Builder extends ModuleBuilder>(
  builder: Builder,
  ...stores: ReadonlyArray<AnyStore>
): Builder {
  let built: Promise<TestServices> | undefined;
  // One for all stores, so that they have one clock. It holds nothing that has to be let go of.
  const services = Effect.promise(async () => {
    built ??= Effect.runPromise(Layer.buildWithScope(TestQueue.layerFor(...stores), Scope.makeUnsafe()));
    return await built;
  });
  for (const store of [QueueStore.storeOf({}) as AnyStore, ...stores]) {
    const backend = Layer.effectContext(
      Effect.map(services, (context) =>
        // oxlint-disable-next-line effecttsgo/unsafe-effect-type-assertion -- the key of a store has its backend, whatever the store is
        Context.add(context, QueueBackend, Context.getUnsafe(context, store as QueueStore.QueueStore<QueueBackend>)),
      ),
    );
    builder.overrideProvider(getOptionsToken(store)).useValue({ backend });
  }
  return builder;
}

/** What the queues of an app with a test store did, and a hand on its clock. */
export function getTestQueues(app: Pick<INestApplicationContext, 'get'>): TestQueues {
  return new TestQueues(app.get(QueueRuntime, { strict: false }));
}

/** `TestQueue` with promises. */
export class TestQueues {
  constructor(private readonly runtime: QueueRuntime) {}

  /**
   * What was dispatched to a queue, or as one job type, in order: the payloads, options and delays as the app asked for them,
   * whatever has become of the jobs. Without a queue it is what was dispatched to all of them, with the payloads as stored.
   */
  public async dispatched<T extends AnyJobType, Store>(
    group: Group<T, Store>,
  ): Promise<ReadonlyArray<GroupDispatchedJob<T>>>;
  public async dispatched<T extends AnyJobType, U extends T, Store>(
    group: Group<T, Store>,
    type: U,
  ): Promise<ReadonlyArray<GroupDispatchedJob<U>>>;
  public async dispatched(): Promise<ReadonlyArray<DispatchedJob<unknown>>>;
  public async dispatched<T extends AnyJobType, Store>(
    group?: Group<T, Store>,
    type?: T,
  ): Promise<ReadonlyArray<DispatchedJob<unknown>>> {
    const all: Effect.Effect<ReadonlyArray<DispatchedJob<unknown>>, never, unknown> = group === undefined
      ? TestQueue.dispatched()
      : type === undefined
        ? TestQueue.dispatched(group)
        : TestQueue.dispatched(group, type);
    return await this.runtime.run(all);
  }

  /** The jobs of a queue that completed, failed for good or were cancelled, in that order, as they were then. */
  public async ended<T extends AnyJobType, Store>(group: Group<T, Store>): Promise<ReadonlyArray<GroupJob<T>>> {
    return await this.runtime.run(TestQueue.ended(group));
  }

  /**
   * Lets the workers of the app run every job there is, and resolves once there are none. Delays, retries and rate limits pass at
   * once, in their order. Schedules only fire while there are jobs to run: see `advance`.
   */
  public async awaitIdle(): Promise<void> {
    await this.runtime.run(TestQueue.awaitIdle);
  }

  /** Moves the clock on, and lets happen what is due on the way: schedules fire at each of their times. */
  public async advance(duration: Duration.Input): Promise<void> {
    await this.runtime.run(TestQueue.advance(duration));
  }

  /** Moves the clock on until what `call` returns has settled, such as an `execute` whose job is retried after an hour. */
  public async fastForward<Result>(call: () => Promise<Result>): Promise<Result> {
    // Waiting for a deferred is waiting for the queue. A promise could be anything, and gets real time first.
    const settled = Deferred.makeUnsafe<Result, unknown>();
    call().then(
      (value) => Deferred.doneUnsafe(settled, Exit.succeed(value)),
      (error: unknown) => Deferred.doneUnsafe(settled, Exit.fail(error)),
    );
    return await this.runtime.run(TestQueue.fastForward(Deferred.await(settled)));
  }

  /** Makes the next calls of one operation of the store fail: `add` for a dispatch, `claim` or `complete` for a worker. */
  public async failNext(operation: StoreOperation, options?: FailureOptions): Promise<void> {
    await this.runtime.run(TestQueue.failNext(operation, options));
  }

  /** Runs `call` while every call to the store fails. */
  public async whileDown<Result>(call: () => Promise<Result>): Promise<Result> {
    // What `call` rejects with is what this rejects with.
    // oxlint-disable-next-line effecttsgo/unknown-in-effect-catch
    const work = Effect.tryPromise({ try: async () => await call(), catch: (error) => error });
    return await this.runtime.run(TestQueue.whileDown(work));
  }
}
