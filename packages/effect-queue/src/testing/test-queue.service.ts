import { Clock, Context, Duration, Effect, Fiber, Latch, Layer, Option, Supervisor } from 'effect';
import type { Schema, Scope } from 'effect';
import { TestClock } from 'effect/testing';
import type { NewDeduplication, QueueBackend } from '../backend/queue-backend.service.ts';
import { nameOf, storeOf } from '../backend/queue-store.definition.ts';
import type { QueueStore } from '../backend/queue-store.definition.ts';
import type { Any as AnyJobType } from '../job/job-type.definition.ts';
import type { Job, JobMetadata, JobRecord, JobReference, StoredJobOptions } from '../job/job.type.ts';
import type { GroupJob, JobQueue, JobQueueGroup } from '../queue/job-queue.definition.ts';
import type {
  GroupHandlers,
  HandlerServices,
  JobHandler,
  JobWorkerOptions,
  NoOtherHandlers,
} from '../worker/job-worker.type.ts';
import * as JobWorker from '../worker/job.worker.ts';
import { WorkerTuning } from '../worker/worker-options.util.ts';
import type { ResolvedOptions } from '../worker/worker-options.util.ts';
import { IsAwaited, makeFiberWatch } from './fiber-watch.util.ts';
import { makeTestStore } from './test-store.util.ts';
import type {
  CancelSignal,
  FailureOptions,
  Failures,
  RecordedDispatch,
  RecordedEnd,
  StoreOperation,
  TestStore,
} from './test-store.util.ts';
import { makeTimeDriver } from './time-driver.util.ts';
import type { TimeDriver } from './time-driver.util.ts';

const HOUR = Duration.hours(1);

/**
 * Workers do their housekeeping, such as renewing locks, once in a while only, unless they were given other times for it: so
 * days pass in no time. And they do not wait for their jobs when they stop, as nothing moves the clock then.
 */
function tuneWorker(
  signal: CancelSignal,
  resolved: ResolvedOptions,
  { blockTimeout, heartbeatInterval, lockDuration, lockRenewInterval, stalledInterval }: JobWorkerOptions<never>,
): ResolvedOptions {
  let seen = 0;
  const isLockLonger = lockDuration === undefined && lockRenewInterval === undefined;
  return {
    ...resolved,
    blockTimeoutMs: blockTimeout === undefined ? Duration.toMillis(HOUR) : resolved.blockTimeoutMs,
    heartbeatInterval: heartbeatInterval === undefined ? HOUR : resolved.heartbeatInterval,
    lockMs: isLockLonger ? 3 * Duration.toMillis(HOUR) : resolved.lockMs,
    renewInterval: isLockLonger ? HOUR : resolved.renewInterval,
    stalledInterval: stalledInterval === undefined ? HOUR : resolved.stalledInterval,
    shutdownTimeout: Duration.zero,
    awaitCancelCheck: Effect.gen(function* () {
      while (seen === signal.count) {
        yield* signal.latch.await;
      }
      seen = signal.count;
      yield* resolved.awaitCancelCheck;
    }),
  };
}

/** A dispatch as the program made it, whatever has become of its job since. */
export type DispatchedJob<Payload> = {
  /** The job that stands for the dispatch. For a duplicate, that is the one that was there already. */
  readonly id: string;
  /** Nothing was added: its job id existed, or another job held its deduplication key. */
  readonly isDuplicate: boolean;
  readonly queue: string;
  readonly payload: Payload;
  readonly dispatchedAt: number;
  readonly delayMs: number;
  /** When the job is due, if the dispatch said so with `at`. */
  readonly at: number | undefined;
  readonly priority: number;
  readonly order: 'fifo' | 'lifo';
  /** With the defaults of the queue. */
  readonly options: StoredJobOptions;
  readonly deduplication: NewDeduplication | undefined;
  readonly metadata: JobMetadata | undefined;
  /** For a job of a flow that is not its root. */
  readonly parent: JobReference | undefined;
};

/** A dispatch to a group, with the name of its job type. */
export type GroupDispatchedJob<T extends AnyJobType> = T extends AnyJobType
  ? DispatchedJob<T['payload']['Type']> & { readonly name: T['name'] }
  : never;

type InStore<A> = A & { readonly store: string };

/** What the functions of this module work with, for those who use them. */
export class TestQueue extends Context.Service<
  TestQueue,
  {
    readonly dispatches: ReadonlyArray<InStore<RecordedDispatch>>;
    readonly ends: ReadonlyArray<InStore<RecordedEnd>>;
    readonly failures: Failures;
    readonly driver: TimeDriver;
  }
>()('effect-queue/TestQueue') {}

/**
 * A store for tests in the place of a real one, with a clock that moves only when a test says so:
 *
 * ```ts
 * const program = Effect.gen(function* () {
 *   yield* signUp('ada@example.com');
 *   const [welcome] = yield* TestQueue.dispatched(EmailQueue);
 *   expect(welcome).toMatchObject({ payload: { to: 'ada@example.com' }, delayMs: 3_600_000 });
 *
 *   const [email] = yield* TestQueue.run(EmailQueue, sendEmail); // an hour passes at once
 *   expect(email?.state).toBe('completed');
 * });
 *
 * await Effect.runPromise(program.pipe(Effect.provide(TestQueue.layer)));
 * ```
 *
 * It is the memory backend, which does what the others do. Every time the layer is built its store is empty. If the program
 * has a `TestClock`, as under `it.effect`, that is the clock. Otherwise the layer brings one, which starts at 0 too.
 */
export const layer: Layer.Layer<TestQueue | QueueBackend> = layerFor();

/** `layer`, with a store for each of these besides the default one. See `QueueStore.named`. */
export function layerFor<const Ids extends ReadonlyArray<unknown>>(
  ...stores: { readonly [Place in keyof Ids]: QueueStore<Ids[Place]> }
): Layer.Layer<TestQueue | QueueBackend | Ids[number]> {
  return Layer.effectContext(
    Effect.gen(function* () {
      const { clock, context } = yield* makeClock;
      const watch = makeFiberWatch();
      const outer = yield* Supervisor.Supervisor;
      const dispatches: Array<InStore<RecordedDispatch>> = [];
      const ends: Array<InStore<RecordedEnd>> = [];
      const failures: Failures = { isDown: false, planned: [] };
      const cancelSignal: CancelSignal = { count: 0, latch: Latch.makeUnsafe(false) };
      const made: Array<TestStore> = [];
      const driver = makeTimeDriver(clock, watch, () => made);
      let provided = context.pipe(
        Context.add(
          Supervisor.Supervisor,
          outer === undefined ? watch.supervisor : Supervisor.combine(outer, watch.supervisor),
        ),
        Context.add(WorkerTuning, (resolved, options) => tuneWorker(cancelSignal, resolved, options)),
        Context.add(TestQueue, { dispatches, ends, failures, driver }),
      ) as Context.Context<TestQueue | QueueBackend | Ids[number]>;
      for (const store of [storeOf({}), ...stores]) {
        const testStore = yield* makeTestStore(nameOf(store), { cancelSignal, dispatches, ends, failures });
        made.push(testStore);
        provided = Context.add(provided, store, testStore.backend);
      }
      return provided;
    }),
  );
}

/** The clock of the program if that is a `TestClock`, or a new one with what it needs besides. */
const makeClock: Effect.Effect<
  { readonly clock: TestClock.TestClock; readonly context: Context.Context<never> },
  never,
  Scope.Scope
> = Effect.gen(function* () {
  const current = yield* Clock.Clock;
  if (isTestClock(current)) {
    return { clock: current, context: Context.empty() };
  }
  const context: Context.Context<never> = yield* Layer.build(TestClock.layer());
  const clock = Context.get(context, Clock.Clock);
  return isTestClock(clock) ? { clock, context } : yield* Effect.die('TestClock.layer() gave another clock');
});

function isTestClock(clock: Clock.Clock): clock is TestClock.TestClock {
  return 'setTime' in clock && 'stateUnsafe' in clock && 'withLive' in clock;
}

/**
 * The dispatches to a queue, to a group, or of one job type of a group, in the order in which they were made. Each is as the
 * program asked for it, also if its job has run since, or was changed or deleted. Duplicates are there too, and say so. The
 * jobs that a stored schedule adds are not: nobody dispatched them.
 *
 * Without a queue it returns the dispatches to all of them, with the payloads as the JSON that is stored.
 */
export function dispatched<
  P extends Schema.Constraint,
  R extends Schema.Constraint,
  E extends Schema.Constraint,
  Store = QueueBackend,
>(
  queue: JobQueue<P, R, E, never, never, Store>,
): Effect.Effect<ReadonlyArray<DispatchedJob<P['Type']>>, never, TestQueue | P['DecodingServices']>;
export function dispatched<T extends AnyJobType, Store = QueueBackend>(
  group: JobQueueGroup<T, never, never, Store>,
): Effect.Effect<ReadonlyArray<GroupDispatchedJob<T>>, never, TestQueue | T['payload']['DecodingServices']>;
export function dispatched<T extends AnyJobType, U extends T, Store = QueueBackend>(
  group: JobQueueGroup<T, never, never, Store>,
  type: U,
): Effect.Effect<ReadonlyArray<GroupDispatchedJob<U>>, never, TestQueue | T['payload']['DecodingServices']>;
export function dispatched(): Effect.Effect<ReadonlyArray<DispatchedJob<unknown>>, never, TestQueue>;
export function dispatched(
  target?: AnyTarget,
  type?: AnyJobType,
): Effect.Effect<ReadonlyArray<DispatchedJob<unknown>>, never, unknown> {
  return Effect.gen(function* () {
    const { dispatches } = yield* TestQueue;
    const found = dispatches.filter((dispatch) => target === undefined || isIn(target, dispatch));
    const jobs = yield* Effect.forEach(found, ({ job, store: _, ...dispatch }) =>
      Effect.map(target === undefined ? parse(job.data) : readPayload(target, job.data), (read) => ({
        ...dispatch,
        ...read,
        delayMs: job.delayMs,
        at: job.atMs,
        priority: job.priority,
        order: job.isLifo === true ? ('lifo' as const) : ('fifo' as const),
        options: job.options,
        deduplication: job.deduplication,
        metadata: job.metadata,
      })),
    );
    return type === undefined ? jobs : jobs.filter((job) => 'name' in job && job.name === type.name);
  });
}

/**
 * The jobs of a queue or a group that have ended, as they were then, in the order in which they did: completed, failed for
 * good or cancelled. One that its `removeOnComplete` has deleted since is there too, and one that was retried and ended again
 * is there twice.
 */
export function ended<
  P extends Schema.Constraint,
  R extends Schema.Constraint,
  E extends Schema.Constraint,
  Store = QueueBackend,
>(
  queue: JobQueue<P, R, E, never, never, Store>,
): Effect.Effect<
  ReadonlyArray<Job<P['Type'], R['Type'], E['Type']>>,
  never,
  TestQueue | P['DecodingServices'] | R['DecodingServices'] | E['DecodingServices']
>;
export function ended<T extends AnyJobType, Store = QueueBackend>(
  group: JobQueueGroup<T, never, never, Store>,
): Effect.Effect<ReadonlyArray<GroupJob<T>>, never, TestQueue | GroupDecodingServices<T>>;
export function ended(target: AnyTarget): Effect.Effect<ReadonlyArray<unknown>, never, unknown> {
  return endedFrom(target, 0);
}

/**
 * Runs the jobs of a queue through `handler`, with a worker as `JobWorker.make` makes it, until there is nothing left to run,
 * and returns those that ended meanwhile, as `ended` does. The clock moves on whenever everything waits for it, so delays,
 * retries, rate limits and timeouts pass at once, in their order.
 *
 * Workers that run besides this one get their jobs done too. Jobs that wait for something that no worker sees to, such as
 * those of a paused queue, stay where they are. Schedules only fire while there are jobs to run: see `advance`.
 *
 * Dies if a handler waits for something that nothing in the program brings about, or if there are always more jobs.
 */
export function run<
  P extends Schema.Constraint,
  Res extends Schema.Constraint,
  Err extends Schema.Constraint,
  E,
  R,
  Store = QueueBackend,
>(
  queue: JobQueue<P, Res, Err, never, never, Store>,
  handler: JobHandler<P['Type'], Res['Type'], E, R, Store>,
  options: JobWorkerOptions<P['Type']> = {},
): Effect.Effect<
  ReadonlyArray<Job<P['Type'], Res['Type'], Err['Type']>>,
  never,
  | TestQueue
  | Store
  | Exclude<R, Scope.Scope>
  | P['DecodingServices']
  | Exclude<Res['EncodingServices'] | Err['EncodingServices'], Scope.Scope>
  | Res['DecodingServices']
  | Err['DecodingServices']
> {
  return runWorker(queue, JobWorker.make(queue, handler, options)) as ReturnType<typeof run<P, Res, Err, E, R, Store>>;
}

/** `run` for a group, with a handler for each of its job types. */
export function runGroup<T extends AnyJobType, Handlers extends GroupHandlers<T, Store>, Store = QueueBackend>(
  group: JobQueueGroup<T, never, never, Store>,
  handlers: Handlers & NoOtherHandlers<T, Handlers>,
  options: Omit<JobWorkerOptions, 'backoff'> = {},
): Effect.Effect<
  ReadonlyArray<GroupJob<T>>,
  never,
  | TestQueue
  | Store
  | Exclude<HandlerServices<Handlers>, Scope.Scope>
  | GroupDecodingServices<T>
  | T['result']['EncodingServices']
  | T['error']['EncodingServices']
> {
  return runWorker(group, JobWorker.makeGroup(group, handlers, options)) as ReturnType<
    typeof runGroup<T, Handlers, Store>
  >;
}

/**
 * Lets the workers that the program runs itself get their jobs done, as `run` does for its own worker: for a test of the
 * program as a whole, with its layers.
 */
export const awaitIdle: Effect.Effect<void, never, TestQueue> = Effect.flatMap(
  TestQueue,
  ({ driver }) => driver.awaitIdle,
);

/**
 * Moves the clock on, and stops at every time at which something is due on the way. So a schedule fires at each of its times,
 * and a job that takes a while ends when it should. Unlike `TestClock.adjust`, it waits for handlers that await promises.
 */
export function advance(duration: Duration.Input): Effect.Effect<void, never, TestQueue> {
  return Effect.flatMap(TestQueue, ({ driver }) => driver.advance(duration));
}

/**
 * Runs an effect that waits for jobs, such as `queue.execute` or the execution of a workflow, and moves the clock on whenever
 * everything waits for it. Dies if the effect waits for something that nothing in the program brings about.
 */
export function fastForward<A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R | TestQueue> {
  return Effect.gen(function* () {
    const { driver } = yield* TestQueue;
    const fiber = yield* Effect.forkChild(Effect.provideService(effect, IsAwaited, true));
    const isDone = () => fiber.pollUnsafe() !== undefined;
    const hasEnded = yield* driver
      .driveUntil(Effect.sync(isDone), isDone)
      .pipe(Effect.onInterrupt(() => Fiber.interrupt(fiber)));
    if (!hasEnded) {
      yield* Fiber.interrupt(fiber);
      return yield* Effect.die(
        new Error('TestQueue.fastForward: the effect waits for something that nothing in the program brings about'),
      );
    }
    return yield* Fiber.join(fiber);
  });
}

/**
 * Makes the next calls of one operation of the store fail, as they do while it cannot be reached: `add` for a dispatch, `claim`,
 * `complete`, `retry` and `fail` for a worker, and so on, by the names in `QueueBackend`.
 */
export function failNext(
  operation: StoreOperation,
  options: FailureOptions = {},
): Effect.Effect<void, never, TestQueue> {
  return Effect.map(TestQueue, ({ failures }) => {
    failures.planned.push({
      operation,
      left: options.times ?? 1,
      isAnswerLost: options.isAnswerLost ?? false,
    });
  });
}

/** Runs an effect while every call to the store fails. */
export function whileDown<A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R | TestQueue> {
  return Effect.flatMap(TestQueue, ({ failures }) =>
    Effect.acquireUseRelease(
      Effect.sync(() => {
        failures.isDown = true;
      }),
      () => effect,
      () =>
        Effect.sync(() => {
          failures.isDown = false;
        }),
    ),
  );
}

type GroupDecodingServices<T extends AnyJobType> =
  | T['payload']['DecodingServices']
  | T['result']['DecodingServices']
  | T['error']['DecodingServices'];

/** What there is to know of a queue to read its jobs. */
type AnyQueue = {
  readonly name: string;
  readonly store: Pick<QueueStore<unknown>, 'key'>;
  readonly decodePayload: (data: string) => Effect.Effect<unknown, unknown, unknown>;
  readonly decodeResult: (data: string) => Effect.Effect<unknown, unknown, unknown>;
  readonly decodeError: (data: string) => Effect.Effect<Option.Option<unknown>, unknown, unknown>;
};

type AnyTarget =
  | AnyQueue
  | { readonly name: string; readonly store: Pick<QueueStore<unknown>, 'key'>; readonly queue: AnyQueue };

function isIn({ name, store }: AnyTarget, { queue, store: storeName }: InStore<{ readonly queue: string }>): boolean {
  return queue === name && storeName === nameOf(store);
}

/** A payload, and the name of its job type if it is one of a group. It was encoded by the same schemas, so it is readable. */
function readPayload(target: AnyTarget, data: string) {
  return 'queue' in target
    ? Effect.map(
        Effect.orDie(target.queue.decodePayload(data)),
        (stored) => stored as { readonly name: string; readonly payload: unknown },
      )
    : Effect.map(Effect.orDie(target.decodePayload(data)), (payload) => ({ payload }));
}

const parse = (data: string) => Effect.sync(() => ({ payload: JSON.parse(data) as unknown }));

function readJob(target: AnyTarget, { data, error, progress, result, ...job }: JobRecord) {
  return Effect.gen(function* () {
    const isGroup = 'queue' in target;
    const queue = isGroup ? target.queue : target;
    const read = result === undefined ? undefined : yield* Effect.orDie(queue.decodeResult(result));
    const failure =
      error === undefined ? undefined : Option.getOrUndefined(yield* Effect.orDie(queue.decodeError(error)));
    return {
      ...job,
      ...(yield* readPayload(target, data)),
      // A group stores them with the name of the job type.
      result: isGroup ? (read as { readonly result: unknown } | undefined)?.result : read,
      error: isGroup ? (failure as { readonly error: unknown } | undefined)?.error : failure,
      progress: progress === undefined ? undefined : (JSON.parse(progress) as unknown),
    };
  });
}

/** `ended`, without the first `from` jobs that did, on any queue. */
function endedFrom(target: AnyTarget, from: number): Effect.Effect<ReadonlyArray<unknown>, never, unknown> {
  return Effect.flatMap(TestQueue, ({ ends }) =>
    Effect.forEach(
      ends.slice(from).filter((end) => isIn(target, end)),
      ({ record }) => readJob(target, record),
    ),
  );
}

function runWorker(
  target: AnyTarget,
  start: Effect.Effect<JobWorker.JobWorker, never, unknown>,
): Effect.Effect<ReadonlyArray<unknown>, never, unknown> {
  return Effect.gen(function* () {
    const { driver, ends } = yield* TestQueue;
    const from = ends.length;
    yield* Effect.scoped(
      Effect.gen(function* () {
        const { activeJobs } = yield* start;
        if (!(yield* driver.driveUntil(Effect.map(activeJobs, (jobs) => jobs.length === 0)))) {
          const active = yield* activeJobs;
          return yield* Effect.die(
            new Error(
              `TestQueue.run: the handler of ${active.map(({ id }) => id).join(', ')} on ${target.name} waits for something that nothing in the program brings about`,
            ),
          );
        }
      }),
    );
    return yield* endedFrom(target, from);
  });
}
