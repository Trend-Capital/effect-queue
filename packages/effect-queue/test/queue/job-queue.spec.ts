import { describe, expect, it } from '@effect/vitest';
import { Duration, Effect, Option, Schema } from 'effect';
import type { Scope } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { DispatchOptions, JobDefaults } from '../../src/job/job.type.ts';
import { InvalidJobOptionsError } from '../../src/queue/invalid-job-options.error.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import { DEFAULT_JOB_OPTIONS, MAX_PRIORITY } from '../../src/queue/job-queue.definition.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { NO_JOBS } from '../support/job-test.util.ts';

const Payload = Schema.Struct({ n: Schema.Number });

function makeQueue(defaults?: JobDefaults) {
  return JobQueue.define({
    name: uniqueQueueName('number-double'),
    payload: Payload,
    ...(defaults === undefined ? {} : { defaults }),
  });
}

function onMemory(body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
  return () => runTest(MemoryBackend.layer, body);
}

function dispatched(queue: ReturnType<typeof makeQueue>, options?: DispatchOptions) {
  return queue.dispatch({ n: 1 }, options).pipe(
    Effect.flatMap(({ id }) => queue.getJob(id)),
    Effect.map(Option.getOrThrow),
  );
}

describe('JobQueue', () => {
  it('rejects invalid queue defaults when the queue is defined', () => {
    expect(() =>
      JobQueue.define({ name: 'bad', payload: Payload, defaults: { removeOnComplete: { count: 1.5 } } }),
    ).toThrow(RangeError);
  });

  it('uses the library default for a queue default that is present but undefined', () => {
    const defaults = { attempts: undefined, backoff: undefined, removeOnComplete: undefined, removeOnFail: true };
    expect(makeQueue(defaults).defaults).toEqual({ ...DEFAULT_JOB_OPTIONS, removeOnFail: true });
  });

  // Regression: any string used to be accepted, so an empty name worked and `a}:job:{x` shared Redis keys with `a`.
  it.each([
    ['an empty name', ''],
    ['a name over 255 characters', 'q'.repeat(256)],
    ['a name with a lone surrogate', 'a\ud800'],
    ['a name with a NUL character', 'a\u0000b'],
    ['a name with a newline', 'a\nb'],
    ['a name that reaches into the keys of queue a', 'a}:job:{x'],
    ['a name with an opening brace', '{a'],
  ])('throws a RangeError when a queue is defined with %s', (_, name) => {
    expect(() => JobQueue.define({ name, payload: Payload })).toThrow(RangeError);
    expect(() => JobQueue.define({ name, payload: Payload })).toThrow(/JobQueue\.define: name must/);
  });

  it.each([
    ['colons, dots and slashes', 'billing:invoice.send/v2'],
    ['spaces and pattern characters', 'a b*c?[d]\\e'],
    ['non-ASCII characters', 'naïve-😀-очередь'],
    ['255 characters', 'q'.repeat(255)],
  ])('defines a queue whose name has %s', (_, name) => {
    expect(JobQueue.define({ name, payload: Payload }).name).toBe(name);
  });

  it.live.each<readonly [string, DispatchOptions]>([
    ['an unparseable delay', { delay: 'soon' as never }],
    ['a negative delay', { delay: -5 }],
    ['a fractional priority', { priority: 1.5 }],
    ['zero attempts', { attempts: 0 }],
    ['a fractional retention count', { removeOnFail: { count: 2.5 } }],
    ['a NaN backoff delay', { backoff: { type: 'fixed' as const, delay: Number.NaN } }],
    ['an empty job id', { jobId: '' }],
    ['a job id with a lone surrogate', { jobId: 'a\ud800' }],
    ['a job id with a NUL character', { jobId: 'a\u0000b' }],
    ['a job id over 512 characters', { jobId: 'j'.repeat(513) }],
  ])('fails dispatch with InvalidJobOptionsError for %s, storing nothing', ([, options]) => {
    const queue = makeQueue();
    return runTest(
      MemoryBackend.layer,
      Effect.gen(function* () {
        const error = yield* Effect.flip(queue.dispatch({ n: 1 }, options));
        expect(error).toBeInstanceOf(InvalidJobOptionsError);
        const backend = yield* QueueBackend;
        expect((yield* backend.getCounts(queue.name)).waiting).toBe(0);
      }),
    );
  });

  it.live('rounds a fractional delay up to whole milliseconds', () => {
    const queue = makeQueue();
    return runTest(
      MemoryBackend.layer,
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ n: 1 }, { delay: 10.2 });
        const job = Option.getOrThrow(yield* queue.getJob(id));
        expect((job.processAt ?? 0) - job.createdAt).toBe(11);
      }),
    );
  });

  it.each([
    ['fractional attempts', { attempts: 2.5 }],
    ['zero attempts', { attempts: 0 }],
    ['negative attempts', { attempts: -3 }],
    ['an unknown backoff type', { backoff: { type: 'linear' as never, delay: 100 } }],
    ['a negative backoff delay', { backoff: { type: 'fixed' as const, delay: -1 } }],
    ['an infinite backoff delay', { backoff: { type: 'exponential' as const, delay: Infinity } }],
    ['a negative max delay', { backoff: { type: 'fixed' as const, delay: 1, maxDelay: -1 } }],
    ['jitter below 0', { backoff: { type: 'fixed' as const, delay: 1, jitter: -0.5 } }],
    ['jitter above 1', { backoff: { type: 'fixed' as const, delay: 1, jitter: 1.5 } }],
    ['a negative removeOnComplete count', { removeOnComplete: { count: -1 } }],
    ['an infinite removeOnComplete age', { removeOnComplete: { age: Infinity } }],
    ['a negative removeOnFail count', { removeOnFail: { count: -1 } }],
    ['a negative removeOnFail age', { removeOnFail: { age: -1 } }],
  ])('throws a RangeError naming the queue when it is defined with %s', (_, defaults) => {
    expect(() => JobQueue.define({ name: 'bad-defaults', payload: Payload, defaults })).toThrow(RangeError);
    expect(() => JobQueue.define({ name: 'bad-defaults', payload: Payload, defaults })).toThrow(/bad-defaults/);
  });

  it.live.each<readonly [string, DispatchOptions]>([
    ['a negative priority', { priority: -1 }],
    ['a priority above the maximum', { priority: MAX_PRIORITY + 1 }],
    ['a NaN priority', { priority: Number.NaN }],
    ['an infinite priority', { priority: Infinity }],
    ['an infinite delay', { delay: Infinity }],
    ['a negative delay string', { delay: '-1 second' as never }],
    ['negative attempts', { attempts: -1 }],
    ['fractional attempts', { attempts: 1.5 }],
    ['an unknown backoff type', { backoff: { type: 'linear' as never, delay: 100 } }],
    ['a negative backoff delay', { backoff: { type: 'exponential' as const, delay: -100 } }],
    ['jitter below 0', { backoff: { type: 'fixed' as const, delay: 100, jitter: -0.1 } }],
    ['jitter above 1', { backoff: { type: 'fixed' as const, delay: 100, jitter: 1.1 } }],
    ['a negative retention count', { removeOnComplete: { count: -1 } }],
    ['a negative retention age', { removeOnFail: { age: -1 } }],
  ])('fails dispatch with InvalidJobOptionsError for %s, storing nothing', ([, options]) => {
    const queue = makeQueue();
    return runTest(
      MemoryBackend.layer,
      Effect.gen(function* () {
        const error = yield* Effect.flip(queue.dispatch({ n: 1 }, options));
        expect(error).toBeInstanceOf(InvalidJobOptionsError);
        expect(yield* queue.getCounts()).toEqual(NO_JOBS);
      }),
    );
  });

  // Regression: Duration reads NaN as zero, so a NaN delay used to be accepted and the job ran at once.
  it.live(
    'fails dispatch with InvalidJobOptionsError for a NaN delay',
    onMemory(
      Effect.gen(function* () {
        const queue = makeQueue();
        const error = yield* Effect.flip(queue.dispatch({ n: 1 }, { delay: Number.NaN }));
        expect(error).toBeInstanceOf(InvalidJobOptionsError);
      }),
    ),
  );

  it.live(
    'names the invalid option in the error message',
    onMemory(
      Effect.gen(function* () {
        const queue = makeQueue();
        const message = (options: DispatchOptions) =>
          Effect.map(Effect.flip(queue.dispatch({ n: 1 }, options)), (error) => (error as Error).message);
        expect(yield* message({ priority: -1 })).toContain('priority');
        expect(yield* message({ delay: -1 })).toContain('delay');
        // A duration may be an object, which has to be readable in the message too.
        expect(yield* message({ delay: { minutes: -5 } })).toContain('{"minutes":-5}');
        expect(yield* message({ jobId: '' })).toContain('jobId');
        expect(yield* message({ attempts: 0 })).toContain('attempts');
        expect(yield* message({ backoff: { type: 'fixed', delay: 1, jitter: 2 } })).toContain('backoff.jitter');
        expect(yield* message({ removeOnFail: { count: 0.5 } })).toContain('removeOnFail.count');
      }),
    ),
  );

  it.live(
    'stores the library defaults on a job dispatched without options',
    onMemory(
      Effect.gen(function* () {
        const queue = makeQueue();
        expect(queue.defaults).toEqual(DEFAULT_JOB_OPTIONS);
        expect(DEFAULT_JOB_OPTIONS).toEqual({
          attempts: 3,
          backoff: { type: 'exponential', delay: 1_000, maxDelay: 300_000, jitter: 0.25 },
          removeOnComplete: { count: 1_000 },
          removeOnFail: { count: 5_000 },
        });
        const job = yield* dispatched(queue);
        expect(job.options).toEqual(DEFAULT_JOB_OPTIONS);
        expect(job.state).toBe(JobState.WAITING);
        expect(job.priority).toBe(0);
        expect(job.processAt).toBeUndefined();
        expect(job.attemptsMade).toBe(0);
        expect(job.attemptsStarted).toBe(0);
        expect(job.stalledCount).toBe(0);
      }),
    ),
  );

  it.live(
    'overrides the library defaults with the queue defaults, field by field',
    onMemory(
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 7, removeOnFail: true });
        expect(queue.defaults).toEqual({ ...DEFAULT_JOB_OPTIONS, attempts: 7, removeOnFail: true });
        expect((yield* dispatched(queue)).options).toEqual({ ...DEFAULT_JOB_OPTIONS, attempts: 7, removeOnFail: true });
      }),
    ),
  );

  it.live(
    'overrides the queue defaults with dispatch options, field by field',
    onMemory(
      Effect.gen(function* () {
        const defaults = {
          attempts: 7,
          backoff: { type: 'exponential', delay: 500, maxDelay: 9_000, jitter: 0.5 },
          removeOnComplete: { count: 10, age: 60_000 },
          removeOnFail: false,
        } as const;
        const queue = makeQueue(defaults);
        expect((yield* dispatched(queue, { attempts: 1 })).options).toEqual({ ...defaults, attempts: 1 });
        expect((yield* dispatched(queue, { removeOnComplete: true })).options).toEqual({
          ...defaults,
          removeOnComplete: true,
        });
        expect((yield* dispatched(queue, { removeOnFail: { age: 1_000 } })).options).toEqual({
          ...defaults,
          removeOnFail: { age: 1_000 },
        });
        // A backoff replaces the default backoff whole; its maxDelay and jitter are not inherited.
        expect((yield* dispatched(queue, { backoff: { type: 'fixed', delay: 5 } })).options).toEqual({
          ...defaults,
          backoff: { type: 'fixed', delay: 5 },
        });
        expect((yield* dispatched(queue)).options).toEqual(defaults);
      }),
    ),
  );

  it.live(
    'falls back to the queue default for an option passed as undefined',
    onMemory(
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 7 });
        const job = yield* dispatched(queue, {
          attempts: undefined,
          backoff: undefined,
          removeOnComplete: undefined,
          removeOnFail: undefined,
          jobId: undefined,
          delay: undefined,
          priority: undefined,
        });
        expect(job.options).toEqual({ ...DEFAULT_JOB_OPTIONS, attempts: 7 });
        expect(job.state).toBe(JobState.WAITING);
        expect(job.priority).toBe(0);
      }),
    ),
  );

  it.live(
    "does not let one job's options leak into the next",
    onMemory(
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* dispatched(queue, { attempts: 9, priority: 4, delay: '1 minute', removeOnComplete: true });
        const job = yield* dispatched(queue);
        expect(job.options).toEqual(DEFAULT_JOB_OPTIONS);
        expect(job.priority).toBe(0);
        expect(job.state).toBe(JobState.WAITING);
      }),
    ),
  );

  it.live(
    'accepts the lowest and the highest priority',
    onMemory(
      Effect.gen(function* () {
        const queue = makeQueue();
        expect(MAX_PRIORITY).toBe(2 ** 21 - 1);
        expect((yield* dispatched(queue, { priority: 0 })).priority).toBe(0);
        expect((yield* dispatched(queue, { priority: 1 })).priority).toBe(1);
        expect((yield* dispatched(queue, { priority: MAX_PRIORITY })).priority).toBe(MAX_PRIORITY);
      }),
    ),
  );

  it.live(
    'reads a delay given as milliseconds, a duration string or a Duration',
    onMemory(
      Effect.gen(function* () {
        const queue = makeQueue();
        const delays: ReadonlyArray<Duration.Input> = [
          1_500,
          '1.5 seconds',
          '1500 millis',
          Duration.millis(1_500),
          Duration.seconds(1.5),
        ];
        for (const delay of delays) {
          const job = yield* dispatched(queue, { delay });
          expect(job.state).toBe(JobState.DELAYED);
          expect((job.processAt ?? 0) - job.createdAt).toBe(1_500);
        }
      }),
    ),
  );

  it.live(
    'stores a job with a zero delay as waiting, with or without a priority',
    onMemory(
      Effect.gen(function* () {
        const queue = makeQueue();
        for (const options of [
          { delay: 0 },
          { delay: '0 millis' },
          { delay: Duration.zero },
          { delay: 0, priority: 3 },
        ]) {
          const job = yield* dispatched(queue, options as DispatchOptions);
          expect(job.state).toBe(JobState.WAITING);
          expect(job.processAt).toBeUndefined();
        }
        expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, waiting: 4 });
      }),
    ),
  );

  it.live(
    'keeps the priority of a delayed job',
    onMemory(
      Effect.gen(function* () {
        const queue = makeQueue();
        const job = yield* dispatched(queue, { delay: '1 minute', priority: 9 });
        expect(job.state).toBe(JobState.DELAYED);
        expect(job.priority).toBe(9);
      }),
    ),
  );

  it.live(
    "applies each item's own options in a dispatchMany",
    onMemory(
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 4 });
        const results = yield* queue.dispatchMany([
          { payload: { n: 1 } },
          { payload: { n: 2 }, options: { jobId: 'second', attempts: 1, priority: 2 } },
          { payload: { n: 3 }, options: { delay: '1 minute', removeOnFail: true } },
        ]);
        expect(results.map((result) => result.isDuplicate)).toEqual([false, false, false]);
        expect(results[1]?.id).toBe('second');
        const jobs = yield* Effect.forEach(results, ({ id }) => Effect.map(queue.getJob(id), Option.getOrThrow));
        expect(jobs.map((job) => job.payload.n)).toEqual([1, 2, 3]);
        expect(jobs.map((job) => job.options.attempts)).toEqual([4, 1, 4]);
        expect(jobs.map((job) => job.priority)).toEqual([0, 2, 0]);
        expect(jobs.map((job) => job.state)).toEqual([JobState.WAITING, JobState.WAITING, JobState.DELAYED]);
        expect(jobs.map((job) => job.options.removeOnFail)).toEqual([{ count: 5_000 }, { count: 5_000 }, true]);
      }),
    ),
  );
});
