import { describe, expect, it } from '@effect/vitest';
import { DateTime, Effect, Option, Schema } from 'effect';
import { TestClock } from 'effect/testing';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import * as JobType from '../../src/job/job-type.definition.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { DispatchOptions } from '../../src/job/job.type.ts';
import { InvalidJobOptionsError } from '../../src/queue/invalid-job-options.error.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import { claimIds, finish } from '../support/backend-test.util.ts';
import { uniqueQueueName } from '../support/effect-test.util.ts';
import { NO_JOBS } from '../support/job-test.util.ts';

// What a queue adds to the operations of the store, which `test/backend/control.spec.ts` covers on every backend.

const HOUR = 3_600_000;

const makeQueue = () =>
  JobQueue.define({
    name: uniqueQueueName('operations'),
    payload: Schema.Struct({ at: Schema.Date }),
    defaults: { removeOnComplete: false, removeOnFail: false },
  });

const PAYLOAD = { at: new Date(0) };

/** The message that `effect` is refused with. */
const refusal = <A, R>(effect: Effect.Effect<A, unknown, R>) =>
  Effect.map(Effect.flip(effect), (error) => {
    expect(error).toBeInstanceOf(InvalidJobOptionsError);
    return (error as InvalidJobOptionsError).message;
  });

function test(title: string, body: Effect.Effect<void, unknown, MemoryBackendServices>) {
  it.effect(title, () => body.pipe(Effect.provide(MemoryBackend.layer)));
}

type MemoryBackendServices = Effect.Services<ReturnType<ReturnType<typeof makeQueue>['pause']>>;

describe('JobQueue operations', () => {
  test(
    'dispatch takes the time a job is due as a Date or a DateTime',
    Effect.gen(function* () {
      const queue = makeQueue();
      yield* TestClock.setTime(HOUR);
      yield* queue.dispatch(PAYLOAD, { jobId: 'date', at: new Date(3 * HOUR) });
      yield* queue.dispatch(PAYLOAD, { jobId: 'date-time', at: DateTime.makeUnsafe(2 * HOUR) });
      yield* queue.dispatch(PAYLOAD, { jobId: 'past', at: new Date(0) });
      const { jobs } = yield* queue.getJobs(JobState.DELAYED);
      expect(jobs.map((job) => [job.id, job.processAt])).toEqual([
        ['date-time', 2 * HOUR],
        ['date', 3 * HOUR],
      ]);
      expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, waiting: 1, delayed: 2 });
      yield* TestClock.setTime(2 * HOUR);
      expect(yield* claimIds(queue.name, 2)).toEqual(['date-time', 'past']);
    }),
  );

  test(
    'dispatch takes the order, for each job of a batch',
    Effect.gen(function* () {
      const queue = makeQueue();
      const job = (jobId: string, order?: DispatchOptions['order']) => ({
        payload: PAYLOAD,
        options: { jobId, order },
      });
      yield* queue.dispatchMany([job('a'), job('b', 'fifo'), job('c', 'lifo'), job('d', 'lifo')]);
      expect(yield* claimIds(queue.name, 4)).toEqual(['d', 'c', 'a', 'b']);
    }),
  );

  test(
    'a debounce with the first payload only moves the due time',
    Effect.gen(function* () {
      const queue = makeQueue();
      const deduplication = { id: 'k', mode: 'debounce', payload: 'first' } as const;
      const { id } = yield* queue.dispatch(PAYLOAD, { delay: '1 minute', deduplication });
      yield* queue.dispatch({ at: new Date(5) }, { delay: '1 hour', deduplication });
      const job = Option.getOrThrow(yield* queue.getJob(id));
      expect([job.payload, job.processAt]).toEqual([PAYLOAD, HOUR]);
      yield* queue.dispatch({ at: new Date(5) }, { delay: '1 hour', deduplication: { id: 'k', mode: 'debounce' } });
      expect(Option.getOrThrow(yield* queue.getJob(id)).payload).toEqual({ at: new Date(5) });
    }),
  );

  test(
    'dispatch refuses a time, an order or a debounce that makes no sense',
    Effect.gen(function* () {
      const queue = makeQueue();
      const refused = (options: unknown) => refusal(queue.dispatch(PAYLOAD, options as DispatchOptions));
      expect(yield* refused({ at: new Date(NaN) })).toContain('at must be a valid date');
      expect(yield* refused({ at: 12 })).toContain('at must be a valid date');
      expect(yield* refused({ at: new Date(5), delay: '1 second' })).toContain('not both');
      expect(yield* refused({ order: 'random' })).toContain("order must be 'fifo' or 'lifo'");
      expect(yield* refused({ deduplication: { id: 'k', mode: 'debounce', payload: 'both' } })).toContain(
        "deduplication.payload must be 'first' or 'last'",
      );
      expect(yield* queue.getCounts()).toEqual(NO_JOBS);
    }),
  );

  test(
    'updatePayload encodes the payload, and refuses one that the schema does not take',
    Effect.gen(function* () {
      const queue = makeQueue();
      const { id } = yield* queue.dispatch(PAYLOAD);
      expect(yield* queue.updatePayload(id, { at: new Date(9) })).toBe('changed');
      expect(Option.getOrThrow(yield* queue.getJob(id)).payload).toEqual({ at: new Date(9) });
      const error = yield* Effect.flip(queue.updatePayload(id, { at: 'soon' } as unknown as typeof PAYLOAD));
      expect(error).toBeInstanceOf(Schema.SchemaError);
      expect(yield* queue.updatePayload('missing', PAYLOAD)).toBe('not-found');

      const small = JobQueue.define({ name: queue.name, payload: Schema.String, maxPayloadBytes: 6 });
      expect(yield* small.updatePayload(id, 'four')).toBe('changed');
      expect(yield* refusal(small.updatePayload(id, 'fives'))).toContain('maxPayloadBytes is 6');
    }),
  );

  test(
    'the operations take durations, and hand on what the store answers',
    Effect.gen(function* () {
      const queue = makeQueue();
      yield* queue.dispatch(PAYLOAD, { jobId: 'a', delay: '1 hour' });
      yield* queue.dispatch(PAYLOAD, { jobId: 'b' });
      expect(yield* queue.changeDelay('a', '2 hours')).toBe('changed');
      expect(Option.getOrThrow(yield* queue.getJob('a')).processAt).toBe(2 * HOUR);
      expect(yield* queue.promote('a')).toBe('promoted');
      expect(yield* queue.changePriority('b', 3)).toBe('changed');
      yield* finish(queue.name, 'a', { isFailure: true });
      yield* finish(queue.name, 'b', {});
      yield* TestClock.adjust('1 hour');
      expect(yield* queue.clean({ state: JobState.COMPLETED, olderThan: '61 minutes' })).toBe(0);
      expect(yield* queue.clean({ state: JobState.COMPLETED, olderThan: '1 hour' })).toBe(1);
      expect(yield* queue.retryJobs({ state: JobState.FAILED })).toBe(1);
      expect(yield* queue.drain()).toBe(1);
      yield* queue.dispatch(PAYLOAD, { jobId: 'c', delay: '1 hour' });
      expect(yield* queue.promoteAll()).toBe(1);
      expect(yield* queue.removeMany(['c', 'd'])).toEqual(['removed', 'not-found']);
      expect(yield* queue.trimEvents(0)).toBeGreaterThan(0);
      expect(yield* queue.getCounts()).toEqual(NO_JOBS);
    }),
  );

  test(
    'the operations refuse options that make no sense, and change nothing',
    Effect.gen(function* () {
      const queue = makeQueue();
      const { id } = yield* queue.dispatch(PAYLOAD);
      expect(yield* refusal(queue.changeDelay(id, 'Infinity'))).toContain('delay must be');
      expect(yield* refusal(queue.changePriority(id, -1))).toContain('priority');
      expect(yield* refusal(queue.changePriority(id, 2 ** 21))).toContain('priority');
      const active = JobState.ACTIVE as never;
      const waiting = JobState.WAITING as const;
      expect(yield* refusal(queue.retryJobs({ state: waiting as never }))).toContain('state must be one of');
      expect(yield* refusal(queue.retryJobs({ state: JobState.FAILED, limit: -1 }))).toContain('limit must be');
      expect(yield* refusal(queue.clean({ state: active, olderThan: 0 }))).toContain('state must be one of');
      expect(yield* refusal(queue.clean({ state: waiting, olderThan: 'Infinity' }))).toContain('olderThan must be');
      expect(yield* refusal(queue.clean({ state: waiting, olderThan: 0, limit: 1.5 }))).toContain('limit must be');
      expect(yield* refusal(queue.trimEvents(-1))).toContain('count must be');
      expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, waiting: 1 });
    }),
  );
});

describe('JobQueueGroup operations', () => {
  const Resize = JobType.define({ name: 'resize', payload: Schema.Number });
  const Publish = JobType.define({ name: 'publish', payload: Schema.String });

  test(
    'updatePayload takes the type of the job, and the rest is as on a queue',
    Effect.gen(function* () {
      const group = JobQueue.group({ name: uniqueQueueName('operations'), jobs: [Resize, Publish] });
      yield* group.dispatch(Resize, 1, { jobId: 'a', at: new Date(HOUR) });
      yield* group.dispatch(Publish, 'x', { jobId: 'b', order: 'lifo' });
      expect(yield* group.updatePayload(Resize, 'a', 2)).toBe('changed');
      expect(Option.getOrThrow(yield* group.getJob('a'))).toMatchObject({ name: 'resize', payload: 2 });
      expect(yield* group.updatePayload(Publish, 'a', 'y')).toBe('changed');
      expect(Option.getOrThrow(yield* group.getJob('a'))).toMatchObject({ name: 'publish', payload: 'y' });
      expect(yield* group.promote('a')).toBe('promoted');
      expect(yield* group.drain()).toBe(2);
    }),
  );
});
