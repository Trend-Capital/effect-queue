import { describe, expect, it } from '@effect/vitest';
import { Effect, Option, Schema } from 'effect';
import type { Scope } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import * as JobFlow from '../../src/flow/job-flow.definition.ts';
import * as JobType from '../../src/job/job-type.definition.ts';
import { JobState } from '../../src/job/job.type.ts';
import { InvalidJobOptionsError } from '../../src/queue/invalid-job-options.error.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import { InvalidLimitsError } from '../../src/queue/limits.queue.ts';
import * as JobScheduler from '../../src/scheduler/job.scheduler.ts';
import { claimMany, expectClaimedMany } from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS } from '../support/job-test.util.ts';

const Order = Schema.Struct({ tenant: Schema.optionalKey(Schema.String), n: Schema.Finite });

const makeQueue = () =>
  JobQueue.define({ name: uniqueQueueName('lanes'), payload: Order, lane: ({ tenant }) => tenant });

const Ship = JobType.define({ name: 'ship', payload: Order, lane: ({ tenant }) => tenant });
const Mail = JobType.define({ name: 'mail', payload: Order });
const makeGroup = () => JobQueue.group({ name: uniqueQueueName('lanes'), jobs: [Ship, Mail] });

const laneOf = (queue: { readonly getJob: ReturnType<typeof makeQueue>['getJob'] }, id: string) =>
  Effect.map(queue.getJob(id), (job) => Option.getOrThrow(job).options.lane);

function test(title: string, body: () => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
  it.live(title, () => runTest(MemoryBackend.layer, Effect.suspend(body)));
}

describe('the lane of a dispatch', () => {
  test('is what the definition makes of its payload, unless its options name one', () =>
    Effect.gen(function* () {
      const queue = makeQueue();
      const [own, named, none] = yield* queue.dispatchMany([
        { payload: { tenant: 'acme', n: 1 } },
        { payload: { tenant: 'acme', n: 2 }, options: { lane: 'vip' } },
        { payload: { n: 3 } },
      ]);
      expect(yield* laneOf(queue, own?.id ?? '')).toBe('acme');
      expect(yield* laneOf(queue, named?.id ?? '')).toBe('vip');
      expect(yield* laneOf(queue, none?.id ?? '')).toBeUndefined();
    }));

  test('is given by the job type in a group, and by a producer of one', () =>
    Effect.gen(function* () {
      const group = makeGroup();
      yield* group.dispatch(Ship, { tenant: 'acme', n: 1 });
      yield* group.producer(Ship).dispatch({ tenant: 'acme', n: 2 });
      yield* group.dispatch(Mail, { tenant: 'acme', n: 3 });
      yield* group.dispatch(Mail, { n: 4 }, { lane: 'acme' });
      expect(yield* group.getLane('acme')).toMatchObject({ waiting: 3 });
      expect((yield* group.getCounts()).waiting).toBe(4);
    }));

  test('goes for the jobs of schedules and flows as well', () =>
    Effect.gen(function* () {
      const queue = makeQueue();
      yield* JobScheduler.upsert(queue, { id: 'own', every: '1 hour', payload: { tenant: 'acme', n: 1 } });
      yield* JobScheduler.upsert(queue, {
        id: 'named',
        every: '1 hour',
        payload: { tenant: 'acme', n: 1 },
        options: { lane: 'vip' },
      });
      yield* JobScheduler.trigger(queue, 'own');
      yield* JobScheduler.trigger(queue, 'named');
      yield* JobFlow.dispatch(JobFlow.job(queue, { tenant: 'acme', n: 2 }, { options: { lane: 'flow' } }));
      expect((yield* queue.listLanes()).lanes.map(({ lane, waiting }) => [lane, waiting])).toEqual([
        ['acme', 1],
        ['flow', 1],
        ['vip', 1],
      ]);
    }));

  const REJECTED = { 'an empty name': '', 'one of 513 characters': 'x'.repeat(513), 'half a character': 'a\uD800' };
  it.live.each(Object.entries(REJECTED))('is rejected with %s', ([, lane]) =>
    runTest(
      MemoryBackend.layer,
      Effect.gen(function* () {
        const queue = makeQueue();
        const failures = yield* Effect.all([
          Effect.flip(queue.dispatch({ n: 1 }, { lane })),
          Effect.flip(queue.dispatch({ tenant: lane, n: 1 })),
        ]);
        for (const failure of failures) {
          expect(failure).toBeInstanceOf(InvalidJobOptionsError);
          expect(String(failure)).toContain('lane');
        }
        const scopes = yield* Effect.all([
          Effect.flip(queue.pause({ lane })),
          Effect.flip(queue.resume({ lane })),
          Effect.flip(queue.setLimits({ concurrency: 1 }, { lane })),
          Effect.flip(queue.rateLimit('1 second', { lane })),
          Effect.flip(queue.clearRateLimit({ lane })),
        ]);
        for (const failure of scopes) {
          expect(failure).toBeInstanceOf(InvalidLimitsError);
        }
        expect((yield* queue.getCounts()).waiting).toBe(0);
      }),
    ),
  );
});

const KINDS = { 'JobQueue.define': makeQueue, 'JobQueue.group': makeGroup };

for (const [backendName, layer] of Object.entries(ALL_BACKENDS)) {
  describe.each(Object.entries(KINDS))(`the lanes of a queue of %s on ${backendName}`, (_, make) => {
    const dispatch = (queue: ReturnType<typeof make>, lanes: ReadonlyArray<string>) =>
      Effect.forEach(lanes, (lane, n) =>
        'jobs' in queue ? queue.dispatch(Mail, { n }, { lane }) : queue.dispatch({ n }, { lane }),
      );
    const claimedLanes = (queue: string, count: number) =>
      Effect.map(claimMany(queue, 't', count), (result) =>
        expectClaimedMany(result).map(({ options }) => options.lane),
      );

    it.live('are listed a page at a time, and read one by one', () =>
      runTest(
        layer,
        Effect.gen(function* () {
          const queue = make();
          yield* dispatch(queue, ['c', 'a', 'b', 'a', 'd']);
          const first = yield* queue.listLanes({ limit: 2 });
          expect(first).toMatchObject({ lanes: [{ lane: 'a', waiting: 2 }, { lane: 'b' }], next: 'b' });
          const second = yield* queue.listLanes({ limit: 2, after: first.next });
          expect(second).toMatchObject({ lanes: [{ lane: 'c' }, { lane: 'd' }], next: undefined });
          expect((yield* queue.listLanes()).lanes).toHaveLength(4);
          expect(yield* queue.getLane('nobody')).toEqual({
            lane: 'nobody',
            waiting: 0,
            active: 0,
            isPaused: false,
            limits: undefined,
            rateLimitDelay: 0,
          });
        }),
      ),
    );

    it.live('have limits of the queue, or their own, and can be stopped and paused one by one', () =>
      runTest(
        layer,
        Effect.gen(function* () {
          const queue = make();
          const perLane = { concurrency: 1, rate: { max: 5, duration: '1 hour' } } as const;
          yield* queue.setLimits({ concurrency: 50, perLane });
          expect(yield* queue.getLimits()).toEqual({
            concurrency: 50,
            perLane: { concurrency: 1, rate: { max: 5, duration: 3_600_000 } },
          });
          yield* queue.setLimits({ concurrency: 2 }, { lane: 'vip' });
          expect((yield* queue.getLane('vip')).limits).toEqual({ concurrency: 2 });
          yield* dispatch(queue, ['a', 'vip', 'b', 'c', 'a', 'vip', 'b', 'vip', 'c']);
          yield* queue.pause({ lane: 'b' });
          yield* queue.rateLimit('1 minute', { lane: 'c' });
          expect(yield* claimedLanes(queue.name, 9)).toEqual(['a', 'vip', 'vip']);
          expect(yield* queue.getLane('b')).toMatchObject({ isPaused: true, waiting: 2 });
          expect((yield* queue.getLane('c')).rateLimitDelay).toBeGreaterThan(50_000);
          expect(yield* queue.isPaused()).toBe(false);
          expect(yield* queue.getRateLimitDelay()).toBe(0);

          yield* queue.resume({ lane: 'b' });
          yield* queue.clearRateLimit({ lane: 'c' });
          yield* queue.setLimits(undefined, { lane: 'vip' });
          expect((yield* queue.getLane('vip')).limits).toBeUndefined();
          expect(yield* claimedLanes(queue.name, 9)).toEqual(['b', 'c']);
          yield* queue.setLimits({});
          expect(yield* queue.getLimits()).toEqual({});
          expect((yield* claimedLanes(queue.name, 9)).toSorted()).toEqual(['a', 'b', 'c', 'vip']);
          expect((yield* queue.getCounts())[JobState.ACTIVE]).toBe(9);
        }),
      ),
    );
  });
}
