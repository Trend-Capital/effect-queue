import { describe, expect, it } from '@effect/vitest';
import { Duration, Effect, Schema } from 'effect';
import type { Scope } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import * as JobType from '../../src/job/job-type.definition.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import { InvalidLimitsError } from '../../src/queue/limits.queue.ts';
import type { LimitMethods, QueueLimits } from '../../src/queue/limits.queue.ts';
import { claimMany, expectClaimedMany } from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS } from '../support/job-test.util.ts';

const makeQueue = () => JobQueue.define({ name: uniqueQueueName('limits'), payload: Schema.Finite });
const Count = JobType.define({ name: 'count', payload: Schema.Finite });
const makeGroup = () => JobQueue.group({ name: uniqueQueueName('limits'), jobs: [Count] });

const KINDS: Record<string, () => LimitMethods & { readonly name: string }> = {
  'JobQueue.define': makeQueue,
  'JobQueue.group': makeGroup,
};

for (const [backendName, layer] of Object.entries(ALL_BACKENDS)) {
  describe(`the limit methods of a queue on ${backendName}`, () => {
    it.live.each(Object.entries(KINDS))('set, read and lift limits with %s', ([, make]) =>
      runTest(
        layer,
        Effect.gen(function* () {
          const queue = make();
          expect(yield* queue.getLimits()).toEqual({});
          yield* queue.setLimits({ concurrency: 3, rate: { max: 10, duration: '1 second' } });
          expect(yield* queue.getLimits()).toEqual({ concurrency: 3, rate: { max: 10, duration: 1_000 } });
          yield* queue.setLimits({ rate: { max: 1, duration: Duration.minutes(1) } });
          expect(yield* queue.getLimits()).toEqual({ rate: { max: 1, duration: 60_000 } });
          yield* queue.setLimits({ concurrency: undefined, rate: undefined });
          expect(yield* queue.getLimits()).toEqual({});

          expect(yield* queue.getRateLimitDelay()).toBe(0);
          yield* queue.rateLimit('1 minute');
          const delay = yield* queue.getRateLimitDelay();
          expect(delay).toBeGreaterThan(50_000);
          expect(delay).toBeLessThanOrEqual(60_000);
          yield* queue.clearRateLimit();
          expect(yield* queue.getRateLimitDelay()).toBe(0);
        }),
      ),
    );

    it.live('apply to the jobs dispatched to it, up to the longest duration there is', () =>
      runTest(
        layer,
        Effect.gen(function* () {
          const queue = makeQueue();
          yield* queue.setLimits({
            concurrency: Number.MAX_SAFE_INTEGER,
            rate: { max: 2, duration: Duration.days(36_500) },
          });
          yield* queue.dispatchMany([1, 2, 3].map((payload) => ({ payload })));
          expect(expectClaimedMany(yield* claimMany(queue.name, 't', 3))).toHaveLength(2);
          yield* queue.rateLimit(Duration.days(36_500));
          expect(yield* queue.getRateLimitDelay()).toBeGreaterThan(Duration.toMillis(Duration.days(36_499)));
          yield* queue.clearRateLimit();
          expect(expectClaimedMany(yield* claimMany(queue.name, 't', 3))).toHaveLength(1);
        }),
      ),
    );
  });
}

describe('the limits a queue rejects', () => {
  const rate = (max: number, duration: Duration.Input): QueueLimits => ({ rate: { max, duration } });
  const REJECTED: ReadonlyArray<readonly [string, QueueLimits]> = [
    ['concurrency', { concurrency: 0 }],
    ['concurrency', { concurrency: 1.5 }],
    ['concurrency', { concurrency: Number.NaN }],
    ['concurrency', { concurrency: Infinity }],
    ['rate.max', rate(0, 1_000)],
    ['rate.max', rate(0.5, 1_000)],
    ['rate.duration', rate(1, 0)],
    ['rate.duration', rate(1, -1)],
    ['rate.duration', rate(1, Infinity)],
    ['rate.duration', rate(1, Duration.days(36_501))],
    ['rate.duration', rate(1, 'soon' as never)],
  ];

  function onMemory(body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
    return runTest(MemoryBackend.layer, body);
  }

  it.live.each(REJECTED)('a wrong %s: %o', ([name, limits]) =>
    onMemory(
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* queue.setLimits({ concurrency: 7 });
        const error = yield* Effect.flip(queue.setLimits(limits));
        expect(error).toBeInstanceOf(InvalidLimitsError);
        expect(error.message).toContain(name);
        expect(yield* queue.getLimits()).toEqual({ concurrency: 7 });
      }),
    ),
  );

  it.live.each([0, Infinity, 'soon' as never])('a stop of %s', (duration) =>
    onMemory(
      Effect.gen(function* () {
        const queue = makeQueue();
        expect(yield* Effect.flip(queue.rateLimit(duration))).toBeInstanceOf(InvalidLimitsError);
        expect(yield* queue.getRateLimitDelay()).toBe(0);
      }),
    ),
  );
});
