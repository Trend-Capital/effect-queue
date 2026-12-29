import { describe, expect, it } from '@effect/vitest';
import { Effect, Fiber } from 'effect';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { ClaimResult, LockLostError, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import {
  claim,
  claimMany,
  complete,
  drain,
  expectClaimed,
  expectClaimedMany,
  LOCK_MS,
  newJob,
  timeWait,
} from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { MEMORY_BACKENDS } from '../support/memory.util.ts';
import { REDIS_BACKENDS } from '../support/redis.util.ts';

function expectRateLimited(result: ClaimResult): number {
  expect(result).toEqual({ _tag: 'RateLimited', retryInMs: expect.any(Number) as number, isQueueWide: true });
  return result._tag === 'RateLimited' ? result.retryInMs : 0;
}

const idsOf = (result: ClaimResult) => expectClaimedMany(result).map((job) => job.id);

const jobs = (count: number, prefix = 'job-') => Array.from({ length: count }, (_, i) => newJob(`${prefix}${i}`));

for (const [name, layer] of Object.entries(REDIS_BACKENDS)) {
  describe(`limits in one script on ${name}`, () => {
    /** Settles jobs under `t` and claims in the same turn, so that the claim goes along with the settlements. */
    function settleWithClaim(
      queue: string,
      settlements: ReadonlyArray<Effect.Effect<unknown, QueueBackendError | LockLostError, QueueBackend>>,
    ) {
      return Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const all = yield* Effect.forkChild(Effect.all(settlements, { concurrency: 'unbounded' }), {
          startImmediately: true,
        });
        const result = yield* backend.claim(queue, { token: 'next', lockMs: LOCK_MS, count: 1_000 });
        yield* Fiber.join(all);
        return result;
      });
    }

    for (const count of [1, 100, 350]) {
      it.live(`stops the claim that travels with the last of ${count} settlements`, () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const queue = uniqueQueueName('limit');
            const backend = yield* QueueBackend;
            yield* backend.add(queue, jobs(count * 2));
            const claimed = idsOf(yield* claimMany(queue, 't', count));
            const [first = '', ...rest] = claimed;
            const stop = backend.retry(queue, {
              id: first,
              token: 't',
              delayMs: 0,
              reason: undefined,
              isAttempt: false,
              rateLimitMs: 60_000,
            });
            expectRateLimited(yield* settleWithClaim(queue, [stop, ...rest.map((id) => complete(queue, id, 't'))]));
          }),
        ),
      );
    }

    it.live('gives a claim the slots that the settlements it travels with have freed', () =>
      runTest(
        layer,
        Effect.gen(function* () {
          const queue = uniqueQueueName('limit');
          const backend = yield* QueueBackend;
          yield* backend.setLimits(queue, { concurrency: 40 });
          yield* backend.add(queue, jobs(100));
          const claimed = idsOf(yield* claimMany(queue, 't', 100));
          const next = yield* settleWithClaim(
            queue,
            claimed.slice(0, 30).map((id) => complete(queue, id, 't')),
          );
          expect(idsOf(next)).toHaveLength(30);
        }),
      ),
    );

    it.live('leaves no wake-up behind for the jobs of a full queue', () =>
      runTest(
        layer,
        Effect.gen(function* () {
          const queue = uniqueQueueName('limit');
          const backend = yield* QueueBackend;
          yield* backend.setLimits(queue, { concurrency: 1 });
          yield* backend.add(queue, jobs(2));
          const waiter = yield* backend.waiter(queue);
          yield* drain(waiter);
          expect(yield* timeWait(waiter, 400, Effect.asVoid(claim(queue, 't')))).toBeGreaterThan(350);
          expect((yield* backend.getCounts(queue)).active).toBe(1);
          expect(yield* timeWait(waiter, 400, backend.add(queue, jobs(3, 'more-')))).toBeGreaterThan(350);
        }),
      ),
    );
  });
}

for (const [name, layer] of Object.entries({ ...MEMORY_BACKENDS, ...REDIS_BACKENDS })) {
  // Postgres wakes every waiter each time.
  describe(`the one wake-up of ${name}`, () => {
    for (const ending of ['completing', 'the stalled sweep'] as const) {
      it.live(`comes for a delayed job that was added to a full queue, once ${ending} frees a slot`, () =>
        runTest(
          layer,
          Effect.gen(function* () {
            const queue = uniqueQueueName('limit');
            const backend = yield* QueueBackend;
            yield* backend.setLimits(queue, { concurrency: 1 });
            yield* backend.add(queue, [newJob('a')]);
            const waiter = yield* backend.waiter(queue);
            yield* drain(waiter);
            yield* backend.claim(queue, { token: 't', lockMs: ending === 'completing' ? LOCK_MS : 1 });
            expect(
              yield* timeWait(waiter, 300, backend.add(queue, [newJob('b', { delayMs: 60_000 })])),
            ).toBeGreaterThan(250);
            const end =
              ending === 'completing'
                ? complete(queue, 'a', 't')
                : backend.recoverStalled(queue, { maxStalledCount: 0, intervalMs: 1 });
            expect(yield* timeWait(waiter, 5_000, end)).toBeLessThan(2_000);
          }),
        ),
      );
    }

    it.live('is passed on by a claim whose limiter refuses the job it is for', () =>
      runTest(
        layer,
        Effect.gen(function* () {
          const queue = uniqueQueueName('limit');
          const backend = yield* QueueBackend;
          const limited = { token: 't', lockMs: LOCK_MS, limiter: { max: 1, durationMs: 3_600_000 } };
          const waiter = yield* backend.waiter(queue);
          yield* backend.add(queue, jobs(1));
          expectClaimed(yield* backend.claim(queue, limited));
          yield* backend.add(queue, [newJob('b')]);
          yield* drain(waiter);
          const refused = backend
            .claim(queue, limited)
            .pipe(Effect.map((result) => expect(result).toMatchObject({ _tag: 'RateLimited' })));
          expect(yield* timeWait(waiter, 5_000, refused)).toBeLessThan(2_000);
        }),
      ),
    );
  });
}
