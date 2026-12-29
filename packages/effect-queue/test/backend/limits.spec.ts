import { describe, expect, it } from '@effect/vitest';
import { Effect, Fiber } from 'effect';
import type { Scope } from 'effect';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { ClaimResult, LockLostError, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import {
  claim,
  claimMany,
  complete,
  drain,
  expectClaimed,
  expectClaimedMany,
  expectLockLost,
  fail,
  getJobOrFail,
  LOCK_MS,
  newJob,
  release,
  timeWait,
} from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, NO_JOBS } from '../support/job-test.util.ts';
import { MEMORY_BACKENDS } from '../support/memory.util.ts';
import { REDIS_BACKENDS } from '../support/redis.util.ts';

/** Every way in which a claim ends. Each gives a job of the queue that is ACTIVE under the token `t`. */
const ENDINGS: Record<
  string,
  (queue: string, id: string) => Effect.Effect<unknown, QueueBackendError | LockLostError, QueueBackend>
> = {
  completing: (queue, id) => complete(queue, id, 't'),
  'completing and removing': (queue, id) => complete(queue, id, 't', true),
  failing: (queue, id) => fail(queue, id, 't'),
  releasing: (queue, id) => release(queue, id, 't'),
  'retrying later': (queue, id) =>
    Effect.flatMap(Effect.service(QueueBackend), (backend) =>
      backend.retry(queue, { id, token: 't', delayMs: 60_000, reason: 'boom', isAttempt: true }),
    ),
  cancelling: (queue, id) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      expect(yield* backend.cancel(queue, id, {})).toBe('requested');
      expect(yield* complete(queue, id, 't')).toBe(JobState.CANCELLED);
    }),
  'requeueing a stalled job': (queue, id) => sweepLapsed(queue, id, 1),
  'failing a stalled job': (queue, id) => sweepLapsed(queue, id, 0),
  'cancelling a stalled job': (queue, id) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* backend.cancel(queue, id, {});
      yield* sweepLapsed(queue, id, 1);
    }),
};

function sweepLapsed(queue: string, id: string, maxStalledCount: number) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    expect(yield* backend.extendLocks(queue, [{ id, token: 't' }], 1)).toEqual([]);
    yield* Effect.sleep('10 millis');
    const { cancelled, failed, requeued } = yield* backend.recoverStalled(queue, { maxStalledCount, intervalMs: 1 });
    expect([...cancelled, ...failed, ...requeued]).toEqual([id]);
  });
}

function expectRateLimited(result: ClaimResult): number {
  expect(result).toEqual({ _tag: 'RateLimited', retryInMs: expect.any(Number) as number, isQueueWide: true });
  return result._tag === 'RateLimited' ? result.retryInMs : 0;
}

const idsOf = (result: ClaimResult) => expectClaimedMany(result).map((job) => job.id);

const jobs = (count: number, prefix = 'job-') => Array.from({ length: count }, (_, i) => newJob(`${prefix}${i}`));

for (const [name, layer] of Object.entries(ALL_BACKENDS)) {
  describe(`limits on ${name}`, () => {
    function test(
      title: string,
      body: (queue: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
      timeout = 20_000,
    ) {
      it.live(title, () => runTest(layer, body(uniqueQueueName('limit'))), timeout);
    }

    test('stores the limits, replaces them as a whole, and drops them with the queue', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        expect(yield* backend.getLimits(queue)).toEqual({});
        const both = { concurrency: 3, rate: { max: 100, durationMs: 60_000 } };
        yield* backend.setLimits(queue, both);
        expect(yield* backend.getLimits(queue)).toEqual(both);
        yield* backend.setLimits(queue, { concurrency: 5 });
        expect(yield* backend.getLimits(queue)).toEqual({ concurrency: 5 });
        yield* backend.setLimits(queue, { rate: { max: 1, durationMs: 1 } });
        expect(yield* backend.getLimits(queue)).toEqual({ rate: { max: 1, durationMs: 1 } });
        yield* backend.setLimits(queue, {});
        expect(yield* backend.getLimits(queue)).toEqual({});

        yield* backend.setLimits(queue, both);
        yield* backend.rateLimit(queue, 60_000);
        yield* backend.obliterate(queue);
        expect(yield* backend.getLimits(queue)).toEqual({});
        expect(yield* backend.getRateLimitDelay(queue)).toBe(0);
        yield* backend.add(queue, jobs(5));
        expect(idsOf(yield* claimMany(queue, 't', 5))).toHaveLength(5);
      }));

    describe('concurrency', () => {
      test('lets no more jobs be active than it says, in batches and one by one', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.setLimits(queue, { concurrency: 3 });
          yield* backend.add(queue, jobs(6));
          expect(expectClaimed(yield* claim(queue, 'a')).id).toBe('job-0');
          expect(idsOf(yield* claimMany(queue, 'b', 10))).toEqual(['job-1', 'job-2']);
          expect(yield* claim(queue, 'c')).toEqual({ _tag: 'AtCapacity', nextDelayedInMs: undefined });
          yield* complete(queue, 'job-0', 'a');
          expect(idsOf(yield* claimMany(queue, 'c', 10))).toEqual(['job-3']);
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, active: 3, waiting: 2, completed: 1 });
        }));

      test('answers Paused on a paused queue, and Empty when there is no job', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.setLimits(queue, { concurrency: 1, rate: { max: 1, durationMs: 60_000 } });
          yield* backend.add(queue, jobs(1));
          expectClaimed(yield* claim(queue, 't'));
          expect(yield* claim(queue, 't2')).toEqual({ _tag: 'Empty', nextDelayedInMs: undefined });
          yield* backend.add(queue, [newJob('later', { delayMs: 60_000 })]);
          const empty = yield* claim(queue, 't2');
          expect(empty._tag === 'Empty' && empty.nextDelayedInMs).toBeGreaterThan(50_000);
          yield* backend.add(queue, [newJob('b')]);
          yield* backend.pause(queue);
          expect(yield* claim(queue, 't2')).toEqual({ _tag: 'Paused' });
        }));

      test('says when the next delayed job is due while the queue is full', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.setLimits(queue, { concurrency: 1 });
          yield* backend.add(queue, [newJob('a'), newJob('b'), newJob('c', { delayMs: 60_000 })]);
          expectClaimed(yield* claim(queue, 't'));
          const full = yield* claim(queue, 't2');
          expect(full._tag).toBe('AtCapacity');
          const nextInMs = full._tag === 'AtCapacity' ? (full.nextDelayedInMs ?? 0) : 0;
          expect(nextInMs).toBeGreaterThan(50_000);
          expect(nextInMs).toBeLessThanOrEqual(60_000);
        }));

      for (const [ending, end] of Object.entries(ENDINGS)) {
        test(`frees a slot and wakes a waiter by ${ending}`, (queue) =>
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            yield* backend.setLimits(queue, { concurrency: 1 });
            yield* backend.add(queue, [newJob('a'), newJob('b', { priority: 1 })]);
            expect(expectClaimed(yield* claim(queue, 't')).id).toBe('a');
            const waiter = yield* backend.waiter(queue);
            yield* drain(waiter);
            expect((yield* claim(queue, 't2'))._tag).toBe('AtCapacity');
            expect(yield* timeWait(waiter, 5_000, end(queue, 'a'))).toBeLessThan(2_000);
            expectClaimed(yield* claim(queue, 't3'));
            expect((yield* backend.getCounts(queue)).active).toBe(1);
          }));
      }

      test('wakes a waiter for a job that came due while the queue was full', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.setLimits(queue, { concurrency: 1 });
          yield* backend.add(queue, [newJob('a'), newJob('due', { delayMs: 100 })]);
          expectClaimed(yield* claim(queue, 't'));
          const waiter = yield* backend.waiter(queue);
          yield* drain(waiter);
          yield* Effect.sleep('150 millis');
          expect(yield* timeWait(waiter, 5_000, complete(queue, 'a', 't'))).toBeLessThan(2_000);
          expect(expectClaimed(yield* claim(queue, 't2')).id).toBe('due');
        }));

      test('keeps the slot of a crashed worker until the stalled sweep', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.setLimits(queue, { concurrency: 1 });
          yield* backend.add(queue, jobs(2));
          expectClaimed(yield* claim(queue, 't', 30));
          yield* Effect.sleep('60 millis');
          expect((yield* claim(queue, 't2'))._tag).toBe('AtCapacity');
          const swept = yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 1 });
          expect(swept.requeued).toEqual(['job-0']);
          expect(expectClaimed(yield* claim(queue, 't2')).id).toBe('job-0');
          expect((yield* claim(queue, 't3'))._tag).toBe('AtCapacity');
        }));

      test('can be raised, lowered and lifted while jobs run', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, jobs(9));
          expect(idsOf(yield* claimMany(queue, 'a', 4))).toHaveLength(4);
          yield* backend.setLimits(queue, { concurrency: 2 });
          expect((yield* backend.getCounts(queue)).active).toBe(4);
          expect((yield* claim(queue, 'b'))._tag).toBe('AtCapacity');
          yield* complete(queue, 'job-0', 'a');
          yield* complete(queue, 'job-1', 'a');
          expect((yield* claim(queue, 'b'))._tag).toBe('AtCapacity');
          yield* complete(queue, 'job-2', 'a');
          expect(idsOf(yield* claimMany(queue, 'b', 9))).toEqual(['job-4']);

          const waiter = yield* backend.waiter(queue);
          yield* drain(waiter);
          expect(yield* timeWait(waiter, 5_000, backend.setLimits(queue, { concurrency: 3 }))).toBeLessThan(2_000);
          expect(idsOf(yield* claimMany(queue, 'c', 9))).toEqual(['job-5']);
          yield* drain(waiter);
          expect(yield* timeWait(waiter, 5_000, backend.setLimits(queue, {}))).toBeLessThan(2_000);
          expect(idsOf(yield* claimMany(queue, 'd', 9))).toEqual(['job-6', 'job-7', 'job-8']);
        }));

      test('settles hundreds of jobs together with a claim that then finds their slots', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.setLimits(queue, { concurrency: 250 });
          yield* backend.add(queue, jobs(500));
          const claimed = idsOf(yield* claimMany(queue, 't', 1_000));
          expect(claimed).toHaveLength(250);
          const next: Array<string> = [];
          yield* Effect.all(
            [
              ...claimed.map((id) => complete(queue, id, 't')),
              // A slot may only be free a moment later on a store where each of these is a call of its own.
              claimMany(queue, 't2', 1_000).pipe(
                Effect.tap((result) =>
                  Effect.sync(() => next.push(...(result._tag === 'Claimed' ? result.jobs.map((job) => job.id) : []))),
                ),
                Effect.repeat({ until: () => next.length === 250 }),
                Effect.timeout('10 seconds'),
              ),
            ],
            { concurrency: 'unbounded' },
          );
          expect(new Set(next).size).toBe(250);
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, active: 250, completed: 250 });
        }));

      test('holds while many workers claim and settle at once', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const total = 300;
          yield* backend.setLimits(queue, { concurrency: 7 });
          yield* backend.add(queue, jobs(total));
          let done = 0;
          let peak = 0;
          const work = (worker: number) =>
            Effect.gen(function* () {
              for (let turn = 0; done < total; turn++) {
                const token = `${worker}/${turn}`;
                const result = yield* claimMany(queue, token, 1 + (worker % 4));
                if (result._tag === 'Claimed') {
                  yield* Effect.sleep('1 millis');
                  yield* Effect.forEach(result.jobs, ({ id }) => complete(queue, id, token), {
                    concurrency: 'unbounded',
                  });
                  done += result.jobs.length;
                } else {
                  yield* Effect.sleep('1 millis');
                }
              }
            });
          const sample = Effect.gen(function* () {
            while (done < total) {
              peak = Math.max(peak, (yield* backend.getCounts(queue)).active);
            }
          });
          yield* Effect.all([sample, ...Array.from({ length: 12 }, (_, i) => work(i))], { concurrency: 'unbounded' });
          expect(peak).toBeLessThanOrEqual(7);
          expect(peak).toBeGreaterThan(1);
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, completed: total });
        }));
    });

    describe('rate', () => {
      test('lets no more jobs start in a window than it says, on all workers together', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.setLimits(queue, { rate: { max: 3, durationMs: 400 } });
          yield* backend.add(queue, jobs(6));
          expect(yield* backend.getRateLimitDelay(queue)).toBe(0);
          expect(idsOf(yield* claimMany(queue, 'a', 2))).toEqual(['job-0', 'job-1']);
          expect(yield* backend.getRateLimitDelay(queue)).toBe(0);
          expect(idsOf(yield* claimMany(queue, 'b', 2))).toEqual(['job-2']);
          const retryInMs = expectRateLimited(yield* claim(queue, 'c'));
          expect(retryInMs).toBeGreaterThan(0);
          expect(retryInMs).toBeLessThanOrEqual(400);
          const delay = yield* backend.getRateLimitDelay(queue);
          expect(delay).toBeGreaterThan(0);
          expect(delay).toBeLessThanOrEqual(retryInMs);
          // An ended job does not give its place in the window back.
          yield* complete(queue, 'job-0', 'a');
          expectRateLimited(yield* claim(queue, 'c'));
          yield* Effect.sleep(`${retryInMs + 20} millis`);
          expect(yield* backend.getRateLimitDelay(queue)).toBe(0);
          expect(idsOf(yield* claimMany(queue, 'c', 9))).toEqual(['job-3', 'job-4', 'job-5']);
        }));

      test('applies a change to the window under way, and wakes a waiter', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const waiter = yield* backend.waiter(queue);
          yield* backend.setLimits(queue, { rate: { max: 2, durationMs: 3_600_000 } });
          yield* backend.add(queue, jobs(9));
          expect(idsOf(yield* claimMany(queue, 'a', 9))).toHaveLength(2);
          expect(expectRateLimited(yield* claim(queue, 'b'))).toBeGreaterThan(3_500_000);
          yield* drain(waiter);
          const raise = backend.setLimits(queue, { rate: { max: 3, durationMs: 3_600_000 } });
          expect(yield* timeWait(waiter, 5_000, raise)).toBeLessThan(2_000);
          expect(idsOf(yield* claimMany(queue, 'b', 9))).toEqual(['job-2']);
          yield* backend.setLimits(queue, { rate: { max: 1, durationMs: 3_600_000 } });
          expectRateLimited(yield* claim(queue, 'c'));
          // A shorter window that began as long ago is over.
          yield* Effect.sleep('30 millis');
          yield* backend.setLimits(queue, { rate: { max: 1, durationMs: 20 } });
          expect(idsOf(yield* claimMany(queue, 'c', 9))).toEqual(['job-3']);
        }));

      test('forgets the window once the rate is lifted', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const rate = { max: 1, durationMs: 3_600_000 };
          yield* backend.setLimits(queue, { rate });
          yield* backend.add(queue, jobs(3));
          expectClaimed(yield* claim(queue, 'a'));
          yield* backend.setLimits(queue, { concurrency: 2 });
          expect(yield* backend.getRateLimitDelay(queue)).toBe(0);
          yield* backend.setLimits(queue, { rate });
          expectClaimed(yield* claim(queue, 'b'));
          expectRateLimited(yield* claim(queue, 'c'));
        }));

      test('holds next to a limiter and a concurrency, and a refused claim uses up none of them', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const limiter = { max: 4, durationMs: 3_600_000 };
          const limited = (token: string) => backend.claim(queue, { token, lockMs: LOCK_MS, limiter, count: 9 });
          yield* backend.add(queue, jobs(20));
          yield* backend.setLimits(queue, { concurrency: 1, rate: { max: 2, durationMs: 3_600_000 } });
          expect(idsOf(yield* limited('a'))).toEqual(['job-0']);
          for (let i = 0; i < 5; i++) {
            expect((yield* limited('b'))._tag).toBe('AtCapacity');
          }
          yield* complete(queue, 'job-0', 'a');
          expect(idsOf(yield* limited('b'))).toEqual(['job-1']);
          for (let i = 0; i < 5; i++) {
            expectRateLimited(yield* limited('c'));
          }
          // Two of the limiter's four are left, and the rate has room for more.
          yield* backend.setLimits(queue, { rate: { max: 10, durationMs: 3_600_000 } });
          expect(idsOf(yield* limited('c'))).toEqual(['job-2', 'job-3']);
          const refused = yield* limited('d');
          expect(refused._tag).toBe('RateLimited');
          expect(refused).not.toHaveProperty('isQueueWide');
          // The rate has counted four, not what the limiter refused.
          expect(idsOf(yield* claimMany(queue, 'd', 20))).toHaveLength(6);
        }));
    });

    describe('stopping claims for a time', () => {
      test('gives out no job until it is over, with and without other limits', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, jobs(4));
          yield* backend.rateLimit(queue, 300);
          const retryInMs = expectRateLimited(yield* claim(queue, 'a'));
          expect(retryInMs).toBeGreaterThan(0);
          expect(retryInMs).toBeLessThanOrEqual(300);
          expect(yield* backend.getLimits(queue)).toEqual({});
          yield* Effect.sleep(`${retryInMs + 20} millis`);
          expect(yield* backend.getRateLimitDelay(queue)).toBe(0);
          expectClaimed(yield* claim(queue, 'a'));

          yield* backend.setLimits(queue, { concurrency: 9 });
          yield* backend.rateLimit(queue, 200);
          expectRateLimited(yield* claim(queue, 'b'));
          // Other limits do not end it.
          yield* backend.setLimits(queue, { concurrency: 10 });
          yield* backend.setLimits(queue, {});
          expectRateLimited(yield* claim(queue, 'b'));
          yield* Effect.sleep('220 millis');
          expect(idsOf(yield* claimMany(queue, 'b', 9))).toHaveLength(3);
        }));

      test('is made longer by another stop, never shorter', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.rateLimit(queue, 60_000);
          yield* backend.rateLimit(queue, 1_000);
          expect(yield* backend.getRateLimitDelay(queue)).toBeGreaterThan(50_000);
          yield* backend.rateLimit(queue, 120_000);
          const delay = yield* backend.getRateLimitDelay(queue);
          expect(delay).toBeGreaterThan(110_000);
          expect(delay).toBeLessThanOrEqual(120_000);
        }));

      test('ends when it is cleared, with the window of the rate, which wakes a waiter', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const rate = { max: 1, durationMs: 3_600_000 };
          yield* backend.setLimits(queue, { rate });
          yield* backend.add(queue, jobs(4));
          expectClaimed(yield* claim(queue, 'a'));
          yield* backend.rateLimit(queue, 7_200_000);
          expect(yield* backend.getRateLimitDelay(queue)).toBeGreaterThan(rate.durationMs);
          const waiter = yield* backend.waiter(queue);
          yield* drain(waiter);
          expect(yield* timeWait(waiter, 5_000, backend.clearRateLimit(queue))).toBeLessThan(2_000);
          expect(yield* backend.getRateLimitDelay(queue)).toBe(0);
          expect(idsOf(yield* claimMany(queue, 'b', 9))).toEqual(['job-1']);
          expectRateLimited(yield* claim(queue, 'c'));
          expect(yield* backend.getLimits(queue)).toEqual({ rate });
        }));

      test('comes with a release, and holds for a claim that is sent together with it', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, jobs(3));
          expectClaimed(yield* claim(queue, 't'));
          const options = { id: 'job-0', token: 't', delayMs: 0, reason: 'slow down', isAttempt: false };
          yield* backend.retry(queue, { ...options, rateLimitMs: 60_000.5 });
          expectRateLimited(yield* claim(queue, 'a'));
          expect(yield* getJobOrFail(queue, 'job-0')).toMatchObject({
            state: JobState.WAITING,
            attemptsMade: 0,
            attemptsStarted: 1,
            failedReason: 'slow down',
          });

          yield* backend.clearRateLimit(queue);
          expect(expectClaimed(yield* claim(queue, 't')).id).toBe('job-0');
          yield* expectLockLost(backend.retry(queue, { ...options, token: 'wrong', rateLimitMs: 60_000 }));
          expect(yield* backend.getRateLimitDelay(queue)).toBe(0);
        }));

      test('also comes with a release of a job that is to be cancelled', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, jobs(2));
          expectClaimed(yield* claim(queue, 't'));
          yield* backend.cancel(queue, 'job-0', {});
          const released = yield* backend.retry(queue, {
            id: 'job-0',
            token: 't',
            delayMs: 0,
            reason: undefined,
            isAttempt: false,
            rateLimitMs: 60_000,
          });
          expect(released).toBe(JobState.CANCELLED);
          expectRateLimited(yield* claim(queue, 'a'));
        }));
    });
  });
}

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
