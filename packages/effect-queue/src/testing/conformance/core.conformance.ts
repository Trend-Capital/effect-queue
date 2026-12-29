import { Duration, Effect, Exit, Fiber, Option, Stream } from 'effect';
import type { Scope } from 'effect';
import { LockLostError, QueueBackend } from '../../backend/queue-backend.service.ts';
import type { QueueBackendError, StateCheck } from '../../backend/queue-backend.service.ts';
import { JobState, QueueEventType } from '../../job/job.type.ts';
import type { Retention } from '../../job/job.type.ts';
import {
  OPTIONS,
  LOCK_MS,
  newJob,
  expectClaimedMany,
  expectClaimed,
  claim,
  getJobOrFail,
  MAX_PRIORITY,
  claimMany,
  claimIds,
  complete,
  fail,
  release,
  finish,
  idsIn,
  expectLockLost,
  expectEverySettlementRejected,
  compareEventIds,
  collectEvents,
  summarize,
  drain,
  eventually,
  timeWait,
  NO_JOBS,
} from './step.util.ts';
import { expect, uniqueQueueName } from './suite.util.ts';
import type { Suite } from './suite.util.ts';

export function coreConformance({ describe, it, name }: Suite): void {
  function test(
    title: string,
    body: (queue: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
    timeout = 10_000,
  ) {
    it(title, body(uniqueQueueName('core')), timeout);
  }

  describe(`${name} backend`, () => {
    describe('add', () => {
      test('stores a waiting job', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const [result] = yield* backend.add(queue, [newJob('a')]);
          expect(result).toEqual({ id: 'a', isDuplicate: false });

          const job = yield* getJobOrFail(queue, 'a');
          expect(job.state).toBe(JobState.WAITING);
          expect(job.data).toBe(JSON.stringify({ id: 'a' }));
          expect(job.options).toEqual(OPTIONS);
          expect(job.attemptsMade).toBe(0);
          expect(job.attemptsStarted).toBe(0);
          expect(job.createdAt).toBeGreaterThan(0);
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, waiting: 1 });
        }));

      test('ignores a duplicate id and keeps the original job', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          const results = yield* backend.add(queue, [newJob('a', { data: '"other"' }), newJob('b')]);
          expect(results).toEqual([
            { id: 'a', isDuplicate: true },
            { id: 'b', isDuplicate: false },
          ]);
          expect((yield* getJobOrFail(queue, 'a')).data).toBe(JSON.stringify({ id: 'a' }));
        }));

      test('stores a payload with non-ASCII and escaped characters unchanged', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const data = JSON.stringify({ text: 'naïve 😀 "quoted" \\ \n \ud800' });
          yield* backend.add(queue, [newJob('a', { data })]);
          expect((yield* getJobOrFail(queue, 'a')).data).toBe(data);
        }));

      test('stores a delayed job as delayed', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a', { delayMs: 60_000 })]);
          const job = yield* getJobOrFail(queue, 'a');
          expect(job.state).toBe(JobState.DELAYED);
          expect(job.processAt).toBeGreaterThan(job.createdAt);
        }));
    });

    describe('time', () => {
      test('reads the store clock in epoch milliseconds', () =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const first = yield* backend.time('unused');
          const second = yield* backend.time('unused');
          expect(Number.isSafeInteger(first)).toBe(true);
          expect(Math.abs(first - Date.now())).toBeLessThan(60_000);
          expect(second).toBeGreaterThanOrEqual(first);
        }));
    });

    describe('trace context', () => {
      test('stores the trace context and returns it on every read', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const traceContext = '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01';
          yield* backend.add(queue, [newJob('traced', { traceContext }), newJob('untraced')]);

          expect((yield* getJobOrFail(queue, 'traced')).traceContext).toBe(traceContext);
          expect((yield* getJobOrFail(queue, 'untraced')).traceContext).toBeUndefined();
          const claimed = expectClaimed(yield* claim(queue, 'token'));
          expect(claimed.traceContext).toBe(traceContext);
        }));
    });

    describe('claim', () => {
      test('returns Empty when nothing is ready', (queue) =>
        Effect.gen(function* () {
          expect(yield* claim(queue, 't1')).toEqual({ _tag: 'Empty', nextDelayedInMs: undefined });
        }));

      test('claims by priority, then in insertion order', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [
            newJob('low', { priority: 5 }),
            newJob('first'),
            newJob('second'),
            newJob('mid', { priority: 1 }),
          ]);
          const order: Array<string> = [];
          for (let i = 0; i < 4; i++) {
            order.push(expectClaimed(yield* claim(queue, `t${i}`)).id);
          }
          expect(order).toEqual(['first', 'second', 'mid', 'low']);
        }));

      test('locks the claimed job and counts the started attempt', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          const job = expectClaimed(yield* claim(queue, 't1'));
          expect(job.state).toBe(JobState.ACTIVE);
          expect(job.attemptsStarted).toBe(1);
          expect(job.processedAt).toBeGreaterThan(0);
          expect((yield* getJobOrFail(queue, 'a')).state).toBe(JobState.ACTIVE);
          expect(yield* claim(queue, 't2')).toEqual({ _tag: 'Empty', nextDelayedInMs: undefined });
        }));

      test('reports when the next delayed job is due', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a', { delayMs: 60_000 })]);
          const result = yield* claim(queue, 't1');
          expect(result._tag).toBe('Empty');
          const nextDelayedInMs = result._tag === 'Empty' ? result.nextDelayedInMs : undefined;
          expect(nextDelayedInMs).toBeGreaterThan(55_000);
          expect(nextDelayedInMs).toBeLessThanOrEqual(60_000);
        }));

      test('promotes a delayed job once it is due', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a', { delayMs: 100 })]);
          expect((yield* claim(queue, 't1'))._tag).toBe('Empty');
          yield* Effect.sleep('150 millis');
          expect(expectClaimed(yield* claim(queue, 't1')).id).toBe('a');
        }));

      test('respects the rate limiter across claims', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a'), newJob('b'), newJob('c')]);
          const limiter = { max: 2, durationMs: 1_000 };
          expectClaimed(yield* backend.claim(queue, { token: 't1', lockMs: LOCK_MS, limiter }));
          expectClaimed(yield* backend.claim(queue, { token: 't2', lockMs: LOCK_MS, limiter }));
          const limited = yield* backend.claim(queue, { token: 't3', lockMs: LOCK_MS, limiter });
          expect(limited._tag).toBe('RateLimited');
          expect(limited._tag === 'RateLimited' ? limited.retryInMs : 0).toBeGreaterThan(0);
          expect((yield* getJobOrFail(queue, 'c')).state).toBe(JobState.WAITING);
        }));

      test('claims up to count jobs at once, in claim order, under the one token', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [
            newJob('low', { priority: 5 }),
            newJob('first'),
            newJob('second'),
            newJob('mid', { priority: 1 }),
          ]);
          const jobs = expectClaimedMany(yield* backend.claim(queue, { token: 't1', lockMs: LOCK_MS, count: 3 }));
          expect(jobs.map((job) => job.id)).toEqual(['first', 'second', 'mid']);
          for (const job of jobs) {
            expect(job.state).toBe(JobState.ACTIVE);
            expect(job.attemptsStarted).toBe(1);
            expect((yield* getJobOrFail(queue, job.id)).state).toBe(JobState.ACTIVE);
          }
          expect((yield* getJobOrFail(queue, 'low')).state).toBe(JobState.WAITING);
          for (const job of jobs) {
            yield* backend.complete(queue, { id: job.id, token: 't1', result: '"ok"', retention: false });
          }
          expect((yield* getJobOrFail(queue, 'mid')).state).toBe(JobState.COMPLETED);
        }));

      test('claims only the ready jobs when count is larger', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a'), newJob('b'), newJob('later', { delayMs: 60_000 })]);
          const jobs = expectClaimedMany(yield* backend.claim(queue, { token: 't1', lockMs: LOCK_MS, count: 5 }));
          expect(jobs.map((job) => job.id)).toEqual(['a', 'b']);
          expect((yield* claim(queue, 't2'))._tag).toBe('Empty');
        }));

      test('grants a batch no more than what is left of the rate-limit window', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(
            queue,
            ['a', 'b', 'c', 'd'].map((id) => newJob(id)),
          );
          const limiter = { max: 3, durationMs: 1_000 };
          const claimTwo = (token: string) => backend.claim(queue, { token, lockMs: LOCK_MS, limiter, count: 2 });
          expect(expectClaimedMany(yield* claimTwo('t1')).map((job) => job.id)).toEqual(['a', 'b']);
          expect(expectClaimedMany(yield* claimTwo('t2')).map((job) => job.id)).toEqual(['c']);
          expect((yield* claimTwo('t3'))._tag).toBe('RateLimited');
          expect((yield* getJobOrFail(queue, 'd')).state).toBe(JobState.WAITING);
        }));
    });

    describe('settling', () => {
      test('completes a job with its result', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't1'));
          yield* backend.complete(queue, { id: 'a', token: 't1', result: '{"ok":true}', retention: false });
          const job = yield* getJobOrFail(queue, 'a');
          expect(job.state).toBe(JobState.COMPLETED);
          expect(job.result).toBe('{"ok":true}');
          expect(job.finishedAt).toBeGreaterThan(0);
          expect((yield* backend.getCounts(queue)).completed).toBe(1);
        }));

      test('rejects a settlement with the wrong token', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't1'));
          const error = yield* Effect.flip(
            backend.complete(queue, { id: 'a', token: 'wrong', result: 'null', retention: false }),
          );
          expect(error).toBeInstanceOf(LockLostError);
          const failError = yield* Effect.flip(
            backend.fail(queue, { id: 'a', token: 'wrong', reason: 'x', retention: false }),
          );
          expect(failError).toBeInstanceOf(LockLostError);
          expect((yield* getJobOrFail(queue, 'a')).state).toBe(JobState.ACTIVE);
        }));

      test('removes a completed job at once when retention is true', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't1'));
          yield* backend.complete(queue, { id: 'a', token: 't1', result: 'null', retention: true });
          expect(yield* backend.getJob(queue, 'a')).toEqual(Option.none());
          expect((yield* backend.getCounts(queue)).completed).toBe(0);
        }));

      test('keeps only the newest completed jobs when retention has a count', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a'), newJob('b'), newJob('c')]);
          for (const id of ['a', 'b', 'c']) {
            expectClaimed(yield* claim(queue, `t-${id}`));
            yield* backend.complete(queue, { id, token: `t-${id}`, result: 'null', retention: { count: 2 } });
            yield* Effect.sleep('5 millis');
          }
          expect(yield* backend.getJob(queue, 'a')).toEqual(Option.none());
          const completed = yield* backend.getJobs(queue, JobState.COMPLETED, { offset: 0, limit: 10 });
          expect(completed.map((job) => job.id)).toEqual(['c', 'b']);
        }));

      test('keeps finish order for jobs finishing in the same millisecond', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          // Ids sort opposite to finish order, so an id tiebreak would get this wrong.
          const ids = ['zz', 'mm', 'aa'];
          yield* backend.add(
            queue,
            ids.map((id) => newJob(id)),
          );
          for (const id of ids) {
            expectClaimed(yield* claim(queue, `t-${id}`));
            yield* backend.complete(queue, { id, token: `t-${id}`, result: 'null', retention: { count: 2 } });
          }
          const completed = yield* backend.getJobs(queue, JobState.COMPLETED, { offset: 0, limit: 10 });
          expect(completed.map((job) => job.id)).toEqual(['aa', 'mm']);
        }));

      test('accepts fractional durations without half-applying a transition', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a'), newJob('b', { delayMs: 10.5 })]);
          const job = expectClaimed(
            yield* backend.claim(queue, { token: 't1', lockMs: 1_500.5, limiter: { max: 5, durationMs: 500.5 } }),
          );
          expect(yield* backend.extendLocks(queue, [{ id: job.id, token: 't1' }], 1_000.25)).toEqual([]);
          yield* backend.retry(queue, { id: 'a', token: 't1', delayMs: 20.5, reason: 'x', isAttempt: true });
          expect((yield* getJobOrFail(queue, 'a')).state).toBe(JobState.DELAYED);
          expect((yield* backend.getCounts(queue)).active).toBe(0);
        }));

      test('takes durations of any length', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [
            newJob('delayed', { delayMs: 1e25 }),
            newJob('retried'),
            newJob('held'),
            newJob('limited', { deduplication: { id: 'key', mode: 'throttle', ttlMs: 1e25 } }),
          ]);
          yield* claim(queue, 'retried', 1e25);
          yield* backend.retry(queue, { id: 'retried', token: 'retried', delayMs: 1e25, reason: 'x', isAttempt: true });
          expect(yield* backend.changeDelay(queue, 'delayed', Infinity)).toBe('changed');
          expect(expectClaimed(yield* claim(queue, 'held', Infinity)).id).toBe('held');
          const limiter = { max: 1, durationMs: 1e25 };
          expectClaimed(yield* backend.claim(queue, { token: 'limited', lockMs: LOCK_MS, limiter }));
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, delayed: 2, active: 2 });
          yield* complete(queue, 'held', 'held');
          yield* backend.retryJob(queue, 'held');
          const refused = yield* backend.claim(queue, { token: 't', lockMs: LOCK_MS, limiter });
          expect(refused._tag).toBe('RateLimited');
        }));

      test('removes finished jobs older than the retention age', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a'), newJob('b')]);
          expectClaimed(yield* claim(queue, 't-a'));
          yield* backend.fail(queue, { id: 'a', token: 't-a', reason: 'boom', retention: { age: 100 } });
          yield* Effect.sleep('150 millis');
          expectClaimed(yield* claim(queue, 't-b'));
          yield* backend.fail(queue, { id: 'b', token: 't-b', reason: 'boom', retention: { age: 100 } });
          expect(yield* backend.getJob(queue, 'a')).toEqual(Option.none());
          expect((yield* getJobOrFail(queue, 'b')).state).toBe(JobState.FAILED);
        }));

      test('retries a job with a delay and counts the attempt', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't1'));
          yield* backend.retry(queue, { id: 'a', token: 't1', delayMs: 100, reason: 'boom', isAttempt: true });
          const job = yield* getJobOrFail(queue, 'a');
          expect(job.state).toBe(JobState.DELAYED);
          expect(job.attemptsMade).toBe(1);
          expect(job.failedReason).toBe('boom');
          expect((yield* claim(queue, 't2'))._tag).toBe('Empty');
          yield* Effect.sleep('150 millis');
          const retried = expectClaimed(yield* claim(queue, 't2'));
          expect(retried.attemptsStarted).toBe(2);
        }));

      test('releases a job without counting the attempt', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a'), newJob('b')]);
          expectClaimed(yield* claim(queue, 't1'));
          yield* backend.retry(queue, { id: 'a', token: 't1', delayMs: 0, reason: undefined, isAttempt: false });
          const job = yield* getJobOrFail(queue, 'a');
          expect(job.state).toBe(JobState.WAITING);
          expect(job.attemptsMade).toBe(0);
          expect(expectClaimed(yield* claim(queue, 't2')).id).toBe('a');
        }));

      // Regression: Postgres text holds no NUL, so such a reason made the job impossible to fail or release.
      test('settles a job whose failure reason has a NUL character', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const reason = 'bad \u0000 byte in the upstream reply';
          const readable = (text: string | undefined) => text?.replaceAll('\ufffd', '\u0000');
          yield* backend.add(queue, [newJob('a'), newJob('b')]);
          expectClaimedMany(yield* claimMany(queue, 't1', 2));

          yield* backend.fail(queue, { id: 'a', token: 't1', reason, retention: false });
          const failed = yield* getJobOrFail(queue, 'a');
          expect(failed.state).toBe(JobState.FAILED);
          expect(readable(failed.failedReason)).toBe(reason);

          yield* backend.retry(queue, { id: 'b', token: 't1', delayMs: 0, reason, isAttempt: true });
          const retried = yield* getJobOrFail(queue, 'b');
          expect(retried.state).toBe(JobState.WAITING);
          expect(readable(retried.failedReason)).toBe(reason);
        }));

      test('stores the typed error of a failure, also in a batch, until the job is retried', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(
            queue,
            ['a', 'b', 'c', 'd'].map((id) => newJob(id)),
          );
          expectClaimedMany(yield* claimMany(queue, 't', 4));
          yield* Effect.all(
            [
              backend.fail(queue, { id: 'a', token: 't', reason: 'boom', error: '{"a":"\\u0000"}', retention: false }),
              backend.fail(queue, { id: 'b', token: 't', reason: 'boom', retention: false }),
              backend.complete(queue, { id: 'c', token: 't', result: '1', retention: false }),
              backend.fail(queue, { id: 'd', token: 't', reason: 'boom', error: '4', retention: false }),
            ],
            { concurrency: 'unbounded' },
          );
          const errors = Effect.forEach(['a', 'b', 'c', 'd'], (id) =>
            Effect.map(getJobOrFail(queue, id), (job) => job.error),
          );
          expect(yield* errors).toEqual(['{"a":"\\u0000"}', undefined, undefined, '4']);
          yield* backend.retryJob(queue, 'a');
          expect(yield* errors).toEqual([undefined, undefined, undefined, '4']);
        }));

      test('fails a job and retries it on request with attempts reset', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't1'));
          yield* backend.fail(queue, { id: 'a', token: 't1', reason: 'boom', retention: false });
          const failed = yield* getJobOrFail(queue, 'a');
          expect(failed.state).toBe(JobState.FAILED);
          expect(failed.failedReason).toBe('boom');
          expect(failed.attemptsMade).toBe(1);

          expect(yield* backend.retryJob(queue, 'a')).toBe('retried');
          const requeued = yield* getJobOrFail(queue, 'a');
          expect(requeued.state).toBe(JobState.WAITING);
          expect(requeued.attemptsMade).toBe(0);
          expect(yield* backend.retryJob(queue, 'a')).toBe('unfinished');
        }));

      test('updates progress for the lock holder only', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't1'));
          yield* backend.updateProgress(queue, { id: 'a', token: 't1', progress: '50' });
          expect((yield* getJobOrFail(queue, 'a')).progress).toBe('50');
          const error = yield* Effect.flip(backend.updateProgress(queue, { id: 'a', token: 'x', progress: '60' }));
          expect(error).toBeInstanceOf(LockLostError);
        }));
    });

    describe('locks and stalled jobs', () => {
      test('extends held locks and reports lost ones', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't1', 200));
          const lost = yield* backend.extendLocks(
            queue,
            [
              { id: 'a', token: 't1' },
              { id: 'missing', token: 't2' },
              { id: 'a', token: 'wrong' },
            ],
            LOCK_MS,
          );
          expect([...lost].sort()).toEqual(['a', 'missing']);
          yield* Effect.sleep('300 millis');
          const result = yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 1 });
          expect(result.requeued).toEqual([]);
        }));

      test('requeues a job whose lock expired and fences the old holder', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't1', 100));
          yield* Effect.sleep('150 millis');
          const result = yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 1 });
          expect(result).toEqual({ requeued: ['a'], failed: [], cancelled: [] });
          const job = yield* getJobOrFail(queue, 'a');
          expect(job.state).toBe(JobState.WAITING);
          expect(job.stalledCount).toBe(1);

          expectClaimed(yield* claim(queue, 't2'));
          const error = yield* Effect.flip(
            backend.complete(queue, { id: 'a', token: 't1', result: 'null', retention: false }),
          );
          expect(error).toBeInstanceOf(LockLostError);
          yield* backend.complete(queue, { id: 'a', token: 't2', result: 'null', retention: false });
        }));

      test('fails a job that stalls more than maxStalledCount times', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          for (const token of ['t1', 't2']) {
            expectClaimed(yield* claim(queue, token, 50));
            yield* Effect.sleep('80 millis');
            yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 1 });
          }
          const job = yield* getJobOrFail(queue, 'a');
          expect(job.state).toBe(JobState.FAILED);
          expect(job.failedReason).toContain('stalled');
        }));

      test(
        'recovers all that a fleet left behind in one sweep',
        (queue) =>
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            const count = 2_100;
            yield* backend.add(
              queue,
              Array.from({ length: count }, (_, i) => newJob(`j${i}`)),
            );
            expect(expectClaimedMany(yield* claimMany(queue, 'gone', count, 1)).length).toBe(count);
            yield* Effect.sleep('10 millis');
            const { requeued } = yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 60_000 });
            expect(new Set(requeued).size).toBe(count);
            expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, waiting: count });
          }),
        30_000,
      );

      test('runs the stalled sweep at most once per interval', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 10_000 });
          expectClaimed(yield* claim(queue, 't1', 50));
          yield* Effect.sleep('80 millis');
          const result = yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 10_000 });
          expect(result).toEqual({ requeued: [], failed: [], cancelled: [] });
        }));
    });

    describe('queue controls', () => {
      test('pauses and resumes claiming', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          yield* backend.pause(queue);
          expect(yield* backend.isPaused(queue)).toBe(true);
          expect(yield* claim(queue, 't1')).toEqual({ _tag: 'Paused' });
          yield* backend.resume(queue);
          expect(yield* backend.isPaused(queue)).toBe(false);
          expect(expectClaimed(yield* claim(queue, 't1')).id).toBe('a');
        }));

      test('removes jobs that are not active', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a'), newJob('b'), newJob('c', { delayMs: 60_000 })]);
          expectClaimed(yield* claim(queue, 't1'));
          expect(yield* backend.remove(queue, 'a')).toBe('active');
          expect(yield* backend.remove(queue, 'b')).toBe('removed');
          expect(yield* backend.remove(queue, 'c')).toBe('removed');
          expect(yield* backend.remove(queue, 'missing')).toBe('not-found');
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, active: 1 });
          expect((yield* claim(queue, 't2'))._tag).toBe('Empty');
        }));

      test('lists jobs by state in order', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [
            newJob('w1'),
            newJob('w2', { priority: 3 }),
            newJob('w3'),
            newJob('d2', { delayMs: 60_000 }),
            newJob('d1', { delayMs: 30_000 }),
          ]);
          const waiting = yield* backend.getJobs(queue, JobState.WAITING, { offset: 0, limit: 10 });
          expect(waiting.map((job) => job.id)).toEqual(['w1', 'w3', 'w2']);
          const page = yield* backend.getJobs(queue, JobState.WAITING, { offset: 1, limit: 1 });
          expect(page.map((job) => job.id)).toEqual(['w3']);
          const delayed = yield* backend.getJobs(queue, JobState.DELAYED, { offset: 0, limit: 10 });
          expect(delayed.map((job) => job.id)).toEqual(['d1', 'd2']);
        }));

      test('obliterates every job', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a'), newJob('b')]);
          expectClaimed(yield* claim(queue, 't1'));
          yield* backend.pause(queue);
          yield* backend.obliterate(queue);
          expect(yield* backend.getJob(queue, 'a')).toEqual(Option.none());
          expect(yield* backend.isPaused(queue)).toBe(false);
          expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
        }));
    });

    describe('waiting for work', () => {
      test('wakes a waiter when a job is added', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const waiter = yield* backend.waiter(queue);
          const started = Date.now();
          const fiber = yield* Effect.forkChild(waiter.await(5_000));
          yield* Effect.sleep('50 millis');
          yield* backend.add(queue, [newJob('a')]);
          yield* Fiber.join(fiber);
          expect(Date.now() - started).toBeLessThan(2_000);
        }).pipe(Effect.scoped));

      test('wakes a waiter when a delayed job is added, so it can reschedule its wait', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const waiter = yield* backend.waiter(queue);
          const started = Date.now();
          const fiber = yield* Effect.forkChild(waiter.await(5_000));
          yield* Effect.sleep('50 millis');
          yield* backend.add(queue, [newJob('a', { delayMs: 60_000 })]);
          yield* Fiber.join(fiber);
          expect(Date.now() - started).toBeLessThan(2_000);
        }).pipe(Effect.scoped));

      test('returns after the timeout when no work arrives', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const waiter = yield* backend.waiter(queue);
          const started = Date.now();
          yield* waiter.await(200);
          expect(Date.now() - started).toBeGreaterThanOrEqual(150);
        }).pipe(Effect.scoped));

      test('wakes every idle waiter when several jobs arrive', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const started = Date.now();
          const claimAfterWake = Effect.gen(function* () {
            const waiter = yield* backend.waiter(queue);
            yield* waiter.await(5_000);
            return expectClaimed(yield* claim(queue, crypto.randomUUID())).id;
          }).pipe(Effect.scoped);
          const fibers = yield* Effect.forEach([1, 2, 3], () => Effect.forkChild(claimAfterWake));
          yield* Effect.sleep('100 millis');
          yield* backend.add(queue, [newJob('a'), newJob('b'), newJob('c')]);
          const ids = yield* Fiber.joinAll(fibers);
          expect([...ids].sort()).toEqual(['a', 'b', 'c']);
          expect(Date.now() - started).toBeLessThan(2_000);
        }));

      test('wakes a waiter when the queue resumes', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.pause(queue);
          yield* backend.add(queue, [newJob('a')]);
          const waiter = yield* backend.waiter(queue);
          const started = Date.now();
          const fiber = yield* Effect.forkChild(waiter.await(5_000));
          yield* Effect.sleep('50 millis');
          yield* backend.resume(queue);
          yield* Fiber.join(fiber);
          expect(Date.now() - started).toBeLessThan(2_000);
        }).pipe(Effect.scoped));
    });

    describe('events', () => {
      test('emits lifecycle events in order', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const lifecycle = yield* collectEvents(queue, 4);
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't1'));
          yield* backend.updateProgress(queue, { id: 'a', token: 't1', progress: '50' });
          yield* backend.complete(queue, { id: 'a', token: 't1', result: 'null', retention: false });
          const events = yield* lifecycle;
          expect(events.map((event) => [event.type, event.jobId])).toEqual([
            [QueueEventType.ADDED, 'a'],
            [QueueEventType.ACTIVE, 'a'],
            [QueueEventType.PROGRESS, 'a'],
            [QueueEventType.COMPLETED, 'a'],
          ]);
          expect(events[2]?.detail).toBe('50');
        }));

      test('resumes after a given event id', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const first = yield* collectEvents(queue, 1);
          yield* backend.add(queue, [newJob('a')]);
          const [added] = yield* first;
          yield* backend.add(queue, [newJob('b')]);
          const replay = yield* Effect.flatten(collectEvents(queue, 1, { after: added?.id }));
          expect(replay.map((event) => event.jobId)).toEqual(['b']);
        }));

      test('has every event from when it has subscribed, though nobody reads yet', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* Effect.scoped(
            Effect.gen(function* () {
              const events = yield* backend.subscribe(queue);
              yield* backend.add(queue, [newJob('a'), newJob('b')]);
              const seen = yield* events.pipe(Stream.take(2), Stream.runCollect, Effect.timeout(Duration.seconds(5)));
              expect(seen.map(({ jobId }) => jobId)).toEqual(['a', 'b']);
              yield* backend.obliterate(queue);
            }),
          ).pipe(Effect.repeat({ times: 19 }));
        }));

      test('rejects an event id that is not one of its own', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          for (const after of ['not-an-id', '', '12-x', ' 1']) {
            const error = yield* Effect.flip(backend.subscribe(queue, { after }));
            expect([after, error._tag]).toEqual([after, 'QueueBackendError']);
          }
        }));
    });

    describe('add and duplicate ids', () => {
      test('returns nothing for an empty batch', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          expect(yield* backend.add(queue, [])).toEqual([]);
          expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
        }));

      test(
        'adds very many jobs in one step',
        (queue) =>
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            const count = 60_000;
            const odd = newJob('odd "id" \\ \n é 😀', {
              data: JSON.stringify('nul \u0000 "quoted" \\ 😀'),
              priority: 7,
            });
            const added = yield* backend.add(queue, [
              ...Array.from({ length: count - 1 }, (_, i) => newJob(`j${i}`)),
              odd,
            ]);
            expect(added.length).toBe(count);
            expect(added.at(-1)).toEqual({ id: odd.id, isDuplicate: false });
            expect((yield* backend.getCounts(queue)).waiting).toBe(count);
            expect(yield* getJobOrFail(queue, odd.id)).toMatchObject({ data: odd.data, priority: 7 });
            expect(yield* claimIds(queue, 2)).toEqual(['j0', 'j1']);
            yield* backend.obliterate(queue);
          }),
        30_000,
      );

      test('reports the second of two equal ids in one batch as a duplicate', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const results = yield* backend.add(queue, [
            newJob('a', { data: '"first"' }),
            newJob('a', { data: '"second"' }),
            newJob('b'),
          ]);
          expect(results).toEqual([
            { id: 'a', isDuplicate: false },
            { id: 'a', isDuplicate: true },
            { id: 'b', isDuplicate: false },
          ]);
          expect((yield* getJobOrFail(queue, 'a')).data).toBe('"first"');
          expect((yield* backend.getCounts(queue)).waiting).toBe(2);
          expect(yield* claimIds(queue, 2)).toEqual(['a', 'b']);
        }));

      test('treats an id as a duplicate whatever state its job is in, and leaves the job alone', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [
            newJob('completed'),
            newJob('failed'),
            newJob('active'),
            newJob('waiting'),
            newJob('delayed', { delayMs: 60_000 }),
          ]);
          yield* finish(queue, 'completed', {});
          yield* finish(queue, 'failed', { isFailure: true });
          expectClaimed(yield* claim(queue, 't-active'));
          const ids = ['completed', 'failed', 'active', 'waiting', 'delayed'];
          const before = yield* Effect.forEach(ids, (id) => getJobOrFail(queue, id));
          const counts = yield* backend.getCounts(queue);

          const results = yield* backend.add(
            queue,
            ids.map((id) => newJob(id, { data: '"other"', priority: 7, delayMs: 5_000 })),
          );
          expect(results).toEqual(ids.map((id) => ({ id, isDuplicate: true })));
          expect(yield* Effect.forEach(ids, (id) => getJobOrFail(queue, id))).toEqual(before);
          expect(yield* backend.getCounts(queue)).toEqual(counts);
        }));

      test('accepts an id again once its job is removed, by hand or by retention', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('removed'), newJob('retired')]);
          expect(yield* backend.remove(queue, 'removed')).toBe('removed');
          yield* finish(queue, 'retired', { retention: true });

          const results = yield* backend.add(queue, [
            newJob('removed', { data: '"again"' }),
            newJob('retired', { data: '"again"' }),
          ]);
          expect(results.map((result) => result.isDuplicate)).toEqual([false, false]);
          for (const id of ['removed', 'retired']) {
            const job = yield* getJobOrFail(queue, id);
            expect(job.state).toBe(JobState.WAITING);
            expect(job.data).toBe('"again"');
            expect(job.attemptsMade).toBe(0);
            expect(job.attemptsStarted).toBe(0);
            expect(job.finishedAt).toBeUndefined();
          }
        }));

      test('stores a job with no delay as waiting, whatever its priority', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [
            newJob('plain', { delayMs: 0 }),
            newJob('prioritized', { delayMs: 0, priority: 9 }),
          ]);
          for (const id of ['plain', 'prioritized']) {
            const job = yield* getJobOrFail(queue, id);
            expect(job.state).toBe(JobState.WAITING);
            expect(job.processAt).toBeUndefined();
          }
          expect((yield* getJobOrFail(queue, 'prioritized')).priority).toBe(9);
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, waiting: 2 });
        }));

      test(
        'stores a large batch once each and hands it out in insertion order',
        (queue) =>
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            const ids = Array.from({ length: 2_000 }, (_, i) => `job-${String(i).padStart(4, '0')}`);
            const results = yield* backend.add(
              queue,
              ids.map((id) => newJob(id)),
            );
            expect(results).toHaveLength(2_000);
            expect(results.every((result) => !result.isDuplicate)).toBe(true);
            expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, waiting: 2_000 });

            const claimed: Array<string> = [];
            for (let batch = 0; batch < 4; batch++) {
              const jobs = expectClaimedMany(yield* claimMany(queue, `t${batch}`, 500));
              claimed.push(...jobs.map((job) => job.id));
            }
            expect(claimed).toEqual(ids);
            expect((yield* claim(queue, 'last'))._tag).toBe('Empty');
          }),
        30_000,
      );

      test('round-trips a payload of about a megabyte', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const data = JSON.stringify({ blob: 'é😀"\\ '.repeat(150_000) });
          expect(data.length).toBeGreaterThan(1_000_000);
          yield* backend.add(queue, [newJob('big', { data })]);
          expect((yield* getJobOrFail(queue, 'big')).data).toBe(data);
          expect(expectClaimed(yield* claim(queue, 't1')).data).toBe(data);
          yield* backend.complete(queue, { id: 'big', token: 't1', result: data, retention: false });
          expect((yield* getJobOrFail(queue, 'big')).result).toBe(data);
        }));

      test('round-trips a payload whose JSON holds escaped control characters', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const data = JSON.stringify({ text: 'nul \u0000 bell \u0007 escape \u001b tab \t', nested: ['\u0000'] });
          yield* backend.add(queue, [newJob('a', { data })]);
          expect((yield* getJobOrFail(queue, 'a')).data).toBe(data);
          expectClaimed(yield* claim(queue, 't1'));
          yield* backend.updateProgress(queue, { id: 'a', token: 't1', progress: data });
          yield* backend.complete(queue, { id: 'a', token: 't1', result: data, retention: false });
          const job = yield* getJobOrFail(queue, 'a');
          expect(job.result).toBe(data);
          expect(job.progress).toBe(data);
        }));

      test('handles ids with spaces, punctuation, quotes and non-ASCII characters', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const ids = [
            'with space',
            'a:b:c',
            '{braces}',
            'quo"te\'s',
            'ünï-😀',
            'back\\slash',
            'new\nline',
            '*star?[x]%',
          ];
          const results = yield* backend.add(
            queue,
            ids.map((id) => newJob(id)),
          );
          expect(results).toEqual(ids.map((id) => ({ id, isDuplicate: false })));
          expect((yield* backend.add(queue, [newJob('a:b:c')]))[0]?.isDuplicate).toBe(true);

          const jobs = expectClaimedMany(yield* claimMany(queue, 't1', ids.length));
          expect(jobs.map((job) => job.id)).toEqual(ids);
          expect(
            yield* backend.extendLocks(
              queue,
              ids.map((id) => ({ id, token: 't1' })),
              LOCK_MS,
            ),
          ).toEqual([]);
          for (const [index, id] of ids.entries()) {
            yield* backend.updateProgress(queue, { id, token: 't1', progress: String(index) });
            if (index % 2 === 0) {
              yield* complete(queue, id, 't1');
            } else {
              yield* fail(queue, id, 't1');
            }
            const job = yield* getJobOrFail(queue, id);
            expect(job.id).toBe(id);
            expect(job.progress).toBe(String(index));
            expect(job.state).toBe(index % 2 === 0 ? JobState.COMPLETED : JobState.FAILED);
          }
          expect(yield* backend.retryJob(queue, 'a:b:c')).toBe('retried');
          expect((yield* getJobOrFail(queue, 'a:b:c')).state).toBe(JobState.WAITING);
          for (const id of ids) {
            expect(yield* backend.remove(queue, id)).toBe('removed');
          }
          expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
        }));
    });

    describe('ordering', () => {
      test('keeps insertion order at the highest priority, after every lower one', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          // Ids sort opposite to insertion order, so a score that lost its low digits would fall back to id order.
          yield* backend.add(queue, [
            newJob('zz', { priority: MAX_PRIORITY }),
            newJob('mm', { priority: MAX_PRIORITY }),
            newJob('aa', { priority: MAX_PRIORITY }),
            newJob('below', { priority: MAX_PRIORITY - 1 }),
            newJob('top'),
          ]);
          expect(yield* idsIn(queue, JobState.WAITING)).toEqual(['top', 'below', 'zz', 'mm', 'aa']);
          expect(yield* claimIds(queue, 5)).toEqual(['top', 'below', 'zz', 'mm', 'aa']);
          expect((yield* getJobOrFail(queue, 'zz')).priority).toBe(MAX_PRIORITY);
        }));

      test('promotes delayed jobs due at the same time in insertion order', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(
            queue,
            ['zz', 'mm', 'aa'].map((id) => newJob(id, { delayMs: 50 })),
          );
          yield* Effect.sleep('100 millis');
          expect(yield* claimIds(queue, 3)).toEqual(['zz', 'mm', 'aa']);
        }));

      test('orders promoted delayed jobs with waiting jobs by priority, then insertion', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [
            newJob('later', { delayMs: 60_000 }),
            newJob('delayed-low', { delayMs: 50, priority: 5 }),
            newJob('delayed-top', { delayMs: 50 }),
            newJob('waiting-mid', { priority: 2 }),
            newJob('waiting-top'),
          ]);
          yield* Effect.sleep('100 millis');
          expect(yield* claimIds(queue, 4)).toEqual(['delayed-top', 'waiting-top', 'waiting-mid', 'delayed-low']);
          const next = yield* claim(queue, 'last');
          expect(next._tag).toBe('Empty');
          expect(next._tag === 'Empty' ? next.nextDelayedInMs : 0).toBeGreaterThan(50_000);
        }));

      test('promotes delayed jobs as each comes due, not before', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('second', { delayMs: 400 }), newJob('first', { delayMs: 100 })]);
          expect(yield* idsIn(queue, JobState.DELAYED)).toEqual(['first', 'second']);
          yield* Effect.sleep('150 millis');
          expect(expectClaimed(yield* claim(queue, 't1')).id).toBe('first');
          const next = yield* claim(queue, 't2');
          expect(next._tag).toBe('Empty');
          expect(next._tag === 'Empty' ? next.nextDelayedInMs : 0).toBeLessThanOrEqual(300);
          expect((yield* getJobOrFail(queue, 'second')).state).toBe(JobState.DELAYED);
          yield* Effect.sleep('300 millis');
          expect(expectClaimed(yield* claim(queue, 't3')).id).toBe('second');
        }));

      test('puts released jobs back in their original places', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a'), newJob('b'), newJob('c')]);
          expectClaimed(yield* claim(queue, 't-a'));
          expectClaimed(yield* claim(queue, 't-b'));
          yield* release(queue, 'b', 't-b');
          yield* release(queue, 'a', 't-a');
          expect(yield* idsIn(queue, JobState.WAITING)).toEqual(['a', 'b', 'c']);
          expect(yield* claimIds(queue, 3)).toEqual(['a', 'b', 'c']);
        }));

      test('puts a stalled job back in its original place', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a'), newJob('b'), newJob('c')]);
          expectClaimed(yield* claim(queue, 't1', 50));
          yield* Effect.sleep('80 millis');
          yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 1 });
          expect(yield* claimIds(queue, 3)).toEqual(['a', 'b', 'c']);
        }));

      test('puts a failed job retried on request back in its original place', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a'), newJob('b'), newJob('c')]);
          yield* finish(queue, 'a', { isFailure: true });
          expect(yield* backend.retryJob(queue, 'a')).toBe('retried');
          expect(yield* claimIds(queue, 3)).toEqual(['a', 'b', 'c']);
        }));

      test('brings back a job retried with a delay once the delay passes, ahead of later jobs', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a'), newJob('b'), newJob('c')]);
          expectClaimed(yield* claim(queue, 't1'));
          yield* backend.retry(queue, { id: 'a', token: 't1', delayMs: 100, reason: 'boom', isAttempt: true });
          expect(expectClaimed(yield* claim(queue, 't2')).id).toBe('b');
          yield* Effect.sleep('150 millis');
          expect(expectClaimed(yield* claim(queue, 't3')).id).toBe('a');
          expect(expectClaimed(yield* claim(queue, 't4')).id).toBe('c');
        }));
    });

    describe('getters', () => {
      test('reads nothing from a queue that was never used', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          expect(yield* backend.getJob(queue, 'missing')).toEqual(Option.none());
          expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
          expect(yield* backend.isPaused(queue)).toBe(false);
          for (const state of Object.values(JobState)) {
            expect(yield* backend.getJobs(queue, state, { offset: 0, limit: 10 })).toEqual([]);
          }
          expect(yield* backend.remove(queue, 'missing')).toBe('not-found');
          expect(yield* backend.retryJob(queue, 'missing')).toBe('not-found');
          expect(yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 1 })).toEqual({
            requeued: [],
            failed: [],
            cancelled: [],
          });
        }));

      test('returns none for an id that is not in a queue with other jobs', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          expect(yield* backend.getJob(queue, 'b')).toEqual(Option.none());
          expect(yield* backend.getJob(queue, '')).toEqual(Option.none());
        }));

      test('finds nothing under an id or a key that no store can keep', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a'), newJob('b')]);
          for (const id of ['a\u0000', '\ud800']) {
            expect(yield* backend.getJob(queue, id)).toEqual(Option.none());
            expect(yield* backend.getChildren(queue, id)).toEqual([]);
            expect(yield* backend.getAttempts(queue, id)).toEqual([]);
            expect((yield* backend.getLogs(queue, id, { offset: 0, limit: 1 })).lines).toEqual([]);
            expect(yield* backend.getDeduplicationJob(queue, id)).toBeUndefined();
            expect(yield* backend.releaseDeduplication(queue, id)).toBe(false);
            expect(yield* backend.cancelByDeduplication(queue, id, {})).toBe('not-found');
            expect(yield* backend.cancel(queue, id, {})).toBe('not-found');
            expect(yield* backend.cancel(queue, id, { children: true })).toBe('not-found');
            expect(yield* backend.promote(queue, id)).toBe('not-found');
            expect(yield* backend.changeDelay(queue, id, 1)).toBe('not-found');
            expect(yield* backend.changePriority(queue, id, 1)).toBe('not-found');
            expect(yield* backend.updatePayload(queue, id, '1')).toBe('not-found');
            expect(yield* backend.retryJob(queue, id)).toBe('not-found');
            expect(yield* backend.remove(queue, id)).toBe('not-found');
            expect(yield* backend.remove(queue, id, { children: true })).toBe('not-found');
            expect(yield* backend.removeSchedule(queue, id)).toBe(false);
            expect(yield* backend.getLane(queue, id)).toMatchObject({ waiting: 0, active: 0, isPaused: false });
            expect(yield* backend.removeMany(queue, [id, 'missing'])).toEqual(['not-found', 'not-found']);
          }
          expect((yield* backend.getCounts(queue)).waiting).toBe(2);
          // Waits are registered together.
          const waits = ['a', 'a\u0000', '\ud800', 'b'].map((id) => Effect.exit(backend.awaitResult(queue, id)));
          const ends = yield* Effect.forkChild(Effect.all(waits, { concurrency: 'unbounded' }), {
            startImmediately: true,
          });
          yield* eventually(backend.cancel(queue, 'a', {}), (result) => result !== 'not-found');
          yield* backend.cancel(queue, 'b', {});
          expect(
            (yield* Effect.timeout(Fiber.join(ends), '5 seconds')).map((exit) => Exit.map(exit, (end) => end.state)),
          ).toEqual([
            Exit.succeed('cancelled'),
            Exit.succeed('not-found'),
            Exit.succeed('not-found'),
            Exit.succeed('cancelled'),
          ]);
        }));

      test('counts and lists jobs in every state at once', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [
            newJob('completed'),
            newJob('failed'),
            newJob('active'),
            newJob('delayed', { delayMs: 60_000 }),
            newJob('cancelled'),
          ]);
          yield* backend.cancel(queue, 'cancelled', {});
          yield* backend.addFlow({
            queue,
            job: newJob('waiting-children'),
            children: [{ queue, job: newJob('waiting'), children: [], onFailure: 'fail' }],
          });
          yield* finish(queue, 'completed', {});
          yield* finish(queue, 'failed', { isFailure: true });
          expectClaimed(yield* claim(queue, 't-active'));
          expect(yield* backend.getCounts(queue)).toEqual({
            ...NO_JOBS,
            waiting: 1,
            delayed: 1,
            active: 1,
            completed: 1,
            failed: 1,
            'waiting-children': 1,
            cancelled: 1,
          });
          for (const state of Object.values(JobState)) {
            const jobs = yield* backend.getJobs(queue, state, { offset: 0, limit: 10 });
            expect(jobs.map((job) => [job.id, job.state])).toEqual([[state, state]]);
          }
        }));

      test('lists completed and failed jobs newest first, in pages', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const completed = ['c1', 'c2', 'c3', 'c4', 'c5'];
          const failed = ['f1', 'f2', 'f3'];
          yield* backend.add(
            queue,
            [...completed, ...failed].map((id) => newJob(id)),
          );
          for (const id of completed) {
            yield* finish(queue, id, {});
          }
          for (const id of failed) {
            yield* finish(queue, id, { isFailure: true });
          }
          const page = (state: JobState, offset: number, limit: number) => idsIn(queue, state, { offset, limit });
          expect(yield* page(JobState.COMPLETED, 0, 10)).toEqual(['c5', 'c4', 'c3', 'c2', 'c1']);
          expect(yield* page(JobState.COMPLETED, 0, 2)).toEqual(['c5', 'c4']);
          expect(yield* page(JobState.COMPLETED, 1, 2)).toEqual(['c4', 'c3']);
          expect(yield* page(JobState.COMPLETED, 4, 10)).toEqual(['c1']);
          expect(yield* page(JobState.COMPLETED, 5, 10)).toEqual([]);
          expect(yield* page(JobState.COMPLETED, 100, 10)).toEqual([]);
          expect(yield* page(JobState.COMPLETED, 0, 0)).toEqual([]);
          expect(yield* page(JobState.FAILED, 0, 2)).toEqual(['f3', 'f2']);
          expect(yield* page(JobState.FAILED, 2, 5)).toEqual(['f1']);
          expect(yield* page(JobState.WAITING, 0, 10)).toEqual([]);
        }));

      test('lists active jobs in pages that cover each job once', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const ids = ['a', 'b', 'c', 'd', 'e'];
          yield* backend.add(
            queue,
            [...ids, 'waiting'].map((id) => newJob(id)),
          );
          expectClaimedMany(yield* claimMany(queue, 't1', 5));
          const all = yield* backend.getJobs(queue, JobState.ACTIVE, { offset: 0, limit: 10 });
          expect(all.map((job) => job.id).sort()).toEqual(ids);
          expect(all.every((job) => job.state === JobState.ACTIVE)).toBe(true);
          const pages = [
            ...(yield* idsIn(queue, JobState.ACTIVE, { offset: 0, limit: 2 })),
            ...(yield* idsIn(queue, JobState.ACTIVE, { offset: 2, limit: 2 })),
            ...(yield* idsIn(queue, JobState.ACTIVE, { offset: 4, limit: 2 })),
          ];
          expect(pages).toEqual(all.map((job) => job.id));
          expect(yield* idsIn(queue, JobState.ACTIVE, { offset: 5, limit: 2 })).toEqual([]);
        }));

      // Regression: Redis and Postgres listed active jobs by id, the memory backend in claim order.
      test('lists active jobs by claim time, oldest first, whatever their ids and priorities', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          // Ids sort opposite to the claim order, and the last claim has the highest priority.
          const claimed: Array<string> = [];
          for (const [id, priority] of [
            ['z', 5],
            ['m', 9],
            ['a', 0],
          ] as const) {
            yield* backend.add(queue, [newJob(id, { priority })]);
            claimed.push(expectClaimed(yield* claim(queue, `t-${id}`)).id);
            // Claims are timed to the millisecond, so each gets a time of its own.
            yield* Effect.sleep('5 millis');
          }
          expect(claimed).toEqual(['z', 'm', 'a']);
          expect(yield* idsIn(queue, JobState.ACTIVE)).toEqual(['z', 'm', 'a']);
          expect(yield* idsIn(queue, JobState.ACTIVE, { offset: 1, limit: 1 })).toEqual(['m']);

          // A job that is released and claimed again moves to the end.
          yield* release(queue, 'z', 't-z');
          yield* Effect.sleep('5 millis');
          expect(expectClaimed(yield* claim(queue, 't-z2')).id).toBe('z');
          expect(yield* idsIn(queue, JobState.ACTIVE)).toEqual(['m', 'a', 'z']);
        }));

      test('lists active jobs claimed in one batch in the order they were claimed', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [
            newJob('e', { priority: 2 }),
            newJob('d', { priority: 1 }),
            newJob('c', { priority: 2 }),
            newJob('b', { priority: 0 }),
            newJob('a', { priority: 1 }),
          ]);
          const claimed = expectClaimedMany(yield* claimMany(queue, 't1', 5)).map((job) => job.id);
          expect(claimed).toEqual(['b', 'd', 'a', 'e', 'c']);
          expect(yield* idsIn(queue, JobState.ACTIVE)).toEqual(claimed);
          expect([
            ...(yield* idsIn(queue, JobState.ACTIVE, { offset: 0, limit: 2 })),
            ...(yield* idsIn(queue, JobState.ACTIVE, { offset: 2, limit: 2 })),
            ...(yield* idsIn(queue, JobState.ACTIVE, { offset: 4, limit: 2 })),
          ]).toEqual(claimed);
        }));

      // Regression: Redis listed delayed jobs due at the same time by id.
      test('lists delayed jobs due at the same time by priority, then insertion, in pages', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          // One batch, so every job with the same delay is due at the same millisecond.
          yield* backend.add(queue, [
            newJob('later', { delayMs: 120_000 }),
            newJob('e', { delayMs: 60_000, priority: 2 }),
            newJob('d', { delayMs: 60_000, priority: 1 }),
            newJob('c', { delayMs: 60_000, priority: 2 }),
            newJob('b', { delayMs: 60_000, priority: 0 }),
            newJob('a', { delayMs: 60_000, priority: 1 }),
            newJob('sooner', { delayMs: 30_000, priority: 9 }),
          ]);
          const due = (yield* backend.getJobs(queue, JobState.DELAYED, { offset: 0, limit: 10 })).map(
            (job) => job.processAt,
          );
          expect(new Set(due.slice(1, 6)).size).toBe(1);
          const expected = ['sooner', 'b', 'd', 'a', 'e', 'c', 'later'];
          expect(yield* idsIn(queue, JobState.DELAYED)).toEqual(expected);
          for (const limit of [1, 2, 3, 4]) {
            const pages: Array<string> = [];
            for (let offset = 0; offset < expected.length + limit; offset += limit) {
              pages.push(...(yield* idsIn(queue, JobState.DELAYED, { offset, limit })));
            }
            expect([limit, pages]).toEqual([limit, expected]);
          }
          expect(yield* idsIn(queue, JobState.DELAYED, { offset: 2, limit: 3 })).toEqual(['d', 'a', 'e']);
          expect(yield* idsIn(queue, JobState.DELAYED, { offset: 7, limit: 3 })).toEqual([]);
        }));

      test('pages through waiting and delayed jobs up to and past the end', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [
            newJob('w1'),
            newJob('w2'),
            newJob('w3'),
            newJob('d1', { delayMs: 10_000 }),
            newJob('d2', { delayMs: 20_000 }),
            newJob('d3', { delayMs: 30_000 }),
          ]);
          const page = (state: JobState, offset: number, limit: number) => idsIn(queue, state, { offset, limit });
          expect(yield* page(JobState.WAITING, 2, 10)).toEqual(['w3']);
          expect(yield* page(JobState.WAITING, 3, 10)).toEqual([]);
          expect(yield* page(JobState.WAITING, 0, 0)).toEqual([]);
          expect(yield* page(JobState.DELAYED, 1, 1)).toEqual(['d2']);
          expect(yield* page(JobState.DELAYED, 2, 10)).toEqual(['d3']);
          expect(yield* page(JobState.DELAYED, 3, 10)).toEqual([]);
        }));

      test('tracks every field of a job from delayed to completed', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const traceContext = '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01';
          yield* backend.add(queue, [newJob('a', { delayMs: 50, priority: 3, traceContext })]);
          const delayed = yield* getJobOrFail(queue, 'a');
          expect(delayed).toEqual({
            id: 'a',
            data: JSON.stringify({ id: 'a' }),
            state: JobState.DELAYED,
            priority: 3,
            options: OPTIONS,
            attemptsMade: 0,
            attemptsStarted: 0,
            stalledCount: 0,
            createdAt: delayed.createdAt,
            processAt: delayed.createdAt + 50,
            processedAt: undefined,
            finishedAt: undefined,
            result: undefined,
            failedReason: undefined,
            progress: undefined,
            traceContext,
          });

          yield* Effect.sleep('80 millis');
          const claimed = expectClaimed(yield* claim(queue, 't1'));
          expect(claimed).toEqual(yield* getJobOrFail(queue, 'a'));
          expect(claimed).toEqual({
            ...delayed,
            state: JobState.ACTIVE,
            attemptsStarted: 1,
            processedAt: claimed.processedAt,
          });
          expect(claimed.processedAt).toBeGreaterThanOrEqual(delayed.createdAt + 50);

          yield* backend.updateProgress(queue, { id: 'a', token: 't1', progress: '{"percent":50}' });
          yield* backend.retry(queue, { id: 'a', token: 't1', delayMs: 0, reason: 'boom', isAttempt: true });
          const retried = yield* getJobOrFail(queue, 'a');
          expect(retried).toEqual({
            ...claimed,
            state: JobState.WAITING,
            attemptsMade: 1,
            failedReason: 'boom',
            progress: '{"percent":50}',
          });

          const reclaimed = expectClaimed(yield* claim(queue, 't2'));
          expect(reclaimed).toEqual({
            ...retried,
            state: JobState.ACTIVE,
            attemptsStarted: 2,
            processedAt: reclaimed.processedAt,
          });
          expect(reclaimed.processedAt).toBeGreaterThanOrEqual(claimed.processedAt ?? 0);

          yield* backend.complete(queue, { id: 'a', token: 't2', result: '"done"', retention: false });
          const completed = yield* getJobOrFail(queue, 'a');
          expect(completed).toEqual({
            ...reclaimed,
            state: JobState.COMPLETED,
            attemptsMade: 2,
            result: '"done"',
            finishedAt: completed.finishedAt,
          });
          expect(completed.finishedAt).toBeGreaterThanOrEqual(reclaimed.processedAt ?? 0);
        }));

      test('records the failure of a failed job, and no result', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          const claimed = expectClaimed(yield* claim(queue, 't1'));
          yield* backend.fail(queue, { id: 'a', token: 't1', reason: 'it broke', retention: false });
          const failed = yield* getJobOrFail(queue, 'a');
          expect(failed).toEqual({
            ...claimed,
            state: JobState.FAILED,
            attemptsMade: 1,
            failedReason: 'it broke',
            finishedAt: failed.finishedAt,
          });
          expect(failed.result).toBeUndefined();
          expect(failed.processAt).toBeUndefined();
          expect(failed.finishedAt).toBeGreaterThanOrEqual(claimed.processedAt ?? 0);
        }));
    });

    describe('fencing', () => {
      test('rejects every settlement of a job that is not held', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('completed'), newJob('failed'), newJob('removed'), newJob('waiting')]);
          expectClaimed(yield* claim(queue, 't-completed'));
          yield* backend.complete(queue, { id: 'completed', token: 't-completed', result: '"ok"', retention: false });
          expectClaimed(yield* claim(queue, 't-failed'));
          yield* backend.fail(queue, { id: 'failed', token: 't-failed', reason: 'boom', retention: false });
          expect(yield* backend.remove(queue, 'removed')).toBe('removed');
          const before = yield* Effect.forEach(['completed', 'failed', 'waiting'], (id) => getJobOrFail(queue, id));

          // The tokens that once held the finished jobs, and a made-up one for the rest.
          yield* expectEverySettlementRejected(queue, 'completed', 't-completed');
          yield* expectEverySettlementRejected(queue, 'failed', 't-failed');
          yield* expectEverySettlementRejected(queue, 'removed', 't-removed');
          yield* expectEverySettlementRejected(queue, 'waiting', 't-waiting');
          yield* expectEverySettlementRejected(queue, 'never-added', 't-never');

          expect(yield* Effect.forEach(['completed', 'failed', 'waiting'], (id) => getJobOrFail(queue, id))).toEqual(
            before,
          );
          expect(yield* backend.getJob(queue, 'removed')).toEqual(Option.none());
          expect(yield* backend.getJob(queue, 'never-added')).toEqual(Option.none());
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, waiting: 1, completed: 1, failed: 1 });
        }));

      test('rejects a retry and a release with the wrong token', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't1'));
          yield* expectLockLost(
            backend.retry(queue, { id: 'a', token: 'wrong', delayMs: 0, reason: 'x', isAttempt: true }),
          );
          yield* expectLockLost(release(queue, 'a', 'wrong'));
          const job = yield* getJobOrFail(queue, 'a');
          expect(job.state).toBe(JobState.ACTIVE);
          expect(job.attemptsMade).toBe(0);
          expect(job.failedReason).toBeUndefined();
          // The real holder is unaffected.
          yield* complete(queue, 'a', 't1');
        }));

      test('fences the first holder once a released job is claimed again', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't1'));
          yield* release(queue, 'a', 't1');
          expectClaimed(yield* claim(queue, 't2'));
          yield* expectEverySettlementRejected(queue, 'a', 't1');
          yield* backend.complete(queue, { id: 'a', token: 't2', result: '"second"', retention: false });
          expect((yield* getJobOrFail(queue, 'a')).result).toBe('"second"');
        }));

      test('refuses an expired lock, and does not hand the job out again before the sweep', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't1', 50));
          yield* Effect.sleep('100 millis');
          yield* expectEverySettlementRejected(queue, 'a', 't1');
          const job = yield* getJobOrFail(queue, 'a');
          expect(job.state).toBe(JobState.ACTIVE);
          expect(job.attemptsMade).toBe(0);
          expect(job.result).toBeUndefined();
          expect(yield* claim(queue, 't2')).toEqual({ _tag: 'Empty', nextDelayedInMs: undefined });
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, active: 1 });
          expect(yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 1 })).toEqual({
            requeued: ['a'],
            failed: [],
            cancelled: [],
          });
        }));

      test('returns no lost locks for an empty list', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          expect(yield* backend.extendLocks(queue, [], LOCK_MS)).toEqual([]);
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't1'));
          expect(yield* backend.extendLocks(queue, [], LOCK_MS)).toEqual([]);
        }));

      test('extends each lock of a batch claimed under one token on its own', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a'), newJob('b'), newJob('c')]);
          expectClaimedMany(yield* claimMany(queue, 't1', 3, 300));
          yield* complete(queue, 'a', 't1');
          // `a` is settled, so only its lock is reported lost; `c` is left to expire.
          expect(
            yield* backend.extendLocks(
              queue,
              [
                { id: 'a', token: 't1' },
                { id: 'b', token: 't1' },
              ],
              LOCK_MS,
            ),
          ).toEqual(['a']);
          yield* Effect.sleep('400 millis');
          expect(yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 1 })).toEqual({
            requeued: ['c'],
            failed: [],
            cancelled: [],
          });
          expect((yield* getJobOrFail(queue, 'b')).state).toBe(JobState.ACTIVE);
          yield* complete(queue, 'b', 't1');
        }));

      test(
        'hands out each job exactly once to concurrent claims',
        (queue) =>
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            const ids = Array.from({ length: 60 }, (_, i) => `job-${i}`);
            yield* backend.add(
              queue,
              ids.map((id) => newJob(id)),
            );
            const claimUntilEmpty = (worker: number, count: number) =>
              Effect.gen(function* () {
                const claimed: Array<{ readonly id: string; readonly token: string }> = [];
                for (let round = 0; ; round++) {
                  const token = `w${worker}-${round}`;
                  const result = yield* backend.claim(queue, { token, lockMs: LOCK_MS, count });
                  if (result._tag !== 'Claimed') {
                    return claimed;
                  }
                  claimed.push(...result.jobs.map((job) => ({ id: job.id, token })));
                }
              });
            // Twelve claimers at once, asking for one to three jobs a time.
            const batches = yield* Effect.forEach(
              Array.from({ length: 12 }, (_, worker) => worker),
              (worker) => claimUntilEmpty(worker, 1 + (worker % 3)),
              { concurrency: 'unbounded' },
            );
            // A claim racing others may see nothing claimable while they hold the rows; whatever is left is claimed here.
            const claimed = [...batches.flat(), ...(yield* claimUntilEmpty(99, 10))];
            expect(claimed).toHaveLength(60);
            expect(new Set(claimed.map((job) => job.id)).size).toBe(60);
            expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, active: 60 });
            // Each job is held by the token that claimed it.
            yield* Effect.forEach(claimed, ({ id, token }) => complete(queue, id, token), { concurrency: 8 });
            expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, completed: 60 });
          }),
        30_000,
      );
    });

    describe('retention', () => {
      test('keeps no finished job when the retention count is 0', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a'), newJob('b'), newJob('c')]);
          yield* finish(queue, 'a', {});
          yield* finish(queue, 'b', { retention: { count: 0 } });
          yield* finish(queue, 'c', { isFailure: true, retention: { count: 0 } });
          expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
          for (const id of ['a', 'b', 'c']) {
            expect(yield* backend.getJob(queue, id)).toEqual(Option.none());
          }
        }));

      test('counts from the job that ended, not from the parent that it fails in the same step', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const child = { queue, job: newJob('child'), children: [], onFailure: 'fail' } as const;
          yield* backend.addFlow({ queue, job: newJob('parent'), children: [child] });
          yield* finish(queue, 'child', { isFailure: true, retention: { count: 1 } });
          expect(yield* idsIn(queue, JobState.FAILED)).toEqual(['parent', 'child']);
        }));

      test('applies a retention age and count together', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const retention = { age: 60_000, count: 2 };
          yield* backend.add(
            queue,
            ['a', 'b', 'c', 'd'].map((id) => newJob(id)),
          );
          yield* finish(queue, 'a', { retention });
          yield* Effect.sleep('20 millis');
          yield* finish(queue, 'b', { retention: { ...retention, age: 10 } });
          // `a` is over the age; the count alone would have kept it.
          expect(yield* idsIn(queue, JobState.COMPLETED)).toEqual(['b']);
          yield* finish(queue, 'c', { retention });
          yield* finish(queue, 'd', { retention });
          // `b` is within the age; the count trims it.
          expect(yield* idsIn(queue, JobState.COMPLETED)).toEqual(['d', 'c']);
          expect(yield* backend.getJob(queue, 'a')).toEqual(Option.none());
          expect(yield* backend.getJob(queue, 'b')).toEqual(Option.none());
        }));

      test('trims failed jobs by count, and removes one at once when asked', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(
            queue,
            ['a', 'b', 'c', 'd'].map((id) => newJob(id)),
          );
          for (const id of ['a', 'b', 'c']) {
            yield* finish(queue, id, { isFailure: true, retention: { count: 2 } });
          }
          expect(yield* idsIn(queue, JobState.FAILED)).toEqual(['c', 'b']);
          expect(yield* backend.getJob(queue, 'a')).toEqual(Option.none());
          yield* finish(queue, 'd', { isFailure: true, retention: true });
          expect(yield* backend.getJob(queue, 'd')).toEqual(Option.none());
          expect(yield* idsIn(queue, JobState.FAILED)).toEqual(['c', 'b']);
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, failed: 2 });
        }));

      test('trims only the list a job finishes into', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(
            queue,
            ['c1', 'f1', 'f2', 'c2', 'f3'].map((id) => newJob(id)),
          );
          yield* finish(queue, 'c1', {});
          yield* finish(queue, 'f1', { isFailure: true });
          yield* finish(queue, 'f2', { isFailure: true });
          yield* finish(queue, 'c2', { retention: { count: 1 } });
          expect(yield* idsIn(queue, JobState.COMPLETED)).toEqual(['c2']);
          expect(yield* idsIn(queue, JobState.FAILED)).toEqual(['f2', 'f1']);
          yield* finish(queue, 'f3', { isFailure: true, retention: { count: 1 } });
          expect(yield* idsIn(queue, JobState.FAILED)).toEqual(['f3']);
          expect(yield* idsIn(queue, JobState.COMPLETED)).toEqual(['c2']);
        }));

      test('keeps every finished job when retention is false', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const ids = Array.from({ length: 12 }, (_, i) => `job-${String(i).padStart(2, '0')}`);
          yield* backend.add(
            queue,
            ids.map((id) => newJob(id)),
          );
          for (const [index, id] of ids.entries()) {
            yield* finish(queue, id, { isFailure: index % 2 === 1 });
          }
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, completed: 6, failed: 6 });
        }));
    });

    describe('retrying a failed job on request', () => {
      test('leaves a job that has not finished alone', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('active'), newJob('waiting'), newJob('delayed', { delayMs: 60_000 })]);
          expectClaimed(yield* claim(queue, 't-active'));
          const ids = ['active', 'waiting', 'delayed'];
          const before = yield* Effect.forEach(ids, (id) => getJobOrFail(queue, id));
          for (const id of ids) {
            expect(yield* backend.retryJob(queue, id)).toBe('unfinished');
          }
          expect(yield* Effect.forEach(ids, (id) => getJobOrFail(queue, id))).toEqual(before);
          // The active job's holder still holds it.
          yield* complete(queue, 'active', 't-active');
        }));

      test('clears the finish and stall bookkeeping, and keeps the failure reason', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't1', 50));
          yield* Effect.sleep('80 millis');
          yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 1 });
          expectClaimed(yield* claim(queue, 't2'));
          yield* backend.fail(queue, { id: 'a', token: 't2', reason: 'boom', retention: false });
          const failed = yield* getJobOrFail(queue, 'a');
          expect(failed.stalledCount).toBe(1);
          expect(failed.finishedAt).toBeGreaterThan(0);

          expect(yield* backend.retryJob(queue, 'a')).toBe('retried');
          expect(yield* getJobOrFail(queue, 'a')).toEqual({
            ...failed,
            state: JobState.WAITING,
            attemptsMade: 0,
            stalledCount: 0,
            finishedAt: undefined,
            options: { ...failed.options, startsBefore: 2 },
          });
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, waiting: 1 });
          expect(yield* idsIn(queue, JobState.FAILED)).toEqual([]);

          // It runs again like a new job, and the old holder stays fenced.
          const claimed = expectClaimed(yield* claim(queue, 't3'));
          expect(claimed.attemptsStarted).toBe(3);
          yield* expectLockLost(complete(queue, 'a', 't2'));
          yield* complete(queue, 'a', 't3');
          expect((yield* getJobOrFail(queue, 'a')).attemptsMade).toBe(1);
        }));
    });

    describe('stalled jobs', () => {
      test('fails a job on its first stall when maxStalledCount is 0', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't1', 50));
          yield* Effect.sleep('80 millis');
          expect(yield* backend.recoverStalled(queue, { maxStalledCount: 0, intervalMs: 1 })).toEqual({
            requeued: [],
            failed: ['a'],
            cancelled: [],
          });
          const job = yield* getJobOrFail(queue, 'a');
          expect(job.state).toBe(JobState.FAILED);
          expect(job.stalledCount).toBe(1);
          expect(job.attemptsMade).toBe(1);
          expect(job.failedReason).toContain('stalled');
          expect(job.finishedAt).toBeGreaterThan(0);
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, failed: 1 });
          yield* expectEverySettlementRejected(queue, 'a', 't1');
        }));

      test('requeues a job maxStalledCount times before failing it', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          const sweeps: Array<unknown> = [];
          for (const token of ['t1', 't2', 't3']) {
            expectClaimed(yield* claim(queue, token, 50));
            yield* Effect.sleep('80 millis');
            sweeps.push(yield* backend.recoverStalled(queue, { maxStalledCount: 2, intervalMs: 1 }));
          }
          expect(sweeps).toEqual([
            { requeued: ['a'], failed: [], cancelled: [] },
            { requeued: ['a'], failed: [], cancelled: [] },
            { requeued: [], failed: ['a'], cancelled: [] },
          ]);
          const job = yield* getJobOrFail(queue, 'a');
          expect(job.state).toBe(JobState.FAILED);
          expect(job.stalledCount).toBe(3);
          expect(job.attemptsStarted).toBe(3);
          // Only the stall that failed the job counts as an attempt.
          expect(job.attemptsMade).toBe(1);
        }));

      test('recovers every stalled job in one sweep and leaves held jobs alone', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(
            queue,
            ['a', 'b', 'c', 'held'].map((id) => newJob(id)),
          );
          expectClaimedMany(yield* claimMany(queue, 't1', 3, 50));
          expectClaimed(yield* claim(queue, 't2'));
          yield* Effect.sleep('80 millis');
          const result = yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 1 });
          expect([...result.requeued].sort()).toEqual(['a', 'b', 'c']);
          expect(result.failed).toEqual([]);
          expect((yield* getJobOrFail(queue, 'held')).state).toBe(JobState.ACTIVE);
          expect((yield* getJobOrFail(queue, 'held')).stalledCount).toBe(0);
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, waiting: 3, active: 1 });
          yield* complete(queue, 'held', 't2');
        }));

      test('throttles the sweep of each queue separately', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const other = `${queue}-other`;
          yield* backend.recoverStalled(other, { maxStalledCount: 1, intervalMs: 10_000 });
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't1', 50));
          yield* Effect.sleep('80 millis');
          expect(yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 10_000 })).toEqual({
            requeued: ['a'],
            failed: [],
            cancelled: [],
          });
        }));

      test('sweeps again once the interval has passed', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          const sweep = backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 400 });
          yield* sweep;
          expectClaimed(yield* claim(queue, 't1', 50));
          yield* Effect.sleep('80 millis');
          expect((yield* sweep).requeued).toEqual([]);
          yield* Effect.sleep('400 millis');
          expect((yield* sweep).requeued).toEqual(['a']);
        }));

      const stalledRetentions: ReadonlyArray<readonly [string, Retention, number]> = [
        ['removes it at once when removeOnFail is true', true, 0],
        ['keeps only the newest when removeOnFail has a count', { count: 1 }, 1],
        ['keeps it when removeOnFail is false', false, 2],
      ];
      for (const [title, removeOnFail, kept] of stalledRetentions) {
        test(`applies the retention of a job the sweep fails: ${title}`, (queue) =>
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            const options = { ...OPTIONS, removeOnFail };
            yield* backend.add(queue, [newJob('a', { options }), newJob('b', { options })]);
            expectClaimedMany(yield* claimMany(queue, 't1', 2, 50));
            yield* Effect.sleep('80 millis');
            const result = yield* backend.recoverStalled(queue, { maxStalledCount: 0, intervalMs: 1 });
            expect([...result.failed].sort()).toEqual(['a', 'b']);
            expect(result.requeued).toEqual([]);
            const failed = yield* backend.getJobs(queue, JobState.FAILED, { offset: 0, limit: 10 });
            expect(failed).toHaveLength(kept);
            expect(failed.every((job) => job.failedReason?.includes('stalled') === true)).toBe(true);
            expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, failed: kept });
          }));
      }

      test('wakes a waiter when a stalled job is requeued', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't1', 50));
          const waiter = yield* backend.waiter(queue);
          yield* drain(waiter);
          const waited = yield* timeWait(
            waiter,
            5_000,
            Effect.sleep('50 millis').pipe(
              Effect.andThen(backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 1 })),
            ),
          );
          expect(waited).toBeLessThan(2_500);
        }).pipe(Effect.scoped));
    });

    describe('rate limiter', () => {
      test('opens a new window once the limiter duration passes, leaving limited jobs waiting', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const limiter = { max: 1, durationMs: 300 };
          const limited = (token: string) => backend.claim(queue, { token, lockMs: LOCK_MS, limiter });
          yield* backend.add(queue, [newJob('a'), newJob('b'), newJob('c')]);
          expect(expectClaimed(yield* limited('t1')).id).toBe('a');
          const refused = yield* limited('t2');
          expect(refused._tag).toBe('RateLimited');
          const retryInMs = refused._tag === 'RateLimited' ? refused.retryInMs : 0;
          expect(retryInMs).toBeGreaterThan(0);
          expect(retryInMs).toBeLessThanOrEqual(300);
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, waiting: 2, active: 1 });

          yield* Effect.sleep(`${retryInMs + 50} millis`);
          expect(expectClaimed(yield* limited('t3')).id).toBe('b');
          expect((yield* limited('t4'))._tag).toBe('RateLimited');
          expect((yield* getJobOrFail(queue, 'c')).state).toBe(JobState.WAITING);
        }));

      test('reports Empty, not RateLimited, when the window is used up and nothing is waiting', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const limiter = { max: 1, durationMs: 10_000 };
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* backend.claim(queue, { token: 't1', lockMs: LOCK_MS, limiter }));
          expect(yield* backend.claim(queue, { token: 't2', lockMs: LOCK_MS, limiter })).toEqual({
            _tag: 'Empty',
            nextDelayedInMs: undefined,
          });
        }));

      test('does not count a claim made without a limiter against the window', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const limiter = { max: 1, durationMs: 10_000 };
          yield* backend.add(queue, [newJob('a'), newJob('b'), newJob('c')]);
          expectClaimed(yield* claim(queue, 't1'));
          expect(expectClaimed(yield* backend.claim(queue, { token: 't2', lockMs: LOCK_MS, limiter })).id).toBe('b');
          expect((yield* backend.claim(queue, { token: 't3', lockMs: LOCK_MS, limiter }))._tag).toBe('RateLimited');
          // A worker without a limiter is not held back by another worker's window.
          expect(expectClaimed(yield* claim(queue, 't4')).id).toBe('c');
        }));

      test('limits each queue separately', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const other = `${queue}-other`;
          const limiter = { max: 1, durationMs: 10_000 };
          yield* backend.add(queue, [newJob('a'), newJob('b')]);
          yield* backend.add(other, [newJob('a'), newJob('b')]);
          expectClaimed(yield* backend.claim(queue, { token: 't1', lockMs: LOCK_MS, limiter }));
          expect((yield* backend.claim(queue, { token: 't2', lockMs: LOCK_MS, limiter }))._tag).toBe('RateLimited');
          expect(expectClaimed(yield* backend.claim(other, { token: 't1', lockMs: LOCK_MS, limiter })).id).toBe('a');
        }));

      test('reports Paused, not RateLimited, on a paused queue', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const limiter = { max: 1, durationMs: 10_000 };
          yield* backend.add(queue, [newJob('a'), newJob('b')]);
          expectClaimed(yield* backend.claim(queue, { token: 't1', lockMs: LOCK_MS, limiter }));
          yield* backend.pause(queue);
          expect(yield* backend.claim(queue, { token: 't2', lockMs: LOCK_MS, limiter })).toEqual({ _tag: 'Paused' });
        }));
    });

    describe('pausing', () => {
      test('pauses and resumes idempotently', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          yield* backend.resume(queue);
          expect(yield* backend.isPaused(queue)).toBe(false);
          yield* backend.pause(queue);
          yield* backend.pause(queue);
          expect(yield* backend.isPaused(queue)).toBe(true);
          expect(yield* claim(queue, 't1')).toEqual({ _tag: 'Paused' });
          yield* backend.resume(queue);
          expect(yield* backend.isPaused(queue)).toBe(false);
          yield* backend.resume(queue);
          expect(yield* backend.isPaused(queue)).toBe(false);
          expect(expectClaimed(yield* claim(queue, 't1')).id).toBe('a');
        }));

      test('stores, counts and lists jobs added while paused', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.pause(queue);
          const results = yield* backend.add(queue, [newJob('a'), newJob('b', { delayMs: 60_000 })]);
          expect(results.map((result) => result.isDuplicate)).toEqual([false, false]);
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, waiting: 1, delayed: 1 });
          expect(yield* idsIn(queue, JobState.WAITING)).toEqual(['a']);
          expect(yield* backend.remove(queue, 'b')).toBe('removed');
          expect(yield* claim(queue, 't1')).toEqual({ _tag: 'Paused' });
          yield* backend.resume(queue);
          expect(expectClaimed(yield* claim(queue, 't1')).id).toBe('a');
        }));

      test('does not wake a waiter for a job added while paused', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.pause(queue);
          const waiter = yield* backend.waiter(queue);
          const waited = yield* timeWait(waiter, 400, backend.add(queue, [newJob('a')]));
          expect(waited).toBeGreaterThanOrEqual(350);
        }).pipe(Effect.scoped));

      test('leaves a due delayed job alone while paused and hands it out after resume', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a', { delayMs: 50 })]);
          yield* backend.pause(queue);
          yield* Effect.sleep('100 millis');
          expect(yield* claim(queue, 't1')).toEqual({ _tag: 'Paused' });
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, delayed: 1 });
          yield* backend.resume(queue);
          expect(expectClaimed(yield* claim(queue, 't1')).id).toBe('a');
        }));

      test('lets the holder of an active job settle it while paused', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a'), newJob('b'), newJob('c')]);
          expectClaimedMany(yield* claimMany(queue, 't1', 3));
          yield* backend.pause(queue);
          yield* backend.updateProgress(queue, { id: 'a', token: 't1', progress: '1' });
          expect(yield* backend.extendLocks(queue, [{ id: 'a', token: 't1' }], LOCK_MS)).toEqual([]);
          yield* complete(queue, 'a', 't1');
          yield* fail(queue, 'b', 't1');
          yield* backend.retry(queue, { id: 'c', token: 't1', delayMs: 0, reason: 'boom', isAttempt: true });
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, waiting: 1, completed: 1, failed: 1 });
          // The retried job waits for the queue to resume.
          expect(yield* claim(queue, 't2')).toEqual({ _tag: 'Paused' });
          expect(yield* backend.retryJob(queue, 'b')).toBe('retried');
          yield* backend.resume(queue);
          expect(yield* claimIds(queue, 2)).toEqual(['b', 'c']);
        }));

      test('recovers a stalled job while paused, and holds it until resume', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't1', 50));
          yield* backend.pause(queue);
          yield* Effect.sleep('80 millis');
          expect((yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 1 })).requeued).toEqual(['a']);
          expect((yield* getJobOrFail(queue, 'a')).state).toBe(JobState.WAITING);
          expect(yield* claim(queue, 't2')).toEqual({ _tag: 'Paused' });
          yield* backend.resume(queue);
          expect(expectClaimed(yield* claim(queue, 't2')).id).toBe('a');
        }));
    });

    describe('isolation and obliterate', () => {
      test('keeps two queues on one backend apart', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const other = `${queue}-other`;
          yield* backend.add(queue, [newJob('a', { data: '"mine"' }), newJob('b')]);
          yield* backend.add(other, [newJob('a', { data: '"theirs"' })]);
          expect((yield* getJobOrFail(queue, 'a')).data).toBe('"mine"');
          expect((yield* getJobOrFail(other, 'a')).data).toBe('"theirs"');
          expect(yield* backend.getJob(other, 'b')).toEqual(Option.none());

          yield* backend.pause(queue);
          expect(yield* backend.isPaused(other)).toBe(false);
          expect(expectClaimed(yield* claim(other, 't1')).data).toBe('"theirs"');
          // The same id and token on the other queue hold nothing.
          yield* expectEverySettlementRejected(queue, 'a', 't1');
          expect(yield* backend.remove(queue, 'a')).toBe('removed');
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, waiting: 1 });
          expect(yield* backend.getCounts(other)).toEqual({ ...NO_JOBS, active: 1 });
          yield* backend.complete(other, { id: 'a', token: 't1', result: '"done"', retention: false });
          expect((yield* getJobOrFail(other, 'a')).state).toBe(JobState.COMPLETED);
          expect(yield* idsIn(queue, JobState.COMPLETED)).toEqual([]);
        }));

      test('obliterates one queue and leaves another intact', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const other = `${queue}-other`;
          yield* backend.add(other, [newJob('kept'), newJob('held'), newJob('later', { delayMs: 60_000 })]);
          expect(expectClaimed(yield* claim(other, 't1')).id).toBe('kept');
          yield* backend.pause(other);
          yield* backend.add(queue, [newJob('a')]);

          yield* backend.obliterate(queue);
          expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
          expect(yield* backend.getCounts(other)).toEqual({ ...NO_JOBS, waiting: 1, delayed: 1, active: 1 });
          expect(yield* backend.isPaused(other)).toBe(true);
          yield* complete(other, 'kept', 't1');
          yield* backend.resume(other);
          expect(expectClaimed(yield* claim(other, 't2')).id).toBe('held');
        }));

      test('obliterates more jobs and state groups than fit in one batch', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const range = Array.from({ length: 700 }, (_, i) => i);
          yield* backend.add(
            queue,
            range.map((i) => newJob(`job-${i}`, { delayMs: i % 2 === 0 ? 0 : 60_000 })),
          );
          yield* backend.claim(queue, { token: 't1', lockMs: LOCK_MS, count: 30 });
          yield* complete(queue, 'job-0', 't1');
          yield* Effect.forEach(
            range,
            (i) => backend.putState(queue, `group-${i}`, { writes: [{ key: 'k', value: String(i) }] }),
            { concurrency: 20, discard: true },
          );
          yield* backend.obliterate(queue);
          expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
          for (const i of [0, 1, 2, 350, 699]) {
            expect(yield* backend.getJob(queue, `job-${i}`)).toEqual(Option.none());
            expect(yield* backend.getState(queue, `group-${i}`, ['k'])).toEqual([undefined]);
          }
        }));

      test('obliterates a queue that was never used', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.obliterate(queue);
          yield* backend.obliterate(queue);
          expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
        }));

      test('fences the holder of a job in an obliterated queue', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't1'));
          yield* backend.obliterate(queue);
          yield* expectEverySettlementRejected(queue, 'a', 't1');
          expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
          expect(yield* backend.getJob(queue, 'a')).toEqual(Option.none());
        }));

      test('starts a queue afresh after obliterate', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const limiter = { max: 1, durationMs: 10_000 };
          yield* backend.add(queue, [newJob('a'), newJob('b'), newJob('c'), newJob('later', { delayMs: 60_000 })]);
          yield* finish(queue, 'a', { isFailure: true });
          expectClaimed(yield* backend.claim(queue, { token: 't1', lockMs: LOCK_MS, limiter }));
          expect((yield* backend.claim(queue, { token: 't2', lockMs: LOCK_MS, limiter }))._tag).toBe('RateLimited');
          yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 10_000 });

          yield* backend.obliterate(queue);
          // The same ids are new jobs, the limiter window is gone, and so is the sweep's throttle.
          expect(yield* backend.add(queue, [newJob('a'), newJob('b')])).toEqual([
            { id: 'a', isDuplicate: false },
            { id: 'b', isDuplicate: false },
          ]);
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, waiting: 2 });
          const claimed = expectClaimed(yield* backend.claim(queue, { token: 't3', lockMs: 50, limiter }));
          expect(claimed.id).toBe('a');
          expect(claimed.attemptsStarted).toBe(1);
          yield* Effect.sleep('80 millis');
          expect(yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 10_000 })).toEqual({
            requeued: ['a'],
            failed: [],
            cancelled: [],
          });
        }));
    });

    describe('state', () => {
      function read(queue: string, group: string, ...keys: ReadonlyArray<string>) {
        return Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.getState(queue, group, keys));
      }

      test('reads a key that was never written as undefined', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          expect(yield* read(queue, 'g', 'a', 'b')).toEqual([undefined, undefined]);
          expect(yield* read(queue, 'g')).toEqual([]);
          yield* backend.putState(queue, 'g', { writes: [{ key: 'a', value: '1' }] });
          expect(yield* read(queue, 'g', 'missing', 'a')).toEqual([undefined, { value: '1', version: 1 }]);
        }));

      test('reads every key of a group at once, and none of another', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          expect([...(yield* backend.getStateGroup(queue, 'g'))]).toEqual([]);
          yield* backend.putState(queue, 'g', {
            writes: Array.from({ length: 300 }, (_, i) => ({ key: `k/${i}`, value: `é${i}` })),
          });
          yield* backend.putState(queue, 'g', {
            writes: [
              { key: 'k/7', value: '' },
              { key: 'v:d:', value: 'odd name' },
            ],
          });
          yield* backend.putState(queue, 'g2', { writes: [{ key: 'other', value: '1' }] });
          const entries = yield* backend.getStateGroup(queue, 'g');
          expect(entries.size).toBe(301);
          expect(entries.get('k/299')).toEqual({ value: 'é299', version: 1 });
          expect(entries.get('k/7')).toEqual({ value: '', version: 2 });
          expect(entries.get('v:d:')).toEqual({ value: 'odd name', version: 1 });
          // What was read does not change with the group.
          yield* backend.removeState(queue, 'g');
          expect(entries.size).toBe(301);
          expect((yield* backend.getStateGroup(queue, 'g')).size).toBe(0);
        }));

      test("writes several keys at once and counts each key's writes", (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const isWritten = yield* backend.putState(queue, 'g', {
            writes: [
              { key: 'a', value: 'one' },
              { key: 'b', value: 'two' },
            ],
          });
          expect(isWritten).toBe(true);
          expect(yield* backend.putState(queue, 'g', { writes: [{ key: 'a', value: 'three' }] })).toBe(true);
          expect(yield* read(queue, 'g', 'a', 'b')).toEqual([
            { value: 'three', version: 2 },
            { value: 'two', version: 1 },
          ]);
        }));

      test('keeps the last value of a key written twice in one call, two versions on', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.putState(queue, 'g', { writes: [{ key: 'a', value: 'zero' }] });
          yield* backend.putState(queue, 'g', {
            writes: [
              { key: 'a', value: 'first' },
              { key: 'a', value: 'second' },
            ],
          });
          expect(yield* read(queue, 'g', 'a')).toEqual([{ value: 'second', version: 3 }]);
        }));

      test('writes a key with ifVersion 0 only while it does not exist', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const create = (value: string) =>
            backend.putState(queue, 'g', { writes: [{ key: 'a', value, ifVersion: 0 }] });
          expect(yield* create('first')).toBe(true);
          expect(yield* create('second')).toBe(false);
          expect(yield* read(queue, 'g', 'a')).toEqual([{ value: 'first', version: 1 }]);
        }));

      test('writes a key with ifVersion only at that version', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const write = (value: string, ifVersion: number) =>
            backend.putState(queue, 'g', { writes: [{ key: 'a', value, ifVersion }] });
          expect(yield* write('v1', 1)).toBe(false);
          expect(yield* read(queue, 'g', 'a')).toEqual([undefined]);
          expect(yield* write('v1', 0)).toBe(true);
          expect(yield* write('v2', 1)).toBe(true);
          expect(yield* write('stale', 1)).toBe(false);
          expect(yield* write('ahead', 3)).toBe(false);
          expect(yield* read(queue, 'g', 'a')).toEqual([{ value: 'v2', version: 2 }]);
        }));

      test('writes nothing when one of several conditions fails', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.putState(queue, 'g', { writes: [{ key: 'a', value: 'kept' }] });
          const isWritten = yield* backend.putState(queue, 'g', {
            writes: [
              { key: 'b', value: 'new', ifVersion: 0 },
              { key: 'c', value: 'plain' },
              { key: 'a', value: 'changed', ifVersion: 0 },
            ],
            jobs: [newJob('never')],
          });
          expect(isWritten).toBe(false);
          expect(yield* read(queue, 'g', 'a', 'b', 'c')).toEqual([{ value: 'kept', version: 1 }, undefined, undefined]);
          expect(Option.isNone(yield* backend.getJob(queue, 'never'))).toBe(true);
          expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
        }));

      test('writes only while the keys it checks hold the values it names', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const write = (value: string, checks: ReadonlyArray<StateCheck>) =>
            backend.putState(queue, 'g', { writes: [{ key: 'a', value }], jobs: [newJob(value)], checks });
          expect(yield* write('never', [{ key: 'lock', value: '' }])).toBe(false);
          expect(yield* read(queue, 'g', 'a', 'lock')).toEqual([undefined, undefined]);
          expect(yield* write('first', [{ key: 'lock', value: undefined }])).toBe(true);

          // An empty value is a value: the key is there.
          yield* backend.putState(queue, 'g', { writes: [{ key: 'lock', value: '' }] });
          expect(yield* write('never', [{ key: 'lock', value: undefined }])).toBe(false);
          expect(yield* write('second', [{ key: 'lock', value: '' }])).toBe(true);
          expect(
            yield* write('never', [
              { key: 'lock', value: '' },
              { key: 'a', value: 'first' },
            ]),
          ).toBe(false);
          // What is checked is what was there before the call.
          expect(yield* write('third', [{ key: 'a', value: 'second' }])).toBe(true);
          expect(yield* read(queue, 'g', 'a', 'lock')).toEqual([
            { value: 'third', version: 3 },
            { value: '', version: 1 },
          ]);
          expect(yield* idsIn(queue, JobState.WAITING)).toEqual(['first', 'second', 'third']);
          // With nothing to write, it adds its jobs or does not.
          const add = (id: string, value: string) =>
            backend.putState(queue, 'g', { writes: [], jobs: [newJob(id)], checks: [{ key: 'a', value }] });
          expect(yield* add('never', 'second')).toBe(false);
          expect(yield* add('fourth', 'third')).toBe(true);
          expect(yield* idsIn(queue, JobState.WAITING)).toEqual(['first', 'second', 'third', 'fourth']);
        }));

      test('adds jobs together with the write', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const isWritten = yield* backend.putState(queue, 'g', {
            writes: [{ key: 'a', value: '1', ifVersion: 0 }],
            jobs: [newJob('now'), newJob('later', { delayMs: 60_000 })],
          });
          expect(isWritten).toBe(true);
          expect((yield* getJobOrFail(queue, 'now')).state).toBe(JobState.WAITING);
          expect((yield* getJobOrFail(queue, 'later')).state).toBe(JobState.DELAYED);
          expect(expectClaimed(yield* claim(queue, 't1')).id).toBe('now');
        }));

      test('ignores a job whose id already exists, and still writes', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          const isWritten = yield* backend.putState(queue, 'g', {
            writes: [{ key: 'k', value: '1' }],
            jobs: [newJob('a', { data: '"other"' }), newJob('b')],
          });
          expect(isWritten).toBe(true);
          expect((yield* getJobOrFail(queue, 'a')).data).toBe(JSON.stringify({ id: 'a' }));
          expect(yield* idsIn(queue, JobState.WAITING)).toEqual(['a', 'b']);
          expect(yield* read(queue, 'g', 'k')).toEqual([{ value: '1', version: 1 }]);
        }));

      test('adds jobs with no writes at all', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          expect(yield* backend.putState(queue, 'g', { writes: [], jobs: [newJob('a')] })).toBe(true);
          expect(yield* idsIn(queue, JobState.WAITING)).toEqual(['a']);
          expect(yield* read(queue, 'g', 'a')).toEqual([undefined]);
        }));

      test('wakes a waiting worker for a job added with a write', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const waiter = yield* backend.waiter(queue);
          yield* drain(waiter);
          const waited = yield* timeWait(
            waiter,
            3_000,
            backend.putState(queue, 'g', { writes: [{ key: 'a', value: '1' }], jobs: [newJob('a')] }),
          );
          expect(waited).toBeLessThan(1_500);
        }).pipe(Effect.scoped));

      test('emits the added event for a job added with a write', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const events = yield* collectEvents(queue, 1);
          yield* backend.putState(queue, 'g', { writes: [{ key: 'a', value: '1' }], jobs: [newJob('a')] });
          expect(summarize(yield* events)).toEqual([[QueueEventType.ADDED, 'a', undefined]]);
        }));

      test('lets exactly one of many concurrent writers create a key', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const results = yield* Effect.forEach(
            Array.from({ length: 20 }, (_, i) => i),
            (i) =>
              backend.putState(queue, 'g', {
                writes: [{ key: 'a', value: String(i), ifVersion: 0 }],
                jobs: [newJob(`job-${i}`)],
              }),
            { concurrency: 'unbounded' },
          );
          const winners = results.flatMap((isWritten, i) => (isWritten ? [i] : []));
          expect(winners).toHaveLength(1);
          expect(yield* read(queue, 'g', 'a')).toEqual([{ value: String(winners[0]), version: 1 }]);
          expect(yield* idsIn(queue, JobState.WAITING)).toEqual([`job-${winners[0]}`]);
        }));

      test('loses no increment when concurrent writers retry on a version conflict', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const increment: Effect.Effect<void, QueueBackendError> = Effect.gen(function* () {
            const [entry] = yield* backend.getState(queue, 'g', ['count']);
            const isWritten = yield* backend.putState(queue, 'g', {
              writes: [{ key: 'count', value: String(Number(entry?.value ?? 0) + 1), ifVersion: entry?.version ?? 0 }],
            });
            if (!isWritten) {
              yield* increment;
            }
          });
          yield* Effect.forEach(Array.from({ length: 15 }), () => increment, { concurrency: 'unbounded' });
          expect(yield* read(queue, 'g', 'count')).toEqual([{ value: '15', version: 15 }]);
        }));

      test('stores a value with non-ASCII and escaped characters unchanged', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const value = JSON.stringify({ text: 'naïve 😀 "quoted" \\ \n \ud800' });
          const group = 'grüp/😀 one:two';
          const key = 'kéy/😀 "quoted" 1:2';
          yield* backend.putState(queue, group, { writes: [{ key, value }] });
          expect(yield* read(queue, group, key)).toEqual([{ value, version: 1 }]);
        }));

      test('keeps groups and queues apart', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const other = `${queue}-other`;
          yield* backend.putState(queue, 'g1', { writes: [{ key: 'a', value: 'mine' }] });
          yield* backend.putState(queue, 'g2', { writes: [{ key: 'a', value: 'second group', ifVersion: 0 }] });
          yield* backend.putState(other, 'g1', { writes: [{ key: 'a', value: 'other queue', ifVersion: 0 }] });
          expect(yield* read(queue, 'g1', 'a')).toEqual([{ value: 'mine', version: 1 }]);
          expect(yield* read(queue, 'g2', 'a')).toEqual([{ value: 'second group', version: 1 }]);
          expect(yield* read(other, 'g1', 'a')).toEqual([{ value: 'other queue', version: 1 }]);
        }));

      describe('listing', () => {
        /** Every group with the key `a`, page by page, and how many pages it took. */
        const listAll = (queue: string, limit: number, prefix?: string) =>
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            const groups: Array<string> = [];
            let after: string | undefined;
            let pageCount = 0;
            do {
              const page = yield* backend.listState(queue, { key: 'a', limit, prefix, after });
              expect(page.groups.length).toBeLessThanOrEqual(limit);
              groups.push(...page.groups.map((entry) => entry.group));
              after = page.next;
              pageCount += 1;
            } while (after !== undefined);
            return { groups, pageCount };
          });

        const write = (queue: string, group: string, key = 'a', value = group) =>
          Effect.flatMap(Effect.service(QueueBackend), (backend) =>
            backend.putState(queue, group, { writes: [{ key, value }] }),
          );

        test('lists the groups that have a key, newest first, with its value and version', (queue) =>
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            expect(yield* backend.listState(queue, { key: 'a', limit: 10 })).toEqual({ groups: [], next: undefined });
            yield* write(queue, 'one');
            yield* write(queue, 'two', 'b');
            yield* write(queue, 'three');
            yield* write(`${queue}-other`, 'four');
            // Writing a group again does not move it.
            yield* write(queue, 'one', 'a', 'changed');
            const { groups } = yield* backend.listState(queue, { key: 'a', limit: 10 });
            expect(groups.map(({ cursor: _, ...entry }) => entry)).toEqual([
              { group: 'three', value: 'three', version: 1 },
              { group: 'one', value: 'changed', version: 2 },
            ]);
            yield* backend.removeState(queue, 'three');
            expect((yield* listAll(queue, 10)).groups).toEqual(['one']);
            yield* write(queue, 'three');
            expect((yield* listAll(queue, 10)).groups).toEqual(['three', 'one']);
            yield* backend.obliterate(`${queue}-other`);
          }));

        test('pages through every group once, also while groups are added, and from any of them', (queue) =>
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            const names = Array.from({ length: 23 }, (_, i) => `g${i}`);
            yield* Effect.forEach(names, (name) => write(queue, name));
            for (const limit of [1, 5, 23, 100]) {
              expect((yield* listAll(queue, limit)).groups).toEqual(names.toReversed());
            }
            const first = yield* backend.listState(queue, { key: 'a', limit: 5 });
            yield* write(queue, 'late');
            const second = yield* backend.listState(queue, { key: 'a', limit: 5, after: first.next });
            expect(second.groups.map((entry) => entry.group)).toEqual(['g17', 'g16', 'g15', 'g14', 'g13']);
            const fromThird = yield* backend.listState(queue, { key: 'a', limit: 2, after: first.groups[2]?.cursor });
            expect(fromThird.groups.map((entry) => entry.group)).toEqual(['g19', 'g18']);
          }));

        test('filters by the start of the name, taken literally', (queue) =>
          Effect.gen(function* () {
            for (const name of ['a%/1', 'ab/2', 'a%/3', 'A%/4', 'a_/5', 'é/6', 'é/7']) {
              yield* write(queue, name);
            }
            expect((yield* listAll(queue, 1, 'a%/')).groups).toEqual(['a%/3', 'a%/1']);
            expect((yield* listAll(queue, 10, 'a_')).groups).toEqual(['a_/5']);
            expect((yield* listAll(queue, 10, 'é/')).groups).toEqual(['é/7', 'é/6']);
            expect((yield* listAll(queue, 10, 'nothing')).groups).toEqual([]);
          }));

        test('finds a few groups among many others, and rejects a cursor it did not give', (queue) =>
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            yield* write(queue, 'rare/1');
            yield* Effect.forEach(
              Array.from({ length: 2_500 }, (_, i) => i),
              (i) => write(queue, `common/${i}`, i % 2 === 0 ? 'a' : 'b'),
              { concurrency: 50, discard: true },
            );
            yield* write(queue, 'rare/2');
            expect((yield* listAll(queue, 100, 'rare/')).groups).toEqual(['rare/2', 'rare/1']);
            expect((yield* listAll(queue, 100)).groups).toHaveLength(1_252);
            const error = yield* Effect.flip(backend.listState(queue, { key: 'a', limit: 1, after: 'nonsense' }));
            expect(error.message).toContain('invalid state cursor nonsense');
          }));
      });

      test('removes one group and leaves the rest', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.putState(queue, 'g1', {
            writes: [
              { key: 'a', value: '1' },
              { key: 'b', value: '2' },
            ],
            jobs: [newJob('a')],
          });
          yield* backend.putState(queue, 'g2', { writes: [{ key: 'a', value: 'kept' }] });
          yield* backend.removeState(queue, 'g1');
          yield* backend.removeState(queue, 'never-written');
          expect(yield* read(queue, 'g1', 'a', 'b')).toEqual([undefined, undefined]);
          expect(yield* read(queue, 'g2', 'a')).toEqual([{ value: 'kept', version: 1 }]);
          expect(yield* idsIn(queue, JobState.WAITING)).toEqual(['a']);
          // A removed key starts again from nothing.
          expect(yield* backend.putState(queue, 'g1', { writes: [{ key: 'a', value: 'again', ifVersion: 0 }] })).toBe(
            true,
          );
          expect(yield* read(queue, 'g1', 'a')).toEqual([{ value: 'again', version: 1 }]);
        }));

      test('removes a group only while the key it checks holds the value it names', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.putState(queue, 'g', { writes: [{ key: 'a', value: 'é1' }] });
          yield* backend.removeState(queue, 'g', { key: 'a', value: 'é2' });
          yield* backend.removeState(queue, 'g', { key: 'a', value: undefined });
          yield* backend.removeState(queue, 'g', { key: 'b', value: 'é1' });
          expect(yield* read(queue, 'g', 'a')).toEqual([{ value: 'é1', version: 1 }]);
          yield* backend.removeState(queue, 'g', { key: 'a', value: 'é1' });
          expect(yield* read(queue, 'g', 'a')).toEqual([undefined]);
        }));

      test("obliterate deletes the queue's state and no other queue's", (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const other = `${queue}-other`;
          yield* backend.putState(queue, 'g', { writes: [{ key: 'a', value: '1' }] });
          yield* backend.putState(other, 'g', { writes: [{ key: 'a', value: 'kept' }] });
          yield* backend.obliterate(queue);
          expect(yield* read(queue, 'g', 'a')).toEqual([undefined]);
          expect(yield* read(other, 'g', 'a')).toEqual([{ value: 'kept', version: 1 }]);
        }));
    });

    describe('waking waiters', () => {
      test('returns promptly when a job is already waiting', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          const waiter = yield* backend.waiter(queue);
          const started = Date.now();
          yield* waiter.await(5_000);
          expect(Date.now() - started).toBeLessThan(2_500);
        }).pipe(Effect.scoped));

      test('wakes a waiter when a job is released', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't1'));
          const waiter = yield* backend.waiter(queue);
          yield* drain(waiter);
          expect(yield* timeWait(waiter, 5_000, release(queue, 'a', 't1'))).toBeLessThan(2_500);
        }).pipe(Effect.scoped));

      test('wakes a waiter when a job is retried with a delay, so it can reschedule its wait', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't1'));
          const waiter = yield* backend.waiter(queue);
          yield* drain(waiter);
          const retry = backend.retry(queue, { id: 'a', token: 't1', delayMs: 60_000, reason: 'x', isAttempt: true });
          expect(yield* timeWait(waiter, 5_000, retry)).toBeLessThan(2_500);
        }).pipe(Effect.scoped));

      test('wakes a second waiter for the delayed job that a claim leaves behind, so it can reschedule its wait', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const [first, second] = [yield* backend.waiter(queue), yield* backend.waiter(queue)];
          yield* backend.add(queue, [newJob('a'), newJob('later', { delayMs: 60_000 })]);
          yield* first.await(5_000);
          expect(yield* timeWait(second, 5_000, claim(queue, 't1'))).toBeLessThan(2_500);
        }).pipe(Effect.scoped));

      test('wakes a waiter when a failed job is retried on request', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          yield* finish(queue, 'a', { isFailure: true });
          const waiter = yield* backend.waiter(queue);
          yield* drain(waiter);
          expect(yield* timeWait(waiter, 5_000, backend.retryJob(queue, 'a'))).toBeLessThan(2_500);
        }).pipe(Effect.scoped));
    });

    describe('event stream', () => {
      test('emits delayed, retrying and failed events with their detail', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const events = yield* collectEvents(queue, 8);
          yield* backend.add(queue, [newJob('later', { delayMs: 60_000 }), newJob('a')]);
          expectClaimed(yield* claim(queue, 't1'));
          yield* backend.retry(queue, { id: 'a', token: 't1', delayMs: 0, reason: 'boom', isAttempt: true });
          expectClaimed(yield* claim(queue, 't2'));
          yield* release(queue, 'a', 't2');
          expectClaimed(yield* claim(queue, 't3'));
          yield* backend.fail(queue, { id: 'a', token: 't3', reason: 'dead', retention: true });
          expect(summarize(yield* events)).toEqual([
            [QueueEventType.DELAYED, 'later', '60000'],
            [QueueEventType.ADDED, 'a', undefined],
            [QueueEventType.ACTIVE, 'a', undefined],
            [QueueEventType.RETRYING, 'a', 'boom'],
            [QueueEventType.ACTIVE, 'a', undefined],
            [QueueEventType.RETRYING, 'a', undefined],
            [QueueEventType.ACTIVE, 'a', undefined],
            [QueueEventType.FAILED, 'a', 'dead'],
          ]);
        }));

      test('emits stalled for each stall, then failed when the sweep gives up', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const events = yield* collectEvents(queue, 6);
          yield* backend.add(queue, [newJob('a')]);
          for (const token of ['t1', 't2']) {
            expectClaimed(yield* claim(queue, token, 50));
            yield* Effect.sleep('80 millis');
            yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 1 });
          }
          const emitted = yield* events;
          const failed = emitted.at(-1);
          expect(emitted.map((event) => [event.type, event.jobId])).toEqual([
            [QueueEventType.ADDED, 'a'],
            [QueueEventType.ACTIVE, 'a'],
            [QueueEventType.STALLED, 'a'],
            [QueueEventType.ACTIVE, 'a'],
            [QueueEventType.STALLED, 'a'],
            [QueueEventType.FAILED, 'a'],
          ]);
          expect(failed?.detail).toBe((yield* getJobOrFail(queue, 'a')).failedReason);
          expect(failed?.detail).toContain('stalled');
        }));

      test('emits added for a retried job, removed, paused and resumed, stamped by the store clock', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const events = yield* collectEvents(queue, 7);
          const before = yield* backend.time(queue);
          yield* backend.add(queue, [newJob('a')]);
          yield* finish(queue, 'a', { isFailure: true });
          yield* backend.retryJob(queue, 'a');
          yield* backend.remove(queue, 'a');
          yield* backend.pause(queue);
          yield* backend.resume(queue);
          const after = yield* backend.time(queue);
          const emitted = yield* events;
          expect(summarize(emitted)).toEqual([
            [QueueEventType.ADDED, 'a', undefined],
            [QueueEventType.ACTIVE, 'a', undefined],
            [QueueEventType.FAILED, 'a', 'boom'],
            [QueueEventType.ADDED, 'a', undefined],
            [QueueEventType.REMOVED, 'a', undefined],
            [QueueEventType.PAUSED, undefined, undefined],
            [QueueEventType.RESUMED, undefined, undefined],
          ]);
          for (const event of emitted) {
            expect(event.timestamp).toBeGreaterThanOrEqual(before);
            expect(event.timestamp).toBeLessThanOrEqual(after);
          }
        }));

      test('emits nothing for a duplicate add or for removing a missing job', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const events = yield* collectEvents(queue, 3);
          yield* backend.add(queue, [newJob('a')]);
          yield* backend.add(queue, [newJob('a')]);
          expect(yield* backend.remove(queue, 'missing')).toBe('not-found');
          expect(yield* backend.retryJob(queue, 'a')).toBe('unfinished');
          expectClaimed(yield* claim(queue, 't1'));
          expect(yield* backend.remove(queue, 'a')).toBe('active');
          yield* expectLockLost(complete(queue, 'a', 'wrong'));
          yield* backend.add(queue, [newJob('b')]);
          expect(summarize(yield* events)).toEqual([
            [QueueEventType.ADDED, 'a', undefined],
            [QueueEventType.ACTIVE, 'a', undefined],
            [QueueEventType.ADDED, 'b', undefined],
          ]);
        }));

      test('emits one event per job of a batch, in batch order', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const events = yield* collectEvents(queue, 7);
          yield* backend.add(queue, [newJob('zz'), newJob('mm', { delayMs: 60_000 }), newJob('aa'), newJob('kk')]);
          expectClaimedMany(yield* claimMany(queue, 't1', 3));
          expect((yield* events).map((event) => [event.type, event.jobId])).toEqual([
            [QueueEventType.ADDED, 'zz'],
            [QueueEventType.DELAYED, 'mm'],
            [QueueEventType.ADDED, 'aa'],
            [QueueEventType.ADDED, 'kk'],
            [QueueEventType.ACTIVE, 'zz'],
            [QueueEventType.ACTIVE, 'aa'],
            [QueueEventType.ACTIVE, 'kk'],
          ]);
        }));

      test('assigns increasing ids, replays everything after one, then continues live', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const events = yield* collectEvents(queue, 5);
          yield* backend.add(queue, [newJob('a'), newJob('b'), newJob('c')]);
          expectClaimed(yield* claim(queue, 't1'));
          yield* complete(queue, 'a', 't1');
          const emitted = yield* events;
          const ids = emitted.map((event) => event.id);
          expect(new Set(ids).size).toBe(5);
          expect(ids.toSorted(compareEventIds)).toEqual(ids);

          const replay = yield* collectEvents(queue, 5, { after: ids[0] });
          yield* backend.add(queue, [newJob('d')]);
          const replayed = yield* replay;
          expect(replayed.slice(0, 4)).toEqual(emitted.slice(1));
          expect(summarize(replayed.slice(4))).toEqual([[QueueEventType.ADDED, 'd', undefined]]);
          expect(compareEventIds(replayed[4]?.id ?? '0', ids[4] ?? '0')).toBe(1);

          // After the latest id there is nothing to replay, only what comes next.
          const live = yield* collectEvents(queue, 1, { after: replayed[4]?.id });
          yield* backend.add(queue, [newJob('e')]);
          expect(summarize(yield* live)).toEqual([[QueueEventType.ADDED, 'e', undefined]]);
        }));

      test('delivers every event to each subscriber', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const first = yield* collectEvents(queue, 4);
          const second = yield* collectEvents(queue, 4);
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't1'));
          yield* backend.updateProgress(queue, { id: 'a', token: 't1', progress: '{"percent":10}' });
          yield* complete(queue, 'a', 't1');
          const seen = yield* first;
          expect(summarize(seen)).toEqual([
            [QueueEventType.ADDED, 'a', undefined],
            [QueueEventType.ACTIVE, 'a', undefined],
            [QueueEventType.PROGRESS, 'a', '{"percent":10}'],
            [QueueEventType.COMPLETED, 'a', undefined],
          ]);
          expect(yield* second).toEqual(seen);
        }));

      test('keeps the events of two queues apart', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const other = `${queue}-other`;
          const mine = yield* collectEvents(queue, 2);
          const theirs = yield* collectEvents(other, 2);
          yield* backend.add(other, [newJob('x')]);
          yield* backend.add(queue, [newJob('a')]);
          yield* backend.pause(other);
          yield* backend.pause(queue);
          expect(summarize(yield* mine)).toEqual([
            [QueueEventType.ADDED, 'a', undefined],
            [QueueEventType.PAUSED, undefined, undefined],
          ]);
          expect(summarize(yield* theirs)).toEqual([
            [QueueEventType.ADDED, 'x', undefined],
            [QueueEventType.PAUSED, undefined, undefined],
          ]);
        }));
    });
  });
}
