import { describe, expect, it } from 'bun:test';
import { Duration, Effect, Fiber, Option, Stream } from 'effect';
import type { Layer } from 'effect';
import { LockLostError, QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { ClaimResult, NewJob } from '../../src/backend/queue-backend.service.ts';
import { JobState, QueueEventType } from '../../src/job/job.type.ts';
import type { JobRecord, StoredJobOptions } from '../../src/job/job.type.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';

const OPTIONS: StoredJobOptions = {
  attempts: 3,
  backoff: { type: 'fixed', delay: 10 },
  removeOnComplete: false,
  removeOnFail: false,
};
const LOCK_MS = 5_000;

function newJob(id: string, overrides: Partial<NewJob> = {}): NewJob {
  return { id, data: JSON.stringify({ id }), options: OPTIONS, priority: 0, delayMs: 0, ...overrides };
}

function expectClaimedMany(result: ClaimResult): ReadonlyArray<JobRecord> {
  if (result._tag !== 'Claimed') {
    throw new Error(`Expected claimed jobs, got ${result._tag}`);
  }
  return result.jobs;
}

function expectClaimed(result: ClaimResult): JobRecord {
  const [job, ...rest] = expectClaimedMany(result);
  if (job === undefined || rest.length > 0) {
    throw new Error(`Expected exactly one claimed job, got ${rest.length + (job === undefined ? 0 : 1)}`);
  }
  return job;
}

function claim(queue: string, token: string, lockMs = LOCK_MS) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.claim(queue, { token, lockMs }));
}

function getJobOrFail(queue: string, id: string) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.getJob(queue, id)).pipe(
    Effect.map(Option.getOrThrow),
  );
}

/**
 * The behaviour every `QueueBackend` must have. Run it from a spec file with a layer that builds the backend.
 */
export function backendConformance(name: string, layer: Layer.Layer<QueueBackend, unknown>): void {
  function test(title: string, body: (queue: string) => Effect.Effect<void, unknown, QueueBackend>, timeout = 10_000) {
    it(title, async () => await runTest(layer, body(uniqueQueueName(name))), timeout);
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
          expect(yield* backend.getCounts(queue)).toEqual({
            waiting: 1,
            delayed: 0,
            active: 0,
            completed: 0,
            failed: 0,
          });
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

          expect(yield* backend.retryJob(queue, 'a')).toBe(true);
          const requeued = yield* getJobOrFail(queue, 'a');
          expect(requeued.state).toBe(JobState.WAITING);
          expect(requeued.attemptsMade).toBe(0);
          expect(yield* backend.retryJob(queue, 'a')).toBe(false);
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
          expect(result).toEqual({ requeued: ['a'], failed: [] });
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

      test('runs the stalled sweep at most once per interval', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 10_000 });
          expectClaimed(yield* claim(queue, 't1', 50));
          yield* Effect.sleep('80 millis');
          const result = yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 10_000 });
          expect(result).toEqual({ requeued: [], failed: [] });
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
          expect(yield* backend.getCounts(queue)).toEqual({
            waiting: 0,
            delayed: 0,
            active: 1,
            completed: 0,
            failed: 0,
          });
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
          expect(yield* backend.getCounts(queue)).toEqual({
            waiting: 0,
            delayed: 0,
            active: 0,
            completed: 0,
            failed: 0,
          });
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
          const fiber = yield* backend.events(queue).pipe(Stream.take(4), Stream.runCollect, Effect.forkChild);
          yield* Effect.sleep('100 millis');
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't1'));
          yield* backend.updateProgress(queue, { id: 'a', token: 't1', progress: '50' });
          yield* backend.complete(queue, { id: 'a', token: 't1', result: 'null', retention: false });
          const events = yield* Fiber.join(fiber).pipe(Effect.timeout(Duration.seconds(5)));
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
          const first = yield* backend.events(queue).pipe(Stream.take(1), Stream.runCollect, Effect.forkChild);
          yield* Effect.sleep('100 millis');
          yield* backend.add(queue, [newJob('a')]);
          const [added] = yield* Fiber.join(first);
          yield* backend.add(queue, [newJob('b')]);
          const replay = yield* backend
            .events(queue, { after: added?.id })
            .pipe(Stream.take(1), Stream.runCollect, Effect.timeout(Duration.seconds(5)));
          expect(replay.map((event) => event.jobId)).toEqual(['b']);
        }));
    });
  });
}
