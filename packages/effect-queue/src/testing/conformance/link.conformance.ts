import { Effect, Option } from 'effect';
import type { Scope } from 'effect';
import { packCancel, reporterQueue, standInIdOf, standInQueue } from '../../backend/link.util.ts';
import { QueueBackend } from '../../backend/queue-backend.service.ts';
import type { NewFlow, NewFlowChild } from '../../backend/queue-backend.service.ts';
import { JobState } from '../../job/job.type.ts';
import {
  claim,
  complete,
  expectClaimed,
  expectLockLost,
  fail,
  getJobOrFail,
  LOCK_MS,
  newJob,
  NO_JOBS,
  timeWait,
} from './step.util.ts';
import { expect, uniqueQueueName } from './suite.util.ts';
import type { Suite } from './suite.util.ts';

const backendOf = Effect.service(QueueBackend);

function child(queue: string, id: string, overrides: Partial<NewFlowChild> = {}): NewFlowChild {
  return { queue, job: newJob(id), children: [], onFailure: 'fail', ...overrides };
}

const stateOf = (queue: string, id: string) =>
  Effect.map(
    Effect.flatMap(backendOf, (backend) => backend.getJob(queue, id)),
    Option.match({ onNone: () => 'gone', onSome: (job) => String(job.state) }),
  );

/** Claims a stand-in and puts it off, as whoever carries it over does. */
function carryOver(queue: string, id: string) {
  return Effect.gen(function* () {
    const backend = yield* backendOf;
    expect(expectClaimed(yield* claim(queue, 'carrier')).id).toBe(id);
    yield* backend.retry(queue, { id, token: 'carrier', delayMs: 60_000, reason: undefined, isAttempt: false });
  });
}

export function linkConformance({ describe, it, name }: Suite): void {
  describe(`what links to another store need of ${name}`, () => {
    function test(
      title: string,
      body: (queue: string, standIns: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
    ) {
      const queue = uniqueQueueName('link');
      it(title, body(queue, standInQueue(queue)), 20_000);
    }

    test('names the child in the reason of a parent that its stand-in fails', (queue, standIns) =>
      Effect.gen(function* () {
        const backend = yield* backendOf;
        const id = standInIdOf('unique', { queue: 'email-send', id: 'a{b}c' });
        yield* backend.addFlow({ queue, job: newJob('parent'), children: [child(standIns, id)] });
        expectClaimed(yield* claim(standIns, 't'));
        yield* fail(standIns, id, 't');
        expect((yield* getJobOrFail(queue, 'parent')).failedReason).toBe(
          `child job a{b}c on email-send in the store ${queue} failed: boom`,
        );
      }));

    describe('claimJobs', () => {
      test('claims the jobs that wait or are delayed, and no others', (queue) =>
        Effect.gen(function* () {
          const backend = yield* backendOf;
          yield* backend.add(queue, [newJob('active')]);
          expectClaimed(yield* claim(queue, 'other'));
          yield* backend.add(queue, [newJob('done')]);
          expectClaimed(yield* claim(queue, 'other'));
          yield* complete(queue, 'done', 'other');
          yield* backend.add(queue, [newJob('first'), newJob('second'), newJob('later', { delayMs: 60_000 })]);
          yield* backend.addFlow({ queue, job: newJob('parent'), children: [child(`${queue}-child`, 'c')] });
          yield* backend.pause(queue);
          const ids = ['later', 'missing', 'active', 'done', 'parent', 'second'];
          const claimed = yield* backend.claimJobs(queue, ids, { token: 'mine', lockMs: LOCK_MS });
          expect(claimed.map((job) => job.id).sort()).toEqual(['later', 'second']);
          expect(claimed.every((job) => job.state === JobState.ACTIVE && job.attemptsStarted === 1)).toBe(true);
          expect(yield* backend.getCounts(queue)).toEqual({
            ...NO_JOBS,
            active: 3,
            waiting: 1,
            completed: 1,
            'waiting-children': 1,
          });
          yield* expectLockLost(complete(queue, 'active', 'mine'));
          expect(yield* complete(queue, 'later', 'mine')).toBe(JobState.COMPLETED);
          expect(yield* fail(queue, 'second', 'mine')).toBe(JobState.FAILED);
          yield* backend.resume(queue);
          expect(expectClaimed(yield* claim(queue, 't')).id).toBe('first');
          expect(yield* claim(queue, 't')).toEqual({ _tag: 'Empty', nextDelayedInMs: undefined });
        }));

      test('gives a job to one of those who claim it at once, and back when the lock lapses', (queue) =>
        Effect.gen(function* () {
          const backend = yield* backendOf;
          yield* backend.add(queue, [newJob('a', { delayMs: 60_000 })]);
          const claims = yield* Effect.forEach(
            Array.from({ length: 8 }, (_, i) => `t${i}`),
            (token) => backend.claimJobs(queue, ['a'], { token, lockMs: 20 }),
            { concurrency: 'unbounded' },
          );
          expect(claims.flat()).toHaveLength(1);
          yield* Effect.sleep('30 millis');
          const swept = yield* backend.recoverStalled(queue, { maxStalledCount: 5, intervalMs: 1 });
          expect(swept.requeued).toEqual(['a']);
          expect(expectClaimed(yield* claim(queue, 't')).attemptsStarted).toBe(2);
        }));

      test('frees the key of a debounce, like any claim', (queue) =>
        Effect.gen(function* () {
          const backend = yield* backendOf;
          const debounced = (id: string) =>
            newJob(id, { deduplication: { id: 'k', mode: 'debounce', ttlMs: 60_000 }, delayMs: 60_000 });
          yield* backend.add(queue, [debounced('a')]);
          expect(yield* backend.claimJobs(queue, ['a'], { token: 't', lockMs: LOCK_MS })).toHaveLength(1);
          expect(yield* backend.add(queue, [debounced('b')])).toEqual([{ id: 'b', isDuplicate: false }]);
        }));

      test('claims nothing for no ids', (queue) =>
        Effect.gen(function* () {
          const backend = yield* backendOf;
          expect(yield* backend.claimJobs(queue, [], { token: 't', lockMs: LOCK_MS })).toEqual([]);
        }));
    });

    describe('addFlows with a deadline', () => {
      // More jobs than Redis adds in one script, so that it goes the other way as well.
      for (const size of [1, 300]) {
        test(`adds ${size} job(s) until then and none after`, (queue) =>
          Effect.gen(function* () {
            const backend = yield* backendOf;
            const flow = (id: string): NewFlow => ({
              queue,
              job: newJob(id),
              children: Array.from({ length: size }, (_, i) => child(`${queue}-child`, `${id}-${i}`)),
            });
            const now = yield* backend.time(queue);
            const late = yield* Effect.flip(backend.addFlows([flow('late')], { notAfter: now - 1 }));
            expect(late._tag).toBe('QueueBackendError');
            expect(yield* stateOf(queue, 'late')).toBe('gone');
            expect(yield* backend.getCounts(`${queue}-child`)).toEqual(NO_JOBS);
            expect(yield* backend.addFlows([flow('early')], { notAfter: now + 60_000 })).toEqual({
              _tag: 'Added',
              isDuplicate: [false],
            });
            expect(yield* backend.getCounts(`${queue}-child`)).toEqual({ ...NO_JOBS, waiting: size });
          }));
      }
    });

    describe('a stand-in', () => {
      const parentOf = (queue: string, standIns: string): NewFlow => ({
        queue,
        job: newJob('parent'),
        children: [child(standIns, 's')],
      });

      test('is cancelled like any job before it was claimed', (queue, standIns) =>
        Effect.gen(function* () {
          const backend = yield* backendOf;
          yield* backend.addFlow(parentOf(queue, standIns));
          expect(yield* backend.cancel(queue, 'parent', { children: true })).toBe('cancelled');
          expect(yield* stateOf(standIns, 's')).toBe('cancelled');
        }));

      test('hands a cancellation to whoever claims it next, once it was claimed', (queue, standIns) =>
        Effect.gen(function* () {
          const backend = yield* backendOf;
          yield* backend.addFlow(parentOf(queue, standIns));
          yield* carryOver(standIns, 's');
          const waiter = yield* backend.waiter(standIns);
          const cancel = backend.cancel(queue, 'parent', { children: true, reason: 'too "late"' });
          expect(yield* timeWait(waiter, 5_000, cancel)).toBeLessThan(2_000);
          expect(yield* stateOf(queue, 'parent')).toBe('cancelled');
          const job = expectClaimed(yield* claim(standIns, 't'));
          expect(job).toMatchObject({ id: 's', progress: packCancel('too "late"') });
          expect(yield* backend.cancel(standIns, 's', { reason: 'again' })).toBe('requested');
          yield* expectLockLost(complete(standIns, 's', 't'));
          expect(expectClaimed(yield* claim(standIns, 'u')).progress).toBe(packCancel('again'));
          expect(yield* fail(standIns, 's', 'u')).toBe(JobState.FAILED);
          expect(yield* backend.cancel(standIns, 's', {})).toBe('finished');
        }));

      test('is taken from its holder by a cancellation, whose next step is refused', (queue, standIns) =>
        Effect.gen(function* () {
          const backend = yield* backendOf;
          yield* backend.addFlow(parentOf(queue, standIns));
          expectClaimed(yield* claim(standIns, 'carrier'));
          expect(yield* backend.cancel(queue, 'parent', { children: true })).toBe('cancelled');
          yield* expectLockLost(
            backend.retry(standIns, {
              id: 's',
              token: 'carrier',
              delayMs: 60_000,
              reason: undefined,
              isAttempt: false,
            }),
          );
          expect(yield* stateOf(standIns, 's')).toBe('waiting');
          expect(yield* backend.getCounts(standIns)).toEqual({ ...NO_JOBS, waiting: 1 });
          expect(expectClaimed(yield* claim(standIns, 't')).progress).toBe(packCancel(''));
          expect(yield* backend.getCancelRequests(standIns)).toEqual([]);
        }));

      test('counts as running for those who remove its flow, once it was claimed', (queue, standIns) =>
        Effect.gen(function* () {
          const backend = yield* backendOf;
          yield* backend.addFlow(parentOf(queue, standIns));
          yield* carryOver(standIns, 's');
          expect(yield* backend.removePendingChildren(queue, 'parent')).toBe(0);
          expect(yield* backend.remove(queue, 'parent', { children: true })).toBe('active');
          expect(yield* stateOf(standIns, 's')).toBe('delayed');
          expect(yield* backend.claimJobs(standIns, ['s'], { token: 't', lockMs: LOCK_MS })).toHaveLength(1);
          yield* fail(standIns, 's', 't');
          expect(yield* backend.remove(queue, 'parent', { children: true })).toBe('removed');
          expect(yield* stateOf(standIns, 's')).toBe('gone');
        }));

      test('goes with its flow before it was claimed', (queue, standIns) =>
        Effect.gen(function* () {
          const backend = yield* backendOf;
          yield* backend.addFlow(parentOf(queue, standIns));
          expect(yield* backend.removePendingChildren(queue, 'parent')).toBe(1);
          expect(yield* stateOf(standIns, 's')).toBe('gone');
          expect(yield* stateOf(queue, 'parent')).toBe('waiting');
        }));
    });

    describe('a reporter', () => {
      for (const isFailure of [false, true]) {
        test(`that has ${isFailure ? 'failed' : 'completed'} runs again when its child is retried`, (queue) =>
          Effect.gen(function* () {
            const backend = yield* backendOf;
            const reporters = reporterQueue(queue);
            yield* backend.addFlow({
              queue: reporters,
              job: newJob('r'),
              children: [child(queue, 'c', { onFailure: 'ignore' })],
            });
            expectClaimed(yield* claim(queue, 't'));
            yield* fail(queue, 'c', 't');
            expectClaimed(yield* claim(reporters, 'r1'));
            yield* isFailure ? fail(reporters, 'r', 'r1') : complete(reporters, 'r', 'r1');
            expect(yield* backend.retryJob(queue, 'c')).toBe('retried');
            const waiting = yield* getJobOrFail(reporters, 'r');
            expect(waiting).toMatchObject({ state: JobState.WAITING_CHILDREN, finishedAt: undefined });
            expectClaimed(yield* claim(queue, 'u'));
            yield* complete(queue, 'c', 'u');
            expect(expectClaimed(yield* claim(reporters, 'r2')).id).toBe('r');
            expect(yield* backend.getChildren(reporters, 'r')).toMatchObject([{ state: 'completed' }]);
          }));
      }

      for (const place of [JobState.ACTIVE, JobState.WAITING, JobState.DELAYED]) {
        test(`that is ${place} waits again when its failed child is retried, and is taken from its holder`, (queue) =>
          Effect.gen(function* () {
            const backend = yield* backendOf;
            const reporters = reporterQueue(queue);
            yield* backend.addFlow({
              queue: reporters,
              job: newJob('r'),
              children: [child(queue, 'c', { onFailure: 'ignore' })],
            });
            expectClaimed(yield* claim(queue, 't'));
            yield* fail(queue, 'c', 't');
            if (place !== JobState.WAITING) {
              expectClaimed(yield* claim(reporters, 'r1'));
            }
            if (place === JobState.DELAYED) {
              yield* backend.retry(reporters, {
                id: 'r',
                token: 'r1',
                delayMs: 60_000,
                reason: undefined,
                isAttempt: false,
              });
            }
            expect(yield* stateOf(reporters, 'r')).toBe(place);
            expect(yield* backend.retryJob(queue, 'c')).toBe('retried');
            expect(yield* backend.getCounts(reporters)).toEqual({ ...NO_JOBS, 'waiting-children': 1 });
            yield* expectLockLost(fail(reporters, 'r', 'r1'));
            expect(yield* claim(reporters, 'r2')).toEqual({ _tag: 'Empty', nextDelayedInMs: undefined });
            expectClaimed(yield* claim(queue, 'u'));
            yield* complete(queue, 'c', 'u');
            yield* expectLockLost(fail(reporters, 'r', 'r1'));
            expect(expectClaimed(yield* claim(reporters, 'r2')).id).toBe('r');
            expect(yield* backend.getChildren(reporters, 'r')).toMatchObject([{ state: 'completed' }]);
            expect(yield* complete(reporters, 'r', 'r2')).toBe(JobState.COMPLETED);
          }));
      }

      test('is told of a child that is gone, whichever way', (queue) =>
        Effect.gen(function* () {
          const backend = yield* backendOf;
          const reporters = reporterQueue(queue);
          for (const id of ['removed', 'obliterated', 'cancelled']) {
            yield* backend.addFlow({
              queue: reporters,
              job: newJob(`r-${id}`),
              children: [child(queue, id, { onFailure: 'ignore' })],
            });
          }
          yield* backend.remove(queue, 'removed');
          yield* backend.cancel(queue, 'cancelled', { reason: 'why' });
          yield* backend.obliterate(queue);
          for (const [id, failedReason] of [
            ['removed', 'removed before it finished'],
            ['cancelled', 'cancelled: why'],
            ['obliterated', 'removed before it finished'],
          ] as const) {
            expect(yield* stateOf(reporters, `r-${id}`)).toBe('waiting');
            expect(yield* backend.getChildren(reporters, `r-${id}`)).toMatchObject([{ state: 'failed', failedReason }]);
          }
        }));
    });
  });
}
