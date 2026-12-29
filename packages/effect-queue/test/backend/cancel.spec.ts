import { describe, expect, it } from '@effect/vitest';
import { Effect, Option } from 'effect';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { LockLostError, NewFlowChild, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { Deduplication } from '../../src/job/job.type.ts';
import {
  claim,
  claimMany,
  collectEvents,
  complete,
  expectClaimed,
  expectClaimedMany,
  expectEverySettlementRejected,
  expectLockLost,
  fail,
  finish,
  getJobOrFail,
  idsIn,
  LOCK_MS,
  newJob,
  OPTIONS,
  release,
  summarize,
} from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, NO_JOBS } from '../support/job-test.util.ts';

/** Every way in which the holder of a lock can end its claim, with the state it asks for. */
const SETTLEMENTS: Record<
  string,
  {
    readonly state: JobState;
    readonly run: (
      queue: string,
      id: string,
      token: string,
    ) => Effect.Effect<JobState, QueueBackendError | LockLostError, QueueBackend>;
  }
> = {
  completion: { state: JobState.COMPLETED, run: complete },
  failure: { state: JobState.FAILED, run: fail },
  retry: { state: JobState.WAITING, run: (queue, id, token) => retry(queue, id, token, 0) },
  'delayed retry': { state: JobState.DELAYED, run: (queue, id, token) => retry(queue, id, token, 60_000) },
  release: { state: JobState.WAITING, run: release },
};

function retry(queue: string, id: string, token: string, delayMs: number) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) =>
    backend.retry(queue, { id, token, delayMs, reason: 'try again', isAttempt: true }),
  );
}

/** Lets the locks held with `token` lapse. */
function lapse(queue: string, ids: ReadonlyArray<string>, token: string) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    const locks = ids.map((id) => ({ id, token }));
    expect(yield* backend.extendLocks(queue, locks, 1)).toEqual([]);
    yield* Effect.sleep('10 millis');
  });
}

function sweep(queue: string, maxStalledCount = 1) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) =>
    Effect.andThen(Effect.sleep('5 millis'), backend.recoverStalled(queue, { maxStalledCount, intervalMs: 1 })),
  );
}

function child(queue: string, id: string, overrides: Partial<NewFlowChild> = {}): NewFlowChild {
  return { queue, job: newJob(id), children: [], onFailure: 'fail', ...overrides };
}

const stateOf = (queue: string, id: string) => Effect.map(getJobOrFail(queue, id), (job) => job.state);

for (const [name, layer] of Object.entries(ALL_BACKENDS)) {
  describe(`cancelling on ${name}`, () => {
    function test(
      title: string,
      body: (queue: string) => Effect.Effect<void, unknown, QueueBackend>,
      timeout = 20_000,
    ) {
      it.live(title, () => runTest(layer, body(uniqueQueueName('cancel'))), timeout);
    }

    describe('a job that is not running', () => {
      test('ends as cancelled, from every state that a job waits in', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('waiting'), newJob('delayed', { delayMs: 20 })]);
          yield* backend.addFlow({ queue, job: newJob('parent'), children: [child(`${queue}-children`, 'child')] });
          const events = yield* collectEvents(queue, 3);
          for (const id of ['waiting', 'delayed', 'parent']) {
            expect(yield* backend.cancel(queue, id, { reason: `no more ${id}` })).toBe('cancelled');
            const job = yield* getJobOrFail(queue, id);
            expect(job).toMatchObject({
              state: JobState.CANCELLED,
              failedReason: `no more ${id}`,
              finishedAt: expect.any(Number) as number,
              attemptsMade: 0,
              attemptsStarted: 0,
            });
          }
          expect(summarize(yield* events)).toEqual(
            ['waiting', 'delayed', 'parent'].map((id) => ['cancelled', id, `no more ${id}`]),
          );
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, cancelled: 3 });
          expect(yield* idsIn(queue, JobState.CANCELLED)).toEqual(['parent', 'delayed', 'waiting']);
          yield* Effect.sleep('30 millis');
          expect(yield* claim(queue, 't')).toEqual({ _tag: 'Empty', nextDelayedInMs: undefined });
        }));

      test('has no reason when none is given, not even that of an earlier attempt', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't'));
          yield* retry(queue, 'a', 't', 0);
          expect((yield* getJobOrFail(queue, 'a')).failedReason).toBe('try again');
          const events = yield* collectEvents(queue, 1);
          expect(yield* backend.cancel(queue, 'a', {})).toBe('cancelled');
          const job = yield* getJobOrFail(queue, 'a');
          expect(job.failedReason).toBeUndefined();
          expect(job.attemptsMade).toBe(1);
          expect(summarize(yield* events)).toEqual([['cancelled', 'a', undefined]]);
        }));

      test('is left alone once it has ended, and when there is none', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('completed'), newJob('failed'), newJob('cancelled')]);
          yield* finish(queue, 'completed', {});
          yield* finish(queue, 'failed', { isFailure: true });
          expect(yield* backend.cancel(queue, 'cancelled', { reason: 'first' })).toBe('cancelled');
          for (const id of ['completed', 'failed', 'cancelled']) {
            const before = yield* getJobOrFail(queue, id);
            expect(yield* backend.cancel(queue, id, { reason: 'late' })).toBe('finished');
            expect(yield* getJobOrFail(queue, id)).toEqual(before);
          }
          expect(yield* backend.cancel(queue, 'missing', {})).toBe('not-found');
          expect(yield* backend.cancel(queue, 'missing', { children: true })).toBe('not-found');
          expect(yield* backend.getJob(queue, 'missing')).toEqual(Option.none());
          expect(yield* backend.getCancelRequests(queue)).toEqual([]);
        }));

      test('can be removed, and its id used again', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          yield* backend.cancel(queue, 'a', {});
          expect(yield* backend.add(queue, [newJob('a')])).toEqual([{ id: 'a', isDuplicate: true }]);
          expect(yield* backend.remove(queue, 'a')).toBe('removed');
          yield* backend.add(queue, [newJob('a')]);
          yield* finish(queue, 'a', {});
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, completed: 1 });
        }));
    });

    describe('a running job', () => {
      test('gets a request that its worker can read, and goes on until its run ends', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a'), newJob('b')]);
          expectClaimedMany(yield* claimMany(queue, 't', 2));
          expect(yield* backend.getCancelRequests(queue)).toEqual([]);
          expect(yield* backend.cancel(queue, 'a', { reason: 'first' })).toBe('requested');
          expect(yield* backend.cancel(queue, 'a', { reason: 'second' })).toBe('requested');
          expect(yield* backend.getCancelRequests(queue)).toEqual(['a']);
          expect(yield* stateOf(queue, 'a')).toBe(JobState.ACTIVE);
          // It is still held: its worker may take a while to stop.
          expect(yield* backend.extendLocks(queue, [{ id: 'a', token: 't' }], LOCK_MS)).toEqual([]);
          yield* backend.updateProgress(queue, { id: 'a', token: 't', progress: '50' });
          expect(yield* release(queue, 'a', 't')).toBe(JobState.CANCELLED);
          expect(yield* getJobOrFail(queue, 'a')).toMatchObject({ failedReason: 'first', progress: '50' });
          expect(yield* backend.getCancelRequests(queue)).toEqual([]);
          // The other one is not affected.
          expect(yield* complete(queue, 'b', 't')).toBe(JobState.COMPLETED);
        }));

      for (const [kind, settlement] of Object.entries(SETTLEMENTS)) {
        test(`ends as cancelled when a ${kind} comes after the request`, (queue) =>
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            yield* backend.add(queue, [newJob('a')]);
            expectClaimed(yield* claim(queue, 't'));
            const events = yield* collectEvents(queue, 2);
            expect(yield* backend.cancel(queue, 'a', { reason: 'enough' })).toBe('requested');
            expect(yield* settlement.run(queue, 'a', 't')).toBe(JobState.CANCELLED);
            const job = yield* getJobOrFail(queue, 'a');
            expect(job).toMatchObject({ state: JobState.CANCELLED, failedReason: 'enough', attemptsMade: 0 });
            expect(job.attemptsStarted).toBe(1);
            expect(job.result).toBeUndefined();
            expect(job.finishedAt).toBeGreaterThan(0);
            yield* expectEverySettlementRejected(queue, 'a', 't');
            expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, cancelled: 1 });
            yield* backend.add(queue, [newJob('next')]);
            expect(summarize(yield* events)).toEqual([
              ['cancelled', 'a', 'enough'],
              ['added', 'next', undefined],
            ]);
          }));

        test(`is what the ${kind} made of it when that comes before the cancellation`, (queue) =>
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            yield* backend.add(queue, [newJob('a')]);
            expectClaimed(yield* claim(queue, 't'));
            expect(yield* settlement.run(queue, 'a', 't')).toBe(settlement.state);
            const settled = yield* getJobOrFail(queue, 'a');
            const isFinished = settled.finishedAt !== undefined;
            expect(yield* backend.cancel(queue, 'a', {})).toBe(isFinished ? 'finished' : 'cancelled');
            const job = yield* getJobOrFail(queue, 'a');
            expect(job.state).toBe(isFinished ? settlement.state : JobState.CANCELLED);
            if (isFinished) {
              expect(job).toEqual(settled);
            }
            expect(yield* backend.getCancelRequests(queue)).toEqual([]);
            expect(yield* claim(queue, 't2')).toEqual({ _tag: 'Empty', nextDelayedInMs: undefined });
          }));

        test(`agrees with a ${kind} at the same moment on what came of it`, (queue) =>
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            const ids = Array.from({ length: 40 }, (_, i) => `job-${i}`);
            yield* backend.add(
              queue,
              ids.map((id) => newJob(id)),
            );
            expectClaimedMany(yield* claimMany(queue, 't', ids.length));
            const answers = yield* Effect.forEach(
              ids,
              (id, i) => {
                const settle = settlement.run(queue, id, 't');
                const cancel = backend.cancel(queue, id, {});
                return i % 2 === 0
                  ? Effect.all({ stored: settle, result: cancel }, { concurrency: 'unbounded' })
                  : Effect.all({ result: cancel, stored: settle }, { concurrency: 'unbounded' });
              },
              { concurrency: 'unbounded' },
            );
            const isFinal = settlement.state === JobState.COMPLETED || settlement.state === JobState.FAILED;
            for (const [i, { result, stored }] of answers.entries()) {
              expect([result, stored]).toEqual(
                result === 'requested'
                  ? ['requested', JobState.CANCELLED]
                  : [isFinal ? 'finished' : 'cancelled', settlement.state],
              );
              const isCancelled = result !== 'finished';
              expect(yield* stateOf(queue, `job-${i}`)).toBe(isCancelled ? JobState.CANCELLED : settlement.state);
            }
            expect(yield* backend.getCancelRequests(queue)).toEqual([]);
          }));
      }

      test('stays with whoever holds it: a settlement without the lock does not end it', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't'));
          yield* backend.cancel(queue, 'a', {});
          for (const { run } of Object.values(SETTLEMENTS)) {
            yield* expectLockLost(run(queue, 'a', 'other'));
          }
          expect(yield* stateOf(queue, 'a')).toBe(JobState.ACTIVE);
          expect(yield* backend.getCancelRequests(queue)).toEqual(['a']);
        }));

      test('is told apart in a batch of settlements', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const ids = ['a', 'b', 'c', 'd', 'e'];
          yield* backend.add(
            queue,
            ids.map((id) => newJob(id)),
          );
          expectClaimedMany(yield* claimMany(queue, 't', ids.length));
          yield* backend.cancel(queue, 'b', {});
          yield* backend.cancel(queue, 'd', {});
          const settled = yield* Effect.all(
            [
              complete(queue, 'a', 't'),
              complete(queue, 'b', 't'),
              Effect.flip(complete(queue, 'c', 'other')),
              fail(queue, 'd', 't'),
              retry(queue, 'e', 't', 60_000),
            ],
            { concurrency: 'unbounded' },
          );
          expect(settled).toEqual(
            ['completed', 'cancelled', { _tag: 'LockLostError', jobId: 'c' }, 'cancelled', 'delayed'].map((entry) =>
              typeof entry === 'string' ? entry : (expect.objectContaining(entry) as unknown),
            ),
          );
          expect(yield* backend.getCounts(queue)).toEqual({
            ...NO_JOBS,
            completed: 1,
            cancelled: 2,
            active: 1,
            delayed: 1,
          });
        }));

      test('loses its request with its run: a later job with its id is another one', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const job = newJob('a', { options: { ...OPTIONS, removeOnCancel: true } });
          yield* backend.add(queue, [job]);
          expectClaimed(yield* claim(queue, 't'));
          yield* backend.cancel(queue, 'a', {});
          expect(yield* release(queue, 'a', 't')).toBe(JobState.CANCELLED);
          expect(yield* backend.getJob(queue, 'a')).toEqual(Option.none());
          yield* backend.add(queue, [job]);
          expectClaimed(yield* claim(queue, 't2'));
          expect(yield* backend.getCancelRequests(queue)).toEqual([]);
          expect(yield* complete(queue, 'a', 't2')).toBe(JobState.COMPLETED);

          yield* backend.add(queue, [newJob('b')]);
          expectClaimed(yield* claim(queue, 't3'));
          yield* backend.cancel(queue, 'b', {});
          yield* backend.obliterate(queue);
          expect(yield* backend.getCancelRequests(queue)).toEqual([]);
          yield* backend.add(queue, [newJob('b')]);
          yield* finish(queue, 'b', {});
          expect(yield* stateOf(queue, 'b')).toBe(JobState.COMPLETED);
        }));
    });

    describe('a claim', () => {
      test('at the same moment either gets the job, which is then asked to stop, or does not', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const ids = Array.from({ length: 60 }, (_, i) => `job-${i}`);
          yield* backend.add(
            queue,
            ids.map((id) => newJob(id)),
          );
          const [results, ...claims] = yield* Effect.all(
            [
              Effect.forEach(ids, (id) => backend.cancel(queue, id, {}), { concurrency: 'unbounded' }),
              ...Array.from({ length: 6 }, (_, i) => claimMany(queue, `t${i}`, 7)),
            ],
            { concurrency: 'unbounded' },
          );
          const claimed = new Map(
            claims.flatMap((result, i) =>
              result._tag === 'Claimed' ? result.jobs.map((job) => [job.id, `t${i}`] as const) : [],
            ),
          );
          expect(results).toEqual(ids.map((id) => (claimed.has(id) ? 'requested' : 'cancelled')));
          expect([...(yield* backend.getCancelRequests(queue))].sort()).toEqual([...claimed.keys()].sort());
          for (const [id, token] of claimed) {
            expect(yield* complete(queue, id, token)).toBe(JobState.CANCELLED);
          }
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, cancelled: ids.length });
        }));
    });

    describe('a job whose worker is gone', () => {
      test('is cancelled by the stalled sweep, also when it would be failed', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a'), newJob('b')]);
          expectClaimedMany(yield* claimMany(queue, 't', 2));
          yield* backend.cancel(queue, 'a', { reason: 'enough' });
          yield* lapse(queue, ['a', 'b'], 't');
          // Its lock has lapsed, but the sweep is what ends it: its worker may still be running it.
          expect(yield* backend.cancel(queue, 'a', {})).toBe('requested');
          yield* expectLockLost(complete(queue, 'a', 't'));
          const events = yield* collectEvents(queue, 4);
          expect(yield* sweep(queue, 0)).toEqual({ requeued: [], failed: ['b'], cancelled: ['a'] });
          expect(yield* getJobOrFail(queue, 'a')).toMatchObject({
            state: JobState.CANCELLED,
            failedReason: 'enough',
            stalledCount: 1,
            attemptsMade: 0,
          });
          const own = summarize(yield* events).filter(([, id]) => id === 'a');
          expect(own).toEqual([
            ['stalled', 'a', undefined],
            ['cancelled', 'a', 'enough'],
          ]);
          expect(yield* backend.getCancelRequests(queue)).toEqual([]);
          expect(yield* sweep(queue)).toEqual({ requeued: [], failed: [], cancelled: [] });
        }));

      test('is cancelled where it is once the sweep has been there', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't'));
          yield* lapse(queue, ['a'], 't');
          expect((yield* sweep(queue)).requeued).toEqual(['a']);
          expect(yield* backend.cancel(queue, 'a', {})).toBe('cancelled');
          expect(yield* claim(queue, 't2')).toEqual({ _tag: 'Empty', nextDelayedInMs: undefined });
        }));

      test('is cancelled once when a sweep and the cancellations come at the same moment', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const ids = Array.from({ length: 40 }, (_, i) => `job-${String(i).padStart(2, '0')}`);
          yield* backend.add(
            queue,
            ids.map((id) => newJob(id)),
          );
          expectClaimedMany(yield* claimMany(queue, 't', ids.length));
          yield* lapse(queue, ids, 't');
          yield* Effect.sleep('5 millis');
          const [first, results] = yield* Effect.all(
            [
              backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 1 }),
              Effect.forEach(ids, (id) => backend.cancel(queue, id, {}), { concurrency: 'unbounded' }),
            ],
            { concurrency: 'unbounded' },
          );
          const second = yield* sweep(queue);
          // One that the sweep had requeued was cancelled at once. The others were asked for, and a sweep ended them.
          const requested = ids.filter((_, i) => results[i] === 'requested');
          expect(first.requeued.toSorted()).toEqual(ids.filter((_, i) => results[i] === 'cancelled'));
          expect([...first.cancelled, ...second.cancelled].sort()).toEqual(requested);
          expect([...first.failed, ...second.failed, ...second.requeued]).toEqual([]);
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, cancelled: ids.length });
        }));

      test('leaves the jobs that nobody cancelled to the sweep', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.addFlow({
            queue,
            job: newJob('parent'),
            children: [child(queue, 'a'), child(queue, 'b'), child(queue, 'c')],
          });
          expectClaimedMany(yield* claimMany(queue, 't', 3));
          yield* backend.cancel(queue, 'b', {});
          yield* lapse(queue, ['a', 'b', 'c'], 't');
          const result = yield* sweep(queue);
          expect(result.requeued.toSorted()).toEqual(['a', 'c']);
          expect(result.cancelled).toEqual(['b']);
          expect((yield* getJobOrFail(queue, 'parent')).failedReason).toBe(`child job b on ${queue} failed: cancelled`);
        }));
    });

    describe('retention', () => {
      test('follows removeOnCancel, and removeOnFail without it', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const add = (id: string, options: object) =>
            backend.add(queue, [newJob(id, { options: { ...OPTIONS, ...options } })]);
          yield* add('kept', { removeOnFail: true, removeOnCancel: false });
          yield* add('gone', { removeOnCancel: true });
          yield* add('failing', { removeOnFail: true });
          for (const id of ['kept', 'gone', 'failing']) {
            expect(yield* backend.cancel(queue, id, {})).toBe('cancelled');
          }
          expect(yield* idsIn(queue, JobState.CANCELLED)).toEqual(['kept']);
          expect(yield* backend.getJob(queue, 'gone')).toEqual(Option.none());
          expect((yield* getJobOrFail(queue, 'kept')).options.removeOnCancel).toBe(false);

          yield* add('b', {});
          yield* add('c', { removeOnCancel: { count: 2 } });
          yield* backend.cancel(queue, 'b', {});
          expectClaimed(yield* claim(queue, 't'));
          yield* backend.cancel(queue, 'c', {});
          yield* release(queue, 'c', 't');
          expect(yield* idsIn(queue, JobState.CANCELLED)).toEqual(['c', 'b']);
          expect(yield* backend.getJob(queue, 'kept')).toEqual(Option.none());
        }));
    });

    describe('a job of a flow', () => {
      test('counts as a failed child: it fails its parent, or does not, as onFailure says', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const children = `${queue}-children`;
          for (const onFailure of ['fail', 'ignore'] as const) {
            yield* backend.addFlow({
              queue,
              job: newJob(onFailure),
              children: [child(children, `${onFailure}-child`, { onFailure })],
            });
            expect(yield* backend.cancel(children, `${onFailure}-child`, { reason: 'enough' })).toBe('cancelled');
            expect(yield* backend.getChildren(queue, onFailure)).toEqual([
              {
                queue: children,
                id: `${onFailure}-child`,
                onFailure,
                state: 'failed',
                result: undefined,
                failedReason: 'cancelled: enough',
              },
            ]);
          }
          expect(yield* getJobOrFail(queue, 'fail')).toMatchObject({
            state: JobState.FAILED,
            failedReason: `child job fail-child on ${children} failed: cancelled: enough`,
          });
          expect(expectClaimed(yield* claim(queue, 't')).id).toBe('ignore');
          yield* backend.obliterate(children);
        }));

      test('decides for its parent once its run has ended, not when it is asked to stop', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.addFlow({ queue, job: newJob('parent'), children: [child(queue, 'child')] });
          expectClaimed(yield* claim(queue, 't'));
          expect(yield* backend.cancel(queue, 'child', {})).toBe('requested');
          expect(yield* stateOf(queue, 'parent')).toBe(JobState.WAITING_CHILDREN);
          yield* complete(queue, 'child', 't');
          expect(yield* stateOf(queue, 'parent')).toBe(JobState.FAILED);
        }));

      test('leaves its children running when it is cancelled alone, and they do not bring it back', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.addFlow({
            queue,
            job: newJob('parent'),
            children: [child(queue, 'a'), child(queue, 'b')],
          });
          expect(yield* backend.cancel(queue, 'parent', {})).toBe('cancelled');
          yield* finish(queue, 'a', {});
          yield* finish(queue, 'b', { isFailure: true });
          expect(yield* stateOf(queue, 'parent')).toBe(JobState.CANCELLED);
          expect((yield* backend.getChildren(queue, 'parent')).map(({ state }) => state)).toEqual([
            'completed',
            'failed',
          ]);
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, completed: 1, failed: 1, cancelled: 1 });
        }));

      test('takes the unfinished jobs below it along with children: true, on every queue', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const other = `${queue}-other`;
          yield* backend.addFlow({
            queue,
            job: newJob('grandparent'),
            children: [
              child(queue, 'root', {
                onFailure: 'ignore',
                children: [
                  child(other, 'running'),
                  child(queue, 'middle', {
                    children: [
                      child(other, 'done'),
                      child(other, 'late', { job: newJob('late', { delayMs: 60_000 }) }),
                    ],
                  }),
                  child(queue, 'waiting'),
                ],
              }),
              child(queue, 'sibling', { job: newJob('sibling', { delayMs: 60_000 }) }),
            ],
          });
          expect(expectClaimed(yield* claim(other, 't')).id).toBe('running');
          yield* finish(other, 'done', {});
          expect(yield* backend.cancel(queue, 'root', { children: true, reason: 'enough' })).toBe('cancelled');
          for (const [on, id] of [
            [queue, 'root'],
            [queue, 'middle'],
            [queue, 'waiting'],
            [other, 'late'],
          ] as const) {
            expect(yield* getJobOrFail(on, id)).toMatchObject({ state: JobState.CANCELLED, failedReason: 'enough' });
          }
          expect(yield* stateOf(other, 'done')).toBe(JobState.COMPLETED);
          expect(yield* stateOf(other, 'running')).toBe(JobState.ACTIVE);
          expect(yield* backend.getCancelRequests(other)).toEqual(['running']);
          expect(yield* complete(other, 'running', 't')).toBe(JobState.CANCELLED);
          // What is above it, and beside it, goes on.
          expect(yield* stateOf(queue, 'grandparent')).toBe(JobState.WAITING_CHILDREN);
          expect(yield* stateOf(queue, 'sibling')).toBe(JobState.DELAYED);
          yield* backend.obliterate(other);
        }));

      test('reaches the unfinished jobs below ones that have ended already', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.addFlow({
            queue,
            job: newJob('root'),
            children: [child(queue, 'middle', { children: [child(queue, 'first'), child(queue, 'second')] })],
          });
          yield* finish(queue, 'first', { isFailure: true });
          expect(yield* stateOf(queue, 'root')).toBe(JobState.FAILED);
          expect(yield* backend.cancel(queue, 'root', { children: true })).toBe('finished');
          expect(yield* stateOf(queue, 'root')).toBe(JobState.FAILED);
          expect(yield* stateOf(queue, 'middle')).toBe(JobState.FAILED);
          expect(yield* stateOf(queue, 'second')).toBe(JobState.CANCELLED);
        }));

      test('does not take along a job that has the id of a child that is gone', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.addFlow({
            queue,
            job: newJob('root'),
            children: [child(queue, 'a', { onFailure: 'ignore' }), child(queue, 'b')],
          });
          yield* backend.remove(queue, 'a');
          yield* backend.add(queue, [newJob('a')]);
          yield* backend.cancel(queue, 'root', { children: true });
          expect(yield* stateOf(queue, 'a')).toBe(JobState.WAITING);
          expect(yield* stateOf(queue, 'b')).toBe(JobState.CANCELLED);
        }));

      test('ends in one way when its children end while the whole flow is cancelled', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const flows = Array.from({ length: 12 }, (_, i) => `flow-${i}`);
          yield* Effect.forEach(flows, (flow) =>
            backend.addFlow({
              queue,
              job: newJob(flow),
              children: ['a', 'b', 'c'].map((leaf) =>
                child(queue, `${flow}/${leaf}`, { children: [child(queue, `${flow}/${leaf}/leaf`)] }),
              ),
            }),
          );
          const leaves = expectClaimedMany(yield* claimMany(queue, 't', 100)).map((job) => job.id);
          expect(leaves).toHaveLength(flows.length * 3);
          yield* Effect.all(
            [
              Effect.forEach(leaves, (id, i) => (i % 3 === 0 ? fail(queue, id, 't') : complete(queue, id, 't')), {
                concurrency: 'unbounded',
              }),
              Effect.forEach(flows, (flow) => backend.cancel(queue, flow, { children: true }), {
                concurrency: 'unbounded',
              }),
            ],
            { concurrency: 'unbounded' },
          );
          const counts = yield* backend.getCounts(queue);
          expect({ ...counts, completed: 0, failed: 0, cancelled: 0 }).toEqual(NO_JOBS);
          expect(counts.completed + counts.failed + counts.cancelled).toBe(flows.length * 7);
          expect(yield* backend.getCancelRequests(queue)).toEqual([]);
        }));
    });

    describe('a job with a deduplication key', () => {
      const dedup = (mode: 'until-finished' | 'debounce' | 'keep-last'): Partial<ReturnType<typeof newJob>> => ({
        deduplication: { id: 'key', mode } satisfies Deduplication,
      });

      for (const mode of ['until-finished', 'debounce', 'keep-last'] as const) {
        test(`frees the key of ${mode}, whether it runs or not`, (queue) =>
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            yield* backend.add(queue, [newJob('a', dedup(mode))]);
            expect(yield* backend.cancelByDeduplication(queue, 'key', { reason: 'enough' })).toBe('cancelled');
            expect((yield* getJobOrFail(queue, 'a')).failedReason).toBe('enough');
            expect(yield* backend.getDeduplicationJob(queue, 'key')).toBeUndefined();
            expect(yield* backend.cancelByDeduplication(queue, 'key', {})).toBe('not-found');

            expect(yield* backend.add(queue, [newJob('b', dedup(mode))])).toEqual([{ id: 'b', isDuplicate: false }]);
            expectClaimed(yield* claim(queue, 't'));
            if (mode === 'debounce') {
              // It let go of the key when it started.
              expect(yield* backend.cancelByDeduplication(queue, 'key', {})).toBe('not-found');
              return;
            }
            expect(yield* backend.cancelByDeduplication(queue, 'key', {})).toBe('requested');
            // Until it has stopped, another run could overlap with it.
            expect(yield* backend.getDeduplicationJob(queue, 'key')).toBe('b');
            expect(yield* release(queue, 'b', 't')).toBe(JobState.CANCELLED);
            expect(yield* backend.getDeduplicationJob(queue, 'key')).toBeUndefined();
          }));
      }

      test('makes way for the dispatch that keep-last set aside', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a', dedup('keep-last'))]);
          expectClaimed(yield* claim(queue, 't'));
          yield* backend.add(queue, [newJob('b', dedup('keep-last'))]);
          expect(yield* backend.cancel(queue, 'a', {})).toBe('requested');
          expect(yield* backend.getJob(queue, 'b')).toEqual(Option.none());
          expect(yield* release(queue, 'a', 't')).toBe(JobState.CANCELLED);
          expect(yield* backend.getDeduplicationJob(queue, 'key')).toBe('b');
          expect(expectClaimed(yield* claim(queue, 't2')).id).toBe('b');

          // The same when nobody is left to end the run, and for a job that was put back since.
          yield* backend.add(queue, [newJob('c', dedup('keep-last'))]);
          yield* backend.cancel(queue, 'b', {});
          yield* lapse(queue, ['b'], 't2');
          expect((yield* sweep(queue)).cancelled).toEqual(['b']);
          expect(expectClaimed(yield* claim(queue, 't3')).id).toBe('c');
          yield* backend.add(queue, [newJob('d', dedup('keep-last'))]);
          yield* release(queue, 'c', 't3');
          expect(yield* backend.cancel(queue, 'c', {})).toBe('cancelled');
          expect(expectClaimed(yield* claim(queue, 't4')).id).toBe('d');
        }));

      test('keeps a throttle key for its time, and no dispatch brings it back', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const throttled = { deduplication: { id: 'key', mode: 'throttle', ttlMs: 60_000 } } as const;
          yield* backend.add(queue, [newJob('a', throttled)]);
          expect(yield* backend.cancelByDeduplication(queue, 'key', {})).toBe('cancelled');
          expect(yield* backend.cancelByDeduplication(queue, 'key', {})).toBe('finished');
          expect(yield* backend.add(queue, [newJob('b', throttled)])).toEqual([{ id: 'a', isDuplicate: true }]);
          // Debounce replaces a job that has not started, which this one never will.
          expect(yield* backend.add(queue, [newJob('c', dedup('debounce'))])).toEqual([
            { id: 'c', isDuplicate: false },
          ]);
          expect(yield* stateOf(queue, 'a')).toBe(JobState.CANCELLED);
          expect(expectClaimed(yield* claim(queue, 't')).id).toBe('c');
        }));

      test('is not mistaken for a job that has the id of the one that took the key', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const deduplication = { id: 'key', mode: 'throttle', ttlMs: 60_000 } as const;
          yield* backend.add(queue, [newJob('a', { deduplication })]);
          yield* finish(queue, 'a', { retention: true });
          yield* backend.add(queue, [newJob('a')]);
          expect(yield* backend.cancelByDeduplication(queue, 'key', {})).toBe('not-found');
          expect(yield* stateOf(queue, 'a')).toBe(JobState.WAITING);
        }));

      test('cancels whichever job has the key while others take it over', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          for (let i = 0; i < 30; i++) {
            yield* backend.add(queue, [newJob(`a${i}`, dedup('until-finished'))]);
            const [result, [added]] = yield* Effect.all(
              [
                backend.cancelByDeduplication(queue, 'key', {}),
                Effect.andThen(
                  backend.cancel(queue, `a${i}`, {}),
                  backend.add(queue, [newJob(`b${i}`, dedup('until-finished'))]),
                ),
              ],
              { concurrency: 'unbounded' },
            );
            expect(added).toEqual({ id: `b${i}`, isDuplicate: false });
            // It saw the key with the first job, with none, or with the second.
            expect(['cancelled', 'not-found']).toContain(result);
            yield* backend.cancel(queue, `b${i}`, {});
            expect(yield* backend.getDeduplicationJob(queue, 'key')).toBeUndefined();
          }
        }));
    });
  });
}
