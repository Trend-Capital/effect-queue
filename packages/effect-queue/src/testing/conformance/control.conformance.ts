import { Effect, Fiber, Option, Stream } from 'effect';
import type { Scope } from 'effect';
import { QueueBackend } from '../../backend/queue-backend.service.ts';
import type { NewDeduplication, NewFlowChild, QueueBackendError } from '../../backend/queue-backend.service.ts';
import { JobState } from '../../job/job.type.ts';
import {
  claim,
  claimIds,
  claimMany,
  collectEvents,
  complete,
  drain,
  expectClaimed,
  expectClaimedMany,
  fail,
  finish,
  getJobOrFail,
  idsIn,
  LOCK_MS,
  MAX_PRIORITY,
  newJob,
  summarize,
  timeWait,
  NO_JOBS,
} from './step.util.ts';
import { expect, uniqueQueueName } from './suite.util.ts';
import type { Suite } from './suite.util.ts';

const HOUR = 3_600_000;
const STATES = Object.values(JobState);
const FINISHED = [JobState.COMPLETED, JobState.FAILED, JobState.CANCELLED] as const;

function child(queue: string, id: string, overrides: Partial<NewFlowChild> = {}): NewFlowChild {
  return { queue, job: newJob(id), children: [], onFailure: 'fail', ...overrides };
}

const stateOf = (queue: string, id: string) =>
  Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.getJob(queue, id)).pipe(
    Effect.map((job) => Option.getOrUndefined(job)?.state),
  );

const range = (count: number) => Array.from({ length: count }, (_, i) => i);

/** Puts a job in a state, on a queue where no other job waits. */
function put(queue: string, id: string, state: JobState) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    if (state === JobState.WAITING_CHILDREN) {
      yield* backend.addFlow({ queue, job: newJob(id), children: [child(`${queue}-children`, `${id}-child`)] });
      return;
    }
    yield* backend.add(queue, [newJob(id, { delayMs: state === JobState.DELAYED ? HOUR : 0 })]);
    if (state === JobState.CANCELLED) {
      yield* backend.cancel(queue, id, { reason: 'not needed' });
    } else if (state === JobState.ACTIVE) {
      expectClaimed(yield* claim(queue, 't'));
    } else if (state === JobState.COMPLETED || state === JobState.FAILED) {
      yield* finish(queue, id, { isFailure: state === JobState.FAILED });
    }
  });
}

/** Has every job of the queue claimed and completed, with others of `count` at a time, and returns the ids in order. */
function runAll(queue: string, count = 50) {
  return Effect.gen(function* () {
    const ids: Array<string> = [];
    for (;;) {
      const result = yield* claimMany(queue, 'run-all', count);
      if (result._tag !== 'Claimed') {
        return ids;
      }
      for (const { id } of result.jobs) {
        ids.push(id);
        yield* complete(queue, id, 'run-all');
      }
    }
  });
}

type Operation = 'promote' | 'changeDelay' | 'changePriority' | 'updatePayload' | 'retryJob' | 'remove';

const OPERATIONS: Record<
  Operation,
  (backend: QueueBackend['Service'], queue: string, id: string) => Effect.Effect<string, unknown>
> = {
  promote: (backend, queue, id) => backend.promote(queue, id),
  changeDelay: (backend, queue, id) => backend.changeDelay(queue, id, HOUR),
  changePriority: (backend, queue, id) => backend.changePriority(queue, id, 7),
  updatePayload: (backend, queue, id) => backend.updatePayload(queue, id, '"new"'),
  retryJob: (backend, queue, id) => backend.retryJob(queue, id),
  remove: (backend, queue, id) => backend.remove(queue, id),
};

/** What each operation answers for a job in each state, and the state it leaves the job in, where that is another one. */
const ANSWERS: Record<Operation, Record<JobState, readonly [answer: string, next?: JobState | 'gone']>> = {
  promote: {
    waiting: ['not-delayed'],
    delayed: ['promoted', JobState.WAITING],
    active: ['not-delayed'],
    completed: ['not-delayed'],
    failed: ['not-delayed'],
    cancelled: ['not-delayed'],
    'waiting-children': ['not-delayed'],
  },
  changeDelay: {
    waiting: ['changed', JobState.DELAYED],
    delayed: ['changed'],
    active: ['active'],
    completed: ['finished'],
    failed: ['finished'],
    cancelled: ['finished'],
    'waiting-children': ['changed'],
  },
  changePriority: {
    waiting: ['changed'],
    delayed: ['changed'],
    active: ['active'],
    completed: ['finished'],
    failed: ['finished'],
    cancelled: ['finished'],
    'waiting-children': ['changed'],
  },
  updatePayload: {
    waiting: ['changed'],
    delayed: ['changed'],
    active: ['active'],
    completed: ['changed'],
    failed: ['changed'],
    cancelled: ['changed'],
    'waiting-children': ['changed'],
  },
  retryJob: {
    waiting: ['unfinished'],
    delayed: ['unfinished'],
    active: ['unfinished'],
    completed: ['retried', JobState.WAITING],
    failed: ['retried', JobState.WAITING],
    cancelled: ['retried', JobState.WAITING],
    'waiting-children': ['unfinished'],
  },
  remove: {
    waiting: ['removed', 'gone'],
    delayed: ['removed', 'gone'],
    active: ['active'],
    completed: ['removed', 'gone'],
    failed: ['removed', 'gone'],
    cancelled: ['removed', 'gone'],
    'waiting-children': ['removed', 'gone'],
  },
};

export function controlConformance({ describe, it, name }: Suite): void {
  describe(`control on ${name}`, () => {
    function test(
      title: string,
      body: (queue: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
      timeout = 20_000,
    ) {
      it(title, body(uniqueQueueName('control')), timeout);
    }

    describe('operations on one job', () => {
      for (const [operation, answers] of Object.entries(ANSWERS) as ReadonlyArray<
        [Operation, (typeof ANSWERS)[Operation]]
      >) {
        test(`${operation} is defined for every state, and leaves alone what it does not change`, (queue) =>
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            const run = OPERATIONS[operation];
            for (const state of STATES) {
              const own = `${queue}-${state}`;
              yield* put(own, 'a', state);
              const before = yield* getJobOrFail(own, 'a');
              const [answer, next = state] = answers[state];
              expect([state, yield* run(backend, own, 'a')]).toEqual([state, answer]);
              const after = Option.getOrUndefined(yield* backend.getJob(own, 'a'));
              expect([state, after?.state ?? 'gone']).toEqual([state, next]);
              expect(yield* backend.getCounts(own)).toEqual(next === 'gone' ? NO_JOBS : { ...NO_JOBS, [next]: 1 });
              if (['active', 'finished', 'unfinished', 'not-delayed'].includes(answer)) {
                expect(after).toEqual(before);
              }
            }
            expect(yield* run(backend, queue, 'missing')).toBe('not-found');
            expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
          }));
      }

      test('promote puts the job in its place in line, and tells it', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('early', { delayMs: HOUR }), newJob('late')]);
          const events = yield* collectEvents(queue, 1);
          yield* backend.promote(queue, 'early');
          expect(summarize(yield* events)).toEqual([['added', 'early', undefined]]);
          const { processAt } = yield* getJobOrFail(queue, 'early');
          expect(processAt).toBeLessThanOrEqual(Date.now() + 1_000);
          expect(yield* claimIds(queue, 2)).toEqual(['early', 'late']);
        }));

      test('promote ends the wait between two attempts, and keeps their count', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          expectClaimed(yield* claim(queue, 't'));
          yield* backend.retry(queue, { id: 'a', token: 't', delayMs: HOUR, reason: 'busy', isAttempt: true });
          expect(yield* backend.promote(queue, 'a')).toBe('promoted');
          expect(expectClaimed(yield* claim(queue, 't2'))).toMatchObject({ id: 'a', attemptsMade: 1 });
        }));

      test('changeDelay moves the due time both ways, and tells when the job is due', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a'), newJob('b')]);
          const events = yield* collectEvents(queue, 3);
          yield* backend.changeDelay(queue, 'a', HOUR);
          const { processAt } = yield* getJobOrFail(queue, 'a');
          expect(Math.abs((processAt ?? 0) - Date.now() - HOUR)).toBeLessThan(5_000);
          yield* backend.changeDelay(queue, 'a', 60_000);
          expect((yield* getJobOrFail(queue, 'a')).processAt).toBeLessThan(Date.now() + 70_000);
          yield* backend.changeDelay(queue, 'a', 0);
          expect(summarize(yield* events)).toEqual([
            ['delayed', 'a', String(HOUR)],
            ['delayed', 'a', '60000'],
            ['added', 'a', undefined],
          ]);
          // Its place is the one it was dispatched to.
          expect(yield* claimIds(queue, 2)).toEqual(['a', 'b']);
        }));

      test('changePriority moves a job in line, now and once it is due', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [
            newJob('a', { priority: 5 }),
            newJob('b', { priority: 5 }),
            newJob('c', { priority: 5 }),
            newJob('d', { priority: 5, delayMs: HOUR }),
          ]);
          yield* backend.changePriority(queue, 'c', 1);
          yield* backend.changePriority(queue, 'a', MAX_PRIORITY);
          yield* backend.changePriority(queue, 'd', 0);
          yield* backend.promote(queue, 'd');
          expect((yield* getJobOrFail(queue, 'c')).priority).toBe(1);
          expect(yield* claimIds(queue, 4)).toEqual(['d', 'c', 'b', 'a']);
        }));

      test('changePriority and changeDelay hold for a parent once its children are done', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* put(queue, 'first', JobState.WAITING_CHILDREN);
          yield* put(queue, 'second', JobState.WAITING_CHILDREN);
          yield* put(queue, 'later', JobState.WAITING_CHILDREN);
          yield* backend.changePriority(queue, 'first', 3);
          yield* backend.changeDelay(queue, 'later', HOUR);
          expect(yield* idsIn(queue, JobState.WAITING_CHILDREN)).toHaveLength(3);
          yield* runAll(`${queue}-children`);
          expect(yield* idsIn(queue, JobState.DELAYED)).toEqual(['later']);
          expect(yield* claimIds(queue, 2)).toEqual(['second', 'first']);
        }));

      test('updatePayload is what the next run gets, also that of a job that had failed', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* put(queue, 'a', JobState.FAILED);
          yield* backend.updatePayload(queue, 'a', '{"fixed":"é"}');
          expect(yield* getJobOrFail(queue, 'a')).toMatchObject({ state: JobState.FAILED, failedReason: 'boom' });
          yield* backend.retryJob(queue, 'a');
          expect(expectClaimed(yield* claim(queue, 't')).data).toBe('{"fixed":"é"}');
        }));

      test('updatePayload and a claim at the same moment agree on which came first', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          for (const round of range(40)) {
            const id = `job-${round}`;
            yield* backend.add(queue, [newJob(id)]);
            const [answer, claimed] = yield* Effect.all([backend.updatePayload(queue, id, '"new"'), claim(queue, id)], {
              concurrency: 2,
            });
            // On Postgres a claim skips a job that is locked, so it can find nothing. Then the edit wakes the worker.
            const job = expectClaimed(claimed._tag === 'Claimed' ? claimed : yield* claim(queue, id));
            expect([answer, job.data]).toEqual(
              answer === 'changed' ? ['changed', '"new"'] : ['active', JSON.stringify({ id })],
            );
            expect((yield* getJobOrFail(queue, id)).data).toBe(job.data);
            yield* complete(queue, id, id);
          }
        }));

      test('retryJob makes a finished job as if it had never run', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          for (const state of FINISHED) {
            yield* put(queue, state, state);
          }
          const events = yield* collectEvents(queue, 3);
          for (const state of FINISHED) {
            expect(yield* backend.retryJob(queue, state)).toBe('retried');
            const job = yield* getJobOrFail(queue, state);
            expect(job).toMatchObject({ state: JobState.WAITING, attemptsMade: 0 });
            expect([job.finishedAt, job.result, yield* backend.getCancelRequests(queue)]).toEqual([
              undefined,
              undefined,
              [],
            ]);
            expect(job.failedReason).toBe(state === JobState.FAILED ? 'boom' : undefined);
          }
          expect(summarize(yield* events)).toEqual(FINISHED.map((state) => ['added', state, undefined]));
          expect(yield* claimIds(queue, 3)).toEqual([...FINISHED]);
          yield* complete(queue, JobState.CANCELLED, 'order-2');
          expect(yield* stateOf(queue, JobState.CANCELLED)).toBe(JobState.COMPLETED);
        }));

      for (const [title, prepare, trigger] of [
        ['promote', JobState.DELAYED, (backend, queue) => backend.promote(queue, 'a')],
        ['promoteAll', JobState.DELAYED, (backend, queue) => backend.promoteAll(queue)],
        ['changeDelay to nothing', JobState.DELAYED, (backend, queue) => backend.changeDelay(queue, 'a', 0)],
        ['changeDelay to a sooner time', JobState.DELAYED, (backend, queue) => backend.changeDelay(queue, 'a', 100)],
        ['retryJob', JobState.COMPLETED, (backend, queue) => backend.retryJob(queue, 'a')],
        ['retryJobs', JobState.FAILED, (backend, queue) => backend.retryJobs(queue, { state: JobState.FAILED })],
      ] satisfies ReadonlyArray<
        [
          string,
          JobState,
          (backend: QueueBackend['Service'], queue: string) => Effect.Effect<unknown, QueueBackendError>,
        ]
      >) {
        test(`${title} wakes a worker that waits for a job`, (queue) =>
          Effect.scoped(
            Effect.gen(function* () {
              const backend = yield* QueueBackend;
              yield* put(queue, 'a', prepare);
              const waiter = yield* backend.waiter(queue);
              yield* drain(waiter);
              expect(yield* timeWait(waiter, 5_000, trigger(backend, queue))).toBeLessThan(2_000);
            }),
          ));
      }
    });

    describe('order', () => {
      test('a LIFO job goes in front of its priority, and a batch as if dispatched one by one', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const lifo = (id: string, priority = 5) => newJob(id, { priority, isLifo: true });
          yield* backend.add(queue, [newJob('f1', { priority: 5 }), newJob('urgent'), newJob('low', { priority: 6 })]);
          yield* backend.add(queue, [lifo('l1'), newJob('f2', { priority: 5 }), lifo('l2')]);
          yield* backend.add(queue, [lifo('l3'), lifo('low-lifo', 6), lifo('max', MAX_PRIORITY)]);
          const order = ['urgent', 'l3', 'l2', 'l1', 'f1', 'f2', 'low-lifo', 'low', 'max'];
          expect(yield* idsIn(queue, JobState.WAITING)).toEqual(order);
          expect((yield* getJobOrFail(queue, 'l1')).priority).toBe(5);
          expect(expectClaimedMany(yield* claimMany(queue, 't', 4)).map((job) => job.id)).toEqual(order.slice(0, 4));
          expect(yield* claimIds(queue, 5)).toEqual(order.slice(4));
        }));

      test('a LIFO job keeps its place through a delay, a retry, a new priority and a stall', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [
            newJob('fifo'),
            newJob('old', { isLifo: true, delayMs: HOUR }),
            newJob('new', { isLifo: true, priority: 3 }),
          ]);
          yield* backend.promote(queue, 'old');
          yield* backend.changePriority(queue, 'new', 0);
          expect(yield* idsIn(queue, JobState.WAITING)).toEqual(['new', 'old', 'fifo']);
          const [first] = expectClaimedMany(yield* claimMany(queue, 't', 1, 1));
          expect(first?.id).toBe('new');
          yield* Effect.sleep('10 millis');
          yield* backend.recoverStalled(queue, { maxStalledCount: 3, intervalMs: 1 });
          expect(yield* idsIn(queue, JobState.WAITING)).toEqual(['new', 'old', 'fifo']);
          yield* finish(queue, 'new', {});
          yield* backend.retryJob(queue, 'new');
          expect(yield* claimIds(queue, 3)).toEqual(['new', 'old', 'fifo']);
        }));

      test('LIFO holds in a flow, and for the jobs that a deduplication key keeps', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.addFlow({
            queue: `${queue}-parents`,
            job: newJob('p'),
            children: [child(queue, 'c1'), child(queue, 'c2', { job: newJob('c2', { isLifo: true }) })],
          });
          expect(yield* idsIn(queue, JobState.WAITING)).toEqual(['c2', 'c1']);

          const deduplication: NewDeduplication = { id: 'k', mode: 'keep-last' };
          const keyed = (id: string, isLifo: boolean) => newJob(id, { deduplication, isLifo, priority: 1 });
          yield* backend.add(queue, [keyed('running', false), newJob('other', { priority: 1 })]);
          yield* finish(queue, 'c2', {});
          yield* finish(queue, 'c1', {});
          expect(expectClaimed(yield* claim(queue, 't')).id).toBe('running');
          yield* backend.add(queue, [keyed('next', true)]);
          yield* complete(queue, 'running', 't');
          expect(yield* idsIn(queue, JobState.WAITING)).toEqual(['next', 'other']);
        }));

      test('at makes a job due at a time of the store, and a time that has passed is no delay', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const later = Date.now() + HOUR;
          yield* backend.add(queue, [newJob('later', { atMs: later }), newJob('past', { atMs: 1_000 })]);
          yield* backend.addFlow({
            queue,
            job: newJob('parent', { atMs: later }),
            children: [child(`${queue}-children`, 'c')],
          });
          expect(yield* idsIn(queue, JobState.WAITING)).toEqual(['past']);
          expect((yield* getJobOrFail(queue, 'later')).processAt).toBe(later);
          yield* runAll(`${queue}-children`);
          expect(yield* getJobOrFail(queue, 'parent')).toMatchObject({ state: JobState.DELAYED, processAt: later });
          expect(
            (yield* backend.getJobs(queue, JobState.DELAYED, { offset: 0, limit: 5 })).map((job) => job.id),
          ).toEqual(expect.arrayContaining(['later', 'parent']));
        }));

      test('at makes a job run once it is due', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('soon', { atMs: Date.now() + 150 })]);
          const result = yield* claim(queue, 't');
          expect(result._tag).toBe('Empty');
          yield* Effect.sleep('400 millis');
          expect(expectClaimed(yield* claim(queue, 't')).id).toBe('soon');
        }));
    });

    describe('deduplication', () => {
      const first: NewDeduplication = { id: 'k', mode: 'debounce', isExtended: true };

      test('a debounce that keeps the first payload moves only the due time', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a', { deduplication: first, delayMs: 60_000, priority: 2 })]);
          const before = yield* getJobOrFail(queue, 'a');
          const events = yield* collectEvents(queue, 1);
          expect(
            yield* backend.add(queue, [newJob('b', { deduplication: first, delayMs: HOUR, priority: 9 })]),
          ).toEqual([{ id: 'a', isDuplicate: true }]);
          const { processAt, ...after } = yield* getJobOrFail(queue, 'a');
          expect(after).toEqual({ ...after, data: before.data, priority: 2, createdAt: before.createdAt });
          expect(processAt).toBeGreaterThan(Date.now() + HOUR - 5_000);
          expect(summarize(yield* events)).toEqual([['deduplicated', 'a', 'k']]);
          yield* backend.add(queue, [newJob('c', { deduplication: first })]);
          expect(expectClaimed(yield* claim(queue, 't'))).toMatchObject({ id: 'a', data: before.data });
          // The key is free once the job runs, as with any debounce.
          expect(yield* backend.add(queue, [newJob('d', { deduplication: first })])).toEqual([
            { id: 'd', isDuplicate: false },
          ]);
        }));

      test('such a debounce also keeps the payload of a dispatch that is kept for later', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const last: NewDeduplication = { id: 'k', mode: 'keep-last' };
          yield* backend.add(queue, [newJob('a', { deduplication: last })]);
          expectClaimed(yield* claim(queue, 't'));
          yield* backend.add(queue, [newJob('b', { deduplication: last, priority: 3, isLifo: true })]);
          expect(yield* backend.add(queue, [newJob('c', { deduplication: first, delayMs: HOUR })])).toMatchObject([
            { id: 'b', isDuplicate: true },
          ]);
          yield* complete(queue, 'a', 't');
          const next = yield* getJobOrFail(queue, 'b');
          expect(next).toMatchObject({ state: JobState.DELAYED, data: JSON.stringify({ id: 'b' }), priority: 3 });
          expect(next.processAt).toBeGreaterThan(Date.now() + HOUR - 5_000);
        }));

      test('removing, draining and promoting a job frees or keeps its key as its state asks', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const keyed = (id: string, mode: NewDeduplication['mode']) =>
            newJob(id, {
              delayMs: HOUR,
              deduplication: { id: mode, mode, ttlMs: mode === 'throttle' ? HOUR : undefined },
            });
          const modes = ['until-finished', 'throttle', 'debounce', 'keep-last'] as const;
          for (const remove of [
            Effect.forEach(modes, (mode) => backend.remove(queue, `${mode}-0`)),
            backend.removeMany(
              queue,
              modes.map((mode) => `${mode}-1`),
            ),
            backend.drain(queue, { delayed: true }),
            backend.clean(queue, { state: JobState.DELAYED, olderThanMs: 0 }),
          ].entries()) {
            const [round, operation] = remove;
            const jobs = modes.map((mode) => keyed(`${mode}-${round}`, mode));
            expect((yield* backend.add(queue, jobs)).map((it) => it.isDuplicate)).toEqual([false, false, false, false]);
            yield* operation;
            expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
          }
          yield* backend.add(
            queue,
            modes.map((mode) => keyed(`${mode}-last`, mode)),
          );
          expect(yield* backend.promoteAll(queue)).toBe(4);
          const again = yield* backend.add(queue, [keyed('x', 'until-finished'), keyed('y', 'throttle')]);
          expect(again.map((it) => it.isDuplicate)).toEqual([true, true]);
        }));

      test('a job kept for later takes over from a removed one, but not from a drained one', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const deduplication: NewDeduplication = { id: 'k', mode: 'keep-last' };
          /** Leaves a job between two attempts with another kept for after it. */
          const arrange = (id: string) =>
            Effect.gen(function* () {
              yield* backend.add(queue, [newJob(id, { deduplication })]);
              expect(expectClaimed(yield* claim(queue, id)).id).toBe(id);
              yield* backend.add(queue, [newJob(`${id}-next`, { deduplication })]);
              yield* backend.retry(queue, { id, token: id, delayMs: 0, reason: 'x', isAttempt: true });
            });
          yield* arrange('a');
          expect(yield* backend.remove(queue, 'a')).toBe('removed');
          expect(yield* idsIn(queue, JobState.WAITING)).toEqual(['a-next']);
          yield* backend.remove(queue, 'a-next');

          yield* arrange('b');
          expect(yield* backend.drain(queue, {})).toBe(1);
          expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
          expect(yield* backend.add(queue, [newJob('c', { deduplication })])).toEqual([
            { id: 'c', isDuplicate: false },
          ]);

          // What is kept for a job that runs is not waiting yet, so it stays.
          expectClaimed(yield* claim(queue, 'c'));
          yield* backend.add(queue, [newJob('c-next', { deduplication })]);
          expect(yield* backend.drain(queue, { delayed: true })).toBe(0);
          yield* complete(queue, 'c', 'c');
          expect(yield* idsIn(queue, JobState.WAITING)).toEqual(['c-next']);
        }));

      test('drain leaves a key that its job has let go, for whoever holds it now', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a', { deduplication: { id: 'k', mode: 'until-finished' } })]);
          yield* backend.releaseDeduplication(queue, 'k');
          const throttled = newJob('x', {
            priority: 0,
            isLifo: true,
            deduplication: { id: 'k', mode: 'throttle', ttlMs: HOUR },
          });
          yield* backend.add(queue, [throttled]);
          yield* finish(queue, 'x', {});
          yield* backend.clean(queue, { state: JobState.COMPLETED, olderThanMs: 0 });
          yield* backend.add(queue, [newJob('x')]);
          expect(yield* backend.drain(queue, {})).toBe(2);
          expect(yield* backend.add(queue, [throttled])).toEqual([{ id: 'x', isDuplicate: true }]);
        }));

      test('a throttle key outlasts a finished job that is cleaned, not one that is removed', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const job = (id: string) => newJob(id, { deduplication: { id: 'k', mode: 'throttle', ttlMs: HOUR } });
          yield* backend.add(queue, [job('a')]);
          yield* finish(queue, 'a', {});
          expect(yield* backend.clean(queue, { state: JobState.COMPLETED, olderThanMs: 0 })).toBe(1);
          expect(yield* backend.add(queue, [job('b')])).toMatchObject([{ isDuplicate: true }]);
        }));
    });

    describe('flows', () => {
      const parents = (queue: string) => `${queue}-parents`;

      test('remove with children takes the whole tree below a job, whatever became of it', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const other = `${queue}-other`;
          yield* backend.addFlow({
            queue,
            job: newJob('root'),
            children: [
              child(other, 'done'),
              child(queue, 'middle', {
                children: [
                  child(other, 'leaf'),
                  child(queue, 'delayed', { job: newJob('delayed', { delayMs: HOUR }) }),
                ],
              }),
              child(queue, 'sibling'),
            ],
          });
          yield* finish(other, 'done', {});
          const events = yield* collectEvents(queue, 2);
          expect(yield* backend.remove(queue, 'middle', { children: true })).toBe('removed');
          expect(summarize(yield* events).map(([type, id]) => [type, id])).toEqual([
            ['removed', 'middle'],
            ['failed', 'root'],
          ]);
          expect(yield* stateOf(other, 'done')).toBe(JobState.COMPLETED);
          expect(yield* stateOf(other, 'leaf')).toBeUndefined();
          expect(yield* backend.remove(queue, 'root', { children: true })).toBe('removed');
          expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
          expect(yield* backend.getCounts(other)).toEqual(NO_JOBS);
          expect(yield* backend.remove(queue, 'root', { children: true })).toBe('not-found');
        }));

      test('remove with children removes nothing while a job below runs', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.addFlow({
            queue: parents(queue),
            job: newJob('root'),
            children: [child(parents(queue), 'middle', { children: [child(queue, 'runs'), child(queue, 'waits')] })],
          });
          expect(expectClaimed(yield* claim(queue, 't')).id).toBe('runs');
          expect(yield* backend.remove(parents(queue), 'root', { children: true })).toBe('active');
          expect(yield* backend.getCounts(parents(queue))).toEqual({ ...NO_JOBS, 'waiting-children': 2 });
          expect(yield* stateOf(queue, 'waits')).toBe(JobState.WAITING);
          // Without its children it goes alone, and they run on by themselves.
          expect(yield* backend.remove(parents(queue), 'middle')).toBe('removed');
          expect(yield* stateOf(parents(queue), 'root')).toBe(JobState.FAILED);
          yield* complete(queue, 'runs', 't');
          expect(yield* runAll(queue)).toEqual(['waits']);
        }));

      test('a parent that a child failed cannot be retried, and waits again once the child is, all the way up', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.addFlow({
            queue: parents(queue),
            job: newJob('root'),
            children: [child(parents(queue), 'middle', { children: [child(queue, 'a'), child(queue, 'b')] })],
          });
          yield* finish(queue, 'a', { isFailure: true });
          expect(yield* idsIn(parents(queue), JobState.FAILED)).toEqual(['root', 'middle']);
          expect(yield* backend.retryJob(parents(queue), 'middle')).toBe('failed-by-child');
          expect(yield* backend.retryJobs(parents(queue), { state: JobState.FAILED })).toBe(0);
          expect(yield* backend.retryJobs(queue, { state: JobState.FAILED })).toBe(1);
          expect(yield* backend.getCounts(parents(queue))).toEqual({ ...NO_JOBS, 'waiting-children': 2 });
          yield* runAll(queue);
          expect(yield* runAll(parents(queue))).toEqual(['middle', 'root']);
        }));

      test('a retry forgets the typed error of the job, and of the child in the record of its parent', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.addFlow({
            queue: parents(queue),
            job: newJob('p'),
            children: [child(queue, 'a', { onFailure: 'ignore' }), child(queue, 'b')],
          });
          expectClaimed(yield* claim(queue, 't'));
          yield* backend.fail(queue, { id: 'a', token: 't', reason: 'boom', error: '"typed"', retention: false });
          expect((yield* getJobOrFail(queue, 'a')).error).toBe('"typed"');
          yield* backend.retryJob(queue, 'a');
          expect((yield* getJobOrFail(queue, 'a')).error).toBeUndefined();
          const [record] = yield* backend.getChildren(parents(queue), 'p');
          expect([record?.state, record?.error, record?.failedReason]).toEqual(['pending', undefined, undefined]);
        }));

      test('retrying every failed job of a queue that holds the flow too retries each job once', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          for (const i of range(5)) {
            yield* backend.addFlow({ queue, job: newJob(`p${i}`), children: [child(queue, `c${i}`)] });
            yield* finish(queue, `c${i}`, { isFailure: true });
          }
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, failed: 10 });
          expect(yield* backend.retryJobs(queue, { state: JobState.FAILED })).toBe(5);
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, waiting: 5, 'waiting-children': 5 });
          expect(yield* runAll(queue)).toHaveLength(10);
        }));

      test('a parent waits again for a completed child that is retried, but only while it still waits', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.addFlow({
            queue: parents(queue),
            job: newJob('p'),
            children: [child(queue, 'a'), child(queue, 'b')],
          });
          const records = Effect.map(backend.getChildren(parents(queue), 'p'), (all) => all.map((it) => it.state));
          yield* finish(queue, 'a', {});
          expect(yield* backend.retryJob(queue, 'a')).toBe('retried');
          expect(yield* records).toEqual(['pending', 'pending']);
          expect(yield* runAll(queue)).toEqual(['a', 'b']);
          expect(yield* stateOf(parents(queue), 'p')).toBe(JobState.WAITING);

          // Now it has their results, and goes on with them.
          yield* backend.retryJob(queue, 'a');
          expect(yield* records).toEqual(['completed', 'completed']);
          expect(expectClaimed(yield* claim(parents(queue), 't')).id).toBe('p');
          yield* finish(queue, 'a', { isFailure: true });
          expect(yield* complete(parents(queue), 'p', 't')).toBe(JobState.COMPLETED);

          // A parent that has finished gets the new outcome when both are retried.
          yield* backend.retryJob(queue, 'b');
          expect(yield* records).toEqual(['completed', 'pending']);
          expect(yield* backend.retryJob(parents(queue), 'p')).toBe('retried');
          expect(yield* stateOf(parents(queue), 'p')).toBe(JobState.WAITING_CHILDREN);
          yield* runAll(queue);
          expect(yield* runAll(parents(queue))).toEqual(['p']);
        }));

      test('a child that is retried twice counts for its parent by what the parent has, not by how it ended last', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.addFlow({ queue: parents(queue), job: newJob('p'), children: [child(queue, 'a')] });
          yield* finish(queue, 'a', {});
          yield* backend.retryJob(queue, 'a');
          yield* finish(parents(queue), 'p', {});
          yield* finish(queue, 'a', { isFailure: true });
          yield* backend.retryJob(queue, 'a');
          yield* backend.retryJob(parents(queue), 'p');
          expect(yield* stateOf(parents(queue), 'p')).toBe(JobState.WAITING_CHILDREN);
          yield* finish(queue, 'a', {});
          expect(yield* runAll(parents(queue))).toEqual(['p']);
        }));

      test('retryJobs makes a parent wait for the child that it retries too', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.addFlow({ queue, job: newJob('p'), children: [child(queue, 'a')] });
          expect(yield* runAll(queue)).toEqual(['a', 'p']);
          expect(yield* backend.retryJobs(queue, { state: JobState.COMPLETED })).toBe(2);
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, waiting: 1, 'waiting-children': 1 });
          expect(yield* runAll(queue)).toEqual(['a', 'p']);
        }));

      test('removeMany removes one job after the other', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const options = { ...newJob('p').options, removeOnFail: true };
          const arrange = backend.addFlow({
            queue,
            job: newJob('p', { options }),
            children: [child(queue, 'a'), child(queue, 'b')],
          });
          yield* arrange;
          expect(yield* backend.removeMany(queue, ['a', 'p', 'b'])).toEqual(['removed', 'not-found', 'removed']);
          yield* arrange;
          expect(yield* backend.removeMany(queue, ['p', 'a', 'b', 'a'])).toEqual([
            'removed',
            'removed',
            'removed',
            'not-found',
          ]);
        }));

      test('removeMany also removes a dispatch that waited for the key of a job before it', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const deduplication = { id: 'key', mode: 'keep-last' } as const;
          const arrange = Effect.gen(function* () {
            yield* backend.add(queue, [newJob('first', { deduplication }), newJob('other')]);
            const [active] = [yield* backend.claim(queue, { token: 't', lockMs: 60_000 })];
            expect(active._tag).toBe('Claimed');
            yield* backend.add(queue, [newJob('next', { deduplication })]);
            yield* backend.retry(queue, { id: 'first', token: 't', delayMs: 0, reason: undefined, isAttempt: false });
          });
          yield* arrange;
          // In order: it is not there before the first is gone.
          expect(yield* backend.removeMany(queue, ['next', 'first', 'missing', 'next', 'other'])).toEqual([
            'not-found',
            'removed',
            'not-found',
            'removed',
            'removed',
          ]);
          expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
        }));

      test('drain takes the parents that it puts in line, and leaves those that wait for a child elsewhere', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const ignored = (id: string, children: ReadonlyArray<NewFlowChild> = []) =>
            child(queue, id, { onFailure: 'ignore', children });
          yield* backend.addFlow({ queue, job: newJob('top'), children: [ignored('mid', [ignored('low')])] });
          yield* backend.addFlow({ queue, job: newJob('strict'), children: [child(queue, 'strict-child')] });
          yield* backend.addFlow({ queue, job: newJob('elsewhere'), children: [child(`${queue}-other`, 'far')] });
          expect(yield* backend.drain(queue, {})).toBe(4);
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, failed: 1, 'waiting-children': 1 });
          expect(yield* stateOf(queue, 'strict')).toBe(JobState.FAILED);
          yield* runAll(`${queue}-other`);
          expect(yield* runAll(queue)).toEqual(['elsewhere']);
        }));

      test('cleaning a finished child keeps its record, and cleaning a waiting one settles its parent', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.addFlow({
            queue: parents(queue),
            job: newJob('p'),
            children: [child(queue, 'a'), child(queue, 'b', { onFailure: 'ignore' })],
          });
          yield* finish(queue, 'a', {});
          expect(yield* backend.clean(queue, { state: JobState.COMPLETED, olderThanMs: 0 })).toBe(1);
          expect(yield* stateOf(parents(queue), 'p')).toBe(JobState.WAITING_CHILDREN);
          expect(yield* backend.clean(queue, { state: JobState.WAITING, olderThanMs: 0 })).toBe(1);
          expect(yield* stateOf(parents(queue), 'p')).toBe(JobState.WAITING);
          expect((yield* backend.getChildren(parents(queue), 'p')).map((it) => it.state)).toEqual([
            'completed',
            'failed',
          ]);
          yield* backend.addFlow({ queue: parents(queue), job: newJob('q'), children: [child(queue, 'c')] });
          expect(yield* backend.clean(parents(queue), { state: JobState.WAITING_CHILDREN, olderThanMs: 0 })).toBe(1);
          expect(yield* runAll(queue)).toEqual(['c']);
        }));
    });

    describe('operations on many jobs', () => {
      const MANY = 1_200;
      const many = (prefix: string, overrides = {}) => range(MANY).map((i) => newJob(`${prefix}${i}`, overrides));

      test('promoteAll promotes every delayed job once, in their order of dispatch', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(
            queue,
            range(MANY).map((i) => newJob(`j${i}`, { delayMs: HOUR + ((i * 7) % 100) })),
          );
          expect(yield* backend.promoteAll(queue)).toBe(MANY);
          expect(yield* backend.promoteAll(queue)).toBe(0);
          expect(yield* idsIn(queue, JobState.WAITING, { offset: 0, limit: MANY })).toEqual(
            range(MANY).map((i) => `j${i}`),
          );
        }));

      test('removeMany answers for each id, in order', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* put(queue, 'runs', JobState.ACTIVE);
          yield* backend.add(queue, many('j'));
          const ids = ['none', 'runs', ...range(MANY).map((i) => `j${i}`), 'j0'];
          expect(yield* backend.removeMany(queue, ids)).toEqual([
            'not-found',
            'active',
            ...range(MANY).map(() => 'removed'),
            'not-found',
          ]);
          expect(yield* backend.removeMany(queue, [])).toEqual([]);
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, active: 1 });
        }));

      test('drain removes what waits, with every kind of place in line, and tells it', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          for (const state of [JobState.ACTIVE, JobState.COMPLETED, JobState.FAILED, JobState.CANCELLED]) {
            yield* state === JobState.ACTIVE ? Effect.void : put(queue, state, state);
          }
          yield* put(queue, 'runs', JobState.ACTIVE);
          yield* backend.add(queue, [
            ...many('fifo'),
            ...many('lifo', { isLifo: true, priority: 4 }),
            newJob('delayed', { delayMs: HOUR }),
          ]);
          const events = yield* collectEvents(queue, 2);
          expect(yield* backend.drain(queue, {})).toBe(2 * MANY);
          expect(summarize(yield* events).map(([type]) => type)).toEqual(['removed', 'removed']);
          const rest = { ...NO_JOBS, active: 1, completed: 1, failed: 1, cancelled: 1 };
          expect(yield* backend.getCounts(queue)).toEqual({ ...rest, delayed: 1 });
          expect(yield* backend.drain(queue, { delayed: true })).toBe(1);
          expect(yield* backend.getCounts(queue)).toEqual(rest);
        }));

      test('clean removes finished jobs by age and up to a limit, those that ended first', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const clean = (state: (typeof FINISHED)[number], olderThanMs: number, limit?: number) =>
            backend.clean(queue, { state, olderThanMs, limit });
          for (const state of FINISHED) {
            for (const n of [1, 2, 3]) {
              yield* put(queue, `${state}${n}`, state);
            }
          }
          yield* Effect.sleep('400 millis');
          for (const state of FINISHED) {
            yield* put(queue, `${state}4`, state);
            expect(yield* clean(state, HOUR)).toBe(0);
            expect(yield* clean(state, 0, 0)).toBe(0);
            expect(yield* clean(state, 300, 2)).toBe(2);
            expect(yield* idsIn(queue, state)).toEqual([`${state}4`, `${state}3`]);
            expect(yield* clean(state, 300)).toBe(1);
            expect(yield* clean(state, 0)).toBe(1);
          }
          expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
        }));

      test('clean removes jobs that wait by the age of their dispatch, wherever they are in line', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('old', { priority: 9 }), newJob('old-delayed', { delayMs: 2 * HOUR })]);
          yield* Effect.sleep('400 millis');
          yield* backend.add(queue, [...many('new', {}), newJob('new-delayed', { delayMs: HOUR })]);
          expect(yield* backend.clean(queue, { state: JobState.WAITING, olderThanMs: 380, limit: 5 })).toBe(1);
          expect(yield* backend.clean(queue, { state: JobState.DELAYED, olderThanMs: 380 })).toBe(1);
          expect(yield* idsIn(queue, JobState.DELAYED)).toEqual(['new-delayed']);
          expect(yield* backend.clean(queue, { state: JobState.WAITING, olderThanMs: 0, limit: 1_000 })).toBe(1_000);
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, waiting: MANY - 1_000, delayed: 1 });
        }));

      test('clean removes no more jobs than its limit, with and without a lane', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const laned = (id: string) => newJob(id, { options: { ...newJob(id).options, lane: 'x' } });
          yield* backend.add(queue, [newJob('a'), laned('b'), newJob('c'), laned('d')]);
          expect(yield* backend.clean(queue, { state: JobState.WAITING, olderThanMs: 0, limit: 1 })).toBe(1);
          expect(yield* backend.clean(queue, { state: JobState.WAITING, olderThanMs: 0, limit: 2 })).toBe(2);
          expect((yield* backend.getCounts(queue)).waiting).toBe(1);
        }));

      test('retryJobs retries a parent whose failed child it retries after it', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const middle = child(queue, 'middle', { children: [child(queue, 'leaf', { onFailure: 'fail' })] });
          yield* backend.addFlow({ queue, job: newJob('root'), children: [{ ...middle, onFailure: 'ignore' }] });
          yield* backend.cancel(queue, 'root', { children: true });
          expect(yield* backend.retryJobs(queue, { state: JobState.CANCELLED })).toBe(3);
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, waiting: 2, 'waiting-children': 1 });
        }));

      test('retryJobs retries those that ended first, up to its limit', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          for (const state of FINISHED) {
            for (const n of [1, 2, 3]) {
              yield* put(queue, `${state}${n}`, state);
            }
            expect(yield* backend.retryJobs(queue, { state, limit: 0 })).toBe(0);
            expect(yield* backend.retryJobs(queue, { state, limit: 2 })).toBe(2);
            expect(yield* idsIn(queue, state)).toEqual([`${state}3`]);
            expect(yield* runAll(queue)).toEqual([`${state}1`, `${state}2`]);
          }
        }));

      test('retryJobs retries each job once, though it fails again meanwhile', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, many('j'));
          const failOnce = Effect.gen(function* () {
            const token = crypto.randomUUID();
            const result = yield* claimMany(queue, token, 50);
            const jobs = result._tag === 'Claimed' ? result.jobs : [];
            yield* Effect.forEach(jobs, ({ id }) => fail(queue, id, token), { concurrency: 10, discard: true });
            return jobs.map((job) => job.id);
          });
          const first = yield* Effect.repeat(failOnce, { until: (ids) => ids.length === 0 });
          expect(first).toEqual([]);
          const runs: Array<string> = [];
          const worker = yield* failOnce.pipe(
            Effect.tap((ids) => Effect.sync(() => runs.push(...ids))),
            Effect.tap((ids) => (ids.length === 0 ? Effect.sleep('2 millis') : Effect.void)),
            Effect.forever,
            Effect.forkChild,
          );
          expect(yield* backend.retryJobs(queue, { state: JobState.FAILED })).toBe(MANY);
          yield* Effect.repeat(Effect.andThen(Effect.sleep('10 millis'), backend.getCounts(queue)), {
            until: (counts) => counts.failed === MANY,
          });
          yield* Fiber.interrupt(worker);
          expect(runs).toHaveLength(MANY);
          expect(new Set(runs).size).toBe(MANY);
        }));

      test('drain takes only what was dispatched before, while others dispatch and claim', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [...many('old'), ...many('old-lifo', { isLifo: true })]);
          const claimed: Array<string> = [];
          const claims = Effect.gen(function* () {
            for (const i of range(30)) {
              const result = yield* claimMany(queue, `t${i}`, 5);
              claimed.push(...(result._tag === 'Claimed' ? result.jobs.map((job) => job.id) : []));
            }
          });
          const first = yield* backend.add(queue, [newJob('last-before')]);
          expect(first).toHaveLength(1);
          const { drained } = yield* Effect.all(
            {
              drained: backend.drain(queue, {}),
              added: Effect.forEach(range(30), (i) =>
                backend.add(queue, [newJob(`new${i}`), newJob(`new-lifo${i}`, { isLifo: true })]),
              ),
              claims,
            },
            { concurrency: 'unbounded' },
          );
          const waiting = yield* idsIn(queue, JobState.WAITING, { offset: 0, limit: 5_000 });
          const old = claimed.filter((id) => !id.startsWith('new'));
          expect(waiting.filter((id) => !id.startsWith('new'))).toEqual([]);
          expect(drained).toBeGreaterThanOrEqual(2 * MANY + 1 - old.length);
          // Whatever was dispatched before the drain took its bearings may be gone, and nothing else is.
          const removed = 2 * MANY + 1 + 60 - claimed.length - waiting.length;
          expect(drained).toBe(removed);
          expect((yield* backend.getCounts(queue)).active).toBe(claimed.length);
        }));

      test('a bulk operation that is interrupted is finished by the next one', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, many('j', { delayMs: HOUR }));
          const promoting = yield* Effect.forkChild(backend.promoteAll(queue));
          yield* Effect.repeat(backend.getCounts(queue), { until: (counts) => counts.waiting > 0 });
          yield* Fiber.interrupt(promoting);
          const { waiting } = yield* backend.getCounts(queue);
          expect(yield* backend.promoteAll(queue)).toBe(MANY - waiting);
          expect(yield* runAll(queue, 200)).toHaveLength(MANY);
        }));

      test('an operation can be run again, and starts from the beginning', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const retry = backend.retryJobs(queue, { state: JobState.FAILED });
          const clean = backend.clean(queue, { state: JobState.COMPLETED, olderThanMs: 0 });
          const drainAll = backend.drain(queue, { delayed: true });
          const promoteAll = backend.promoteAll(queue);
          for (const id of ['a', 'b']) {
            yield* backend.add(queue, [newJob(id)]);
            yield* finish(queue, id, { isFailure: true });
            expect(yield* retry).toBe(1);
            yield* finish(queue, id, {});
            expect(yield* clean).toBe(1);
            yield* backend.add(queue, [newJob(id, { delayMs: HOUR })]);
            expect(yield* promoteAll).toBe(1);
            expect(yield* drainAll).toBe(1);
          }
        }));

      test('trimEvents leaves the last events, and a reader goes on after them', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const events = yield* collectEvents(queue, 1);
          yield* backend.add(
            queue,
            range(20).map((i) => newJob(`j${i}`)),
          );
          const [first] = yield* events;
          expect(yield* backend.trimEvents(queue, 5)).toBe(15);
          expect(yield* backend.trimEvents(queue, 5)).toBe(0);
          const read = (count: number) =>
            Stream.unwrap(backend.subscribe(queue, { after: first?.id })).pipe(
              Stream.take(count),
              Stream.runCollect,
              Effect.map((events) => events.map((event) => event.jobId)),
            );
          expect(yield* read(5)).toEqual(['j15', 'j16', 'j17', 'j18', 'j19']);
          expect(yield* backend.trimEvents(queue, 0)).toBe(5);
          yield* backend.add(queue, [newJob('after')]);
          expect(yield* read(1)).toEqual(['after']);
        }));
    });

    test('a job that is running keeps its lock through every operation', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* put(queue, 'a', JobState.ACTIVE);
        for (const run of Object.values(OPERATIONS)) {
          yield* run(backend, queue, 'a');
        }
        yield* backend.drain(queue, { delayed: true });
        yield* backend.promoteAll(queue);
        expect(yield* backend.removeMany(queue, ['a'])).toEqual(['active']);
        expect(yield* backend.extendLocks(queue, [{ id: 'a', token: 't' }], LOCK_MS)).toEqual([]);
        expect(yield* complete(queue, 'a', 't')).toBe(JobState.COMPLETED);
      }));
  });
}
