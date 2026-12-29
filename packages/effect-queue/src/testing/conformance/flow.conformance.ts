import { Effect, Option } from 'effect';
import type { Scope } from 'effect';
import type { ChildEntry } from '../../backend/contract/flow.type.ts';
import { QueueBackend } from '../../backend/queue-backend.service.ts';
import type { NewFlow, NewFlowChild } from '../../backend/queue-backend.service.ts';
import { JobState } from '../../job/job.type.ts';
import {
  claim,
  claimMany,
  collectEvents,
  complete,
  expectClaimed,
  expectClaimedMany,
  expectLockLost,
  finish,
  getJobOrFail,
  idsIn,
  newJob,
  OPTIONS,
  summarize,
  NO_JOBS,
  awaitingEnd,
} from './step.util.ts';
import { expect, uniqueQueueName } from './suite.util.ts';
import type { Suite } from './suite.util.ts';

function child(queue: string, id: string, overrides: Partial<NewFlowChild> = {}): NewFlowChild {
  return { queue, job: newJob(id), children: [], onFailure: 'fail', ...overrides };
}

const stateOf = (queue: string, id: string) => Effect.map(getJobOrFail(queue, id), (job) => job.state);

function suspend(queue: string, id: string, token: string, key: string, children: ReadonlyArray<NewFlowChild>) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) =>
    backend.suspend(queue, { id, token, key, children }),
  );
}

/** Dispatches a job and has its handler wait for children that it adds. */
function startParent(queue: string, children: ReadonlyArray<NewFlowChild>, id = 'parent') {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    yield* backend.add(queue, [newJob(id)]);
    expect(expectClaimed(yield* claim(queue, 'first')).id).toBe(id);
    expect(yield* suspend(queue, id, 'first', 'first', children)).toEqual({
      _tag: 'Settled',
      state: JobState.WAITING_CHILDREN,
    });
  });
}

/** Claims the next job, which has to be `id`, and leaves it active. */
function start(queue: string, id: string, token: string) {
  return Effect.map(claim(queue, token), (result) => expect(expectClaimed(result).id).toBe(id));
}

function failWith(queue: string, id: string, reason: string) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    yield* start(queue, id, `fail-${id}`);
    yield* backend.fail(queue, { id, token: `fail-${id}`, reason, retention: false });
  });
}

function readChildren(queue: string, id: string) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) =>
    backend.getChildPage(queue, id, { from: 0, limit: 100 }),
  );
}

const summary = ({ position, record }: ChildEntry) => [
  position,
  record.id,
  record.state,
  record.result ?? record.failedReason,
];

export function flowConformance({ describe, it, name }: Suite): void {
  describe(`flows on ${name}`, () => {
    function test(
      title: string,
      body: (queue: string, children: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
      timeout = 20_000,
    ) {
      const queue = uniqueQueueName('flow');
      it(title, body(queue, `${queue}-children`), timeout);
    }

    describe('a job that waits for children it added', () => {
      test('runs again once they are done, and finds how they ended', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* startParent(queue, [child(children, 'a'), child(children, 'b', { onFailure: 'ignore' })]);
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, 'waiting-children': 1 });
          expect(yield* claim(queue, 't')).toEqual({ _tag: 'Empty', nextDelayedInMs: undefined });

          yield* start(children, 'a', 'a');
          yield* backend.complete(children, { id: 'a', token: 'a', result: '"A"', retention: true });
          expect(yield* stateOf(queue, 'parent')).toBe(JobState.WAITING_CHILDREN);
          yield* failWith(children, 'b', 'no B');

          const again = expectClaimed(yield* claim(queue, 'second'));
          expect(again).toMatchObject({
            id: 'parent',
            attemptsMade: 0,
            attemptsStarted: 2,
            stalledCount: 0,
            failedReason: undefined,
            waits: [{ key: 'first', from: 0, count: 2 }],
          });
          const { counts, children: ended, next } = yield* readChildren(queue, 'parent');
          expect(ended.map(summary)).toEqual([
            [0, 'a', 'completed', '"A"'],
            [1, 'b', 'failed', 'no B'],
          ]);
          expect(next).toBeUndefined();
          expect(counts).toEqual({ pending: 0, completed: 1, failed: 1 });
          expect(yield* complete(queue, 'parent', 'second')).toBe(JobState.COMPLETED);
        }));

      test('says so in the events of its queue', (queue, children) =>
        Effect.gen(function* () {
          const events = yield* collectEvents(queue, 5);
          yield* startParent(queue, [child(children, 'a')]);
          yield* finish(children, 'a', {});
          yield* start(queue, 'parent', 'second');
          expect(summarize(yield* events)).toEqual([
            ['added', 'parent', undefined],
            ['active', 'parent', undefined],
            ['waiting-children', 'parent', undefined],
            ['added', 'parent', undefined],
            ['active', 'parent', undefined],
          ]);
        }));

      test('can wait again, for others, which go after the first ones', (queue, children) =>
        Effect.gen(function* () {
          yield* startParent(queue, [child(children, 'a')]);
          yield* finish(children, 'a', {});
          yield* start(queue, 'parent', 'second');
          yield* suspend(queue, 'parent', 'second', 'then', [child(children, 'b'), child(children, 'c')]);
          yield* finish(children, 'b', {});
          expect(yield* stateOf(queue, 'parent')).toBe(JobState.WAITING_CHILDREN);
          yield* finish(children, 'c', {});
          expect(expectClaimed(yield* claim(queue, 'third'))).toMatchObject({
            attemptsMade: 0,
            attemptsStarted: 3,
            waits: [
              { key: 'first', from: 0, count: 1 },
              { key: 'then', from: 1, count: 2 },
            ],
          });
          expect(
            (yield* readChildren(queue, 'parent')).children.map(({ position, record }) => [position, record.id]),
          ).toEqual([
            [0, 'a'],
            [1, 'b'],
            [2, 'c'],
          ]);
        }));

      test('adds the children of a wait only once', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* startParent(queue, [child(children, 'a')]);
          yield* finish(children, 'a', {});
          yield* start(queue, 'parent', 'second');
          // As a handler that did not look would ask again.
          expect(yield* suspend(queue, 'parent', 'second', 'first', [child(children, 'other')])).toEqual({
            _tag: 'Settled',
            state: JobState.WAITING,
          });
          expect(yield* backend.getCounts(children)).toEqual({ ...NO_JOBS, completed: 1 });
          expect(expectClaimed(yield* claim(queue, 'third')).waits).toEqual([{ key: 'first', from: 0, count: 1 }]);
        }));

      test('goes on at once if there is nothing to wait for', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('parent')]);
          yield* start(queue, 'parent', 'first');
          expect(yield* suspend(queue, 'parent', 'first', 'nothing', [])).toEqual({
            _tag: 'Settled',
            state: JobState.WAITING,
          });
          expect(expectClaimed(yield* claim(queue, 'second'))).toMatchObject({
            attemptsMade: 0,
            attemptsStarted: 2,
            waits: [{ key: 'nothing', from: 0, count: 0 }],
          });
        }));

      test('adds nothing without the lock', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('parent')]);
          yield* start(queue, 'parent', 'first');
          yield* expectLockLost(suspend(queue, 'parent', 'other', 'first', [child(children, 'a')]));
          yield* expectLockLost(suspend(queue, 'missing', 'first', 'first', [child(children, 'a')]));
          expect(yield* backend.getCounts(children)).toEqual(NO_JOBS);
          expect(yield* stateOf(queue, 'parent')).toBe(JobState.ACTIVE);
          expect((yield* getJobOrFail(queue, 'parent')).waits).toBeUndefined();
        }));

      test('adds nothing if the id of one of them exists, and is still held then', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('parent')]);
          yield* backend.add(children, [newJob('taken')]);
          yield* start(queue, 'parent', 'first');
          const nested = child(queue, 'new', { children: [child(children, 'taken')] });
          expect(yield* suspend(queue, 'parent', 'first', 'first', [child(children, 'a'), nested])).toEqual({
            _tag: 'Conflict',
            queue: children,
            id: 'taken',
          });
          expect(yield* backend.getCounts(children)).toEqual({ ...NO_JOBS, waiting: 1 });
          expect((yield* getJobOrFail(queue, 'parent')).waits).toBeUndefined();
          expect((yield* readChildren(queue, 'parent')).children).toEqual([]);
          expect(yield* complete(queue, 'parent', 'first')).toBe(JobState.COMPLETED);
        }));

      test('can be a child itself, and its children can have children', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* startParent(queue, [
            child(children, 'middle', { children: [child(children, 'leaf')], job: newJob('middle', { delayMs: 30 }) }),
          ]);
          expect(yield* stateOf(children, 'middle')).toBe(JobState.WAITING_CHILDREN);
          yield* finish(children, 'leaf', {});
          expect(yield* stateOf(children, 'middle')).toBe(JobState.DELAYED);
          yield* Effect.sleep('40 millis');
          yield* start(children, 'middle', 'middle');
          yield* suspend(children, 'middle', 'middle', 'more', [child(children, 'more')]);
          expect(yield* stateOf(queue, 'parent')).toBe(JobState.WAITING_CHILDREN);
          yield* finish(children, 'more', {});
          expect((yield* readChildren(children, 'middle')).children.map(summary)).toEqual([
            [0, 'leaf', 'completed', 'null'],
            [1, 'more', 'completed', 'null'],
          ]);
          yield* finish(children, 'middle', {});
          expect(yield* stateOf(queue, 'parent')).toBe(JobState.WAITING);
          expect(yield* backend.getCounts(children)).toEqual({ ...NO_JOBS, completed: 3 });
        }));

      test('is cancelled without the children if that was asked for while it ran', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('parent')]);
          yield* start(queue, 'parent', 'first');
          expect(yield* backend.cancel(queue, 'parent', { reason: 'enough' })).toBe('requested');
          expect(yield* suspend(queue, 'parent', 'first', 'first', [child(children, 'a')])).toEqual({
            _tag: 'Settled',
            state: JobState.CANCELLED,
          });
          expect(yield* getJobOrFail(queue, 'parent')).toMatchObject({
            state: JobState.CANCELLED,
            failedReason: 'enough',
          });
          expect(yield* backend.getCounts(children)).toEqual(NO_JOBS);
        }));

      test('has the run recorded if the worker says so, also when the job is cancelled or fails then', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const outcomes = (id: string) =>
            Effect.map(backend.getAttempts(queue, id), (all) =>
              all.map((attempt) => [attempt.number, attempt.outcome, attempt.worker]),
            );
          const suspendAs = (id: string, token: string, worker: string, added: ReadonlyArray<NewFlowChild> = []) =>
            backend.suspend(queue, { id, token, key: token, children: added, note: { worker } });
          yield* startParent(queue, [child(children, 'a', { onFailure: 'continue' }), child(children, 'b')]);
          expect(yield* outcomes('parent')).toEqual([]);
          yield* failWith(children, 'a', 'gone');
          yield* start(queue, 'parent', 'second');
          yield* suspendAs('parent', 'second', 'w2', [child(children, 'c', { onFailure: 'continue' })]);
          expect(yield* outcomes('parent')).toEqual([[2, 'suspended', 'w2']]);
          yield* backend.cancel(children, 'c', {});
          yield* start(queue, 'parent', 'third');
          yield* failWith(children, 'b', 'boom');
          expect(yield* suspendAs('parent', 'third', 'w3')).toMatchObject({ state: JobState.FAILED });
          expect(yield* outcomes('parent')).toEqual([
            [2, 'suspended', 'w2'],
            [3, 'suspended', 'w3'],
          ]);

          yield* backend.add(queue, [newJob('other')]);
          yield* start(queue, 'other', 't');
          yield* backend.cancel(queue, 'other', {});
          expect(yield* suspendAs('other', 't', 'w')).toMatchObject({ state: JobState.CANCELLED });
          expect(yield* outcomes('other')).toEqual([[1, 'cancelled', 'w']]);
        }));

      test('leaves its slot to its children, also under the limit of the queue', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.setLimits(queue, { concurrency: 1 });
          yield* startParent(queue, [child(queue, 'a'), child(queue, 'b')]);
          yield* finish(queue, 'a', {});
          yield* finish(queue, 'b', {});
          yield* finish(queue, 'parent', {});
        }));

      test('wakes the workers of the children, and its own', (queue, children) =>
        Effect.scoped(
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            const own = yield* backend.waiter(queue);
            const other = yield* backend.waiter(children);
            yield* startParent(queue, [child(children, 'a')]);
            const started = Date.now();
            yield* other.await(10_000);
            yield* own.await(20);
            yield* finish(children, 'a', {});
            yield* own.await(10_000);
            expect(Date.now() - started).toBeLessThan(5_000);
          }),
        ));

      test('runs again as an attempt like any other: a retry finds the children it had', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* startParent(queue, [child(children, 'a')]);
          yield* finish(children, 'a', {});
          yield* start(queue, 'parent', 'second');
          yield* backend.retry(queue, { id: 'parent', token: 'second', delayMs: 0, reason: 'oops', isAttempt: true });
          expect(expectClaimed(yield* claim(queue, 'third'))).toMatchObject({
            attemptsMade: 1,
            waits: [{ key: 'first', from: 0, count: 1 }],
          });
          expect((yield* readChildren(queue, 'parent')).counts).toEqual({ pending: 0, completed: 1, failed: 0 });
          yield* backend.fail(queue, { id: 'parent', token: 'third', reason: 'oops', retention: false });
          // By hand as well, like the parent of a flow that was dispatched.
          expect(yield* backend.retryJob(queue, 'parent')).toBe('retried');
          expect(expectClaimed(yield* claim(queue, 'fourth')).waits).toHaveLength(1);
        }));
    });

    describe('a child that fails', () => {
      test('with fail fails the job that waits for it, and the others still report to it', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* startParent(queue, [child(children, 'a'), child(children, 'b')]);
          yield* failWith(children, 'a', 'no A');
          expect(yield* getJobOrFail(queue, 'parent')).toMatchObject({
            state: JobState.FAILED,
            failedReason: `child job a on ${children} failed: no A`,
          });
          yield* finish(children, 'b', {});
          expect((yield* readChildren(queue, 'parent')).counts).toEqual({ pending: 0, completed: 1, failed: 1 });
          expect(yield* backend.retryJob(queue, 'parent')).toBe('failed-by-child');
          expect(yield* backend.retryJob(children, 'a')).toBe('retried');
          expect(yield* stateOf(queue, 'parent')).toBe(JobState.WAITING_CHILDREN);
          yield* finish(children, 'a', {});
          expect(expectClaimed(yield* claim(queue, 'again')).waits).toEqual([{ key: 'first', from: 0, count: 2 }]);
        }));

      test('does not keep the parent from being retried once it is gone', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* startParent(queue, [child(children, 'a'), child(children, 'b'), child(children, 'c')]);
          yield* finish(children, 'a', {});
          yield* failWith(children, 'b', 'no B');
          yield* failWith(children, 'c', 'no C');
          expect(yield* backend.remove(children, 'b', { children: false })).toBe('removed');
          expect(yield* backend.retryJob(queue, 'parent')).toBe('failed-by-child');
          expect(yield* backend.remove(children, 'c', { children: false })).toBe('removed');
          // It has the id, but nothing to do with the parent.
          yield* backend.add(children, [newJob('b')]);
          expect(yield* backend.retryJobs(queue, { state: JobState.FAILED })).toBe(0);
          expect(yield* backend.retryJob(queue, 'parent')).toBe('retried');
          expectClaimed(yield* claim(queue, 'again'));
          const { children: records, counts } = yield* readChildren(queue, 'parent');
          expect(counts).toEqual({ pending: 0, completed: 1, failed: 2 });
          expect(records).toMatchObject([
            { record: { state: 'completed' } },
            { record: { state: 'failed', onFailure: 'ignore', failedReason: 'no B' } },
            { record: { state: 'failed', onFailure: 'ignore', failedReason: 'no C' } },
          ]);
          yield* backend.fail(queue, { id: 'parent', token: 'again', reason: 'oops', retention: false });
          expect(yield* backend.retryJob(queue, 'parent')).toBe('retried');
        }));

      test('with continue lets the parent run at once, while the others go on', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* startParent(queue, [
            child(children, 'a', { onFailure: 'continue' }),
            child(children, 'b', { onFailure: 'continue' }),
            child(children, 'c'),
          ]);
          yield* failWith(children, 'a', 'no A');
          yield* start(queue, 'parent', 'second');
          expect((yield* readChildren(queue, 'parent')).children.map(summary)).toEqual([
            [0, 'a', 'failed', 'no A'],
            [1, 'b', 'pending', undefined],
            [2, 'c', 'pending', undefined],
          ]);
          // Then it waits for the others.
          expect(yield* suspend(queue, 'parent', 'second', 'rest', [])).toMatchObject({
            state: JobState.WAITING_CHILDREN,
          });
          yield* failWith(children, 'b', 'no B');
          yield* start(queue, 'parent', 'third');
          yield* suspend(queue, 'parent', 'third', 'rest-2', []);
          yield* finish(children, 'c', {});
          yield* start(queue, 'parent', 'fourth');
          expect((yield* readChildren(queue, 'parent')).counts).toEqual({ pending: 0, completed: 1, failed: 2 });
          expect(yield* complete(queue, 'parent', 'fourth')).toBe(JobState.COMPLETED);
          expect(yield* backend.retryJob(queue, 'parent')).toBe('retried');
        }));

      test('with continue releases the parent of a flow that was dispatched, after its delay', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.addFlow({
            queue,
            job: newJob('parent', { delayMs: 60_000 }),
            children: [child(children, 'a', { onFailure: 'continue' }), child(children, 'b')],
          });
          yield* failWith(children, 'a', 'no A');
          expect(yield* stateOf(queue, 'parent')).toBe(JobState.DELAYED);
        }));

      test('with fail, while the parent runs after a continue, fails it when it waits again', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* startParent(queue, [
            child(children, 'a', { onFailure: 'continue' }),
            child(children, 'b'),
            child(children, 'c'),
          ]);
          yield* failWith(children, 'a', 'no A');
          yield* start(queue, 'parent', 'second');
          yield* failWith(children, 'b', 'no B');
          expect(yield* stateOf(queue, 'parent')).toBe(JobState.ACTIVE);
          expect(yield* suspend(queue, 'parent', 'second', 'more', [child(children, 'd')])).toEqual({
            _tag: 'Settled',
            state: JobState.FAILED,
          });
          expect(yield* getJobOrFail(queue, 'parent')).toMatchObject({
            state: JobState.FAILED,
            failedReason: `child job b on ${children} failed: no B`,
          });
          expect(Option.isNone(yield* backend.getJob(children, 'd'))).toBe(true);
          // The parent is whole again with the child that failed it.
          expect(yield* backend.retryJob(children, 'b')).toBe('retried');
          expect(yield* stateOf(queue, 'parent')).toBe(JobState.WAITING_CHILDREN);
        }));

      test('with fail does nothing to a parent that does not wait for it any more', (queue, children) =>
        Effect.gen(function* () {
          yield* startParent(queue, [child(children, 'a', { onFailure: 'continue' }), child(children, 'b')]);
          yield* failWith(children, 'a', 'no A');
          yield* start(queue, 'parent', 'second');
          expect(yield* complete(queue, 'parent', 'second')).toBe(JobState.COMPLETED);
          yield* failWith(children, 'b', 'no B');
          expect(yield* stateOf(queue, 'parent')).toBe(JobState.COMPLETED);
        }));

      test('with remove is forgotten, and the parent waits for the others', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* startParent(queue, [
            child(children, 'a', { onFailure: 'remove' }),
            child(children, 'b'),
            child(children, 'c', { onFailure: 'remove' }),
          ]);
          yield* failWith(children, 'a', 'no A');
          expect(yield* stateOf(queue, 'parent')).toBe(JobState.WAITING_CHILDREN);
          yield* finish(children, 'b', {});
          expect(yield* stateOf(queue, 'parent')).toBe(JobState.WAITING_CHILDREN);
          expect(yield* backend.cancel(children, 'c', {})).toBe('cancelled');
          yield* start(queue, 'parent', 'second');
          const { children: left, counts } = yield* readChildren(queue, 'parent');
          expect(left.map(summary)).toEqual([[1, 'b', 'completed', 'null']]);
          expect(counts).toEqual({ pending: 0, completed: 1, failed: 0 });
          expect((yield* backend.getChildren(queue, 'parent')).map((record) => record.id)).toEqual(['b']);
          expect(yield* getJobOrFail(children, 'a')).toMatchObject({ state: JobState.FAILED, parent: undefined });
          // The next ones do not take the places of those that are gone.
          yield* suspend(queue, 'parent', 'second', 'more', [child(children, 'd')]);
          expect((yield* readChildren(queue, 'parent')).children.map((entry) => entry.position)).toEqual([1, 3]);
          // It has no parent any more that could wait for it.
          expect(yield* backend.retryJob(children, 'a')).toBe('retried');
          expect((yield* readChildren(queue, 'parent')).counts.pending).toBe(1);
        }));
    });

    describe('a child that ends late', () => {
      test('finds its parent cancelled, and is recorded with it', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* startParent(queue, [child(children, 'a'), child(children, 'b')]);
          yield* backend.cancel(queue, 'parent', {});
          yield* finish(children, 'a', {});
          expect(yield* stateOf(queue, 'parent')).toBe(JobState.CANCELLED);
          expect((yield* readChildren(queue, 'parent')).counts).toEqual({ pending: 1, completed: 1, failed: 0 });
          // So it waits for the other one only, once it is retried.
          expect(yield* backend.retryJob(queue, 'parent')).toBe('retried');
          expect(yield* stateOf(queue, 'parent')).toBe(JobState.WAITING_CHILDREN);
          yield* finish(children, 'b', {});
          yield* start(queue, 'parent', 'again');
        }));

      test('finds its parent gone, or another one with its id', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* startParent(queue, [child(children, 'a'), child(children, 'b')]);
          expect(yield* backend.remove(queue, 'parent')).toBe('removed');
          yield* finish(children, 'a', {});
          expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
          expect((yield* readChildren(queue, 'parent')).children).toEqual([]);
          yield* startParent(queue, [child(children, 'c')]);
          yield* finish(children, 'b', {});
          expect((yield* readChildren(queue, 'parent')).children.map(summary)).toEqual([
            [0, 'c', 'pending', undefined],
          ]);
          expect(yield* stateOf(queue, 'parent')).toBe(JobState.WAITING_CHILDREN);
        }));

      test('because it is retried keeps its outcome with a parent that has used it', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* startParent(queue, [child(children, 'a'), child(children, 'b', { onFailure: 'ignore' })]);
          yield* finish(children, 'a', {});
          yield* failWith(children, 'b', 'no B');
          yield* start(queue, 'parent', 'second');
          expect(yield* backend.retryJob(children, 'a')).toBe('retried');
          yield* suspend(queue, 'parent', 'second', 'more', [child(children, 'c')]);
          expect(yield* backend.retryJob(children, 'b')).toBe('retried');
          const used = [
            [0, 'a', 'completed', 'null'],
            [1, 'b', 'failed', 'no B'],
          ];
          expect((yield* readChildren(queue, 'parent')).children.map(summary)).toEqual([
            ...used,
            [2, 'c', 'pending', undefined],
          ]);
          yield* Effect.forEach(expectClaimedMany(yield* claimMany(children, 'all', 3)), ({ id }) =>
            backend.complete(children, { id, token: 'all', result: '"late"', retention: false }),
          );
          yield* start(queue, 'parent', 'third');
          expect((yield* readChildren(queue, 'parent')).children.map(summary)).toEqual([
            ...used,
            [2, 'c', 'completed', '"late"'],
          ]);
        }));

      test('because it is retried is waited for again by a parent that still waits', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* startParent(queue, [child(children, 'a'), child(children, 'b')]);
          yield* finish(children, 'a', {});
          expect(yield* backend.retryJob(children, 'a')).toBe('retried');
          // It has its old place in line.
          yield* finish(children, 'a', {});
          expect(yield* stateOf(queue, 'parent')).toBe(JobState.WAITING_CHILDREN);
          yield* finish(children, 'b', {});
          yield* start(queue, 'parent', 'second');
        }));
    });

    describe('cancelling and removing with the children', () => {
      test('reaches the ones that a handler added', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* startParent(queue, [child(children, 'a', { children: [child(queue, 'leaf')] }), child(children, 'b')]);
          yield* finish(children, 'b', {});
          expect(yield* backend.cancel(queue, 'parent', { children: true, reason: 'stop' })).toBe('cancelled');
          for (const [on, id] of [
            [children, 'a'],
            [queue, 'leaf'],
          ] as const) {
            expect(yield* stateOf(on, id)).toBe(JobState.CANCELLED);
          }
          expect(yield* stateOf(children, 'b')).toBe(JobState.COMPLETED);
          expect(yield* backend.remove(queue, 'parent', { children: true })).toBe('removed');
          expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
          expect(yield* backend.getCounts(children)).toEqual(NO_JOBS);
        }));

      test('skips a child that was forgotten', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* startParent(queue, [child(children, 'a'), child(children, 'b')]);
          expect(yield* backend.detachChild(children, 'a')).toBe('detached');
          expect(yield* backend.cancel(queue, 'parent', { children: true })).toBe('cancelled');
          expect(yield* stateOf(children, 'a')).toBe(JobState.WAITING);
          expect(yield* stateOf(children, 'b')).toBe(JobState.CANCELLED);
        }));
    });

    describe('detaching a child', () => {
      test('makes its parent forget it, and run if it waited for nothing else', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* startParent(queue, [child(children, 'a'), child(children, 'b'), child(children, 'c')]);
          yield* finish(children, 'a', {});
          expect(yield* backend.detachChild(children, 'a')).toBe('detached');
          expect((yield* getJobOrFail(children, 'a')).parent).toBeUndefined();
          expect(yield* stateOf(queue, 'parent')).toBe(JobState.WAITING_CHILDREN);
          yield* finish(children, 'b', {});
          expect(yield* backend.detachChild(children, 'c')).toBe('detached');
          yield* start(queue, 'parent', 'second');
          const { children: left, counts } = yield* readChildren(queue, 'parent');
          expect(left.map(summary)).toEqual([[1, 'b', 'completed', 'null']]);
          expect(counts).toEqual({ pending: 0, completed: 1, failed: 0 });
          // It is a job like any other now.
          yield* failWith(children, 'c', 'no C');
          expect(yield* stateOf(queue, 'parent')).toBe(JobState.ACTIVE);
        }));

      test('lets a parent that it failed be retried', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* startParent(queue, [child(children, 'a'), child(children, 'b')]);
          yield* finish(children, 'a', {});
          yield* failWith(children, 'b', 'no B');
          expect(yield* backend.retryJob(queue, 'parent')).toBe('failed-by-child');
          expect(yield* backend.detachChild(children, 'b')).toBe('detached');
          expect(yield* stateOf(queue, 'parent')).toBe(JobState.FAILED);
          expect(yield* backend.retryJob(queue, 'parent')).toBe('retried');
          yield* start(queue, 'parent', 'second');
        }));

      test('tells when there is nothing to detach', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* startParent(queue, [child(children, 'a')]);
          expect(yield* backend.detachChild(queue, 'parent')).toBe('no-parent');
          expect(yield* backend.detachChild(children, 'missing')).toBe('not-found');
          expect(yield* backend.detachChild(children, 'a')).toBe('detached');
          expect(yield* backend.detachChild(children, 'a')).toBe('no-parent');
        }));
    });

    describe('removing the children that have not started', () => {
      test('leaves those that run or have ended, and those with a job below them that runs', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const other = `${queue}-other`;
          yield* startParent(queue, [
            child(children, 'completed'),
            child(children, 'active'),
            child(children, 'waiting'),
            child(children, 'delayed', { job: newJob('delayed', { delayMs: 60_000 }) }),
            child(queue, 'parent-of-waiting', { children: [child(other, 'leaf')] }),
            child(queue, 'parent-of-active', {
              children: [child(other, 'running', { job: newJob('running', { priority: 0 }) })],
            }),
          ]);
          yield* finish(children, 'completed', {});
          yield* start(children, 'active', 'active');
          expect(expectClaimedMany(yield* claimMany(other, 'other', 2)).map((job) => job.id)).toEqual([
            'leaf',
            'running',
          ]);
          yield* backend.retry(other, { id: 'leaf', token: 'other', delayMs: 0, reason: undefined, isAttempt: false });

          expect(yield* backend.removePendingChildren(queue, 'parent')).toBe(3);
          expect((yield* readChildren(queue, 'parent')).children.map(summary)).toEqual([
            [0, 'completed', 'completed', 'null'],
            [1, 'active', 'pending', undefined],
            [5, 'parent-of-active', 'pending', undefined],
          ]);
          expect(yield* backend.getCounts(children)).toEqual({ ...NO_JOBS, active: 1, completed: 1 });
          expect(yield* backend.getCounts(other)).toEqual({ ...NO_JOBS, active: 1 });
          expect(yield* idsIn(queue, JobState.WAITING_CHILDREN)).toEqual(['parent', 'parent-of-active']);
          expect(yield* backend.removePendingChildren(queue, 'parent')).toBe(0);
          expect(yield* backend.removePendingChildren(queue, 'missing')).toBe(0);
        }));

      test('puts the parent in line if none is left', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* startParent(queue, [child(children, 'a'), child(children, 'b')]);
          expect(yield* backend.removePendingChildren(queue, 'parent')).toBe(2);
          yield* start(queue, 'parent', 'second');
          expect((yield* readChildren(queue, 'parent')).counts).toEqual({ pending: 0, completed: 0, failed: 0 });
        }));
    });

    describe('reading children', () => {
      test('goes page by page, with their jobs if asked for', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const ids = Array.from({ length: 5 }, (_, i) => `c${i}`);
          yield* startParent(
            queue,
            ids.map((id) => child(children, id)),
          );
          yield* start(children, 'c0', 't');
          yield* backend.complete(children, { id: 'c0', token: 't', result: '0', retention: true });
          yield* backend.detachChild(children, 'c2');
          const read = (from: number, withJobs = false) =>
            backend.getChildPage(queue, 'parent', { from, limit: 2, withJobs });
          const first = yield* read(0, true);
          expect(first).toEqual({
            children: [
              {
                position: 0,
                record: {
                  queue: children,
                  id: 'c0',
                  onFailure: 'fail',
                  state: 'completed',
                  result: '0',
                  failedReason: undefined,
                  error: undefined,
                },
                job: undefined,
              },
              {
                position: 1,
                record: expect.objectContaining({ id: 'c1', state: 'pending' }) as never,
                job: yield* getJobOrFail(children, 'c1'),
              },
            ],
            next: 2,
            counts: { pending: 3, completed: 1, failed: 0 },
          });
          const second = yield* read(2);
          expect(second.children.map(summary)).toEqual([[3, 'c3', 'pending', undefined]]);
          expect(second.children[0]?.job).toBeUndefined();
          expect(second.next).toBe(4);
          const last = yield* read(4);
          expect(last.children.map(summary)).toEqual([[4, 'c4', 'pending', undefined]]);
          expect(last.next).toBeUndefined();
          expect(yield* backend.getChildPage(queue, 'missing', { from: 0, limit: 2 })).toEqual({
            children: [],
            next: undefined,
            counts: { pending: 0, completed: 0, failed: 0 },
          });
        }));

      test('counts the failures, whatever they mean, and follows a retry', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* startParent(queue, [child(children, 'a', { onFailure: 'ignore' }), child(children, 'b')]);
          yield* failWith(children, 'a', 'no A');
          expect((yield* readChildren(queue, 'parent')).counts).toEqual({ pending: 1, completed: 0, failed: 1 });
          yield* backend.retryJob(children, 'a');
          expect((yield* readChildren(queue, 'parent')).counts).toEqual({ pending: 2, completed: 0, failed: 0 });
        }));
    });

    describe('adding many flows', () => {
      const flow = (queue: string, children: string, id: string): NewFlow => ({
        queue,
        job: newJob(id),
        children: [child(children, `${id}-a`), child(children, `${id}-b`)],
      });

      test('adds all of them, but for those whose root exists', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          expect(yield* backend.addFlows([])).toEqual({ _tag: 'Added', isDuplicate: [] });
          yield* backend.add(queue, [newJob('two')]);
          expect(yield* backend.addFlows(['one', 'two', 'three'].map((id) => flow(queue, children, id)))).toEqual({
            _tag: 'Added',
            isDuplicate: [false, true, false],
          });
          expect(yield* idsIn(queue, JobState.WAITING_CHILDREN)).toEqual(['one', 'three']);
          expect(yield* idsIn(children, JobState.WAITING)).toEqual(['one-a', 'one-b', 'three-a', 'three-b']);
        }));

      test('adds none if the id of a job below a new root exists', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(children, [newJob('two-b')]);
          expect(yield* backend.addFlows(['one', 'two'].map((id) => flow(queue, children, id)))).toEqual({
            _tag: 'Conflict',
            queue: children,
            id: 'two-b',
          });
          expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
          expect(yield* backend.getCounts(children)).toEqual({ ...NO_JOBS, waiting: 1 });
        }));
    });

    describe('waiting for the end of a job in a flow', () => {
      test('tells who waits that a job was removed with its flow, or as a child that did not start', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* startParent(queue, [child(children, 'a')]);
          const first = yield* awaitingEnd(children, ['a']);
          expect(yield* backend.removePendingChildren(queue, 'parent')).toBe(1);
          expect(yield* first).toEqual([{ state: 'removed' }]);
          yield* start(queue, 'parent', 'second');
          yield* suspend(queue, 'parent', 'second', 'more', [child(children, 'b'), child(children, 'c')]);
          const parent = yield* awaitingEnd(queue, ['parent']);
          const rest = yield* awaitingEnd(children, ['b', 'c']);
          expect(yield* backend.remove(queue, 'parent', { children: true })).toBe('removed');
          expect(yield* parent).toEqual([{ state: 'removed' }]);
          expect(yield* rest).toEqual([{ state: 'removed' }, { state: 'removed' }]);
        }));

      test('tells who waits for a parent that a child has failed it, once it waits', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* startParent(queue, [child(children, 'a', { onFailure: 'continue' }), child(children, 'b')]);
          const end = yield* awaitingEnd(queue, ['parent']);
          yield* claimMany(children, 't', 2);
          yield* backend.fail(children, { id: 'a', token: 't', reason: 'boom', retention: false });
          yield* start(queue, 'parent', 'second');
          yield* backend.fail(children, { id: 'b', token: 't', reason: 'boom', retention: false });
          yield* suspend(queue, 'parent', 'second', 'more', [child(children, 'c')]);
          expect(yield* end).toMatchObject([{ state: 'failed', reason: `child job b on ${children} failed: boom` }]);
        }));
    });

    describe('a job with very many children', () => {
      test(
        'gets each of them once, and runs again after the last',
        (queue, children) =>
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            const size = 2_000;
            const retention = { ...OPTIONS, removeOnComplete: true };
            yield* startParent(
              queue,
              Array.from({ length: size }, (_, i) =>
                child(children, `c${i}`, {
                  job: newJob(`c${i}`, { options: retention }),
                  // Some with a child of their own, which may be put in place in another step.
                  children: i % 100 === 0 ? [child(children, `leaf${i}`)] : [],
                }),
              ),
            );
            expect((yield* readChildren(queue, 'parent')).counts).toEqual({ pending: size, completed: 0, failed: 0 });
            let ended = 0;
            while (ended < size + size / 100) {
              const jobs = expectClaimedMany(yield* claimMany(children, 'all', 100, 60_000));
              yield* Effect.forEach(
                jobs,
                ({ id }) => backend.complete(children, { id, token: 'all', result: `"${id}"`, retention: true }),
                { concurrency: 'unbounded' },
              );
              ended += jobs.length;
            }
            expect(ended).toBe(size + size / 100);
            yield* start(queue, 'parent', 'second');
            const { counts } = yield* readChildren(queue, 'parent');
            expect(counts).toEqual({ pending: 0, completed: size, failed: 0 });
            const { children: last } = yield* backend.getChildPage(queue, 'parent', { from: size - 1, limit: 5 });
            expect(last.map(summary)).toEqual([[size - 1, `c${size - 1}`, 'completed', `"c${size - 1}"`]]);
          }),
        60_000,
      );

      test('is dispatched with them as one flow', (queue, children) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const size = 1_500;
          const flow = {
            queue,
            job: newJob('parent'),
            children: Array.from({ length: size }, (_, i) => child(children, `c${i}`)),
          };
          expect(yield* backend.addFlow(flow)).toEqual({ _tag: 'Added' });
          expect(yield* backend.addFlow(flow)).toEqual({ _tag: 'Duplicate' });
          expect(yield* backend.addFlow({ ...flow, job: newJob('other') })).toEqual({
            _tag: 'Conflict',
            queue: children,
            id: 'c0',
          });
          expect(yield* backend.getCounts(children)).toEqual({ ...NO_JOBS, waiting: size });
          expect((yield* backend.getChildren(queue, 'parent')).map((record) => record.id)).toEqual(
            flow.children.map(({ job }) => job.id),
          );
          expect(yield* backend.cancel(queue, 'parent', { children: true })).toBe('cancelled');
          expect(yield* backend.getCounts(children)).toEqual({ ...NO_JOBS, cancelled: size });
        }));
    });
  });
}
