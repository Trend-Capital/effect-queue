import { describe, expect, it } from '@effect/vitest';
import { Deferred, Effect, Fiber, Layer } from 'effect';
import type { Scope } from 'effect';
import { Redis } from 'effect/persistence';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { NewFlowChild, QueueBackendShape } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import {
  claim,
  claimMany,
  expectClaimed,
  expectClaimedMany,
  getJobOrFail,
  newJob,
} from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { eventually, NO_JOBS } from '../support/job-test.util.ts';
import { keyPrefix, probedBackend, REDIS_BACKENDS, REDIS_CLIENTS } from '../support/redis.util.ts';
import type { Probe } from '../support/redis.util.ts';

/** More than one script puts in place, and than one stages. */
const SIZE = 600;
/** Jobs that one script puts in place. */
const PART = 200;
/** The scripts that stage these children and suspend their parent. Those that put them in place follow. */
const SUSPEND_SCRIPTS = 3;

function child(queue: string, id: string, overrides: Partial<NewFlowChild> = {}): NewFlowChild {
  return { queue, job: newJob(id), children: [], onFailure: 'ignore', ...overrides };
}

const manyChildren = (queue: string, overrides: Partial<NewFlowChild> = {}) =>
  Array.from({ length: SIZE }, (_, i) => child(queue, `c${i}`, overrides));

const stateOf = (queue: string, id: string) => Effect.map(getJobOrFail(queue, id), (job) => job.state);

for (const [clientName, makeClient] of Object.entries(REDIS_CLIENTS)) {
  describe(`big flows over ${clientName}`, () => {
    /** The backend in context is one whose scripts `probe` can hold up, and `other` one that always works. */
    function test(
      title: string,
      body: (options: {
        readonly queue: string;
        readonly children: string;
        readonly probe: Probe;
        readonly other: QueueBackendShape;
      }) => Effect.Effect<void, unknown, QueueBackend | Redis.Redis | Scope.Scope>,
    ) {
      it.live(title, () => {
        const probe: Probe = { scripts: 0, before: Effect.void };
        const queue = uniqueQueueName('flow-redis');
        return runTest(
          Layer.merge(probedBackend(makeClient(), probe), makeClient()),
          Effect.gen(function* () {
            const services = yield* Layer.build(REDIS_BACKENDS.BunRedis);
            const other = yield* Effect.provide(Effect.service(QueueBackend), services);
            yield* body({ queue, children: `${queue}-children`, probe, other });
          }),
        );
      });
    }

    /** Has a parent wait for many children, but stops after `parts` scripts have put some of them in place. */
    const crash = (queue: string, probe: Probe, children: ReadonlyArray<NewFlowChild>, parts: number) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.add(queue, [newJob('parent')]);
        yield* crashNext(queue, probe, children, parts);
      });

    /** The same for the job that is next in line. */
    const crashNext = (queue: string, probe: Probe, children: ReadonlyArray<NewFlowChild>, parts: number) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const { id } = expectClaimed(yield* claim(queue, 'first'));
        probe.scripts = 0;
        const last = SUSPEND_SCRIPTS + parts;
        probe.before = Effect.suspend(() => (probe.scripts > last ? Effect.never : Effect.void));
        const running = yield* Effect.forkChild(backend.suspend(queue, { id, token: 'first', key: 'first', children }));
        yield* eventually(
          Effect.sync(() => probe.scripts),
          (scripts) => scripts > last,
        );
        yield* Fiber.interrupt(running);
        probe.before = Effect.void;
      });

    const sweep = (backend: QueueBackendShape, queue: string) =>
      Effect.andThen(Effect.sleep('5 millis'), backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 1 }));

    /** Completes every child there is, and returns how many. */
    const completeAll = (queue: string) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        let count = 0;
        for (;;) {
          const claimed = yield* claimMany(queue, 'all', 100);
          if (claimed._tag !== 'Claimed') {
            return count;
          }
          const jobs = expectClaimedMany(claimed);
          count += jobs.length;
          yield* Effect.forEach(
            jobs,
            ({ id }) => backend.complete(queue, { id, token: 'all', result: 'null', retention: false }),
            { concurrency: 'unbounded' },
          );
        }
      });

    /** The keys of the queue that only a flow under way has. */
    const leftovers = (queue: string) =>
      Effect.gen(function* () {
        const redis = yield* Redis.Redis;
        const keys = yield* redis.send<ReadonlyArray<string>>('KEYS', `${keyPrefix(queue)}s*`);
        return keys.filter((name) => /:(spawns?|skip)/.test(name));
      });

    test('are put in place by the stalled sweep if whoever added them is gone', ({ children, other, probe, queue }) =>
      Effect.gen(function* () {
        yield* crash(queue, probe, manyChildren(children), 1);
        expect((yield* other.getCounts(children)).waiting).toBe(PART);
        // The parent knows how many there will be, so it cannot run early.
        expect(yield* completeAll(children)).toBe(PART);
        expect(yield* stateOf(queue, 'parent')).toBe(JobState.WAITING_CHILDREN);
        expect((yield* other.getChildPage(queue, 'parent', { from: 0, limit: 1 })).counts).toEqual({
          pending: SIZE - PART,
          completed: PART,
          failed: 0,
        });

        yield* sweep(other, queue);
        expect(yield* completeAll(children)).toBe(SIZE - PART);
        expect(yield* stateOf(queue, 'parent')).toBe(JobState.WAITING);
        const records = yield* other.getChildren(queue, 'parent');
        expect(records.map((record) => record.id)).toEqual(manyChildren(children).map(({ job }) => job.id));
        expect(yield* leftovers(queue)).toEqual([]);
      }));

    test('can be put in place by two at once', ({ children, other, probe, queue }) =>
      Effect.gen(function* () {
        yield* crash(queue, probe, manyChildren(children), 0);
        const backend = yield* QueueBackend;
        yield* Effect.sleep('5 millis');
        yield* Effect.all(
          [
            sweep(other, queue),
            backend.suspend(queue, { id: 'parent', token: 'gone', key: 'k', children: [] }).pipe(Effect.ignore),
            backend.obliterate(`${queue}-unrelated`),
          ],
          { concurrency: 'unbounded' },
        );
        expect((yield* other.getCounts(children)).waiting).toBe(SIZE);
        expect((yield* other.getChildPage(queue, 'parent', { from: 0, limit: 1 })).counts.pending).toBe(SIZE);
      }));

    test('are not added for a parent that was to be cancelled, or has waited for them', ({ children, queue }) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.add(queue, [newJob('parent'), newJob('again')]);
        expect(expectClaimed(yield* claim(queue, 'first')).id).toBe('parent');
        yield* backend.cancel(queue, 'parent', {});
        const suspend = (id: string, key: string, added: ReadonlyArray<NewFlowChild>) =>
          backend.suspend(queue, { id, token: 'first', key, children: added });
        expect(yield* suspend('parent', 'first', manyChildren(children))).toMatchObject({ state: JobState.CANCELLED });
        expect(expectClaimed(yield* claim(queue, 'first')).id).toBe('again');
        yield* suspend('again', 'first', []);
        expect(expectClaimed(yield* claim(queue, 'first')).id).toBe('again');
        expect(yield* suspend('again', 'first', manyChildren(children))).toMatchObject({ state: JobState.WAITING });
        expect(yield* backend.getCounts(children)).toEqual(NO_JOBS);
        expect(yield* leftovers(queue)).toEqual([]);
      }));

    test('are dropped where they are not in place when the parent is cancelled with its children', ({
      children,
      other,
      probe,
      queue,
    }) =>
      Effect.gen(function* () {
        // The parents below it, some of them in place, have theirs dropped too.
        const nested = Array.from({ length: SIZE / 2 }, (_, i) =>
          child(children, `c${i}`, { children: [child(children, `leaf${i}`)] }),
        );
        yield* crash(queue, probe, nested, 1);
        expect(yield* other.cancel(queue, 'parent', { children: true })).toBe('cancelled');
        yield* sweep(other, queue);
        const counts = yield* other.getCounts(children);
        expect(counts).toEqual({ ...NO_JOBS, cancelled: PART });
        // Nothing is left that would keep it waiting.
        expect(yield* other.retryJob(queue, 'parent')).toBe('retried');
        expect(yield* stateOf(queue, 'parent')).toBe(JobState.WAITING);
        expect(yield* leftovers(queue)).toEqual([]);
      }));

    test('are dropped when the parent is removed with its children, and run alone when it is removed without', ({
      children,
      other,
      probe,
      queue,
    }) =>
      Effect.gen(function* () {
        yield* crash(queue, probe, manyChildren(children), 1);
        expect(yield* other.remove(queue, 'parent', { children: true })).toBe('removed');
        yield* sweep(other, queue);
        expect(yield* other.getCounts(children)).toEqual(NO_JOBS);

        yield* crash(queue, probe, manyChildren(children), 1);
        expect(yield* other.remove(queue, 'parent')).toBe('removed');
        // Another job with its id does not get them.
        yield* other.add(queue, [newJob('parent')]);
        yield* sweep(other, queue);
        expect(yield* completeAll(children)).toBe(SIZE);
        expect(yield* other.getChildren(queue, 'parent')).toEqual([]);
        expect(yield* leftovers(queue)).toEqual([]);
      }));

    test('are dropped when the job that adds them is itself removed as a child that has not finished', ({
      children,
      other,
      probe,
      queue,
    }) =>
      Effect.gen(function* () {
        yield* other.add(queue, [newJob('top')]);
        expectClaimed(yield* claim(queue, 'top'));
        yield* other.suspend(queue, { id: 'top', token: 'top', key: 'k', children: [child(queue, 'parent')] });
        yield* crashNext(queue, probe, manyChildren(children), 1);
        expect(yield* other.removePendingChildren(queue, 'top')).toBe(1);
        yield* sweep(other, queue);
        expect(yield* other.getCounts(children)).toEqual(NO_JOBS);
        expect(yield* stateOf(queue, 'top')).toBe(JobState.WAITING);
        expect(yield* leftovers(queue)).toEqual([]);
      }));

    test('are not added in part when some of them expire before their parent is suspended', ({
      children,
      other,
      probe,
      queue,
    }) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const redis = yield* Redis.Redis;
        yield* other.add(queue, [newJob('parent')]);
        expectClaimed(yield* claim(queue, 'first'));
        probe.scripts = 0;
        probe.before = Effect.suspend(() =>
          probe.scripts === 2
            ? Effect.flatMap(leftovers(queue), (keys) => redis.send('DEL', ...keys)).pipe(
                Effect.provideService(Redis.Redis, redis),
                Effect.asVoid,
              )
            : Effect.void,
        );
        const options = { id: 'parent', token: 'first', key: 'first', children: manyChildren(children) };
        const error = yield* Effect.flip(backend.suspend(queue, options));
        expect(error).toMatchObject({ _tag: 'QueueBackendError' });
        expect(yield* stateOf(queue, 'parent')).toBe(JobState.ACTIVE);
        expect(yield* leftovers(queue)).toEqual([]);
        probe.before = Effect.void;
        expect(yield* backend.suspend(queue, options)).toMatchObject({ state: JobState.WAITING_CHILDREN });
        expect((yield* other.getCounts(children)).waiting).toBe(SIZE);
      }));

    test('that were added already are told apart from ids that others have', ({ children, other, queue }) =>
      Effect.gen(function* () {
        yield* other.add(queue, [newJob('parent')]);
        const options = { id: 'parent', key: 'first', children: manyChildren(children) };
        expectClaimed(yield* claim(queue, 'first'));
        yield* other.suspend(queue, { ...options, token: 'first' });
        // Whoever did not get the answer asks again.
        expect(yield* Effect.flip(other.suspend(queue, { ...options, token: 'first' }))).toMatchObject({
          _tag: 'LockLostError',
        });
        yield* completeAll(children);
        expectClaimed(yield* claim(queue, 'second'));
        expect(yield* other.suspend(queue, { ...options, token: 'second' })).toMatchObject({ state: JobState.WAITING });
        expectClaimed(yield* claim(queue, 'third'));
        expect(yield* other.suspend(queue, { ...options, token: 'third', key: 'new' })).toEqual({
          _tag: 'Conflict',
          queue: children,
          id: 'c0',
        });
        yield* other.cancel(queue, 'parent', {});
        expect(yield* other.suspend(queue, { ...options, token: 'third', key: 'new' })).toMatchObject({
          state: JobState.CANCELLED,
        });
        expect(yield* leftovers(queue)).toEqual([]);
      }));

    test('are put in place before the queue is obliterated: other queues have parts of them', ({
      children,
      other,
      probe,
      queue,
    }) =>
      Effect.gen(function* () {
        yield* crash(queue, probe, manyChildren(children), 1);
        yield* other.obliterate(queue);
        expect((yield* other.getCounts(children)).waiting).toBe(SIZE);
        expect(yield* leftovers(queue)).toEqual([]);
      }));

    test('are complete before the parent adds more, or removes those that have not started', ({
      children,
      other,
      probe,
      queue,
    }) =>
      Effect.gen(function* () {
        const [first, ...rest] = manyChildren(children);
        yield* crash(queue, probe, [{ ...child(children, 'first'), onFailure: 'continue' }, ...rest], 1);
        expect(first).toBeDefined();
        expect(yield* other.cancel(children, 'first', {})).toBe('cancelled');
        expect(expectClaimed(yield* claim(queue, 'second')).id).toBe('parent');
        const more = Array.from({ length: SIZE }, (_, i) => child(children, `more${i}`));
        expect(
          yield* other.suspend(queue, { id: 'parent', token: 'second', key: 'more', children: more }),
        ).toMatchObject({ state: JobState.WAITING_CHILDREN });
        const records = yield* other.getChildren(queue, 'parent');
        expect(records.map((record) => record.id)).toEqual([
          'first',
          ...rest.map(({ job }) => job.id),
          ...more.map(({ job }) => job.id),
        ]);
        expect(yield* other.removePendingChildren(queue, 'parent')).toBe(SIZE * 2 - 1);
        expect(yield* stateOf(queue, 'parent')).toBe(JobState.WAITING);
        expect(yield* leftovers(queue)).toEqual([]);
      }));

    test('fail a child whose id was taken before it was in place', ({ children, other, probe, queue }) =>
      Effect.gen(function* () {
        const added = manyChildren(children).with(
          -1,
          child(children, 'late', { children: [child(children, 'below')] }),
        );
        yield* crash(queue, probe, added, 1);
        yield* other.add(children, [newJob('late')]);
        yield* sweep(other, queue);
        const records = yield* other.getChildren(queue, 'parent');
        expect(records).toHaveLength(SIZE);
        expect(records.at(-1)).toMatchObject({ state: 'failed', failedReason: 'a job with its id exists already' });
        expect((yield* getJobOrFail(children, 'late')).parent).toBeUndefined();
        expect((yield* other.getCounts(children)).waiting).toBe(SIZE);
      }));

    test('are added once when two dispatch them at once', ({ children, other, probe, queue }) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const flow = { queue, job: newJob('parent'), children: manyChildren(children) };
        const mayGoOn = yield* Deferred.make<void>();
        probe.scripts = 0;
        // Held up once it is certain that its flow is added.
        probe.before = Effect.suspend(() => (probe.scripts > SUSPEND_SCRIPTS ? Deferred.await(mayGoOn) : Effect.void));
        const slow = yield* Effect.forkChild(backend.addFlow(flow));
        yield* eventually(
          Effect.sync(() => probe.scripts),
          (scripts) => scripts > SUSPEND_SCRIPTS,
        );
        expect(yield* other.addFlow(flow)).toEqual({ _tag: 'Added' });
        yield* Deferred.succeed(mayGoOn, undefined);
        expect(yield* Fiber.join(slow)).toEqual({ _tag: 'Duplicate' });
        expect((yield* other.getCounts(children)).waiting).toBe(SIZE);
        expect((yield* other.getChildPage(queue, 'parent', { from: 0, limit: 1 })).counts.pending).toBe(SIZE);
        expect(yield* leftovers(queue)).toEqual([]);
      }));

    test('leave nothing behind when one of them exists, or the root does', ({ children, other, queue }) =>
      Effect.gen(function* () {
        yield* other.add(children, [newJob(`c${SIZE - 1}`)]);
        const flow = { queue, job: newJob('parent'), children: manyChildren(children) };
        expect(yield* other.addFlow(flow)).toEqual({ _tag: 'Conflict', queue: children, id: `c${SIZE - 1}` });
        expect(yield* leftovers(queue)).toEqual([]);
        yield* other.add(queue, [newJob('parent')]);
        expect(yield* other.addFlows([flow, { ...flow, children: [child(children, 'c1')] }])).toEqual({
          _tag: 'Added',
          isDuplicate: [true, true],
        });
        expect(yield* leftovers(queue)).toEqual([]);
        expect(yield* other.getCounts(children)).toEqual({ ...NO_JOBS, waiting: 1 });
      }));
  });
}
