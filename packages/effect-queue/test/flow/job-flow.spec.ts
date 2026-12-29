import { describe, expect, it } from '@effect/vitest';
import { Duration, Effect, Option, Ref, Schema } from 'effect';
import type { Scope } from 'effect';
import { TestClock } from 'effect/testing';
import { JobFlow, JobQueue, JobState, JobType, JobWorker, MemoryBackend, QueueBackend } from '../../src/index.ts';
import type { ClaimResult, DispatchOptions, JobDefaults } from '../../src/index.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, awaitState, eventually, FAST, NO_JOBS } from '../support/job-test.util.ts';
import { collectEvents } from '../support/worker-test.util.ts';

const LOCK_MS = 5_000;

function makeQueue(label: string, defaults: JobDefaults = {}) {
  return JobQueue.define({
    name: uniqueQueueName(label),
    payload: Schema.String,
    result: Schema.String,
    defaults: { attempts: 1, removeOnComplete: false, removeOnFail: false, ...defaults },
  });
}

type TextQueue = ReturnType<typeof makeQueue>;

/** A flow job whose payload is its id. */
function node(
  queue: TextQueue,
  jobId: string,
  config: {
    readonly options?: DispatchOptions;
    readonly children?: ReadonlyArray<JobFlow.JobFlow>;
    readonly onFailure?: 'fail' | 'ignore';
  } = {},
) {
  return JobFlow.job(queue, jobId, { ...config, options: { jobId, ...config.options } });
}

function claimedIds(claim: ClaimResult): ReadonlyArray<string> {
  return claim._tag === 'Claimed' ? claim.jobs.map((job) => job.id) : [];
}

/** Claims every ready job of a queue under the token `t`. */
function claimAll(queue: TextQueue, lockMs = LOCK_MS) {
  return Effect.flatMap(QueueBackend, (backend) =>
    Effect.map(backend.claim(queue.name, { token: 't', lockMs, count: 100 }), claimedIds),
  );
}

function complete(queue: TextQueue, id: string) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    yield* backend.complete(queue.name, {
      id,
      token: 't',
      result: yield* queue.encodeResult(`did ${id}`),
      retention: queue.defaults.removeOnComplete,
    });
  });
}

function fail(queue: TextQueue, id: string) {
  return Effect.flatMap(QueueBackend, (backend) =>
    backend.fail(queue.name, { id, token: 't', reason: `${id} broke`, retention: queue.defaults.removeOnFail }),
  );
}

function stateOf(queue: TextQueue, id: string) {
  return Effect.map(queue.getJob(id), Option.match({ onNone: () => 'gone', onSome: (job) => String(job.state) }));
}

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`flows on ${backendName}`, () => {
    function test(
      title: string,
      body: (parent: TextQueue, child: TextQueue) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
      defaults: JobDefaults = {},
    ) {
      it.live(
        title,
        () => {
          const parent = makeQueue('flow-parent', defaults);
          const child = makeQueue('flow-child', defaults);
          return runTest(
            backendLayer,
            body(parent, child).pipe(
              Effect.andThen(Effect.forEach([parent, child], (queue) => queue.obliterate(), { discard: true })),
            ),
          );
        },
        20_000,
      );
    }

    describe('waiting for children', () => {
      test('holds a parent back until its children on another queue have completed, and gives it their results', (parent, child) =>
        Effect.gen(function* () {
          const flow = node(parent, 'p', { children: [node(child, 'a'), node(child, 'b')] });
          expect(yield* JobFlow.dispatch(flow)).toEqual({ id: 'p', isDuplicate: false });
          expect(yield* parent.getCounts()).toEqual({ ...NO_JOBS, 'waiting-children': 1 });
          expect((yield* parent.getJobs(JobState.WAITING_CHILDREN)).jobs.map((job) => job.id)).toEqual(['p']);
          expect(yield* claimAll(parent)).toEqual([]);

          expect(yield* claimAll(child)).toEqual(['a', 'b']);
          yield* complete(child, 'b');
          expect(yield* JobFlow.getChildren(parent, 'p', child)).toEqual([
            { id: 'a', onFailure: 'fail', state: 'pending' },
            { id: 'b', onFailure: 'fail', state: 'completed', result: 'did b' },
          ]);
          expect(yield* claimAll(parent)).toEqual([]);
          yield* complete(child, 'a');
          expect(yield* parent.getCounts()).toEqual({ ...NO_JOBS, waiting: 1 });
          expect(yield* claimAll(parent)).toEqual(['p']);
          expect((yield* JobFlow.getChildren(parent, 'p', child)).map((entry) => entry.state)).toEqual([
            'completed',
            'completed',
          ]);
        }));

      test('runs a tree over several queues from its leaves to its root', (parent, child) =>
        Effect.gen(function* () {
          const flow = node(parent, 'root', {
            children: [
              node(child, 'left', { children: [node(parent, 'left-1'), node(child, 'left-2')] }),
              node(child, 'right'),
              node(parent, 'same-queue'),
            ],
          });
          yield* JobFlow.dispatch(flow);
          expect(yield* claimAll(parent)).toEqual(['left-1', 'same-queue']);
          expect(yield* claimAll(child)).toEqual(['left-2', 'right']);
          yield* complete(parent, 'left-1');
          yield* complete(parent, 'same-queue');
          yield* complete(child, 'right');
          expect(yield* stateOf(child, 'left')).toBe('waiting-children');
          yield* complete(child, 'left-2');
          expect(yield* claimAll(child)).toEqual(['left']);
          expect(yield* stateOf(parent, 'root')).toBe('waiting-children');
          yield* complete(child, 'left');
          expect(yield* claimAll(parent)).toEqual(['root']);
          // Only the children on the queue asked for, in the order they were dispatched.
          expect((yield* JobFlow.getChildren(parent, 'root', child)).map((entry) => entry.id)).toEqual([
            'left',
            'right',
          ]);
          expect((yield* JobFlow.getChildren(parent, 'root', parent)).map((entry) => entry.id)).toEqual(['same-queue']);
        }));

      test(
        "tells a child its parent, and keeps the children's outcomes when they are deleted",
        (parent, child) =>
          Effect.gen(function* () {
            yield* JobFlow.dispatch(node(parent, 'p', { children: [node(child, 'a')] }));
            expect(Option.getOrThrow(yield* child.getJob('a')).parent).toEqual({ queue: parent.name, id: 'p' });
            expect(Option.getOrThrow(yield* parent.getJob('p')).parent).toBeUndefined();
            yield* claimAll(child);
            yield* complete(child, 'a');
            expect(yield* stateOf(child, 'a')).toBe('gone');
            expect(yield* JobFlow.getChildren(parent, 'p', child)).toEqual([
              { id: 'a', onFailure: 'fail', state: 'completed', result: 'did a' },
            ]);
          }),
        { removeOnComplete: true },
      );

      test("starts the parent's delay once its children have finished, and keeps its priority", (parent, child) =>
        Effect.gen(function* () {
          yield* JobFlow.dispatch(
            node(parent, 'later', { options: { delay: '1 hour' }, children: [node(child, 'a')] }),
          );
          yield* JobFlow.dispatch(node(parent, 'low', { options: { priority: 9 }, children: [node(child, 'b')] }));
          yield* JobFlow.dispatch(node(parent, 'high', { options: { priority: 1 }, children: [node(child, 'c')] }));
          expect((yield* parent.getJobs(JobState.WAITING_CHILDREN)).jobs.map((job) => job.id)).toEqual([
            'later',
            'high',
            'low',
          ]);
          yield* claimAll(child);
          yield* Effect.forEach(['a', 'b', 'c'], (id) => complete(child, id));
          const later = Option.getOrThrow(yield* parent.getJob('later'));
          expect(later.state).toBe('delayed');
          expect((later.processAt ?? 0) - later.createdAt).toBeGreaterThanOrEqual(Duration.toMillis('1 hour'));
          expect(yield* claimAll(parent)).toEqual(['high', 'low']);
        }));

      test('waits for a child that is delayed, retried or stalled', (parent, child) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* JobFlow.dispatch(node(parent, 'p', { children: [node(child, 'a', { options: { delay: 20 } })] }));
          yield* eventually(claimAll(child), (ids) => ids.length === 1);
          yield* backend.retry(child.name, { id: 'a', token: 't', delayMs: 0, reason: 'again', isAttempt: true });
          yield* claimAll(child, 1);
          yield* Effect.sleep('20 millis');
          yield* backend.recoverStalled(child.name, { maxStalledCount: 1, intervalMs: 1 });
          expect(yield* stateOf(parent, 'p')).toBe('waiting-children');
          expect(yield* claimAll(child)).toEqual(['a']);
          yield* complete(child, 'a');
          expect(yield* stateOf(parent, 'p')).toBe('waiting');
        }));

      test('emits an event when a job starts to wait and when it is put in line', (parent, child) =>
        Effect.gen(function* () {
          const seen = yield* collectEvents(parent);
          yield* JobFlow.dispatch(node(parent, 'p', { children: [node(child, 'a')] }));
          yield* claimAll(child);
          yield* complete(child, 'a');
          yield* eventually(Effect.succeed(seen), ({ length }) => length >= 2);
          expect(seen.map(({ type }) => type)).toEqual(['waiting-children', 'added']);
        }));
    });

    describe('dispatching', () => {
      test('is a no-op when the root exists, and adds nothing when a job below it does', (parent, child) =>
        Effect.gen(function* () {
          yield* child.dispatch('mine', { jobId: 'taken' });
          const error = yield* Effect.flip(
            JobFlow.dispatch(node(parent, 'p', { children: [node(child, 'free'), node(child, 'taken')] })),
          );
          expect(error).toMatchObject({
            _tag: 'InvalidJobOptionsError',
            message: `the flow's job taken on ${child.name} exists already`,
          });
          expect(yield* parent.getCounts()).toEqual(NO_JOBS);
          expect(yield* child.getCounts()).toEqual({ ...NO_JOBS, waiting: 1 });

          yield* JobFlow.dispatch(node(parent, 'p', { children: [node(child, 'a')] }));
          expect(yield* JobFlow.dispatch(node(parent, 'p', { children: [node(child, 'b')] }))).toEqual({
            id: 'p',
            isDuplicate: true,
          });
          expect(yield* stateOf(child, 'b')).toBe('gone');
          expect(yield* JobFlow.getChildren(parent, 'p', child)).toHaveLength(1);
        }));

      test(
        'a parent with the id of a job whose throttle key lives on is not the holder of that key',
        (parent, child) =>
          Effect.gen(function* () {
            for (const mode of ['debounce', 'keep-last'] as const) {
              const throttle = { id: mode, mode: 'throttle', ttl: '1 minute' } as const;
              yield* parent.dispatch('throttled', { jobId: mode, deduplication: throttle });
              yield* claimAll(parent);
              // Its retention deletes the job, and its key stays.
              yield* complete(parent, mode);
              yield* JobFlow.dispatch(node(parent, mode, { children: [node(child, mode)] }));

              const next = yield* parent.dispatch('next', { deduplication: { id: mode, mode } });
              expect(next.isDuplicate).toBe(false);
              expect(yield* claimAll(parent)).toEqual([next.id]);
              expect(yield* stateOf(parent, mode)).toBe('waiting-children');
              expect(yield* parent.getCounts()).toMatchObject({ waiting: 0, 'waiting-children': 1 });
              yield* claimAll(child);
              yield* complete(child, mode);
              expect(yield* claimAll(parent)).toEqual([mode]);
            }
          }),
        { removeOnComplete: true },
      );

      test('adds a flow once when many processes dispatch it together', (parent, child) =>
        Effect.gen(function* () {
          const flow = node(parent, 'p', { children: ['a', 'b', 'c'].map((id) => node(child, id)) });
          const results = yield* Effect.all(
            Array.from({ length: 10 }, () => JobFlow.dispatch(flow)),
            { concurrency: 'unbounded' },
          );
          expect(results.filter((result) => !result.isDuplicate)).toHaveLength(1);
          expect(yield* child.getCounts()).toEqual({ ...NO_JOBS, waiting: 3 });
        }));

      test('a job without children is an ordinary dispatch', (parent) =>
        Effect.gen(function* () {
          yield* JobFlow.dispatch(node(parent, 'p'));
          expect(yield* claimAll(parent)).toEqual(['p']);
          expect(yield* JobFlow.getChildren(parent, 'p', parent)).toEqual([]);
          expect(yield* JobFlow.getChildren(parent, 'nobody', parent)).toEqual([]);
        }));
    });

    describe('a child that fails', () => {
      test('fails its parent at once and so on up, while its siblings carry on', (parent, child) =>
        Effect.gen(function* () {
          yield* JobFlow.dispatch(
            node(parent, 'root', {
              children: [node(parent, 'middle', { children: [node(child, 'a'), node(child, 'b')] })],
            }),
          );
          yield* claimAll(child);
          yield* fail(child, 'a');
          const middle = Option.getOrThrow(yield* parent.getJob('middle'));
          expect(middle).toMatchObject({
            state: 'failed',
            attemptsMade: 0,
            failedReason: `child job a on ${child.name} failed: a broke`,
          });
          expect(middle.finishedAt).toBeDefined();
          expect(Option.getOrThrow(yield* parent.getJob('root'))).toMatchObject({
            state: 'failed',
            failedReason: `child job middle on ${parent.name} failed: child job a on ${child.name} failed: a broke`,
          });
          yield* complete(child, 'b');
          expect(yield* parent.getCounts()).toEqual({ ...NO_JOBS, failed: 2 });
          expect(yield* JobFlow.getChildren(parent, 'middle', child)).toEqual([
            { id: 'a', onFailure: 'fail', state: 'failed', failedReason: 'a broke' },
            { id: 'b', onFailure: 'fail', state: 'completed', result: 'did b' },
          ]);
        }));

      test('with ignore, lets its parent run once the others are done, and find the failure', (parent, child) =>
        Effect.gen(function* () {
          yield* JobFlow.dispatch(
            node(parent, 'p', { children: [node(child, 'a', { onFailure: 'ignore' }), node(child, 'b')] }),
          );
          yield* claimAll(child);
          yield* fail(child, 'a');
          expect(yield* stateOf(parent, 'p')).toBe('waiting-children');
          yield* complete(child, 'b');
          expect(yield* claimAll(parent)).toEqual(['p']);
          expect((yield* JobFlow.getChildren(parent, 'p', child))[0]).toEqual({
            id: 'a',
            onFailure: 'ignore',
            state: 'failed',
            failedReason: 'a broke',
          });
        }));

      test('fails its parent when it stalls out', (parent, child) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* JobFlow.dispatch(node(parent, 'p', { children: [node(child, 'a')] }));
          yield* child.dispatch('alone', { jobId: 'alone' });
          yield* claimAll(child, 1);
          yield* Effect.sleep('20 millis');
          const swept = yield* backend.recoverStalled(child.name, { maxStalledCount: 0, intervalMs: 1 });
          expect([...swept.failed].sort()).toEqual(['a', 'alone']);
          expect(yield* child.getCounts()).toEqual({ ...NO_JOBS, failed: 2 });
          expect(Option.getOrThrow(yield* child.getJob('a'))).toMatchObject({ attemptsMade: 1, stalledCount: 1 });
          expect(Option.getOrThrow(yield* parent.getJob('p')).failedReason).toContain('stalled more than 0');
        }));

      test(
        "applies the parent's removeOnFail, not the child's place in the list",
        (parent) =>
          Effect.gen(function* () {
            yield* JobFlow.dispatch(
              node(parent, 'p', { options: { removeOnFail: false }, children: [node(parent, 'a')] }),
            );
            yield* claimAll(parent);
            yield* fail(parent, 'a');
            expect(yield* stateOf(parent, 'a')).toBe('gone');
            expect(yield* stateOf(parent, 'p')).toBe('failed');
            yield* JobFlow.dispatch(node(parent, 'q', { children: [node(parent, 'b')] }));
            yield* claimAll(parent);
            yield* fail(parent, 'b');
            expect(yield* stateOf(parent, 'q')).toBe('gone');
            expect(yield* JobFlow.getChildren(parent, 'q', parent)).toEqual([]);
          }),
        { removeOnFail: true },
      );
    });

    describe('retrying', () => {
      test('a failed child makes the parents that failed with it wait again', (parent, child) =>
        Effect.gen(function* () {
          yield* JobFlow.dispatch(
            node(parent, 'root', {
              children: [node(parent, 'middle', { children: [node(child, 'a'), node(child, 'b')] })],
            }),
          );
          yield* claimAll(child);
          yield* fail(child, 'a');
          yield* fail(child, 'b');
          // The failure is the child's, so that is what to retry.
          expect(yield* parent.retryJob('middle')).toBe('failed-by-child');
          expect(yield* parent.retryJob('root')).toBe('failed-by-child');
          expect(yield* child.retryJob('a')).toBe('retried');
          expect(yield* stateOf(parent, 'middle')).toBe('failed');
          expect(yield* child.retryJob('b')).toBe('retried');
          expect(yield* parent.getCounts()).toEqual({ ...NO_JOBS, 'waiting-children': 2 });
          expect(Option.getOrThrow(yield* parent.getJob('middle')).finishedAt).toBeUndefined();
          expect((yield* JobFlow.getChildren(parent, 'middle', child)).map((entry) => entry.state)).toEqual([
            'pending',
            'pending',
          ]);

          yield* claimAll(child);
          yield* complete(child, 'a');
          yield* complete(child, 'b');
          expect(yield* claimAll(parent)).toEqual(['middle']);
          yield* complete(parent, 'middle');
          expect(yield* claimAll(parent)).toEqual(['root']);
        }));

      test('a parent that failed by itself does not wait again, unless a child is being retried', (parent, child) =>
        Effect.gen(function* () {
          yield* JobFlow.dispatch(node(parent, 'p', { children: [node(child, 'a', { onFailure: 'ignore' })] }));
          yield* claimAll(child);
          yield* fail(child, 'a');
          yield* claimAll(parent);
          yield* fail(parent, 'p');
          expect(yield* parent.retryJob('p')).toBe('retried');
          expect(yield* claimAll(parent)).toEqual(['p']);
          yield* fail(parent, 'p');

          expect(yield* child.retryJob('a')).toBe('retried');
          expect(yield* stateOf(parent, 'p')).toBe('failed');
          expect(yield* parent.retryJob('p')).toBe('retried');
          expect(yield* stateOf(parent, 'p')).toBe('waiting-children');
          yield* claimAll(child);
          yield* complete(child, 'a');
          expect(yield* claimAll(parent)).toEqual(['p']);
        }));
    });

    describe('removing', () => {
      test('an unfinished child counts as its failure', (parent, child) =>
        Effect.gen(function* () {
          yield* JobFlow.dispatch(node(parent, 'p', { children: [node(child, 'a')] }));
          yield* JobFlow.dispatch(node(parent, 'q', { children: [node(child, 'b', { onFailure: 'ignore' })] }));
          expect(yield* child.remove('a')).toBe('removed');
          expect(yield* child.remove('b')).toBe('removed');
          expect(Option.getOrThrow(yield* parent.getJob('p'))).toMatchObject({
            state: 'failed',
            failedReason: `child job a on ${child.name} failed: removed before it finished`,
          });
          expect(yield* claimAll(parent)).toEqual(['q']);
        }));

      test('a finished child changes nothing, and a failed one leaves its parent failed', (parent, child) =>
        Effect.gen(function* () {
          yield* JobFlow.dispatch(node(parent, 'p', { children: [node(child, 'a'), node(child, 'b')] }));
          yield* claimAll(child);
          yield* complete(child, 'a');
          expect(yield* child.remove('a')).toBe('removed');
          expect(yield* stateOf(parent, 'p')).toBe('waiting-children');
          yield* fail(child, 'b');
          expect(yield* child.remove('b')).toBe('removed');
          expect(yield* stateOf(parent, 'p')).toBe('failed');
          // There is no child left to retry instead.
          expect(yield* parent.retryJob('p')).toBe('retried');
          expect(yield* stateOf(parent, 'p')).toBe('waiting');
        }));

      test('a waiting parent leaves its children to run, and fails its own parent', (parent, child) =>
        Effect.gen(function* () {
          yield* JobFlow.dispatch(
            node(parent, 'root', { children: [node(parent, 'middle', { children: [node(child, 'a')] })] }),
          );
          expect(yield* parent.remove('middle')).toBe('removed');
          expect(yield* stateOf(parent, 'root')).toBe('failed');
          // A new job with the same id is not the parent of the old child.
          yield* JobFlow.dispatch(node(parent, 'middle', { children: [node(child, 'other')] }));
          expect(yield* claimAll(child)).toEqual(['a', 'other']);
          yield* complete(child, 'a');
          expect(yield* stateOf(parent, 'middle')).toBe('waiting-children');
          yield* complete(child, 'other');
          expect(yield* stateOf(parent, 'middle')).toBe('waiting');
        }));

      test('a whole queue settles the parents on other queues', (parent, child) =>
        Effect.gen(function* () {
          yield* JobFlow.dispatch(
            node(child, 'top', {
              children: [
                node(parent, 'p', {
                  onFailure: 'ignore',
                  children: [node(child, 'a', { onFailure: 'ignore' }), node(child, 'b', { onFailure: 'ignore' })],
                }),
              ],
            }),
          );
          yield* JobFlow.dispatch(node(parent, 'q', { children: [node(child, 'c')] }));
          const backend = yield* QueueBackend;
          yield* backend.claim(child.name, { token: 't', lockMs: LOCK_MS, count: 1 });
          yield* child.obliterate();
          expect(yield* child.getCounts()).toEqual(NO_JOBS);
          expect(yield* stateOf(parent, 'q')).toBe('failed');
          expect(yield* claimAll(parent)).toEqual(['p']);
          yield* complete(parent, 'p');
          expect(yield* child.getCounts()).toEqual(NO_JOBS);
        }));
    });

    describe('with workers', () => {
      test('runs many flows at once, each parent once and after its children', (parent, child) =>
        Effect.gen(function* () {
          const runs = yield* Ref.make<ReadonlyArray<string>>([]);
          const flows = Array.from({ length: 20 }, (_, i) =>
            node(parent, `p${i}`, {
              children: Array.from({ length: 5 }, (_, n) => node(child, `p${i}-${n}`)),
            }),
          );
          const options = { ...FAST, concurrency: 5 };
          for (const _ of [1, 2]) {
            yield* JobWorker.run(child, (job) => Effect.succeed(job.payload.toUpperCase()), options).pipe(
              Effect.forkScoped,
            );
          }
          yield* JobWorker.run(
            parent,
            (job) =>
              Effect.gen(function* () {
                const children = yield* JobFlow.getChildren(parent, job.id, child);
                yield* Ref.update(runs, (all) => [...all, job.id]);
                return children.map((entry) => (entry.state === 'completed' ? entry.result : entry.state)).join(' ');
              }),
            options,
          ).pipe(Effect.forkScoped);
          yield* Effect.forEach(flows, (flow) => JobFlow.dispatch(flow), { concurrency: 5 });
          yield* Effect.forEach(flows, (_, i) => awaitState(parent, `p${i}`, JobState.COMPLETED, '10 seconds'));
          expect([...(yield* Ref.get(runs))].sort()).toEqual(flows.map((_, i) => `p${i}`).sort());
          expect(Option.getOrThrow(yield* parent.getJob('p7')).result).toBe('P7-0 P7-1 P7-2 P7-3 P7-4');
        }));

      test('keeps parents and children in agreement while jobs of a flow change in every way at once', (parent, child) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const queues = [parent, child];
          const pick = <A>(items: ReadonlyArray<A>) => items[Math.floor(Math.random() * items.length)] as A;
          const tree = (id: string, depth: number): JobFlow.JobFlow =>
            node(pick(queues), id, {
              onFailure: pick(['fail', 'ignore']),
              children: depth === 0 ? [] : [0, 1, 2].map((n) => tree(`${id}-${n}`, depth - 1)),
            });
          yield* Effect.forEach([0, 1, 2, 3, 4, 5], (i) => JobFlow.dispatch(tree(`r${i}`, 3)));
          const ids = yield* Effect.map(
            Effect.forEach(queues, (queue) =>
              Effect.forEach(Object.values(JobState), (state) => queue.getJobs(state, { limit: 1_000 })),
            ),
            (pages) => pages.flat().flatMap(({ jobs }) => jobs.map((job) => job.id)),
          );
          const retried = new Set<string>();
          const step = Effect.gen(function* () {
            const queue = pick(queues);
            const token = crypto.randomUUID();
            const claim = yield* backend.claim(queue.name, { token, lockMs: pick([1, LOCK_MS]), count: 3 });
            for (const { id } of claim._tag === 'Claimed' ? claim.jobs : []) {
              const settled =
                Math.random() < 0.6
                  ? backend.complete(queue.name, { id, token, result: '"x"', retention: Math.random() < 0.3 })
                  : backend.fail(queue.name, { id, token, reason: 'x', retention: Math.random() < 0.3 });
              yield* Effect.catchTag(settled, 'LockLostError', () => Effect.void);
            }
            yield* backend.recoverStalled(pick(queues).name, { maxStalledCount: pick([0, 3]), intervalMs: 1 });
            const id = pick(ids);
            if ((yield* pick(queues).retryJob(id)) === 'retried') {
              retried.add(id);
            }
            yield* Math.random() < 0.1 ? pick(queues).remove(pick(ids)) : Effect.void;
            yield* Math.random() < 0.02 ? pick(queues).remove(pick(ids), { children: true }) : Effect.void;
            yield* Math.random() < 0.05 ? pick(queues).retryJobs({ state: JobState.FAILED, limit: 5 }) : Effect.void;
            yield* Math.random() < 0.02
              ? pick(queues).clean({ state: JobState.COMPLETED, olderThan: 0, limit: 3 })
              : Effect.void;
          });
          yield* Effect.repeat(step, { times: 40 }).pipe(Effect.replicateEffect(8, { concurrency: 8, discard: true }));

          const disagreements: Array<string> = [];
          for (const queue of queues) {
            for (const state of Object.values(JobState)) {
              for (const job of (yield* queue.getJobs(state, { limit: 1_000 })).jobs) {
                const records = yield* backend.getChildren(queue.name, job.id);
                for (const record of records) {
                  const found = yield* backend.getJob(record.queue, record.id);
                  const childState = Option.match(found, { onNone: () => 'gone', onSome: (it) => String(it.state) });
                  const isFinished = ['completed', 'failed'].includes(childState);
                  // A parent keeps the result it was put in line with when that child is retried.
                  const isKept = record.state === 'completed' && retried.has(record.id);
                  const isRight =
                    childState === 'gone'
                      ? record.state !== 'pending'
                      : isKept || record.state === (isFinished ? childState : 'pending');
                  if (!isRight) {
                    disagreements.push(`${job.id}: ${record.id} is ${childState}, recorded as ${record.state}`);
                  }
                }
                const isFailedByChild = records.some((it) => it.state === 'failed' && it.onFailure === 'fail');
                // Only a child that is retried after its parent completed can fail under a completed parent.
                const isDoneWithout =
                  state === JobState.COMPLETED &&
                  records.every((it) => it.state !== 'failed' || it.onFailure === 'ignore' || retried.has(it.id));
                const hasPending = records.some((it) => it.state === 'pending');
                // A parent that was put in line stays there when a child whose failure it ignores is retried.
                const isRight =
                  state === JobState.WAITING_CHILDREN
                    ? hasPending && !isFailedByChild
                    : isFailedByChild
                      ? state === JobState.FAILED || isDoneWithout
                      : !hasPending || records.some((it) => it.onFailure === 'ignore') || job.attemptsStarted > 0;
                if (!isRight) {
                  disagreements.push(`${job.id} is ${state} with ${records.map((it) => it.state).join(', ')}`);
                }
              }
            }
          }
          expect(disagreements).toEqual([]);
        }));
    });
  });
}

describe('JobFlow', () => {
  it.effect('rejects a flow with an id twice, a deduplication key or invalid options, and adds nothing', () =>
    Effect.gen(function* () {
      const queue = makeQueue('flow-invalid');
      const reject = (flow: JobFlow.JobFlow) => Effect.map(Effect.flip(JobFlow.dispatch(flow)), String);
      expect(yield* reject(node(queue, 'a', { children: [node(queue, 'a')] }))).toContain('two jobs of the flow');
      expect(
        yield* reject(node(queue, 'a', { children: [node(queue, 'b', { options: { deduplication: { id: 'k' } } })] })),
      ).toContain('deduplication');
      expect(
        yield* reject(node(queue, 'a', { children: [node(queue, 'b', { options: { priority: -1 } })] })),
      ).toContain('priority');
      expect(yield* queue.getCounts()).toEqual(NO_JOBS);
    }).pipe(Effect.provide(MemoryBackend.layer)),
  );

  it.effect('takes the job types of a group, with their defaults and names', () =>
    Effect.gen(function* () {
      const Resize = JobType.define({
        name: 'resize',
        payload: Schema.Number,
        result: Schema.Number,
        defaults: { priority: 7 },
      });
      const Publish = JobType.define({ name: 'publish', payload: Schema.String });
      const work = JobQueue.group({ name: uniqueQueueName('flow-group'), jobs: [Resize, Publish] });
      const { id } = yield* JobFlow.dispatch(
        JobFlow.job(work.producer(Publish), 'album', {
          children: [1, 2].map((size) => JobFlow.job(work.producer(Resize), size)),
        }),
      );
      const { jobs: waiting } = yield* work.getJobs(JobState.WAITING);
      expect(waiting.map((job) => [job.name, job.payload, job.priority])).toEqual([
        ['resize', 1, 7],
        ['resize', 2, 7],
      ]);
      const backend = yield* QueueBackend;
      yield* backend.claim(work.name, { token: 't', lockMs: LOCK_MS, count: 2 });
      for (const job of waiting) {
        const result = yield* work.queue.encodeResult({ name: 'resize', result: 10 });
        yield* backend.complete(work.name, { id: job.id, token: 't', result, retention: true });
      }
      expect(yield* JobFlow.getChildren(work, id, work.queue)).toMatchObject([
        { state: 'completed', result: { name: 'resize', result: 10 } },
        { state: 'completed', result: { name: 'resize', result: 10 } },
      ]);
      expect(Option.getOrThrow(yield* work.getJob(id)).state).toBe('waiting');
    }).pipe(Effect.provide(MemoryBackend.layer)),
  );

  it.effect("runs the parent's delay on the backend clock", () =>
    Effect.gen(function* () {
      const queue = makeQueue('flow-clock');
      yield* JobFlow.dispatch(node(queue, 'p', { options: { delay: '1 minute' }, children: [node(queue, 'a')] }));
      yield* TestClock.adjust('5 minutes');
      expect(yield* claimAll(queue)).toEqual(['a']);
    }).pipe(Effect.provide(MemoryBackend.layer)),
  );
});
