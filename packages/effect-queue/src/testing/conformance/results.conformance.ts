import { Effect, Fiber } from 'effect';
import type { Scope } from 'effect';
import type { JobEnd } from '../../backend/contract/results.type.ts';
import { QueueBackend } from '../../backend/queue-backend.service.ts';
import type { NewFlowChild } from '../../backend/queue-backend.service.ts';
import { JobState } from '../../job/job.type.ts';
import {
  claim,
  claimMany,
  complete,
  expectClaimed,
  expectClaimedMany,
  fail,
  finish,
  getJobOrFail,
  LOCK_MS,
  newJob,
  release,
  eventually,
  awaitingEnd,
  collectEvents,
  summarize,
  HOLDING_MODES,
} from './step.util.ts';
import { expect, uniqueQueueName } from './suite.util.ts';
import type { Suite } from './suite.util.ts';

const NOT_FOUND: JobEnd = { state: 'not-found' };
const NULL_RESULT: JobEnd = { state: 'completed', result: 'null' };
const BOOM: JobEnd = { state: 'failed', reason: 'boom', error: undefined };

function child(queue: string, id: string, overrides: Partial<NewFlowChild> = {}): NewFlowChild {
  return { queue, job: newJob(id), children: [], onFailure: 'fail', ...overrides };
}

export function resultsConformance({ describe, it, name }: Suite): void {
  describe(`waiting for results on ${name}`, () => {
    function test(
      title: string,
      body: (queue: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
      timeout = 20_000,
    ) {
      it(title, body(uniqueQueueName('results')), timeout);
    }

    describe('awaitResult', () => {
      test('answers with how a job ends, whichever way', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const ids = ['completed', 'failed', 'typed', 'cancelled', 'silent', 'removed'];
          yield* backend.add(
            queue,
            ids.map((id) => newJob(id)),
          );
          const ends = yield* awaitingEnd(queue, ids);
          yield* claimMany(queue, 't', 3);
          yield* backend.complete(queue, { id: 'completed', token: 't', result: '{"n":"é"}', retention: false });
          yield* fail(queue, 'failed', 't');
          const error = '{"_tag":"NoFunds"}';
          yield* backend.fail(queue, { id: 'typed', token: 't', reason: 'no funds', error, retention: false });
          yield* backend.cancel(queue, 'cancelled', { reason: 'too late' });
          yield* backend.cancel(queue, 'silent', {});
          yield* backend.remove(queue, 'removed');
          expect(yield* ends).toEqual([
            { state: 'completed', result: '{"n":"é"}' },
            BOOM,
            { state: 'failed', reason: 'no funds', error },
            { state: 'cancelled', reason: 'too late' },
            { state: 'cancelled', reason: undefined },
            { state: 'removed' },
          ]);
        }));

      test('answers at once for a job that has ended, and for one that is not there', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(
            queue,
            ['completed', 'typed', 'cancelled', 'removed', 'deleted'].map((id) => newJob(id)),
          );
          yield* finish(queue, 'completed', {});
          expectClaimed(yield* claim(queue, 't'));
          yield* backend.fail(queue, { id: 'typed', token: 't', reason: 'no', error: '"typed"', retention: false });
          yield* backend.cancel(queue, 'cancelled', { reason: 'why' });
          yield* backend.remove(queue, 'removed');
          yield* finish(queue, 'deleted', { retention: true });
          expect(yield* backend.awaitResult(queue, 'completed')).toEqual(NULL_RESULT);
          expect(yield* backend.awaitResult(queue, 'typed')).toEqual({
            state: 'failed',
            reason: 'no',
            error: '"typed"',
          });
          expect(yield* backend.awaitResult(queue, 'cancelled')).toEqual({ state: 'cancelled', reason: 'why' });
          for (const id of ['removed', 'deleted', 'never']) {
            expect(yield* backend.awaitResult(queue, id)).toEqual(NOT_FOUND);
          }
          expect(yield* backend.awaitResult(`${queue}-other`, 'completed')).toEqual(NOT_FOUND);
        }));

      test('answers when the settlement deletes the job', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('completed'), newJob('failed'), newJob('cancelled')]);
          const ends = yield* awaitingEnd(queue, ['completed', 'failed', 'cancelled']);
          yield* finish(queue, 'completed', { retention: true });
          yield* finish(queue, 'failed', { isFailure: true, retention: true });
          expectClaimed(yield* claim(queue, 't'));
          expect(yield* backend.cancel(queue, 'cancelled', { reason: 'enough' })).toBe('requested');
          yield* fail(queue, 'cancelled', 't', true);
          expect(yield* ends).toEqual([NULL_RESULT, BOOM, { state: 'cancelled', reason: 'enough' }]);
        }));

      test('goes on through retries, releases and stalls', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          const ends = yield* awaitingEnd(queue, ['a']);
          expectClaimed(yield* claim(queue, 'one'));
          yield* backend.retry(queue, { id: 'a', token: 'one', delayMs: 5, reason: 'again', isAttempt: true });
          yield* Effect.sleep('20 millis');
          expectClaimed(yield* claim(queue, 'two'));
          yield* release(queue, 'a', 'two');
          expectClaimed(yield* claim(queue, 'three', 1));
          yield* Effect.sleep('10 millis');
          expect((yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 1 })).requeued).toEqual(['a']);
          yield* finish(queue, 'a', {});
          expect(yield* ends).toEqual([NULL_RESULT]);
        }));

      test('answers for a job that stalled too often, and for one that stalled once it was to be cancelled', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('stalled'), newJob('cancelled')]);
          const ends = yield* awaitingEnd(queue, ['stalled', 'cancelled']);
          expectClaimedMany(yield* claimMany(queue, 't', 2, 1));
          yield* backend.cancel(queue, 'cancelled', { reason: 'enough' });
          yield* Effect.sleep('10 millis');
          yield* backend.recoverStalled(queue, { maxStalledCount: 0, intervalMs: 1 });
          expect(yield* ends).toEqual([
            { state: 'failed', reason: expect.stringContaining('stalled') as string, error: undefined },
            { state: 'cancelled', reason: 'enough' },
          ]);
        }));

      test('does not give the outcome that a job had before it was retried by hand', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          const first = yield* awaitingEnd(queue, ['a']);
          yield* finish(queue, 'a', { isFailure: true });
          // Before the first answer is collected.
          expect(yield* backend.retryJob(queue, 'a')).toBe('retried');
          const second = yield* awaitingEnd(queue, ['a']);
          expect(yield* first).toEqual([BOOM]);
          yield* finish(queue, 'a', {});
          expect(yield* second).toEqual([NULL_RESULT]);
        }));

      test('does not give the outcome of an earlier job with the same id', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          const first = yield* awaitingEnd(queue, ['a']);
          yield* backend.remove(queue, 'a');
          yield* backend.add(queue, [newJob('a')]);
          const second = yield* awaitingEnd(queue, ['a']);
          expect(yield* first).toEqual([{ state: 'removed' }]);
          yield* finish(queue, 'a', { isFailure: true });
          expect(yield* second).toEqual([BOOM]);
        }));

      test('answers everyone who waits for a job, and nobody who has stopped', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          const stopped = yield* Effect.forkChild(backend.awaitResult(queue, 'a'), { startImmediately: true });
          const some = yield* awaitingEnd(queue, ['a', 'a', 'a']);
          const more = yield* awaitingEnd(queue, ['a', 'a']);
          yield* Fiber.interrupt(stopped);
          yield* finish(queue, 'a', {});
          expect(yield* some).toEqual([NULL_RESULT, NULL_RESULT, NULL_RESULT]);
          expect(yield* more).toEqual([NULL_RESULT, NULL_RESULT]);
          expect(yield* backend.awaitResult(queue, 'a')).toEqual(NULL_RESULT);
        }));

      test('answers for the jobs settled in one batch', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const ids = Array.from({ length: 20 }, (_, i) => `job-${i}`);
          yield* backend.add(
            queue,
            ids.map((id) => newJob(id)),
          );
          const ends = yield* awaitingEnd(queue, ids);
          expect(expectClaimedMany(yield* claimMany(queue, 't', 20))).toHaveLength(20);
          yield* Effect.forEach(
            ids,
            (id, i) =>
              i % 2 === 0
                ? backend.complete(queue, { id, token: 't', result: String(i), retention: i % 4 === 0 })
                : fail(queue, id, 't'),
            { concurrency: 'unbounded' },
          );
          expect(yield* ends).toEqual(
            ids.map((_, i) => (i % 2 === 0 ? { state: 'completed', result: String(i) } : BOOM)),
          );
        }));

      test('answers for a job that is added while someone asks for it', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          for (let i = 0; i < 20; i++) {
            const id = `job-${i}`;
            const [end] = yield* Effect.all(
              [
                backend.awaitResult(queue, id),
                Effect.gen(function* () {
                  yield* backend.add(queue, [newJob(id)]);
                  // Not there to claim while the wait is registered.
                  yield* eventually(claim(queue, 't'), (claimed) => claimed._tag === 'Claimed');
                  yield* complete(queue, id, 't', true);
                }),
              ],
              { concurrency: 'unbounded' },
            );
            expect([NOT_FOUND, NULL_RESULT]).toContainEqual(end);
          }
        }));

      test('answers that jobs were removed, however many go in one call', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const removed = { state: 'removed' };
          const child = { queue, job: newJob('child'), children: [], onFailure: 'fail' } as const;
          yield* backend.add(queue, [newJob('one'), newJob('two')]);
          yield* backend.addFlow({ queue, job: newJob('parent'), children: [child] });
          const listed = yield* awaitingEnd(queue, ['one', 'two', 'parent', 'child']);
          expect(yield* backend.removeMany(queue, ['one', 'two'])).toEqual(['removed', 'removed']);
          expect(yield* backend.remove(queue, 'parent', { children: true })).toBe('removed');
          expect(yield* listed).toEqual([removed, removed, removed, removed]);

          yield* backend.add(queue, [newJob('old'), newJob('late', { delayMs: 60_000 })]);
          yield* backend.addFlow({ queue: `${queue}-other`, job: newJob('elsewhere'), children: [child] });
          const drained = yield* awaitingEnd(queue, ['old', 'late', 'child']);
          const failed = yield* awaitingEnd(`${queue}-other`, ['elsewhere']);
          expect(yield* backend.drain(queue, { delayed: true })).toBe(3);
          expect(yield* drained).toEqual([removed, removed, removed]);
          expect(yield* failed).toMatchObject([{ state: 'failed' }]);

          yield* backend.add(queue, [newJob('done'), newJob('cleaned')]);
          const ends = yield* awaitingEnd(queue, ['done', 'cleaned']);
          yield* finish(queue, 'done', {});
          yield* Effect.sleep('5 millis');
          expect(yield* backend.clean(queue, { state: JobState.COMPLETED, olderThanMs: 0 })).toBe(1);
          expect(yield* backend.clean(queue, { state: JobState.WAITING, olderThanMs: 0 })).toBe(1);
          expect(yield* ends).toEqual([NULL_RESULT, removed]);
        }));

      test('goes on for a job that is changed, promoted or retried with others', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a', { delayMs: 60_000 })]);
          const first = yield* awaitingEnd(queue, ['a']);
          yield* backend.updatePayload(queue, 'a', '"changed"');
          yield* backend.changePriority(queue, 'a', 3);
          expect(yield* backend.promoteAll(queue)).toBe(1);
          yield* finish(queue, 'a', { isFailure: true });
          expect(yield* backend.retryJobs(queue, { state: JobState.FAILED })).toBe(1);
          const second = yield* awaitingEnd(queue, ['a']);
          yield* finish(queue, 'a', {});
          expect(yield* first).toEqual([BOOM]);
          expect(yield* second).toEqual([NULL_RESULT]);
        }));

      test('answers that the job was removed when the queue is obliterated', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const deduplication = { id: 'key', mode: 'keep-last' } as const;
          yield* backend.add(queue, [newJob('running', { deduplication }), newJob('waiting'), newJob('done')]);
          expectClaimed(yield* claim(queue, 't'));
          yield* backend.add(queue, [newJob('kept', { deduplication })]);
          const ends = yield* awaitingEnd(queue, ['running', 'waiting', 'kept']);
          yield* backend.obliterate(queue);
          expect(yield* ends).toEqual([{ state: 'removed' }, { state: 'removed' }, { state: 'removed' }]);
          expect(yield* backend.awaitResult(queue, 'waiting')).toEqual(NOT_FOUND);
        }));
    });

    describe('a flow', () => {
      test('answers for a parent that a child completes or fails', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const children = `${queue}-children`;
          for (const id of ['good', 'bad', 'removed']) {
            yield* backend.addFlow({ queue, job: newJob(id), children: [child(children, `${id}-child`)] });
          }
          const ends = yield* awaitingEnd(queue, ['good', 'bad', 'removed']);
          yield* finish(children, 'good-child', { retention: true });
          yield* finish(children, 'bad-child', { isFailure: true });
          yield* backend.remove(children, 'removed-child');
          yield* finish(queue, 'good', {});
          expect(yield* ends).toEqual([
            NULL_RESULT,
            { state: 'failed', reason: expect.stringContaining('boom') as string, error: undefined },
            { state: 'failed', reason: expect.stringContaining('removed') as string, error: undefined },
          ]);
        }));

      test('answers for the children that are cancelled with their parent, on any queue', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const other = `${queue}-children`;
          yield* backend.addFlow({
            queue,
            job: newJob('parent'),
            children: [child(other, 'other', { children: [child(queue, 'deep')] }), child(queue, 'own')],
          });
          const ends = yield* awaitingEnd(queue, ['parent', 'own', 'deep']);
          const others = yield* awaitingEnd(other, ['other']);
          expect(yield* backend.cancel(queue, 'parent', { reason: 'enough', children: true })).toBe('cancelled');
          for (const end of [...(yield* ends), ...(yield* others)]) {
            expect(end).toEqual({ state: 'cancelled', reason: 'enough' });
          }
        }));
    });

    describe('a job that keep-last adds later', () => {
      const deduplication = { id: 'key', mode: 'keep-last' } as const;

      /** Runs one job and keeps a dispatch for after it. */
      const keep = (queue: string, id = 'kept') =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('running', { deduplication })]);
          expectClaimed(yield* claim(queue, 't'));
          expect(yield* backend.add(queue, [newJob(id, { deduplication })])).toEqual([{ id, isDuplicate: false }]);
        });

      test('is waited for before it exists', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* keep(queue);
          const ends = yield* awaitingEnd(queue, ['kept', 'kept']);
          // Takes the place of the one before and keeps its id, and those who wait for it.
          yield* backend.add(queue, [newJob('newer', { deduplication, data: '"newer"' })]);
          yield* complete(queue, 'running', 't');
          expect((yield* getJobOrFail(queue, 'kept')).data).toBe('"newer"');
          yield* finish(queue, 'kept', { retention: true });
          expect(yield* ends).toEqual([NULL_RESULT, NULL_RESULT]);
        }));

      test('is waited for when it comes from a schedule', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const { data, options } = newJob('');
          const stored = { ifRevision: 0, dueAt: undefined, isPaused: false, timing: { everyMs: 60_000 } };
          yield* backend.putSchedules(queue, [
            { ...stored, id: 'plain', data, options, priority: 0 },
            { ...stored, id: 'keyed', data, options, priority: 0, deduplication },
          ]);
          yield* backend.add(queue, [newJob('running', { deduplication })]);
          expectClaimed(yield* claim(queue, 't'));
          yield* backend.triggerSchedule(queue, 'plain', 'plain-1');
          yield* backend.triggerSchedule(queue, 'keyed', 'keyed-1');
          const ends = yield* awaitingEnd(queue, ['plain-1', 'keyed-1']);
          yield* finish(queue, 'plain-1', {});
          yield* complete(queue, 'running', 't');
          yield* finish(queue, 'keyed-1', {});
          expect(yield* ends).toEqual([NULL_RESULT, NULL_RESULT]);
        }));

      test('is waited for when its key is freed by hand, or its running job removed', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* keep(queue);
          const ends = yield* awaitingEnd(queue, ['kept']);
          expect(yield* backend.releaseDeduplication(queue, 'key')).toBe(true);
          yield* finish(queue, 'kept', {});
          expect(yield* ends).toEqual([NULL_RESULT]);
        }));

      test('is removed when the queue is drained, unless a job has taken its id', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const other = `${queue}-other`;
          for (const name of [queue, other]) {
            yield* keep(name);
            yield* backend.retry(name, { id: 'running', token: 't', delayMs: 0, reason: 'again', isAttempt: true });
          }
          const ends = yield* awaitingEnd(queue, ['kept']);
          expect(yield* backend.drain(queue, {})).toBe(1);
          expect(yield* ends).toEqual([{ state: 'removed' }]);
          expect(yield* backend.awaitResult(queue, 'kept')).toEqual(NOT_FOUND);

          const taken = yield* awaitingEnd(other, ['kept']);
          yield* backend.add(other, [newJob('kept', { delayMs: 60_000 })]);
          expect(yield* backend.drain(other, {})).toBe(1);
          expect(yield* backend.promote(other, 'kept')).toBe('promoted');
          yield* finish(other, 'kept', {});
          expect(yield* taken).toEqual([NULL_RESULT]);
        }));

      test('is not there when nobody kept it', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* keep(queue);
          expect(yield* backend.awaitResult(queue, 'newer')).toEqual(NOT_FOUND);
        }));

      test('is waited for under an id that a job of its own takes meanwhile', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* keep(queue);
          const ends = yield* awaitingEnd(queue, ['kept']);
          yield* backend.add(queue, [newJob('kept')]);
          yield* complete(queue, 'running', 't');
          yield* finish(queue, 'kept', {});
          expect(yield* ends).toEqual([NULL_RESULT]);
        }));

      test('is answered for by a job that took its id and has ended', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* keep(queue);
          const ends = yield* awaitingEnd(queue, ['kept']);
          yield* backend.add(queue, [newJob('kept')]);
          expectClaimed(yield* claim(queue, 'other'));
          const error = '"typed"';
          yield* backend.fail(queue, { id: 'kept', token: 'other', reason: 'no', error, retention: false });
          yield* complete(queue, 'running', 't');
          expect(yield* ends).toEqual([{ state: 'failed', reason: 'no', error }]);
        }));
    });

    describe('addAwaited', () => {
      test('adds a job as add does, and waits for it', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const { end, ...added } = yield* backend.addAwaited(queue, newJob('a', { priority: 3, data: '"x"' }));
          expect(added).toEqual({ id: 'a', isDuplicate: false });
          expect(yield* getJobOrFail(queue, 'a')).toMatchObject({ data: '"x"', priority: 3, state: 'waiting' });
          yield* finish(queue, 'a', { retention: true });
          expect(yield* end).toEqual(NULL_RESULT);
          expect(yield* end).toEqual(NULL_RESULT);
        }));

      test('waits for the job that was already there', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('done'), newJob('open')]);
          yield* finish(queue, 'done', { isFailure: true });
          const done = yield* backend.addAwaited(queue, newJob('done'));
          expect(done).toMatchObject({ id: 'done', isDuplicate: true });
          expect(yield* done.end).toEqual(BOOM);
          const open = yield* backend.addAwaited(queue, newJob('open'));
          expect(open).toMatchObject({ id: 'open', isDuplicate: true });
          yield* finish(queue, 'open', { retention: true });
          expect(yield* open.end).toEqual(NULL_RESULT);
        }));

      for (const mode of HOLDING_MODES) {
        test(`waits for the job that holds the key, with ${mode}`, (queue) =>
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            const deduplication = { id: 'key', mode, ttlMs: mode === 'throttle' ? 60_000 : undefined };
            const first = yield* backend.addAwaited(queue, newJob('first', { deduplication }));
            const second = yield* backend.addAwaited(queue, newJob('second', { deduplication }));
            expect(second).toMatchObject({ id: 'first', isDuplicate: true });
            yield* finish(queue, 'first', { retention: true });
            expect(yield* first.end).toEqual(NULL_RESULT);
            expect(yield* second.end).toEqual(NULL_RESULT);
          }));
      }

      test('waits for the job that keep-last adds later', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const deduplication = { id: 'key', mode: 'keep-last' } as const;
          yield* backend.add(queue, [newJob('running', { deduplication })]);
          expectClaimed(yield* claim(queue, 't'));
          const kept = yield* backend.addAwaited(queue, newJob('kept', { deduplication }));
          expect(kept).toMatchObject({ id: 'kept', isDuplicate: false });
          const newer = yield* backend.addAwaited(queue, newJob('newer', { deduplication }));
          expect(newer).toMatchObject({ id: 'kept', isDuplicate: true });
          yield* complete(queue, 'running', 't');
          yield* finish(queue, 'kept', { isFailure: true, retention: true });
          expect(yield* kept.end).toEqual(BOOM);
          expect(yield* newer.end).toEqual(BOOM);
        }));

      test('says so when the job is gone that a throttle key still stands for', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const deduplication = { id: 'key', mode: 'throttle', ttlMs: 60_000 } as const;
          yield* backend.add(queue, [newJob('first', { deduplication })]);
          yield* finish(queue, 'first', { retention: true });
          const events = yield* collectEvents(queue, 2);
          const second = yield* backend.addAwaited(queue, newJob('second', { deduplication }));
          expect(second).toMatchObject({ id: 'first', isDuplicate: true });
          expect(yield* second.end).toEqual(NOT_FOUND);
          yield* backend.pause(queue);
          expect(summarize(yield* events).map(([type]) => type)).toEqual(['deduplicated', 'paused']);
        }));

      test('misses nothing while workers settle and delete the jobs as they come', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const settled = new Set<string>();
          const work = Effect.gen(function* () {
            while (settled.size < 200) {
              const claimed = yield* claimMany(queue, 'w', 20, LOCK_MS);
              if (claimed._tag !== 'Claimed') {
                yield* Effect.sleep('1 millis');
                continue;
              }
              yield* Effect.forEach(
                claimed.jobs,
                ({ id }) => {
                  settled.add(id);
                  return backend.complete(queue, { id, token: 'w', result: `"${id}"`, retention: true });
                },
                { concurrency: 'unbounded' },
              );
            }
          });
          const worker = yield* Effect.forkChild(work);
          const ends = yield* Effect.forEach(
            Array.from({ length: 200 }, (_, i) => `job-${i}`),
            (id) =>
              Effect.scoped(Effect.flatMap(backend.addAwaited(queue, newJob(id)), ({ end }) => end)).pipe(
                Effect.map((end): [string, JobEnd] => [id, end]),
              ),
            { concurrency: 50 },
          );
          yield* Fiber.join(worker);
          for (const [id, end] of ends) {
            expect(end).toEqual({ state: 'completed', result: `"${id}"` });
          }
        }));
    });
  });
}
