import { Effect, Schema } from 'effect';
import type { EndedCounts } from '../../backend/contract/counts.type.ts';
import { QueueBackend } from '../../backend/queue-backend.service.ts';
import * as JobQueue from '../../queue/job-queue.definition.ts';
import {
  claim,
  claimMany,
  complete,
  expectClaimed,
  expectClaimedMany,
  expectLockLost,
  fail,
  finish,
  newJob,
  release,
} from './step.util.ts';
import { expect, uniqueQueueName } from './suite.util.ts';
import type { Suite } from './suite.util.ts';

const HOUR = 3_600_000;
const NONE: EndedCounts = { completed: 0, failed: 0, cancelled: 0 };

function read(queue: string, lastMs = HOUR) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.getMinuteCounts(queue, lastMs));
}

/** The total, which the minutes have to add up to, as long as none of them is deleted. */
function total(queue: string) {
  return Effect.map(read(queue), (counts) => {
    if (counts === undefined) {
      return undefined;
    }
    const sum = (key: keyof EndedCounts) => counts.minutes.reduce((all, minute) => all + minute[key], 0);
    expect({ completed: sum('completed'), failed: sum('failed'), cancelled: sum('cancelled') }).toEqual(counts.total);
    return counts.total;
  });
}

function add(queue: string, ...ids: ReadonlyArray<string>) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) =>
    backend.add(
      queue,
      ids.map((id) => newJob(id)),
    ),
  );
}

export function countsConformance({ describe, it, name }: Suite): void {
  describe(`counts per minute on ${name}`, () => {
    function test<E>(title: string, body: (queue: string) => Effect.Effect<void, E, QueueBackend>): void {
      it(
        title,
        Effect.suspend(() => body(uniqueQueueName('counts'))),
        20_000,
      );
    }

    test('are not kept until they are asked for', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* add(queue, 'before', 'after');
        yield* finish(queue, 'before', {});
        expect(yield* read(queue)).toBeUndefined();
        yield* backend.keepMinuteCounts(queue, HOUR);
        expect(yield* total(queue)).toEqual(NONE);
        yield* finish(queue, 'after', {});
        expect(yield* total(queue)).toEqual({ ...NONE, completed: 1 });
      }));

    test('have every job that ends, by how it ended, also if nothing is kept of it', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.keepMinuteCounts(queue, HOUR);
        yield* add(queue, 'ok', 'gone', 'bad', 'bad-gone', 'unwanted', 'running');
        yield* finish(queue, 'ok', {});
        yield* finish(queue, 'gone', { retention: true });
        yield* finish(queue, 'bad', { isFailure: true });
        yield* finish(queue, 'bad-gone', { isFailure: true, retention: true });
        yield* backend.cancel(queue, 'unwanted', {});
        expectClaimed(yield* claim(queue, 'token'));
        yield* backend.cancel(queue, 'running', { reason: 'why' });
        yield* complete(queue, 'running', 'token');
        expect(yield* total(queue)).toEqual({ completed: 2, failed: 2, cancelled: 2 });
      }));

    test('leave out a retry, a release and a settlement without the lock', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.keepMinuteCounts(queue, HOUR);
        yield* add(queue, 'a');
        yield* claim(queue, 'first');
        yield* backend.retry(queue, { id: 'a', token: 'first', delayMs: 0, reason: 'again', isAttempt: true });
        yield* claim(queue, 'second');
        yield* release(queue, 'a', 'second');
        yield* claim(queue, 'third');
        yield* expectLockLost(complete(queue, 'a', 'second'));
        yield* complete(queue, 'a', 'third');
        yield* expectLockLost(complete(queue, 'a', 'third'));
        expect(yield* total(queue)).toEqual({ ...NONE, completed: 1 });
      }));

    test('are exact when many jobs end at once', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.keepMinuteCounts(queue, HOUR);
        const ids = Array.from({ length: 300 }, (_, i) => `job-${i}`);
        yield* add(queue, ...ids);
        expect(expectClaimedMany(yield* claimMany(queue, 'token', ids.length))).toHaveLength(300);
        yield* Effect.forEach(
          ids,
          (id, i) => (i % 3 === 0 ? fail(queue, id, 'token', { count: 5 }) : complete(queue, id, 'token', true)),
          { concurrency: 'unbounded', discard: true },
        );
        expect(yield* total(queue)).toEqual({ completed: 200, failed: 100, cancelled: 0 });
      }));

    test('have the jobs that the stalled sweep ends', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.keepMinuteCounts(queue, HOUR);
        yield* add(queue, 'lost', 'unwanted');
        expect(expectClaimedMany(yield* claimMany(queue, 'crashed', 2, 1))).toHaveLength(2);
        yield* backend.cancel(queue, 'unwanted', {});
        yield* Effect.sleep('20 millis');
        const swept = yield* backend.recoverStalled(queue, { maxStalledCount: 0, intervalMs: 1 });
        expect(swept).toMatchObject({ failed: ['lost'], cancelled: ['unwanted'] });
        expect(yield* total(queue)).toEqual({ completed: 0, failed: 1, cancelled: 1 });
      }));

    test('have a parent that its child fails, on the queue of the parent', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const parents = `${queue}-parents`;
        yield* backend.keepMinuteCounts(parents, HOUR);
        const children = [{ queue, job: newJob('child'), children: [], onFailure: 'fail' as const }];
        yield* backend.addFlow({ queue: parents, job: newJob('parent'), children });
        yield* finish(queue, 'child', { isFailure: true });
        expect(yield* total(parents)).toEqual({ ...NONE, failed: 1 });
        expect(yield* read(queue)).toBeUndefined();
      }));

    test('stay when the time to keep them changes, and go when they are not kept any more', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.keepMinuteCounts(queue, HOUR);
        yield* add(queue, 'a', 'b', 'c');
        yield* finish(queue, 'a', {});
        const before = yield* read(queue);
        yield* backend.keepMinuteCounts(queue, 2 * HOUR);
        const after = yield* read(queue);
        expect(after).toMatchObject({ keepMs: 2 * HOUR, since: before?.since, total: { ...NONE, completed: 1 } });
        expect(after?.minutes).toEqual(before?.minutes);

        yield* backend.keepMinuteCounts(queue, undefined);
        yield* finish(queue, 'b', {});
        expect(yield* read(queue)).toBeUndefined();
        yield* backend.keepMinuteCounts(queue, HOUR);
        expect(yield* total(queue)).toEqual(NONE);
        yield* finish(queue, 'c', {});
        expect(yield* total(queue)).toEqual({ ...NONE, completed: 1 });
      }));

    test('are gone with the queue', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.keepMinuteCounts(queue, HOUR);
        yield* add(queue, 'a');
        yield* finish(queue, 'a', {});
        yield* backend.obliterate(queue);
        expect(yield* read(queue)).toBeUndefined();
        yield* backend.keepMinuteCounts(queue, HOUR);
        expect(yield* total(queue)).toEqual(NONE);
      }));

    test('come without gaps, and say which minutes are not whole', (queue) =>
      Effect.gen(function* () {
        const jobs = JobQueue.define({ name: queue, payload: Schema.Unknown });
        expect(yield* jobs.getMinuteCounts()).toBeUndefined();
        yield* jobs.keepMinuteCounts('1 day');
        yield* add(queue, 'a');
        yield* finish(queue, 'a', {});
        const counts = yield* jobs.getMinuteCounts({ last: '1 hour' });
        expect(counts?.keepFor).toBe(24 * HOUR);
        expect(counts?.total).toEqual({ ...NONE, completed: 1 });
        // Counting began just now, so there is this minute, and the one before if a minute has just begun.
        expect(counts?.minutes.length).toBeGreaterThanOrEqual(1);
        expect(counts?.minutes.length).toBeLessThanOrEqual(2);
        expect(counts?.minutes.every((minute) => minute.isPartial)).toBe(true);
        expect(counts?.minutes[0]?.startsAt).toBe(Math.floor((counts?.since ?? 0) / 60_000) * 60_000);
      }));

    test('cannot be kept for a time that is none', (queue) =>
      Effect.gen(function* () {
        const jobs = JobQueue.define({ name: queue, payload: Schema.Unknown });
        for (const keepFor of ['30 seconds', Infinity, Number.NaN, '400 days', -1] as const) {
          const error = yield* Effect.flip(jobs.keepMinuteCounts(keepFor));
          expect(error._tag).toBe('InvalidMinuteCountsError');
        }
        expect((yield* Effect.flip(jobs.getMinuteCounts({ last: Number.NaN })))._tag).toBe('InvalidMinuteCountsError');
        expect(yield* jobs.getMinuteCounts()).toBeUndefined();
      }));
  });
}
