import { describe, expect, it } from '@effect/vitest';
import { Effect, Option } from 'effect';
import type { Scope } from 'effect';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { JobRecord, StoredJobOptions } from '../../src/job/job.type.ts';
import { JobState } from '../../src/job/job.type.ts';
import { finish, getJobOrFail, idsIn, newJob, OPTIONS, timeWait } from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS } from '../support/job-test.util.ts';

/** What a copy takes from the job. */
function essence({ data, metadata, options, priority }: JobRecord) {
  return { data, metadata, options, priority };
}

for (const [backendName, layer] of Object.entries(ALL_BACKENDS)) {
  describe(`copying a job, on ${backendName}`, () => {
    function test(
      title: string,
      body: (queue: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
    ) {
      it.live(title, () => runTest(layer, body(uniqueQueueName('copy'))), 15_000);
    }

    test('adds a new job like a finished one, which stays as it is', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const options: StoredJobOptions = { ...OPTIONS, attempts: 7, timeoutMs: 5_000, keepLogs: 3 };
        const metadata = { tenant: 'a;schedule=1/x,b', source: 'import' };
        yield* backend.add(queue, [
          newJob('a', { options, priority: 4, metadata, index: ['tenant'], name: 'lead', isLifo: true }),
        ]);
        yield* finish(queue, 'a', {});
        const before = yield* getJobOrFail(queue, 'a');
        expect(yield* backend.copyJob(queue, 'a', 'b')).toEqual({ id: 'b', isDuplicate: false });
        expect(yield* getJobOrFail(queue, 'a')).toEqual(before);
        const copy = yield* getJobOrFail(queue, 'b');
        expect(copy).toMatchObject({ state: JobState.WAITING, attemptsMade: 0, attemptsStarted: 0 });
        expect(copy.result).toBeUndefined();
        expect(copy.createdAt).toBeGreaterThanOrEqual(before.finishedAt ?? Infinity);
        expect(essence(copy)).toEqual(essence(before));
        for (const search of [{ name: 'lead' }, { metadata: { tenant: metadata.tenant } }]) {
          const page = yield* backend.search(queue, { ...search, order: 'asc', limit: 10 });
          expect(page.jobs.map(({ id }) => id).sort()).toEqual(['a', 'b']);
        }
        const unindexed = yield* backend.search(queue, { metadata: { source: 'import' }, order: 'asc', limit: 10 });
        expect(unindexed.jobs).toEqual([]);
      }));

    test('holds no deduplication key, and belongs to no schedule or flow', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const options: StoredJobOptions = { ...OPTIONS, schedule: { id: 'nightly', dueAt: 5 }, keepLogs: 3 };
        const child = { queue, job: newJob('child', { options }), children: [], onFailure: 'fail' as const };
        yield* backend.addFlow({ queue, job: newJob('parent'), children: [child] });
        yield* backend.add(queue, [newJob('key', { deduplication: { id: 'k', mode: 'until-finished' } })]);
        for (const id of ['child', 'key', 'parent']) {
          yield* backend.copyJob(queue, id, `${id}-copy`);
        }
        const copies = yield* Effect.forEach(['child', 'key', 'parent'], (id) => getJobOrFail(queue, `${id}-copy`));
        for (const copy of copies) {
          expect(copy.state).toBe(JobState.WAITING);
          expect(copy.options.schedule).toBeUndefined();
          expect(copy.parent).toBeUndefined();
          expect(copy.deduplicationId).toBeUndefined();
        }
        expect(copies[0]?.options.keepLogs).toBe(3);
        expect(yield* backend.getDeduplicationJob(queue, 'k')).toBe('key');
        expect((yield* backend.getChildPage(queue, 'parent-copy', { from: 0, limit: 1 })).children).toEqual([]);
      }));

    test('adds nothing for a job that does not exist, or an id that does', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        expect(yield* backend.copyJob(queue, 'none', 'new')).toBeUndefined();
        yield* backend.add(queue, [newJob('a'), newJob('b', { data: '"b"' })]);
        expect(yield* backend.copyJob(queue, 'a', 'b')).toEqual({ id: 'b', isDuplicate: true });
        expect(yield* idsIn(queue, JobState.WAITING)).toEqual(['a', 'b']);
        expect((yield* getJobOrFail(queue, 'b')).data).toBe('"b"');
        expect(Option.isNone(yield* backend.getJob(queue, 'new'))).toBe(true);
      }));

    test('wakes a waiting worker', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.add(queue, [newJob('a')]);
        yield* finish(queue, 'a', {});
        const waiter = yield* backend.waiter(queue);
        yield* waiter.await(20);
        yield* waiter.await(20);
        expect(yield* timeWait(waiter, 5_000, backend.copyJob(queue, 'a', 'b'))).toBeLessThan(2_500);
      }));
  });
}
