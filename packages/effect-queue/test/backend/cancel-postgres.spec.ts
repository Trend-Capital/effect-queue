import { describe, expect, it } from '@effect/vitest';
import { Effect } from 'effect';
import type { Scope } from 'effect';
import type { SqlClient } from 'effect/sql';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import {
  claim,
  claimMany,
  complete,
  expectClaimed,
  expectClaimedMany,
  fail,
  getJobOrFail,
  LOCK_MS,
  newJob,
  release,
} from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { NO_JOBS } from '../support/job-test.util.ts';
import { lockedBefore, overlap, TRANSACTIONAL } from '../support/postgres-lock.util.ts';

const cancel = (queue: string, id: string, children = false) =>
  Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.cancel(queue, id, { children }));

const sweep = (queue: string, maxStalledCount: number) =>
  Effect.flatMap(Effect.service(QueueBackend), (backend) =>
    backend.recoverStalled(queue, { maxStalledCount, intervalMs: 1 }),
  );

describe('cancelling in Postgres while another transaction has the job', () => {
  function test(
    title: string,
    body: (queue: string) => Effect.Effect<void, unknown, QueueBackend | SqlClient.SqlClient | Scope.Scope>,
  ) {
    it.live(title, () => runTest(TRANSACTIONAL, body(uniqueQueueName('pg-cancel'))), 30_000);
  }

  const settlements = {
    completion: { run: complete, state: JobState.COMPLETED, late: 'finished' },
    failure: { run: fail, state: JobState.FAILED, late: 'finished' },
    release: { run: release, state: JobState.WAITING, late: 'cancelled' },
  } as const;

  for (const [kind, { late, run, state }] of Object.entries(settlements)) {
    test(`a ${kind} that waits for a cancellation ends the job as cancelled`, (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.add(queue, [newJob('a')]);
        expectClaimed(yield* claim(queue, 't'));
        expect(yield* overlap(cancel(queue, 'a'), run(queue, 'a', 't'))).toEqual(['requested', JobState.CANCELLED]);
        expect((yield* getJobOrFail(queue, 'a')).state).toBe(JobState.CANCELLED);
      }));

    test(`a ${kind} that waits for a cancellation that is rolled back stands`, (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.add(queue, [newJob('a')]);
        expectClaimed(yield* claim(queue, 't'));
        const results = yield* overlap(cancel(queue, 'a'), run(queue, 'a', 't'), 'rollback');
        expect(results).toEqual(['requested', state]);
        expect((yield* getJobOrFail(queue, 'a')).state).toBe(state);
        expect(yield* backend.getCancelRequests(queue)).toEqual([]);
      }));

    test(`a cancellation that waits for a ${kind} sees what came of it`, (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.add(queue, [newJob('a')]);
        expectClaimed(yield* claim(queue, 't'));
        expect(yield* overlap(run(queue, 'a', 't'), cancel(queue, 'a'))).toEqual([state, late]);
      }));
  }

  test('a cancellation that waits for a claim asks the new run to stop', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* backend.add(queue, [newJob('a')]);
      const [, result] = yield* overlap(claim(queue, 't'), cancel(queue, 'a'));
      expect(result).toBe('requested');
      expect(yield* complete(queue, 'a', 't')).toBe(JobState.CANCELLED);
    }));

  test('a cancellation by key that waits for the holder is of the job that has the key by then', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const deduplication = { id: 'key', mode: 'debounce' } as const;
      yield* backend.add(queue, [newJob('a', { deduplication })]);
      // The start of the job frees its key.
      const next = Effect.andThen(claim(queue, 't'), backend.add(queue, [newJob('b', { deduplication })]));
      const [, result] = yield* overlap(next, backend.cancelByDeduplication(queue, 'key', {}));
      expect(result).toBe('cancelled');
      expect((yield* getJobOrFail(queue, 'b')).state).toBe(JobState.CANCELLED);
      expect(yield* backend.getCancelRequests(queue)).toEqual([]);
    }));

  test('a cancellation that waits for a sweep cancels what the sweep put back, or finds it failed', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      for (const [maxStalledCount, late] of [
        [1, 'cancelled'],
        [0, 'finished'],
      ] as const) {
        const id = `job-${maxStalledCount}`;
        yield* backend.add(queue, [newJob(id)]);
        expectClaimed(yield* claim(queue, 't', 1));
        yield* Effect.sleep('10 millis');
        const [swept, result] = yield* overlap(sweep(queue, maxStalledCount), cancel(queue, id));
        expect([...swept.requeued, ...swept.failed]).toEqual([id]);
        expect(result).toBe(late);
      }
    }));

  test('a sweep that waits for a cancellation leaves the job to the next one, which cancels it', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* backend.addFlow({
        queue,
        job: newJob('parent'),
        children: [{ queue, job: newJob('a'), children: [], onFailure: 'ignore' }],
      });
      expectClaimed(yield* claim(queue, 't', 1));
      yield* Effect.sleep('10 millis');
      // Over the limit, and with a parent, so that the sweep fails it in a transaction of its own.
      const [result, swept] = yield* overlap(cancel(queue, 'a'), sweep(queue, 0));
      expect(result).toBe('requested');
      const ended = [swept, yield* Effect.andThen(Effect.sleep('5 millis'), sweep(queue, 0))];
      expect(ended.flatMap((sweeps) => sweeps.cancelled)).toEqual(['a']);
      expect(ended.flatMap((sweeps) => [...sweeps.failed, ...sweeps.requeued])).toEqual([]);
    }));

  test('what locks several jobs of a flow does so from the last one added to the first', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const leaf = (id: string) => ({ queue, job: newJob(id), children: [], onFailure: 'fail' }) as const;
      const flow = { queue, job: newJob('root'), children: ['a', 'b', 'c'].map(leaf) };
      yield* backend.addFlow(flow);
      expectClaimedMany(yield* claimMany(queue, 't', 3));
      const locks = ['a', 'b', 'c'].map((id) => ({ id, token: 't' }));
      // Settling a child locks it and then its parent, so everything else has to go the same way round.
      expect(yield* lockedBefore(queue, 'b', cancel(queue, 'root', true))).toEqual(['c']);
      expect(yield* lockedBefore(queue, 'b', backend.extendLocks(queue, locks, LOCK_MS))).toEqual(['c']);
    }));

  test('a cancellation of a flow, its settlements, renewals and a sweep do not deadlock', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      for (let round = 0; round < 6; round++) {
        const flows = Array.from({ length: 4 }, (_, i) => `flow-${round}-${i}`);
        yield* Effect.forEach(flows, (flow) =>
          backend.addFlow({
            queue,
            job: newJob(flow),
            children: Array.from({ length: 8 }, (_, i) => ({
              queue,
              job: newJob(`${flow}/${i}`),
              onFailure: 'fail',
              children: ['x', 'y'].map((leaf) => ({
                queue,
                job: newJob(`${flow}/${i}/${leaf}`),
                onFailure: 'fail',
                children: [],
              })),
            })),
          }),
        );
        const ids = expectClaimedMany(yield* claimMany(queue, 't', 1_000)).map((job) => job.id);
        const [settled, stalled, renewed] = [0, 1, 2].map((part) => ids.filter((_, i) => i % 3 === part));
        const locks = (some: ReadonlyArray<string> = []) => some.map((id) => ({ id, token: 't' }));
        yield* backend.extendLocks(queue, locks(stalled), 1);
        yield* Effect.sleep('5 millis');
        const all = { concurrency: 'unbounded', discard: true } as const;
        yield* Effect.all(
          [
            Effect.forEach(flows, (flow) => backend.cancel(queue, flow, { children: true }), all),
            Effect.forEach(settled ?? [], (id) => complete(queue, id, 't'), all),
            sweep(queue, 0),
            backend.extendLocks(queue, locks(renewed), LOCK_MS).pipe(Effect.repeat({ times: 4 })),
            backend.extendLocks(queue, locks(renewed?.toReversed()), LOCK_MS).pipe(Effect.repeat({ times: 4 })),
          ],
          all,
        );
        yield* Effect.forEach(renewed ?? [], (id) => release(queue, id, 't'), all);
        yield* Effect.sleep('5 millis');
        yield* sweep(queue, 0);
      }
      const { cancelled, completed, failed, ...rest } = yield* backend.getCounts(queue);
      expect({ ...rest, cancelled: 0, completed: 0, failed: 0 }).toEqual(NO_JOBS);
      expect(cancelled + completed + failed).toBe(6 * 4 * 25);
      yield* backend.obliterate(queue);
    }));
});
