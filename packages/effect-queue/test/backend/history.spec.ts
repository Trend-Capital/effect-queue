import { BunRedis } from '@effect/platform-bun';
import { describe, expect, it } from '@effect/vitest';
import { Deferred, Effect, Layer } from 'effect';
import { Redis } from 'effect/persistence';
import { SqlClient } from 'effect/sql';
import type { AttemptNote } from '../../src/backend/contract/history.type.ts';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { NewJob } from '../../src/backend/queue-backend.service.ts';
import * as RedisBackend from '../../src/backend/redis.backend.ts';
import { AttemptOutcome, MAX_ATTEMPTS_KEPT } from '../../src/job/job-history.type.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { Retention, StoredJobOptions } from '../../src/job/job.type.ts';
import {
  claim,
  claimMany,
  complete,
  expectClaimed,
  expectClaimedMany,
  expectLockLost,
  fail,
  getJobOrFail,
  LOCK_MS,
  newJob,
  OPTIONS,
  release,
} from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually } from '../support/job-test.util.ts';
import { POSTGRES_CLIENT } from '../support/postgres.util.ts';
import { REDIS_URL } from '../support/redis.util.ts';

const NOTE: AttemptNote = {
  worker: 'worker-1',
  error: { tag: 'HttpError', message: '503', stack: 'at send (mail.ts:1:1)\nat main', cause: { message: 'reset' } },
};
/** What a store may trip over: its own separators, quotes, a NUL, half a surrogate pair. */
const ODD_TEXT = 'a;b;"c"\n\\d\u0000\ud83d 😀 {} %s';

function withOptions(id: string, options: Partial<StoredJobOptions>): NewJob {
  return newJob(id, { options: { ...OPTIONS, ...options } });
}

function retry(queue: string, id: string, token: string, note?: AttemptNote) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) =>
    backend.retry(queue, { id, token, delayMs: 0, reason: 'try again', isAttempt: true, note }),
  );
}

function sweepLapsed(queue: string, id: string, token: string, maxStalledCount: number) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    yield* backend.extendLocks(queue, [{ id, token }], 1);
    yield* Effect.sleep('10 millis');
    return yield* backend.recoverStalled(queue, { maxStalledCount, intervalMs: 1 });
  });
}

function appendLogs(queue: string, id: string, token: string, lines: ReadonlyArray<string>, keep = 1_000, skipped = 0) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) =>
    backend.appendLogs(queue, { id, token, lines, keep, skipped }),
  );
}

function readLogs(queue: string, id: string, page = { offset: 0, limit: 100 }) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.getLogs(queue, id, page)).pipe(
    Effect.map(({ lines, ...rest }) => ({ ...rest, lines: lines.map((line) => line.text) })),
  );
}

const outcomesOf = (queue: string, id: string) =>
  Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.getAttempts(queue, id)).pipe(
    Effect.map((attempts) => attempts.map(({ count, number, outcome }) => [number, outcome, count])),
  );

const numbers = (from: number, to: number) => Array.from({ length: to - from + 1 }, (_, i) => String(from + i));

for (const [name, layer] of Object.entries(ALL_BACKENDS)) {
  describe(`the history of a job on ${name}`, () => {
    function test(title: string, body: (queue: string) => Effect.Effect<void, unknown, QueueBackend>) {
      it.live(title, () => runTest(layer, body(uniqueQueueName('history'))), 20_000);
    }

    describe('its attempts', () => {
      test('are empty for a job that completes the first time, and for one that is not there', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          yield* claim(queue, 't');
          yield* complete(queue, 'a', 't');
          expect(yield* backend.getAttempts(queue, 'a')).toEqual([]);
          expect(yield* backend.getAttempts(queue, 'nobody')).toEqual([]);
        }));

      test('have the times, the worker and the error of each run that did not complete', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          const first = expectClaimed(yield* claim(queue, 't1'));
          yield* Effect.sleep('5 millis');
          yield* retry(queue, 'a', 't1', NOTE);
          const second = expectClaimed(yield* claim(queue, 't2'));
          yield* backend.fail(queue, { id: 'a', token: 't2', reason: 'boom', retention: false });
          const attempts = yield* backend.getAttempts(queue, 'a');
          const job = yield* getJobOrFail(queue, 'a');
          expect(attempts).toEqual([
            {
              number: 1,
              outcome: AttemptOutcome.RETRIED,
              startedAt: first.processedAt,
              endedAt: expect.any(Number) as number,
              count: 1,
              ...NOTE,
            },
            {
              number: 2,
              outcome: AttemptOutcome.FAILED,
              startedAt: second.processedAt,
              endedAt: job.finishedAt,
              worker: undefined,
              error: undefined,
              count: 1,
            },
          ]);
          expect(attempts[0]?.endedAt).toBeGreaterThanOrEqual((first.processedAt ?? 0) + 4);
          expect(attempts[0]?.endedAt).toBeLessThanOrEqual(second.processedAt ?? 0);
        }));

      test('have the runs that stalled, whether or not they fail the job', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          yield* claim(queue, 't1');
          expect((yield* sweepLapsed(queue, 'a', 't1', 1)).requeued).toEqual(['a']);
          yield* claim(queue, 't2');
          expect((yield* sweepLapsed(queue, 'a', 't2', 1)).failed).toEqual(['a']);
          expect(yield* outcomesOf(queue, 'a')).toEqual([
            [1, 'stalled', 1],
            [2, 'stalled', 1],
          ]);
          // Alone in its transaction on Postgres, because it has a parent.
          yield* backend.addFlow({
            queue,
            job: newJob('parent'),
            children: [{ queue, job: newJob('child'), children: [], onFailure: 'fail' }],
          });
          yield* claim(queue, 't3');
          expect((yield* sweepLapsed(queue, 'child', 't3', 0)).failed).toEqual(['child']);
          expect(yield* outcomesOf(queue, 'child')).toEqual([[1, 'stalled', 1]]);
          // It failed, but it never ran.
          expect((yield* getJobOrFail(queue, 'parent')).state).toBe(JobState.FAILED);
          expect(yield* outcomesOf(queue, 'parent')).toEqual([]);
        }));

      test('have the run that a cancellation ended, however it ended, and none for a job that did not run', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(
            queue,
            ['completed', 'failed', 'released', 'stalled', 'waiting'].map((id) => newJob(id)),
          );
          yield* claimMany(queue, 't', 4);
          for (const id of ['completed', 'failed', 'released', 'stalled', 'waiting']) {
            yield* backend.cancel(queue, id, {});
          }
          yield* complete(queue, 'completed', 't');
          const lock = { token: 't', reason: 'boom' };
          yield* backend.fail(queue, { ...lock, id: 'failed', retention: false, note: NOTE });
          yield* release(queue, 'released', 't');
          expect((yield* sweepLapsed(queue, 'stalled', 't', 5)).cancelled).toEqual(['stalled']);
          for (const id of ['completed', 'failed', 'released', 'stalled']) {
            expect(yield* outcomesOf(queue, id)).toEqual([[1, 'cancelled', 1]]);
          }
          expect((yield* backend.getAttempts(queue, 'failed'))[0]).toMatchObject(NOTE);
          expect(yield* outcomesOf(queue, 'waiting')).toEqual([]);
        }));

      test('have one entry for releases in a row, which describes the last', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          const run = (token: string, settle: Effect.Effect<unknown, unknown, QueueBackend>) =>
            Effect.andThen(claim(queue, token), settle);
          yield* run('t1', retry(queue, 'a', 't1', NOTE));
          for (const token of ['t2', 't3', 't4']) {
            const note = { worker: token, error: { message: token } };
            const lock = { id: 'a', token, delayMs: 0, reason: undefined };
            yield* run(token, backend.retry(queue, { ...lock, isAttempt: false, note }));
          }
          yield* run('t5', retry(queue, 'a', 't5'));
          yield* run('t6', release(queue, 'a', 't6'));
          expect(yield* outcomesOf(queue, 'a')).toEqual([
            [1, 'retried', 1],
            [4, 'released', 3],
            [5, 'retried', 1],
            [6, 'released', 1],
          ]);
          expect((yield* backend.getAttempts(queue, 'a'))[1]).toMatchObject({
            worker: 't4',
            error: { message: 't4' },
          });
        }));

      test('are the last ones, however often the job is retried, released or stalls', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          const runs = MAX_ATTEMPTS_KEPT * 2 + 5;
          for (let run = 1; run <= runs; run++) {
            expectClaimed(yield* claim(queue, `t${run}`));
            yield* retry(queue, 'a', `t${run}`);
          }
          const last = numbers(runs - MAX_ATTEMPTS_KEPT + 1, runs).map(Number);
          expect((yield* outcomesOf(queue, 'a')).map(([number]) => number)).toEqual(last);
          for (let run = 1; run <= 3; run++) {
            yield* claim(queue, `r${run}`);
            yield* release(queue, 'a', `r${run}`);
          }
          expect(yield* outcomesOf(queue, 'a')).toEqual([
            ...last.slice(1).map((number) => [number, 'retried', 1]),
            [runs + 3, 'released', 3],
          ]);
        }));

      test('go on after the job is retried by hand', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          yield* claim(queue, 't1');
          yield* fail(queue, 'a', 't1');
          expect(yield* backend.retryJob(queue, 'a')).toBe('retried');
          yield* claim(queue, 't2');
          yield* fail(queue, 'a', 't2');
          expect(yield* outcomesOf(queue, 'a')).toEqual([
            [1, 'failed', 1],
            [2, 'failed', 1],
          ]);
        }));

      test('have a completed run only when the worker says so', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [withOptions('all', { recordAttempts: 'all' }), newJob('plain')]);
          yield* claimMany(queue, 't', 2);
          const settlement = { token: 't', result: 'null', retention: false };
          yield* Effect.all(
            [
              backend.complete(queue, { ...settlement, id: 'plain' }),
              backend.complete(queue, { ...settlement, id: 'all', note: { worker: 'w' } }),
            ],
            { concurrency: 2 },
          );
          expect(yield* outcomesOf(queue, 'plain')).toEqual([]);
          expect(yield* backend.getAttempts(queue, 'all')).toMatchObject([{ outcome: 'completed', worker: 'w' }]);
          expect((yield* getJobOrFail(queue, 'all')).options.recordAttempts).toBe('all');
        }));

      test('are not recorded for a job that wants none', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(
            queue,
            ['retried', 'failed', 'released', 'stalled', 'cancelled'].map((id) =>
              withOptions(id, { recordAttempts: 'none' }),
            ),
          );
          yield* claimMany(queue, 't', 5);
          yield* retry(queue, 'retried', 't', NOTE);
          yield* fail(queue, 'failed', 't');
          yield* release(queue, 'released', 't');
          yield* backend.cancel(queue, 'cancelled', {});
          yield* complete(queue, 'cancelled', 't');
          yield* sweepLapsed(queue, 'stalled', 't', 5);
          for (const id of ['retried', 'failed', 'released', 'stalled', 'cancelled']) {
            expect(yield* outcomesOf(queue, id)).toEqual([]);
          }
        }));

      test('have nothing of a settlement that was refused', (queue) =>
        Effect.gen(function* () {
          yield* (yield* QueueBackend).add(queue, [newJob('a')]);
          yield* claim(queue, 't1');
          yield* expectLockLost(retry(queue, 'a', 'other', NOTE));
          expect(yield* outcomesOf(queue, 'a')).toEqual([]);
        }));

      test('are right for each job of a batch, with notes on some', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const ids = Array.from({ length: 12 }, (_, i) => `job-${i}`);
          yield* backend.add(
            queue,
            ids.map((id) => newJob(id)),
          );
          expectClaimedMany(yield* claimMany(queue, 't', 12));
          yield* Effect.forEach(
            ids,
            (id, i) => {
              const note = i % 2 === 0 ? { worker: id } : undefined;
              const lock = { id, token: 't', retention: false, note };
              return i % 3 === 0
                ? backend.complete(queue, { ...lock, result: 'null' })
                : i % 3 === 1
                  ? backend.fail(queue, { ...lock, reason: 'boom' })
                  : backend.retry(queue, { ...lock, delayMs: 0, reason: undefined, isAttempt: true });
            },
            { concurrency: 'unbounded' },
          );
          const outcomes = ['completed', 'failed', 'retried'];
          for (const [i, id] of ids.entries()) {
            const attempts = yield* backend.getAttempts(queue, id);
            const isRecorded = i % 3 !== 0 || i % 2 === 0;
            expect(attempts).toMatchObject(
              isRecorded ? [{ outcome: outcomes[i % 3], worker: i % 2 === 0 ? id : undefined }] : [],
            );
          }
        }));

      test('take any text', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          yield* claim(queue, 't');
          const note = { worker: ODD_TEXT, error: { tag: ODD_TEXT, message: ODD_TEXT, stack: ODD_TEXT } };
          yield* backend.retry(queue, { id: 'a', token: 't', delayMs: 0, reason: ODD_TEXT, isAttempt: true, note });
          expect(yield* backend.getAttempts(queue, 'a')).toMatchObject([note]);
          expect((yield* getJobOrFail(queue, 'a')).failedReason).toMatch(/^a;b;"c"/);
        }));
    });

    describe('its log', () => {
      test('has the lines in order, with their time and run, a page at a time', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          const { processedAt = 0 } = expectClaimed(yield* claim(queue, 't1'));
          yield* appendLogs(queue, 'a', 't1', numbers(1, 3));
          yield* retry(queue, 'a', 't1');
          yield* claim(queue, 't2');
          yield* appendLogs(queue, 'a', 't2', ['4', ODD_TEXT]);
          const { dropped, lines, total } = yield* backend.getLogs(queue, 'a', { offset: 0, limit: 100 });
          expect([total, dropped]).toEqual([5, 0]);
          expect(lines.map((line) => line.attempt)).toEqual([1, 1, 1, 2, 2]);
          expect(lines.map((line) => line.text).slice(0, 4)).toEqual(numbers(1, 4));
          expect(lines[4]?.text).toMatch(/^a;b;"c"\n\\d.+ 😀 \{\} %s$/s);
          const times = lines.map((line) => line.at);
          expect(times).toEqual([...times].sort((a, b) => a - b));
          expect(times[0]).toBeGreaterThanOrEqual(processedAt);
          expect(yield* readLogs(queue, 'a', { offset: 1, limit: 2 })).toEqual({
            total: 5,
            dropped: 0,
            lines: ['2', '3'],
          });
          for (const page of [
            { offset: 5, limit: 10 },
            { offset: 0, limit: 0 },
          ]) {
            expect(yield* readLogs(queue, 'a', page)).toEqual({ total: 5, dropped: 0, lines: [] });
          }
          const all = { offset: 3, limit: Number.MAX_SAFE_INTEGER };
          expect((yield* readLogs(queue, 'a', all)).lines).toHaveLength(2);
        }));

      test('is empty for a job that logged nothing, and for one that is not there', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          for (const id of ['a', 'nobody']) {
            expect(yield* readLogs(queue, id)).toEqual({ total: 0, dropped: 0, lines: [] });
            yield* backend.clearLogs(queue, id);
          }
          expect((yield* getJobOrFail(queue, 'a')).state).toBe(JobState.WAITING);
        }));

      test('keeps the last lines, and counts the others', (queue) =>
        Effect.gen(function* () {
          yield* (yield* QueueBackend).add(queue, [newJob('a')]);
          yield* claim(queue, 't');
          yield* appendLogs(queue, 'a', 't', numbers(1, 8), 10);
          yield* appendLogs(queue, 'a', 't', numbers(9, 15), 10);
          expect(yield* readLogs(queue, 'a')).toEqual({ total: 10, dropped: 5, lines: numbers(6, 15) });
          expect(yield* readLogs(queue, 'a', { offset: 8, limit: 5 })).toMatchObject({ lines: ['14', '15'] });
          yield* appendLogs(queue, 'a', 't', numbers(16, 40), 10);
          expect(yield* readLogs(queue, 'a')).toEqual({ total: 10, dropped: 30, lines: numbers(31, 40) });
        }));

      test('counts lines that were left out, and leaves no gap before the ones that follow', (queue) =>
        Effect.gen(function* () {
          yield* (yield* QueueBackend).add(queue, [newJob('a')]);
          yield* claim(queue, 't');
          yield* appendLogs(queue, 'a', 't', numbers(1, 10), 10);
          // 11 to 14 were left out, because ten lines follow, in two calls.
          yield* appendLogs(queue, 'a', 't', numbers(15, 18), 10, 4);
          expect(yield* readLogs(queue, 'a')).toEqual({ total: 4, dropped: 14, lines: numbers(15, 18) });
          yield* appendLogs(queue, 'a', 't', numbers(19, 24), 10);
          expect(yield* readLogs(queue, 'a')).toEqual({ total: 10, dropped: 14, lines: numbers(15, 24) });
          yield* appendLogs(queue, 'a', 't', numbers(65, 74), 10, 40);
          expect(yield* readLogs(queue, 'a')).toEqual({ total: 10, dropped: 64, lines: numbers(65, 74) });
        }));

      test('takes nothing from a run that does not hold the job', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          yield* expectLockLost(appendLogs(queue, 'a', 't', ['waiting']));
          yield* expectLockLost(appendLogs(queue, 'nobody', 't', ['x']));
          yield* claim(queue, 't1');
          yield* expectLockLost(appendLogs(queue, 'a', 'other', ['not mine']));
          yield* sweepLapsed(queue, 'a', 't1', 5);
          yield* expectLockLost(appendLogs(queue, 'a', 't1', ['lapsed']));
          yield* claim(queue, 't2');
          yield* expectLockLost(appendLogs(queue, 'a', 't1', ['late']));
          yield* appendLogs(queue, 'a', 't2', ['mine']);
          yield* complete(queue, 'a', 't2');
          yield* expectLockLost(appendLogs(queue, 'a', 't2', ['settled']));
          expect(yield* readLogs(queue, 'a')).toEqual({ total: 1, dropped: 0, lines: ['mine'] });
        }));

      test('can be cleared, and starts again', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [newJob('a')]);
          yield* claim(queue, 't');
          yield* appendLogs(queue, 'a', 't', numbers(1, 5), 3);
          yield* backend.clearLogs(queue, 'a');
          expect(yield* readLogs(queue, 'a')).toEqual({ total: 0, dropped: 0, lines: [] });
          yield* appendLogs(queue, 'a', 't', ['6']);
          yield* complete(queue, 'a', 't');
          expect(yield* readLogs(queue, 'a')).toEqual({ total: 1, dropped: 0, lines: ['6'] });
        }));
    });

    describe('goes away with the job', () => {
      /** Every way in which a job is deleted. `b` finishes after it, where that takes another job. */
      const paths: Record<string, (queue: string) => Effect.Effect<unknown, unknown, QueueBackend>> = {
        remove: (queue) =>
          Effect.gen(function* () {
            yield* fail(queue, 'a', 't');
            yield* (yield* QueueBackend).remove(queue, 'a');
          }),
        'remove with children': (queue) =>
          Effect.gen(function* () {
            yield* fail(queue, 'a', 't');
            yield* (yield* QueueBackend).remove(queue, 'a', { children: true });
          }),
        removeMany: (queue) =>
          Effect.gen(function* () {
            yield* fail(queue, 'a', 't');
            yield* (yield* QueueBackend).removeMany(queue, ['a', 'b']);
          }),
        'a drain': (queue) =>
          Effect.gen(function* () {
            yield* retry(queue, 'a', 't', NOTE);
            yield* (yield* QueueBackend).drain(queue, {});
          }),
        'a clean of failed jobs': (queue) =>
          Effect.gen(function* () {
            yield* fail(queue, 'a', 't');
            yield* (yield* QueueBackend).clean(queue, { state: JobState.FAILED, olderThanMs: 0 });
          }),
        'a clean of waiting jobs': (queue) =>
          Effect.gen(function* () {
            yield* retry(queue, 'a', 't', NOTE);
            yield* (yield* QueueBackend).clean(queue, { state: JobState.WAITING, olderThanMs: 0 });
          }),
        obliterate: (queue) => Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.obliterate(queue)),
        'removeOnComplete: true': (queue) => complete(queue, 'a', 't', true),
        'removeOnFail: true': (queue) => fail(queue, 'a', 't', true),
        'a count of completed jobs': (queue) => finishBoth(queue, complete, { count: 1 }),
        'a count of failed jobs': (queue) => finishBoth(queue, fail, { count: 1 }),
        'an age of failed jobs': (queue) =>
          Effect.gen(function* () {
            yield* fail(queue, 'a', 't');
            yield* Effect.sleep('20 millis');
            yield* fail(queue, 'b', 't', { age: 5 });
          }),
        'removeOnFail: true, of a job that stalls': (queue) => sweepLapsed(queue, 'a', 't', 0),
        'removeOnFail: true, of a job that is cancelled': (queue) =>
          Effect.gen(function* () {
            yield* (yield* QueueBackend).cancel(queue, 'a', {});
            yield* release(queue, 'a', 't');
          }),
      };

      function finishBoth(queue: string, finish: typeof complete, retention: Retention) {
        return Effect.andThen(finish(queue, 'a', 't', retention), finish(queue, 'b', 't', retention));
      }

      const removing = { removeOnFail: true };
      for (const [path, remove] of Object.entries(paths)) {
        test(`by ${path}`, (queue) =>
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            yield* backend.add(queue, [withOptions('a', path.includes(', of a job') ? removing : {}), newJob('b')]);
            yield* claimMany(queue, 't0', 2);
            yield* retry(queue, 'a', 't0', NOTE);
            yield* retry(queue, 'b', 't0', NOTE);
            yield* claimMany(queue, 't', 2);
            yield* appendLogs(queue, 'a', 't', ['x', 'y'], 1);
            yield* remove(queue);
            expect(yield* backend.getAttempts(queue, 'a')).toEqual([]);
            expect(yield* readLogs(queue, 'a')).toEqual({ total: 0, dropped: 0, lines: [] });
            // Nor does another job with its id get any of it.
            yield* backend.add(queue, [newJob('a')]);
            expect(yield* backend.getAttempts(queue, 'a')).toEqual([]);
            expect(yield* readLogs(queue, 'a')).toEqual({ total: 0, dropped: 0, lines: [] });
          }));
      }
    });
  });
}

describe('the keys of a history on Redis', () => {
  const layer = RedisBackend.layer().pipe(Layer.provideMerge(BunRedis.layer({ url: REDIS_URL })));
  function test(title: string, body: (queue: string) => Effect.Effect<void, unknown, QueueBackend | Redis.Redis>) {
    it.live(title, () => runTest(layer, body(uniqueQueueName('history'))));
  }
  const keysOf = (queue: string) =>
    Effect.flatMap(Effect.service(Redis.Redis), (redis) =>
      redis.send<ReadonlyArray<string>>('KEYS', `eq:{${queue}}:*`),
    ).pipe(Effect.map((keys) => keys.map((key) => key.slice(`eq:{${queue}}:`.length)).sort()));
  const fieldsOf = (queue: string, key: string) =>
    Effect.flatMap(Effect.service(Redis.Redis), (redis) =>
      redis.send<ReadonlyArray<string>>('HKEYS', `eq:{${queue}}:${key}`),
    ).pipe(Effect.map((fields) => [...fields].sort()));

  test('are not there for jobs that complete the first time', (queue) =>
    Effect.gen(function* () {
      yield* (yield* QueueBackend).add(queue, [newJob('a')]);
      yield* claim(queue, 't');
      yield* complete(queue, 'a', 't');
      expect(yield* keysOf(queue)).toEqual(['completed', 'events', 'job:a', 'marker', 'meta']);
      expect(yield* fieldsOf(queue, 'job:a')).toEqual([
        'data',
        'finishedAt',
        'made',
        'meta',
        'processedAt',
        'result',
        'started',
        'state',
      ]);
      expect(yield* fieldsOf(queue, 'meta')).toEqual(['finishScore', 'sequence']);
    }));

  test('are all deleted, also those of a job on another queue that this one’s end deletes', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const other = `${queue}-other`;
      const parent = { queue: other, job: withOptions('parent', { removeOnFail: true }), children: [] };
      yield* backend.addFlow({ ...parent, children: [{ queue, job: newJob('a'), children: [], onFailure: 'ignore' }] });
      yield* claim(queue, 't1');
      yield* complete(queue, 'a', 't1');
      yield* claim(other, 't2');
      yield* appendLogs(other, 'parent', 't2', ['x']);
      yield* fail(other, 'parent', 't2');
      yield* backend.retryJob(other, 'parent');
      expect(yield* keysOf(other)).toContain('logs:parent');
      yield* backend.remove(other, 'parent');
      const left = yield* keysOf(other);
      expect(left.filter((key) => key.endsWith(':parent'))).toEqual([]);

      yield* backend.addFlow({
        queue: other,
        job: withOptions('grandparent', { removeOnFail: true }),
        children: [{ queue, job: withOptions('b', { removeOnFail: true }), children: [], onFailure: 'fail' }],
      });
      yield* claim(queue, 't3');
      yield* appendLogs(queue, 'b', 't3', ['x']);
      yield* fail(queue, 'b', 't3', true);
      expect((yield* keysOf(other)).filter((key) => key.endsWith(':grandparent'))).toEqual([]);
      expect((yield* keysOf(queue)).filter((key) => key.endsWith(':b'))).toEqual([]);
      yield* backend.obliterate(queue);
      yield* backend.obliterate(other);
      expect([...(yield* keysOf(queue)), ...(yield* keysOf(other))]).toEqual([]);
    }));
});

describe('the rows of a log on Postgres', () => {
  const layer = PostgresBackend.layer().pipe(Layer.provideMerge(POSTGRES_CLIENT));
  function test(
    title: string,
    body: (queue: string) => Effect.Effect<void, unknown, QueueBackend | SqlClient.SqlClient>,
  ) {
    it.live(title, () => runTest(layer, body(uniqueQueueName('history'))));
  }
  const logOf = (queue: string) =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const [row] = yield* sql<{ readonly log_id: bigint | null }>`SELECT log_id FROM eq_job WHERE queue = ${queue}`;
      return String(row?.log_id);
    });
  const rowsOf = (log: string) =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      return (yield* sql`SELECT 1 FROM eq_log WHERE log_id = ${log}::bigint`).length;
    });

  test('are deleted with the job, by remove, retention, clearLogs and obliterate', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const ends: ReadonlyArray<Effect.Effect<unknown, unknown, QueueBackend>> = [
        complete(queue, 'a', 't', true),
        fail(queue, 'a', 't', { count: 0 }),
        Effect.andThen(fail(queue, 'a', 't'), backend.remove(queue, 'a')),
        backend.clearLogs(queue, 'a'),
        backend.obliterate(queue),
      ];
      for (const end of ends) {
        yield* backend.obliterate(queue);
        yield* backend.add(queue, [newJob('a')]);
        yield* claim(queue, 't');
        yield* appendLogs(queue, 'a', 't', numbers(1, 5), 3);
        const log = yield* logOf(queue);
        expect(yield* rowsOf(log)).toBe(3);
        yield* end;
        expect(yield* rowsOf(log)).toBe(0);
      }
    }));

  // Regression: deleting the lines in the statement that deleted the jobs missed those written while it waited for a job.
  test('are deleted by an obliterate that waits for a job that logs', (queue) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const sql = yield* SqlClient.SqlClient;
      yield* backend.add(queue, [newJob('a')]);
      yield* claim(queue, 't');
      yield* appendLogs(queue, 'a', 't', ['1']);
      const log = yield* logOf(queue);
      const hasWritten = yield* Deferred.make<void>();
      const writing = sql.withTransaction(
        appendLogs(queue, 'a', 't', ['2']).pipe(
          Effect.andThen(Deferred.succeed(hasWritten, undefined)),
          Effect.andThen(
            eventually(
              sql`SELECT 1 FROM pg_locks WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid))`,
              (blocked) => blocked.length > 0,
            ),
          ),
        ),
      );
      const obliterating = Effect.andThen(Deferred.await(hasWritten), backend.obliterate(queue));
      yield* Effect.all([writing, obliterating], { concurrency: 'unbounded' });
      expect(yield* rowsOf(log)).toBe(0);
    }));

  test('are not there for a job that does not log, and neither are attempts for one that completes', (queue) =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* (yield* QueueBackend).add(queue, [newJob('a')]);
      yield* claim(queue, 't', LOCK_MS);
      yield* complete(queue, 'a', 't');
      const [row] = yield* sql`SELECT attempts, log_id, log_count FROM eq_job WHERE queue = ${queue}`;
      expect(row).toEqual({ attempts: null, log_id: null, log_count: null });
    }));
});
