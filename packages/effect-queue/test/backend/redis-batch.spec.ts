import { describe, expect, it } from '@effect/vitest';
import { Cause, Effect, Exit, Fiber, Option, Schema } from 'effect';
import type { Scope } from 'effect';
import { Redis } from 'effect/persistence';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { NewJob } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { Retention } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { eventually, FAST } from '../support/job-test.util.ts';
import { probedBackend, REDIS_CLIENTS } from '../support/redis.util.ts';
import type { Probe } from '../support/redis.util.ts';

const LOCK_MS = 30_000;

function newJob(id: string): NewJob {
  return {
    id,
    data: JSON.stringify({ id }),
    options: { attempts: 3, backoff: { type: 'fixed', delay: 0 }, removeOnComplete: false, removeOnFail: false },
    priority: 0,
    delayMs: 0,
  };
}

for (const [clientName, makeClient] of Object.entries(REDIS_CLIENTS)) {
  describe(`redis backend batches over ${clientName}`, () => {
    function test(
      title: string,
      body: (queue: string, probe: Probe) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
    ) {
      it.live(title, () => {
        const probe: Probe = { scripts: 0, before: Effect.void };
        return runTest(probedBackend(makeClient(), probe), body(uniqueQueueName('redis-batch'), probe));
      });
    }

    /** Adds `count` jobs and claims them all with one token. */
    const claimed = (queue: string, count: number) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.add(
          queue,
          Array.from({ length: count }, (_, i) => newJob(`job-${i}`)),
        );
        const result = yield* backend.claim(queue, { token: 'worker', lockMs: LOCK_MS, count });
        return result._tag === 'Claimed' ? result.jobs.map((job) => job.id) : [];
      });

    const complete = (queue: string, id: string, token = 'worker') =>
      Effect.flatMap(Effect.service(QueueBackend), (backend) =>
        backend.complete(queue, { id, token, result: '"ok"', retention: false }),
      );

    test('sends a settlement that stops claims with the claim, also when it says how the run went', (queue, probe) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const [first = '', ...rest] = yield* claimed(queue, 250);
        yield* backend.add(queue, [newJob('next')]);
        // Holds up the first of the three scripts, as a slow connection of the pool does.
        const start = probe.scripts;
        probe.before = Effect.suspend(() => (probe.scripts === start + 1 ? Effect.sleep('100 millis') : Effect.void));
        const stop = backend.retry(queue, {
          id: first,
          token: 'worker',
          delayMs: 0,
          reason: 'slow down',
          isAttempt: false,
          rateLimitMs: 60_000,
          note: { worker: 'w', error: { message: 'slow down' } },
        });
        const settling = yield* Effect.forkChild(
          Effect.all([stop, ...rest.map((id) => complete(queue, id))], { concurrency: 'unbounded' }),
          { startImmediately: true },
        );
        const claim = yield* backend.claim(queue, { token: 'next', lockMs: LOCK_MS });
        yield* Fiber.join(settling);
        expect(claim._tag).toBe('RateLimited');
      }));

    test('settles jobs that finish together in one script', (queue, probe) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const ids = yield* claimed(queue, 10);
        probe.scripts = 0;
        yield* Effect.forEach(ids, (id) => complete(queue, id), { concurrency: 'unbounded' });
        expect(probe.scripts).toBe(1);
        expect((yield* backend.getCounts(queue)).completed).toBe(10);
        // In the order they were settled.
        const finished = yield* backend.getJobs(queue, JobState.COMPLETED, { offset: 0, limit: 10 });
        expect(finished.map((job) => job.id)).toEqual(ids.toReversed());
      }));

    test('counts the jobs to keep as if each had failed alone, also when one frees a key that a dispatch waits for', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const deduplication = { id: 'key', mode: 'keep-last' } as const;
        yield* backend.add(queue, [newJob('first'), { ...newJob('second'), deduplication }]);
        yield* backend.claim(queue, { token: 'worker', lockMs: LOCK_MS, count: 2 });
        yield* backend.add(queue, [{ ...newJob('next'), deduplication }]);
        const fail = (id: string, count: number) =>
          backend.fail(queue, { id, token: 'worker', reason: 'no', retention: { count } });
        yield* Effect.all([fail('first', 1), fail('second', 2)], { concurrency: 'unbounded' });
        expect(yield* backend.getCounts(queue)).toMatchObject({ failed: 2, waiting: 1 });
      }));

    test('splits a batch whose results are large, so that no store has to take them all in one call', (queue, probe) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const ids = yield* claimed(queue, 5);
        const result = JSON.stringify('x'.repeat(400_000));
        probe.scripts = 0;
        yield* Effect.forEach(ids, (id) => backend.complete(queue, { id, token: 'worker', result, retention: false }), {
          concurrency: 'unbounded',
        });
        expect(probe.scripts).toBe(3);
        expect((yield* backend.getCounts(queue)).completed).toBe(5);
      }));

    test('splits a batch over several scripts when it is big', (queue, probe) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const ids = yield* claimed(queue, 250);
        probe.scripts = 0;
        yield* Effect.forEach(ids, (id) => complete(queue, id), { concurrency: 'unbounded' });
        expect(probe.scripts).toBe(3);
        expect((yield* backend.getCounts(queue)).completed).toBe(250);
      }));

    test('sends what stops the queue together with the claim, also when a script before it is late', (queue, probe) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const [first = '', ...rest] = yield* claimed(queue, 350);
        yield* backend.add(queue, [newJob('next')]);
        probe.scripts = 0;
        probe.before = Effect.suspend(() => (probe.scripts < 4 ? Effect.sleep('200 millis') : Effect.void));
        const release = { id: first, token: 'worker', delayMs: 0, reason: undefined, isAttempt: false };
        const settled = yield* Effect.all(
          [backend.retry(queue, { ...release, rateLimitMs: 60_000 }), ...rest.map((id) => complete(queue, id))],
          { concurrency: 'unbounded', discard: true },
        ).pipe(Effect.forkScoped({ startImmediately: true }));
        const next = yield* backend.claim(queue, { token: 'next', lockMs: LOCK_MS });
        yield* Fiber.join(settled);
        expect(probe.scripts).toBe(4);
        expect(next).toMatchObject({ _tag: 'RateLimited', isQueueWide: true });
      }));

    test('takes the settlements that wait along with a claim, which sees what they left behind', (queue, probe) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const [id = ''] = yield* claimed(queue, 1);
        probe.scripts = 0;
        const retry = yield* backend
          .retry(queue, { id, token: 'worker', delayMs: 0, reason: undefined, isAttempt: true })
          .pipe(Effect.forkScoped({ startImmediately: true }));
        const next = yield* backend.claim(queue, { token: 'next', lockMs: LOCK_MS });
        yield* Fiber.join(retry);
        expect(probe.scripts).toBe(1);
        expect(next._tag === 'Claimed' && next.jobs.map((job) => [job.id, job.attemptsMade])).toEqual([[id, 1]]);
      }));

    test('refuses only the settlements whose lock was lost', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const ids = yield* claimed(queue, 3);
        const exits = yield* Effect.forEach(
          ids,
          (id, i) => Effect.exit(complete(queue, id, i === 1 ? 'somebody-else' : 'worker')),
          { concurrency: 'unbounded' },
        );
        expect(exits.map(Exit.isSuccess)).toEqual([true, false, true]);
        expect(yield* Effect.flip(complete(queue, ids[1] ?? '', 'somebody-else'))).toMatchObject({
          _tag: 'LockLostError',
          jobId: ids[1],
        });
        expect(Option.getOrThrow(yield* backend.getJob(queue, ids[1] ?? '')).state).toBe(JobState.ACTIVE);
      }));

    test('keeps the same finished jobs as settling them one by one', (queue, probe) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const policies: ReadonlyArray<Retention> = [
          false,
          false,
          true,
          { count: 0 },
          { count: 1 },
          { count: 2 },
          { age: 60_000 },
          { age: 60_000, count: 1 },
        ];
        type Settlement = { readonly retention: Retention; readonly isFailure: boolean };
        const pick = () => policies[Math.floor(Math.random() * policies.length)] ?? false;
        const cases: ReadonlyArray<ReadonlyArray<Settlement>> = [
          // The second job says nothing of a limit, so it must not fall under the first one's.
          [{ count: 1 }, false].map((retention) => ({ retention, isFailure: false })),
          [{ count: 1 }, { count: 2 }, false].map((retention) => ({ retention, isFailure: true })),
          ...Array.from({ length: 25 }, () =>
            Array.from({ length: 6 }, () => ({ retention: pick(), isFailure: Math.random() < 0.3 })),
          ),
        ];
        for (const [index, settlements] of cases.entries()) {
          const settleIn = (name: string, concurrency: 1 | 'unbounded') =>
            Effect.gen(function* () {
              const ids = yield* claimed(name, settlements.length + 2);
              yield* complete(name, ids.at(-1) ?? '');
              yield* backend.fail(name, { id: ids.at(-2) ?? '', token: 'worker', reason: 'boom', retention: false });
              probe.scripts = 0;
              yield* Effect.forEach(
                settlements,
                ({ isFailure, retention }, i) => {
                  const lock = { id: `job-${i}`, token: 'worker', retention };
                  return isFailure
                    ? backend.fail(name, { ...lock, reason: 'boom' })
                    : backend.complete(name, { ...lock, result: '"ok"' });
                },
                { concurrency },
              );
              expect(probe.scripts).toBe(concurrency === 1 ? settlements.length : 1);
              return yield* Effect.forEach([JobState.COMPLETED, JobState.FAILED], (state) =>
                Effect.map(backend.getJobs(name, state, { offset: 0, limit: 100 }), (jobs) =>
                  jobs.map((job) => job.id),
                ),
              );
            });
          const oneByOne = yield* settleIn(`${queue}-${index}-one`, 1);
          const atOnce = yield* settleIn(`${queue}-${index}-all`, 'unbounded');
          expect({ settlements, left: atOnce }).toEqual({ settlements, left: oneByOne });
          yield* Effect.forEach(['one', 'all'], (kind) => backend.obliterate(`${queue}-${index}-${kind}`));
        }
      }));

    test('adds what keep-last set aside under the id of a job that the same batch trims', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const deduplication = { id: 'key', mode: 'keep-last' } as const;
        yield* backend.add(queue, [newJob('trimmed'), { ...newJob('holder'), deduplication }]);
        yield* backend.claim(queue, { token: 'worker', lockMs: LOCK_MS, count: 2 });
        // Set aside while its id is free, and the job that then takes the id is finished in the batch.
        yield* backend.add(queue, [{ ...newJob('next'), deduplication }]);
        yield* backend.add(queue, [newJob('next')]);
        yield* backend.claim(queue, { token: 'worker', lockMs: LOCK_MS });
        const settle = (id: string, retention: Retention) =>
          backend.complete(queue, { id, token: 'worker', result: '"ok"', retention });
        yield* Effect.all([settle('next', false), settle('trimmed', { count: 1 }), settle('holder', false)], {
          concurrency: 'unbounded',
        });
        expect(Option.getOrThrow(yield* backend.getJob(queue, 'next')).state).toBe(JobState.WAITING);
        expect(yield* backend.getDeduplicationJob(queue, 'key')).toBe('next');
      }));

    test('fails every settlement and the claim when their script fails', (queue, probe) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const ids = yield* claimed(queue, 2);
        probe.before = Effect.fail(new Redis.RedisError({ cause: new Error('connection lost') }));
        const settling = yield* Effect.forEach(ids, (id) => Effect.flip(complete(queue, id)), {
          concurrency: 'unbounded',
        }).pipe(Effect.forkScoped({ startImmediately: true }));
        const claim = yield* Effect.flip(backend.claim(queue, { token: 'next', lockMs: LOCK_MS }));
        expect(claim.message).toBe('Redis backend failed to claim jobs');
        expect(
          (yield* Fiber.join(settling)).map((error) => error._tag === 'QueueBackendError' && error.message),
        ).toEqual(['Redis backend failed to complete a job', 'Redis backend failed to complete a job']);
        // The batch is gone, so they can be tried again.
        probe.before = Effect.void;
        yield* Effect.forEach(ids, (id) => complete(queue, id), { concurrency: 'unbounded' });
        expect((yield* backend.getCounts(queue)).completed).toBe(2);
      }));

    test('answers every settlement when their script dies', (queue, probe) =>
      Effect.gen(function* () {
        const ids = yield* claimed(queue, 2);
        probe.before = Effect.die(new Error('a bug in the client'));
        const exits = yield* Effect.forEach(ids, (id) => Effect.exit(complete(queue, id)), {
          concurrency: 'unbounded',
        }).pipe(Effect.timeout('2 seconds'));
        expect(exits.map((exit) => Exit.isFailure(exit) && Cause.hasDies(exit.cause))).toEqual([true, true]);
      }));

    test('settles what a claim took along even when that claim is given up', (queue, probe) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const [id = ''] = yield* claimed(queue, 1);
        let isSending = false;
        probe.before = Effect.suspend(() => {
          isSending = true;
          return Effect.sleep('200 millis');
        });
        const settling = yield* complete(queue, id).pipe(Effect.forkScoped({ startImmediately: true }));
        const claim = yield* backend
          .claim(queue, { token: 'next', lockMs: LOCK_MS })
          .pipe(Effect.forkScoped({ startImmediately: true }));
        yield* eventually(
          Effect.sync(() => isSending),
          (sending) => sending,
        );
        claim.interruptUnsafe();
        yield* Fiber.join(settling);
        expect(Option.getOrThrow(yield* backend.getJob(queue, id)).state).toBe(JobState.COMPLETED);
      }));

    test('adds the jobs of calls made at the same moment in one script, in the order of the calls', (queue, probe) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.add(queue, [newJob('there-before')]);
        probe.scripts = 0;
        const calls = [['a'], ['b', 'c'], ['there-before'], [], ['d']];
        const results = yield* Effect.forEach(calls, (ids) => backend.add(queue, ids.map(newJob)), {
          concurrency: 'unbounded',
        });
        expect(probe.scripts).toBe(1);
        expect(results).toEqual(calls.map((ids) => ids.map((id) => ({ id, isDuplicate: id === 'there-before' }))));
        const waiting = yield* backend.getJobs(queue, JobState.WAITING, { offset: 0, limit: 10 });
        expect(waiting.map((job) => job.id)).toEqual(['there-before', 'a', 'b', 'c', 'd']);
      }));

    test('adds many jobs of single calls in several scripts, and a big call by itself after those before it', (queue, probe) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const ids = (name: string, count: number) => Array.from({ length: count }, (_, i) => `${name}-${i}`);
        // On a cluster, the first jobs of a queue wait until its name is in the list of queues.
        yield* backend.add(queue, [newJob('there-before')]);
        probe.scripts = 0;
        const calls = [...ids('single', 250).map((id) => [id]), ids('big', 300), ['last']];
        yield* Effect.forEach(calls, (call) => backend.add(queue, call.map(newJob)), { concurrency: 'unbounded' });
        expect(probe.scripts).toBe(5);
        const waiting = yield* backend.getJobs(queue, JobState.WAITING, { offset: 0, limit: 1_000 });
        expect(waiting.map((job) => job.id)).toEqual(['there-before', ...calls.flat()]);
      }));

    test('adds large jobs in several scripts, so that no store has to take them all in one call', (queue, probe) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const large = Array.from({ length: 5 }, (_, i) => ({
          ...newJob(`large-${i}`),
          data: `"${'x'.repeat(400_000)}"`,
        }));
        yield* Effect.forEach(large, (job) => backend.add(queue, [job]), { concurrency: 'unbounded' });
        expect(probe.scripts).toBe(3);
        expect((yield* backend.getCounts(queue)).waiting).toBe(5);
      }));

    test('fails every call whose script fails, and adds what comes after', (queue, probe) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const addAll = Effect.forEach(['a', 'b'], (id) => Effect.exit(backend.add(queue, [newJob(id)])), {
          concurrency: 'unbounded',
        }).pipe(Effect.timeout('2 seconds'));
        probe.before = Effect.fail(new Redis.RedisError({ cause: new Error('connection lost') }));
        expect((yield* addAll).map((exit) => String(Exit.isFailure(exit) && Cause.squash(exit.cause)))).toEqual(
          Array.from({ length: 2 }, () => 'QueueBackendError: Redis backend failed to add jobs'),
        );
        probe.before = Effect.die(new Error('a bug in the client'));
        expect((yield* addAll).map((exit) => Exit.isFailure(exit) && Cause.hasDies(exit.cause))).toEqual([true, true]);
        probe.before = Effect.void;
        expect((yield* addAll).map(Exit.isSuccess)).toEqual([true, true]);
      }));

    test('does not add for a call that is interrupted before it was sent', (queue, probe) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const [first, second] = yield* Effect.forEach(['a', 'b'], (id) =>
          backend.add(queue, [newJob(id)]).pipe(Effect.forkScoped({ startImmediately: true })),
        );
        first?.interruptUnsafe();
        yield* second === undefined ? Effect.void : Fiber.join(second);
        expect(probe.scripts).toBe(1);
        const waiting = yield* backend.getJobs(queue, JobState.WAITING, { offset: 0, limit: 10 });
        expect(waiting.map((job) => job.id)).toEqual(['b']);
      }));

    test('runs one script per job for a worker with one slot', (name, probe) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const queue = JobQueue.define({ name, payload: Schema.Number });
        yield* queue.dispatchMany(Array.from({ length: 50 }, (_, payload) => ({ payload })));
        probe.scripts = 0;
        yield* JobWorker.run(queue, () => Effect.void, { ...FAST, stalledInterval: '30 seconds' }).pipe(
          Effect.forkScoped,
        );
        const isDone = Effect.map(backend.getCounts(name), (counts) => counts.completed === 50);
        yield* eventually(isDone, (done) => done);
        // Besides one per job: the first claim, the sweep, the counts and a few claims that find nothing.
        expect(probe.scripts).toBeLessThan(75);
      }));
  });
}
