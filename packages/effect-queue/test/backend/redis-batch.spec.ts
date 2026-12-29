import { describe, expect, it } from '@effect/vitest';
import { Cause, Effect, Exit, Fiber, Layer, Option, Schema } from 'effect';
import type { Scope } from 'effect';
import { Redis } from 'effect/persistence';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { NewJob } from '../../src/backend/queue-backend.service.ts';
import * as RedisBackend from '../../src/backend/redis.backend.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { eventually, FAST } from '../support/job-test.util.ts';
import { REDIS_CLIENTS } from '../support/redis.util.ts';

const LOCK_MS = 30_000;

/** Counts the scripts a backend runs, and can hold one up or fail it. */
type Probe = {
  scripts: number;
  before: Effect.Effect<void, Redis.RedisError>;
};

function newJob(id: string): NewJob {
  return {
    id,
    data: JSON.stringify({ id }),
    options: { attempts: 3, backoff: { type: 'fixed', delay: 0 }, removeOnComplete: false, removeOnFail: false },
    priority: 0,
    delayMs: 0,
  };
}

function probedBackend(client: Layer.Layer<Redis.Redis, unknown>, probe: Probe) {
  const probed = Layer.effect(
    Redis.Redis,
    Effect.map(Effect.service(Redis.Redis), (redis) => ({
      ...redis,
      eval: ((script: Parameters<typeof redis.eval>[0]) => {
        const run = redis.eval(script);
        return (...args: Parameters<typeof run>) =>
          Effect.suspend(() => {
            probe.scripts++;
            return Effect.andThen(probe.before, run(...args));
          });
      }) as typeof redis.eval,
    })),
  );
  return RedisBackend.layer().pipe(Layer.provide(probed), Layer.provide(client));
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

    test('splits a batch over several scripts when it is big', (queue, probe) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const ids = yield* claimed(queue, 250);
        probe.scripts = 0;
        yield* Effect.forEach(ids, (id) => complete(queue, id), { concurrency: 'unbounded' });
        expect(probe.scripts).toBe(3);
        expect((yield* backend.getCounts(queue)).completed).toBe(250);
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
