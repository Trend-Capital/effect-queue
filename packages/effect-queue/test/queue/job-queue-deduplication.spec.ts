import { describe, expect, it } from '@effect/vitest';
import { Effect, Option, Schema } from 'effect';
import type { Scope } from 'effect';
import { TestClock } from 'effect/testing';
import { JobState, JobType, JobWorker, MemoryBackend, QueueBackend, QueueEventType } from '../../src/index.ts';
import type { Deduplication, DispatchOptions } from '../../src/index.ts';
import { InvalidJobOptionsError } from '../../src/queue/invalid-job-options.error.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, awaitState, eventually, FAST } from '../support/job-test.util.ts';
import { collectEvents } from '../support/worker-test.util.ts';

const LOCK_MS = 5_000;
const HOLDING: ReadonlyArray<Deduplication> = [
  { id: 'key' },
  { id: 'key', mode: 'throttle', ttl: '1 minute' },
  { id: 'key', mode: 'debounce' },
  { id: 'key', mode: 'keep-last' },
];

function makeQueue() {
  return JobQueue.define({
    name: uniqueQueueName('dedup'),
    payload: Schema.String,
    result: Schema.String,
    defaults: { attempts: 1, removeOnComplete: false, removeOnFail: false },
  });
}

type TextQueue = ReturnType<typeof makeQueue>;

/** Claims the next job, checks what it carries, and returns its id. */
function start(queue: TextQueue, payload: string) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    const result = yield* backend.claim(queue.name, { token: 't', lockMs: LOCK_MS });
    if (result._tag !== 'Claimed') {
      throw new Error(`Expected a job with ${payload}, got ${result._tag}`);
    }
    expect(yield* queue.decodePayload(result.jobs[0].data)).toBe(payload);
    return result.jobs[0].id;
  });
}

function complete(queue: TextQueue, id: string, retention = false) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) =>
    backend.complete(queue.name, { id, token: 't', result: '"done"', retention }),
  );
}

function fail(queue: TextQueue, id: string, retention = false) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) =>
    backend.fail(queue.name, { id, token: 't', reason: 'boom', retention }),
  );
}

function retry(queue: TextQueue, id: string, delayMs = 0) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) =>
    backend.retry(queue.name, { id, token: 't', delayMs, reason: 'again', isAttempt: true }),
  );
}

function payloads(queue: TextQueue, state: JobState) {
  return Effect.map(queue.getJobs(state), ({ jobs }) => jobs.map((job) => job.payload));
}

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`deduplication on ${backendName}`, () => {
    function test(
      title: string,
      body: (queue: TextQueue) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
      timeout = 15_000,
    ) {
      it.live(
        title,
        () =>
          runTest(
            backendLayer,
            Effect.suspend(() => body(makeQueue())),
          ),
        timeout,
      );
    }

    describe('every mode', () => {
      for (const deduplication of HOLDING) {
        const mode = deduplication.mode ?? 'until-finished';

        test(`${mode}: adds one job for dispatches that share a key, and says which`, (queue) =>
          Effect.gen(function* () {
            const first = yield* queue.dispatch('one', { deduplication });
            expect(first.isDuplicate).toBe(false);
            expect(yield* queue.dispatch('two', { deduplication })).toEqual({ id: first.id, isDuplicate: true });
            expect((yield* queue.getCounts()).waiting).toBe(1);
            expect(Option.getOrThrow(yield* queue.getJob(first.id)).deduplicationId).toBe('key');
            expect(yield* queue.getDeduplicationJob('key')).toEqual(Option.some(first.id));
          }));

        test(`${mode}: keeps other keys, jobs without one and other queues apart`, (queue) =>
          Effect.gen(function* () {
            const other = makeQueue();
            yield* queue.dispatch('one', { deduplication });
            expect((yield* queue.dispatch('two', { deduplication: { ...deduplication, id: 'KEY' } })).isDuplicate).toBe(
              false,
            );
            expect((yield* queue.dispatch('three')).isDuplicate).toBe(false);
            expect((yield* other.dispatch('four', { deduplication })).isDuplicate).toBe(false);
            expect((yield* queue.getCounts()).waiting).toBe(3);
          }));

        test(`${mode}: applies within one bulk dispatch, in order`, (queue) =>
          Effect.gen(function* () {
            const other: Deduplication = { ...deduplication, id: 'another' };
            const results = yield* queue.dispatchMany([
              { payload: 'a1', options: { deduplication } },
              { payload: 'plain' },
              { payload: 'b1', options: { deduplication: other } },
              { payload: 'a2', options: { deduplication } },
              { payload: 'b2', options: { deduplication: other } },
            ]);
            expect(results.map((result) => result.isDuplicate)).toEqual([false, false, false, true, true]);
            expect(results[3]?.id).toBe(results[0]?.id);
            expect(results[4]?.id).toBe(results[2]?.id);
            const isReplacing = mode === 'debounce' || mode === 'keep-last';
            expect(yield* payloads(queue, JobState.WAITING)).toEqual(
              isReplacing ? ['a2', 'plain', 'b2'] : ['a1', 'plain', 'b1'],
            );
          }));

        test(`${mode}: adds one job when many processes dispatch at once`, (queue) =>
          Effect.gen(function* () {
            const results = yield* Effect.forEach(
              Array.from({ length: 40 }, (_, i) => i),
              (i) => queue.dispatch(`p${i}`, { deduplication }),
              { concurrency: 'unbounded' },
            );
            expect(results.filter((result) => !result.isDuplicate)).toHaveLength(1);
            expect(new Set(results.map((result) => result.id)).size).toBe(1);
            expect((yield* queue.getCounts()).waiting).toBe(1);
          }));

        test(`${mode}: frees the key when its job is removed`, (queue) =>
          Effect.gen(function* () {
            const { id } = yield* queue.dispatch('one', { deduplication });
            expect(yield* queue.remove(id)).toBe('removed');
            expect(yield* queue.getDeduplicationJob('key')).toEqual(Option.none());
            expect((yield* queue.dispatch('two', { deduplication })).isDuplicate).toBe(false);
          }));

        test(`${mode}: frees the key on request`, (queue) =>
          Effect.gen(function* () {
            expect(yield* queue.releaseDeduplication('key')).toBe(false);
            yield* queue.dispatch('one', { deduplication });
            expect(yield* queue.releaseDeduplication('key')).toBe(true);
            expect(yield* queue.releaseDeduplication('key')).toBe(false);
            expect((yield* queue.dispatch('two', { deduplication })).isDuplicate).toBe(false);
            expect(yield* payloads(queue, JobState.WAITING)).toEqual(['one', 'two']);
          }));

        test(`${mode}: leaves the key alone when the job id already exists`, (queue) =>
          Effect.gen(function* () {
            yield* queue.dispatch('one', { jobId: 'fixed' });
            const again = yield* queue.dispatch('two', { jobId: 'fixed', deduplication });
            expect(again).toEqual({ id: 'fixed', isDuplicate: true });
            expect(yield* queue.getDeduplicationJob('key')).toEqual(Option.none());
            expect(yield* payloads(queue, JobState.WAITING)).toEqual(['one']);
          }));

        test(`${mode}: is gone after obliterate`, (queue) =>
          Effect.gen(function* () {
            yield* queue.dispatch('one', { deduplication });
            yield* queue.obliterate();
            expect(yield* queue.getDeduplicationJob('key')).toEqual(Option.none());
            expect((yield* queue.dispatch('two', { deduplication })).isDuplicate).toBe(false);
          }));
      }

      test('emits an event naming the job that stands for the dispatch, and the key', (queue) =>
        Effect.gen(function* () {
          const events = yield* collectEvents(queue);
          const { id } = yield* queue.dispatch('one', { deduplication: { id: 'key' } });
          yield* queue.dispatch('two', { deduplication: { id: 'key' } });
          yield* eventually(Effect.succeed(events), ({ length }) => length >= 2);
          expect(events.map((event) => [event.type, event.jobId, event.detail])).toEqual([
            [QueueEventType.ADDED, id, undefined],
            [QueueEventType.DEDUPLICATED, id, 'key'],
          ]);
        }));
    });

    describe('until-finished', () => {
      const deduplication = { id: 'key' } as const;

      test('holds the key through the run and between attempts, and frees it on completion', (queue) =>
        Effect.gen(function* () {
          const { id } = yield* queue.dispatch('one', { deduplication });
          expect(yield* start(queue, 'one')).toBe(id);
          expect(yield* queue.dispatch('two', { deduplication })).toEqual({ id, isDuplicate: true });
          yield* retry(queue, id, 1);
          expect(yield* queue.dispatch('three', { deduplication })).toEqual({ id, isDuplicate: true });
          yield* Effect.sleep('20 millis');
          yield* start(queue, 'one');
          yield* complete(queue, id);
          const next = yield* queue.dispatch('four', { deduplication });
          expect(next.isDuplicate).toBe(false);
          expect(yield* payloads(queue, JobState.WAITING)).toEqual(['four']);
        }));

      test('frees the key when the job fails for good, also if its retention deletes it', (queue) =>
        Effect.gen(function* () {
          const { id } = yield* queue.dispatch('one', { deduplication });
          yield* start(queue, 'one');
          yield* fail(queue, id, true);
          expect(yield* queue.getJob(id)).toEqual(Option.none());
          expect((yield* queue.dispatch('two', { deduplication })).isDuplicate).toBe(false);
        }));

      test('frees the key when the stalled sweep fails the job', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const { id } = yield* queue.dispatch('one', { deduplication });
          yield* backend.claim(queue.name, { token: 't', lockMs: 20 });
          yield* Effect.sleep('60 millis');
          const swept = yield* backend.recoverStalled(queue.name, { maxStalledCount: 0, intervalMs: 1 });
          expect(swept.failed).toEqual([id]);
          expect((yield* queue.dispatch('two', { deduplication })).isDuplicate).toBe(false);
        }));

      test('does not take the key back when the failed job is retried on request', (queue) =>
        Effect.gen(function* () {
          const { id } = yield* queue.dispatch('one', { deduplication });
          yield* start(queue, 'one');
          yield* fail(queue, id);
          const second = yield* queue.dispatch('two', { deduplication });
          expect(yield* queue.retryJob(id)).toBe('retried');
          expect(yield* queue.getDeduplicationJob('key')).toEqual(Option.some(second.id));
          // The first job finishing again must not free the key of the second.
          yield* start(queue, 'one');
          yield* complete(queue, id);
          expect(yield* queue.getDeduplicationJob('key')).toEqual(Option.some(second.id));
        }));
    });

    describe('throttle', () => {
      test('drops dispatches for the ttl, even once the job has finished and is deleted', (queue) =>
        Effect.gen(function* () {
          const options: DispatchOptions = { deduplication: { id: 'key', mode: 'throttle', ttl: '400 millis' } };
          const { id } = yield* queue.dispatch('one', options);
          yield* start(queue, 'one');
          yield* complete(queue, id, true);
          expect(yield* queue.dispatch('two', options)).toEqual({ id, isDuplicate: true });
          yield* Effect.sleep('450 millis');
          expect(yield* queue.getDeduplicationJob('key')).toEqual(Option.none());
          expect((yield* queue.dispatch('three', options)).isDuplicate).toBe(false);
          expect(yield* payloads(queue, JobState.WAITING)).toEqual(['three']);
        }));

      test('adds another job once the ttl is over, even if the first has not finished', (queue) =>
        Effect.gen(function* () {
          const options: DispatchOptions = { deduplication: { id: 'key', mode: 'throttle', ttl: '300 millis' } };
          const first = yield* queue.dispatch('one', options);
          yield* Effect.sleep('350 millis');
          const second = yield* queue.dispatch('two', options);
          expect(second.isDuplicate).toBe(false);
          // The first job no longer holds the key, so removing it leaves the key with the second.
          expect(yield* queue.remove(first.id)).toBe('removed');
          expect((yield* queue.dispatch('three', options)).id).toBe(second.id);
        }));

      test('starts the ttl again with extend, and only with it', (queue) =>
        Effect.gen(function* () {
          const throttle = { mode: 'throttle', ttl: '600 millis' } as const;
          const fixed: DispatchOptions = { deduplication: { ...throttle, id: 'fixed' } };
          const extended: DispatchOptions = { deduplication: { ...throttle, id: 'extended', extend: true } };
          yield* queue.dispatchMany([
            { payload: 'one', options: fixed },
            { payload: 'one', options: extended },
          ]);
          yield* Effect.sleep('400 millis');
          expect((yield* queue.dispatch('two', fixed)).isDuplicate).toBe(true);
          expect((yield* queue.dispatch('two', extended)).isDuplicate).toBe(true);
          yield* Effect.sleep('400 millis');
          expect((yield* queue.dispatch('three', fixed)).isDuplicate).toBe(false);
          expect((yield* queue.dispatch('three', extended)).isDuplicate).toBe(true);
        }));
    });

    describe('debounce', () => {
      const deduplication = { id: 'key', mode: 'debounce' } as const;

      test('keeps the last payload and options, and starts the delay again', (queue) =>
        Effect.gen(function* () {
          const { id } = yield* queue.dispatch('one', { deduplication, delay: '500 millis' });
          const before = Option.getOrThrow(yield* queue.getJob(id));
          yield* Effect.sleep('200 millis');
          yield* queue.dispatch('two', { deduplication, delay: '500 millis', priority: 7, attempts: 9 });
          const job = Option.getOrThrow(yield* queue.getJob(id));
          expect(job).toMatchObject({
            payload: 'two',
            state: JobState.DELAYED,
            priority: 7,
            createdAt: before.createdAt,
          });
          expect(job.options.attempts).toBe(9);
          expect((job.processAt ?? 0) - (before.processAt ?? 0)).toBeGreaterThanOrEqual(190);
          expect(yield* queue.getCounts()).toMatchObject({ waiting: 0, delayed: 1 });
        }));

      test('makes a delayed job ready when the last dispatch has no delay, and the other way round', (queue) =>
        Effect.gen(function* () {
          const { id } = yield* queue.dispatch('one', { deduplication, delay: '1 minute' });
          yield* queue.dispatch('two', { deduplication });
          expect(yield* queue.getCounts()).toMatchObject({ waiting: 1, delayed: 0 });
          expect(Option.getOrThrow(yield* queue.getJob(id)).processAt).toBeUndefined();
          yield* queue.dispatch('three', { deduplication, delay: '1 minute' });
          expect(yield* queue.getCounts()).toMatchObject({ waiting: 0, delayed: 1 });
          yield* queue.dispatch('four', { deduplication });
          expect(yield* start(queue, 'four')).toBe(id);
        }));

      test('keeps the place in line of a waiting job', (queue) =>
        Effect.gen(function* () {
          yield* queue.dispatch('first', { deduplication });
          yield* queue.dispatch('behind');
          yield* queue.dispatch('first, again', { deduplication });
          expect(yield* payloads(queue, JobState.WAITING)).toEqual(['first, again', 'behind']);
        }));

      test('adds another job once the first has started', (queue) =>
        Effect.gen(function* () {
          const { id } = yield* queue.dispatch('one', { deduplication });
          yield* start(queue, 'one');
          expect(yield* queue.getDeduplicationJob('key')).toEqual(Option.none());
          const second = yield* queue.dispatch('two', { deduplication });
          expect(second.isDuplicate).toBe(false);
          // Back in line for a retry, the first job is not a target for later dispatches.
          yield* retry(queue, id);
          expect(yield* queue.dispatch('three', { deduplication })).toEqual({ id: second.id, isDuplicate: true });
          yield* start(queue, 'one');
          yield* complete(queue, id);
          expect(yield* queue.getDeduplicationJob('key')).toEqual(Option.some(second.id));
        }));
    });

    describe('keep-last', () => {
      const deduplication = { id: 'key', mode: 'keep-last' } as const;

      test('adds the last dispatch made during a run once the run finishes', (queue) =>
        Effect.gen(function* () {
          const { id } = yield* queue.dispatch('one', { deduplication });
          yield* start(queue, 'one');
          const second = yield* queue.dispatch('two', { deduplication, priority: 3 });
          expect(second.isDuplicate).toBe(false);
          expect(second.id).not.toBe(id);
          expect(yield* queue.dispatch('three', { deduplication, priority: 4 })).toEqual({
            id: second.id,
            isDuplicate: true,
          });
          expect(yield* queue.getCounts()).toMatchObject({ waiting: 0, active: 1 });
          yield* complete(queue, id);
          const next = Option.getOrThrow(yield* queue.getJob(second.id));
          expect(next).toMatchObject({
            payload: 'three',
            priority: 4,
            state: JobState.WAITING,
            deduplicationId: 'key',
          });
          expect(yield* queue.getDeduplicationJob('key')).toEqual(Option.some(second.id));

          // The key goes on: during the next run a dispatch is kept again, and after it nothing is left.
          yield* start(queue, 'three');
          const third = yield* queue.dispatch('four', { deduplication });
          yield* fail(queue, second.id, true);
          expect(yield* start(queue, 'four')).toBe(third.id);
          yield* complete(queue, third.id);
          expect(yield* queue.getDeduplicationJob('key')).toEqual(Option.none());
          expect(yield* queue.getCounts()).toMatchObject({ waiting: 0, delayed: 0, active: 0 });
        }));

      test('replaces the payload of a job that has not started', (queue) =>
        Effect.gen(function* () {
          const { id } = yield* queue.dispatch('one', { deduplication, delay: '1 minute' });
          expect(yield* queue.dispatch('two', { deduplication })).toEqual({ id, isDuplicate: true });
          expect(yield* start(queue, 'two')).toBe(id);
        }));

      test('waits for the last attempt, and then for the delay of the kept dispatch', (queue) =>
        Effect.gen(function* () {
          const { id } = yield* queue.dispatch('one', { deduplication });
          yield* start(queue, 'one');
          yield* retry(queue, id, 1);
          const second = yield* queue.dispatch('two', { deduplication, delay: '1 minute' });
          expect(second.isDuplicate).toBe(false);
          yield* Effect.sleep('20 millis');
          yield* start(queue, 'one');
          yield* complete(queue, id);
          expect(Option.getOrThrow(yield* queue.getJob(second.id)).state).toBe(JobState.DELAYED);
        }));

      test('does not take a job for the holder of a throttle key because it has the same id', (queue) =>
        Effect.gen(function* () {
          const throttle = { id: 'key', mode: 'throttle', ttl: '1 minute' } as const;
          yield* queue.dispatch('one', { jobId: 'fixed', deduplication: throttle });
          yield* start(queue, 'one');
          yield* complete(queue, 'fixed', true);

          // The key outlives its job, and another job now has the id.
          yield* queue.dispatch('unrelated', { jobId: 'fixed' });
          const second = yield* queue.dispatch('two', { deduplication });
          expect(second.isDuplicate).toBe(false);
          expect(yield* payloads(queue, JobState.WAITING)).toEqual(['unrelated', 'two']);
          expect(yield* queue.getDeduplicationJob('key')).toEqual(Option.some(second.id));
        }));

      test('does not wait for a running job with the id of the one that held a throttle key', (queue) =>
        Effect.gen(function* () {
          const throttle = { id: 'key', mode: 'throttle', ttl: '1 minute' } as const;
          yield* queue.dispatch('one', { jobId: 'fixed', deduplication: throttle });
          yield* start(queue, 'one');
          yield* complete(queue, 'fixed', true);
          yield* queue.dispatch('unrelated', { jobId: 'fixed' });
          yield* start(queue, 'unrelated');
          yield* queue.dispatch('two', { deduplication });
          yield* complete(queue, 'fixed');
          yield* start(queue, 'two');
        }));

      test('adds the kept dispatch when the job is removed, stalls out or its key is released', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const removed = yield* queue.dispatch('one', { deduplication });
          yield* start(queue, 'one');
          yield* retry(queue, removed.id, 60_000);
          yield* queue.dispatch('after removal', { deduplication });
          expect(yield* queue.remove(removed.id)).toBe('removed');

          const claimed = yield* backend.claim(queue.name, { token: 't', lockMs: 20 });
          expect(claimed._tag).toBe('Claimed');
          yield* queue.dispatch('after stall', { deduplication });
          yield* Effect.sleep('60 millis');
          expect(
            (yield* backend.recoverStalled(queue.name, { maxStalledCount: 0, intervalMs: 1 })).failed,
          ).toHaveLength(1);

          yield* start(queue, 'after stall');
          yield* queue.dispatch('after release', { deduplication });
          expect(yield* queue.releaseDeduplication('key')).toBe(true);
          expect(yield* payloads(queue, JobState.WAITING)).toEqual(['after release']);
          expect(yield* queue.getDeduplicationJob('key')).toEqual(Option.none());
        }));

      test('never runs two jobs of a key at once, and always runs the last dispatch', (queue) =>
        Effect.gen(function* () {
          let running = 0;
          let mostRunning = 0;
          const seen: Array<string> = [];
          yield* JobWorker.run(
            queue,
            ({ payload }) =>
              Effect.gen(function* () {
                mostRunning = Math.max(mostRunning, ++running);
                yield* Effect.sleep('15 millis');
                running--;
                seen.push(payload);
                return payload;
              }),
            { ...FAST, concurrency: 10 },
          ).pipe(Effect.forkScoped);
          yield* Effect.forEach(
            Array.from({ length: 60 }, (_, i) => i),
            (i) => Effect.andThen(Effect.sleep(`${i * 4} millis`), queue.dispatch(`v${i}`, { deduplication })),
            { concurrency: 'unbounded', discard: true },
          );
          yield* queue.dispatch('last', { deduplication });
          yield* eventually(
            queue.getCounts(),
            (counts) => counts.waiting + counts.delayed + counts.active === 0 && seen.includes('last'),
          );
          expect(mostRunning).toBe(1);
          expect(seen.at(-1)).toBe('last');
          expect(seen.length).toBeLessThan(61);
          expect(new Set(seen).size).toBe(seen.length);
        }));
    });

    describe('mixed modes', () => {
      test('a dispatch that keeps the last one makes a throttled key wait for the running job', (queue) =>
        Effect.gen(function* () {
          const throttle: Deduplication = { id: 'key', mode: 'throttle', ttl: '50 millis' };
          const { id } = yield* queue.dispatch('one', { deduplication: throttle });
          yield* start(queue, 'one');
          const next = yield* queue.dispatch('two', { deduplication: { id: 'key', mode: 'keep-last' } });
          yield* Effect.sleep('80 millis');
          expect((yield* queue.dispatch('three', { deduplication: throttle })).isDuplicate).toBe(true);
          yield* complete(queue, id);
          expect(yield* start(queue, 'two')).toBe(next.id);
        }));

      test('a debounced dispatch replaces the one that is kept for after the run, and loses neither', (queue) =>
        Effect.gen(function* () {
          const { id } = yield* queue.dispatch('one', { deduplication: { id: 'key', mode: 'keep-last' } });
          yield* start(queue, 'one');
          const next = yield* queue.dispatch('two', { deduplication: { id: 'key', mode: 'keep-last' } });
          expect(yield* queue.dispatch('three', { deduplication: { id: 'key', mode: 'debounce' } })).toEqual({
            id: next.id,
            isDuplicate: true,
          });
          yield* complete(queue, id);
          expect(yield* start(queue, 'three')).toBe(next.id);
        }));

      test('takes over a key whose job has finished, for a dispatch that would replace it', (queue) =>
        Effect.gen(function* () {
          const { id } = yield* queue.dispatch('one', {
            deduplication: { id: 'key', mode: 'throttle', ttl: '1 minute' },
          });
          yield* start(queue, 'one');
          yield* complete(queue, id, true);
          const second = yield* queue.dispatch('two', { deduplication: { id: 'key', mode: 'keep-last' } });
          expect(second.isDuplicate).toBe(false);
          expect(yield* queue.getDeduplicationJob('key')).toEqual(Option.some(second.id));
          expect(yield* start(queue, 'two')).toBe(second.id);
        }));
    });

    test('shares a key between the job types of a group', () =>
      Effect.gen(function* () {
        const Sync = JobType.define({ name: 'sync', payload: Schema.String });
        const Purge = JobType.define({ name: 'purge', payload: Schema.Number });
        const work = JobQueue.group({ name: uniqueQueueName('dedup-group'), jobs: [Sync, Purge] });
        const deduplication = { id: 'account-1', mode: 'debounce' } as const;
        const { id } = yield* work.dispatch(Sync, 'all', { deduplication });
        expect(yield* work.dispatch(Purge, 7, { deduplication })).toEqual({ id, isDuplicate: true });
        expect(Option.getOrThrow(yield* work.getJob(id))).toMatchObject({ name: 'purge', payload: 7 });
        expect(yield* work.getDeduplicationJob('account-1')).toEqual(Option.some(id));
        expect(yield* work.releaseDeduplication('account-1')).toBe(true);
      }));

    test('completes jobs with their results when a key is shared by many producers and workers', (queue) =>
      Effect.gen(function* () {
        yield* JobWorker.run(queue, ({ payload }) => Effect.succeed(payload), { ...FAST, concurrency: 8 }).pipe(
          Effect.forkScoped,
        );
        const modes = HOLDING.filter(({ mode }) => mode !== 'throttle');
        const results = yield* Effect.forEach(
          Array.from({ length: 200 }, (_, i) => i),
          (i) => {
            const deduplication = { ...(modes[i % modes.length] ?? { id: '' }), id: `key-${i % 5}` };
            return queue.dispatch(`v${i}`, { deduplication });
          },
          { concurrency: 20 },
        );
        const own = results.filter((result) => !result.isDuplicate).map((result) => result.id);
        yield* Effect.forEach(own, (id) => eventually(queue.getJob(id), Option.isSome), { discard: true });
        yield* Effect.forEach(own, (id) => awaitState(queue, id, JobState.COMPLETED), { discard: true });
        expect((yield* queue.getCounts()).completed).toBe(own.length);
      }));
  });
}

describe('deduplication', () => {
  it.effect('throttles by the backend clock', () =>
    runTest(
      MemoryBackend.layer,
      Effect.gen(function* () {
        const queue = makeQueue();
        const options: DispatchOptions = { deduplication: { id: 'key', mode: 'throttle', ttl: '1 hour' } };
        yield* queue.dispatch('one', options);
        yield* TestClock.adjust('59 minutes');
        expect((yield* queue.dispatch('two', options)).isDuplicate).toBe(true);
        yield* TestClock.adjust('1 minute');
        expect((yield* queue.dispatch('three', options)).isDuplicate).toBe(false);
      }),
    ),
  );

  it.effect('drops expired keys from memory as new ones come', () =>
    runTest(
      MemoryBackend.layer,
      Effect.gen(function* () {
        const queue = makeQueue();
        const dispatch = (from: number, count: number) =>
          queue.dispatchMany(
            Array.from({ length: count }, (_, i) => ({
              payload: 'x',
              options: { deduplication: { id: `key-${from + i}`, mode: 'throttle', ttl: '1 minute' } as const },
            })),
          );
        yield* dispatch(0, 1_500);
        yield* TestClock.adjust('2 minutes');
        yield* dispatch(10_000, 1_500);
        expect(yield* queue.getDeduplicationJob('key-0')).toEqual(Option.none());
        expect(Option.isSome(yield* queue.getDeduplicationJob('key-10000'))).toBe(true);
      }),
    ),
  );

  it.live.each<readonly [string, Deduplication, RegExp]>([
    ['an empty key', { id: '' }, /deduplication\.id/],
    ['a key over 512 characters', { id: 'k'.repeat(513) }, /at most 512/],
    ['an unknown mode', { id: 'k', mode: 'sometimes' as never }, /deduplication\.mode/],
    ['a zero ttl', { id: 'k', mode: 'throttle', ttl: 0 }, /deduplication\.ttl/],
    ['a NaN ttl', { id: 'k', mode: 'throttle', ttl: Number.NaN }, /deduplication\.ttl/],
    ['a missing ttl', { id: 'k', mode: 'throttle' } as never, /deduplication\.ttl/],
  ])('rejects %s', ([, deduplication, message]) =>
    runTest(
      MemoryBackend.layer,
      Effect.gen(function* () {
        const queue = makeQueue();
        const error = yield* Effect.flip(queue.dispatch('one', { deduplication }));
        expect(error).toBeInstanceOf(InvalidJobOptionsError);
        expect((error as Error).message).toMatch(message);
        expect((yield* queue.getCounts()).waiting).toBe(0);
      }),
    ),
  );
});
