import { describe, expect, it } from '@effect/vitest';
import { Deferred, Effect, ErrorReporter, Exit, Fiber, Logger, Metric, Option, Schema, Scope } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import * as JobFlow from '../../src/flow/job-flow.definition.ts';
import * as JobType from '../../src/job/job-type.definition.ts';
import { RetryLaterError, UnrecoverableError } from '../../src/job/job.error.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { JobDefaults } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, awaitState, eventually, FAST, NO_JOBS } from '../support/job-test.util.ts';
import { collectEvents, timed, wrapBackend } from '../support/worker-test.util.ts';

const Task = Schema.Struct({ kind: Schema.String });

function makeQueue(defaults: JobDefaults = {}) {
  return JobQueue.define({
    name: uniqueQueueName('task-cancel'),
    payload: Task,
    result: Schema.String,
    defaults: { attempts: 3, backoff: { type: 'fixed', delay: 10 }, ...defaults },
  });
}

/** Runs until it is interrupted, and notes that it was. */
const untilInterrupted = (log: Array<string>, id: string) =>
  Effect.never.pipe(Effect.onInterrupt(() => Effect.sync(() => log.push(`interrupted ${id}`))));

/** The counters of one queue, by the last part of their name and their outcome. */
const countersOf = (queue: string) =>
  Effect.map(Metric.snapshot, (snapshots) =>
    Object.fromEntries(
      snapshots
        .filter((snapshot) => snapshot.type === 'Counter' && snapshot.attributes?.['queue'] === queue)
        .map((snapshot) => [
          [snapshot.id.replace(/^effect_queue_jobs_|_total$/g, ''), snapshot.attributes?.['outcome']]
            .filter((part) => part !== undefined)
            .join(' '),
          Number((snapshot.state as { readonly count: number }).count),
        ]),
    ),
  );

for (const [backendName, layer] of Object.entries(ALL_BACKENDS)) {
  describe(`cancelling a job that a worker runs, on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
      it.live(title, () => runTest(layer, body.pipe(Effect.provideService(Metric.MetricRegistry, new Map()))), 30_000);
    }

    test(
      'interrupts its handler within about a second, and never runs it again',
      Effect.gen(function* () {
        const queue = makeQueue();
        const log: Array<string> = [];
        const reports: Array<unknown> = [];
        const reporter = ErrorReporter.make(({ error }) => {
          reports.push(error);
        });
        const events = yield* collectEvents(queue);
        // With the default lock and renewal: neither has a part in it.
        yield* JobWorker.run(
          queue,
          ({ id, payload }) => (payload.kind === 'quick' ? Effect.succeed('ok') : untilInterrupted(log, id)),
          { concurrency: 2, shutdownTimeout: 0 },
        ).pipe(Effect.provide(ErrorReporter.layer([reporter])), Effect.forkScoped);
        const [first, other] = yield* queue.dispatchMany([
          { payload: { kind: 'long' }, options: { jobId: 'first' } },
          { payload: { kind: 'long' }, options: { jobId: 'other' } },
        ]);
        yield* awaitState(queue, 'first', JobState.ACTIVE);
        yield* awaitState(queue, 'other', JobState.ACTIVE);
        expect([first?.id, other?.id]).toEqual(['first', 'other']);

        const [took] = yield* timed(
          Effect.gen(function* () {
            expect(yield* queue.cancel('first', { reason: 'not needed' })).toBe('requested');
            return yield* awaitState(queue, 'first', JobState.CANCELLED);
          }),
        );
        expect(took).toBeLessThan(2_000);
        expect(log).toEqual(['interrupted first']);
        const job = Option.getOrThrow(yield* queue.getJob('first'));
        expect(job).toMatchObject({ failedReason: 'not needed', attemptsMade: 0, attemptsStarted: 1 });
        // Its slot is free, and the other job is still running.
        yield* queue.dispatch({ kind: 'quick' }, { jobId: 'quick' });
        yield* awaitState(queue, 'quick', JobState.COMPLETED);
        expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, active: 1, completed: 1, cancelled: 1 });
        const typesOf = Effect.sync(() => events.filter((event) => event.jobId === 'first').map((event) => event.type));
        // Postgres holds events back while any transaction is open, and other specs have some.
        const types = yield* eventually(typesOf, (all) => all.length >= 3, '15 seconds');
        expect(types).toEqual(['added', 'active', 'cancelled']);
        expect(reports).toEqual([]);
        expect(yield* countersOf(queue.name)).toEqual({
          dispatched: 3,
          'settled cancelled': 1,
          'settled completed': 1,
        });
      }),
    );

    test(
      'ends it as cancelled however its handler ends before it hears of it',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 1 });
        const kinds = ['ok', 'retried', 'later', 'broken', 'late', 'uninterruptible'];
        const reports: Array<unknown> = [];
        const reporter = ErrorReporter.make(({ error }) => {
          reports.push(error);
        });
        const go = yield* Deferred.make<void>();
        yield* JobWorker.run(
          queue,
          ({ payload: { kind } }) => {
            const end =
              kind === 'later'
                ? Effect.fail(new RetryLaterError({ delay: '1 minute' }))
                : kind === 'retried'
                  ? Effect.fail(new Error('try again'))
                  : kind === 'broken'
                    ? Effect.fail(new UnrecoverableError({ message: 'broken for good' }))
                    : kind === 'late'
                      ? Effect.never
                      : Effect.succeed('ok');
            return kind === 'uninterruptible'
              ? Effect.uninterruptible(Effect.as(Effect.sleep('1500 millis'), 'ok'))
              : Effect.andThen(Deferred.await(go), end);
          },
          { ...FAST, concurrency: kinds.length, timeout: '4 seconds' },
        ).pipe(Effect.provide(ErrorReporter.layer([reporter])), Effect.forkScoped);
        yield* Effect.forEach(kinds, (kind) =>
          queue.dispatch({ kind }, { jobId: kind, attempts: kind === 'retried' ? 5 : 1 }),
        );
        yield* Effect.forEach(kinds, (kind) => awaitState(queue, kind, JobState.ACTIVE));
        yield* Effect.forEach(kinds, (kind) => queue.cancel(kind));
        yield* Deferred.succeed(go, undefined);
        yield* eventually(queue.getCounts(), (counts) => counts.cancelled === kinds.length);
        const { jobs } = yield* queue.getJobs(JobState.CANCELLED);
        expect(jobs.map((job) => [job.result, job.failedReason, job.attemptsStarted])).toEqual(
          kinds.map(() => [undefined, undefined, 1]),
        );
        expect(yield* countersOf(queue.name)).toEqual({ dispatched: 6, 'settled cancelled': 6 });
        expect(reports).toEqual([]);
      }),
    );

    test(
      'ends it as cancelled when the attempt times out after the request',
      Effect.gen(function* () {
        const queue = makeQueue();
        const silent = yield* wrapBackend(() => ({ getCancelRequests: () => Effect.succeed([]) }));
        yield* JobWorker.run(queue, () => Effect.never, { ...FAST, timeout: '500 millis' }).pipe(
          Effect.provideService(QueueBackend, silent),
          Effect.forkScoped,
        );
        const { id } = yield* queue.dispatch({ kind: 'long' });
        yield* awaitState(queue, id, JobState.ACTIVE);
        expect(yield* queue.cancel(id)).toBe('requested');
        expect((yield* awaitState(queue, id, JobState.CANCELLED)).attemptsMade).toBe(0);
      }),
    );

    test(
      'cancels a job that waits for its next attempt',
      Effect.gen(function* () {
        const queue = makeQueue({ backoff: { type: 'fixed', delay: 60_000 } });
        yield* JobWorker.run(queue, () => Effect.fail(new Error('try again')), FAST).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch({ kind: 'retried' });
        yield* awaitState(queue, id, JobState.DELAYED);
        expect(yield* queue.cancel(id)).toBe('cancelled');
        expect(yield* countersOf(queue.name)).toEqual({ dispatched: 1, 'settled retried': 1, cancelled: 1 });
      }),
    );

    describe('while the worker shuts down', () => {
      test(
        'still interrupts it, so that the shutdown need not wait for it',
        Effect.gen(function* () {
          const queue = makeQueue();
          const log: Array<string> = [];
          const scope = yield* Scope.make();
          yield* JobWorker.run(queue, ({ id }) => untilInterrupted(log, id), {
            ...FAST,
            shutdownTimeout: '15 seconds',
          }).pipe(Effect.forkIn(scope));
          const { id } = yield* queue.dispatch({ kind: 'long' });
          yield* awaitState(queue, id, JobState.ACTIVE);
          const closing = yield* Effect.forkScoped(Scope.close(scope, Exit.void));
          yield* Effect.sleep('100 millis');
          expect(log).toEqual([]);
          expect(yield* queue.cancel(id)).toBe('requested');
          const [took] = yield* timed(Fiber.join(closing));
          expect(took).toBeLessThan(3_000);
          expect(Option.getOrThrow(yield* queue.getJob(id)).state).toBe(JobState.CANCELLED);
        }),
      );

      test(
        'ends it as cancelled if the request comes first, and cancels the released job if not',
        Effect.gen(function* () {
          for (const isFirst of [true, false]) {
            const queue = makeQueue();
            const scope = yield* Scope.make();
            yield* JobWorker.run(queue, () => Effect.never, { ...FAST, shutdownTimeout: 0 }).pipe(Effect.forkIn(scope));
            const { id } = yield* queue.dispatch({ kind: 'long' });
            yield* awaitState(queue, id, JobState.ACTIVE);
            const stop = Scope.close(scope, Exit.void);
            const cancel = queue.cancel(id);
            const result = isFirst ? yield* Effect.tap(cancel, () => stop) : yield* Effect.andThen(stop, cancel);
            expect(result).toBe(isFirst ? 'requested' : 'cancelled');
            expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, cancelled: 1 });
          }
        }),
      );
    });

    test(
      'cancels it in the stalled sweep when its worker is gone, and counts that',
      Effect.gen(function* () {
        const queue = makeQueue();
        const backend = yield* QueueBackend;
        yield* queue.dispatch({ kind: 'long' }, { jobId: 'a' });
        yield* backend.claim(queue.name, { token: 'crashed', lockMs: 50 });
        expect(yield* queue.cancel('a')).toBe('requested');
        const runs: Array<string> = [];
        yield* JobWorker.run(
          queue,
          ({ id }) =>
            Effect.as(
              Effect.sync(() => runs.push(id)),
              'ok',
            ),
          FAST,
        ).pipe(Effect.forkScoped);
        yield* awaitState(queue, 'a', JobState.CANCELLED);
        const counters = yield* eventually(countersOf(queue.name), (all) => 'stalled cancelled' in all);
        expect(counters['stalled cancelled']).toBe(1);
        expect(runs).toEqual([]);
      }),
    );

    test(
      'counts it once when the answer to its settlement is lost',
      Effect.gen(function* () {
        const queue = makeQueue();
        let tries = 0;
        const flaky = yield* wrapBackend((backend) => ({
          retry: (name, options) =>
            Effect.suspend(() => {
              tries++;
              const settled = backend.retry(name, options);
              return tries > 1
                ? settled
                : Effect.andThen(settled, Effect.fail(new QueueBackendError({ message: 'connection reset' })));
            }),
        }));
        yield* JobWorker.run(queue, () => Effect.never, FAST).pipe(
          Effect.provideService(QueueBackend, flaky),
          Effect.forkScoped,
        );
        const { id } = yield* queue.dispatch({ kind: 'long' });
        yield* awaitState(queue, id, JobState.ACTIVE);
        yield* queue.cancel(id);
        const counters = yield* eventually(countersOf(queue.name), (all) => 'settled cancelled' in all);
        expect(counters).toEqual({ dispatched: 1, 'settled cancelled': 1 });
        expect(tries).toBe(2);
      }),
    );

    test(
      'takes a whole flow along, the job that runs included',
      Effect.gen(function* () {
        const queue = makeQueue();
        const log: Array<string> = [];
        yield* JobWorker.run(queue, ({ id }) => untilInterrupted(log, id), FAST).pipe(Effect.forkScoped);
        const long = (jobId: string) => JobFlow.job(queue, { kind: 'long' }, { options: { jobId } });
        yield* JobFlow.dispatch(
          JobFlow.job(
            queue,
            { kind: 'parent' },
            { options: { jobId: 'parent' }, children: [long('running'), long('waiting')] },
          ),
        );
        yield* awaitState(queue, 'running', JobState.ACTIVE);
        expect(yield* queue.cancel('parent', { children: true })).toBe('cancelled');
        yield* eventually(queue.getCounts(), (counts) => counts.cancelled === 3);
        expect(log).toEqual(['interrupted running']);
      }),
    );

    test(
      'works for the jobs of a group, and by deduplication key',
      Effect.gen(function* () {
        const Long = JobType.define({ name: 'long', payload: Schema.Struct({}) });
        const group = JobQueue.group({ name: uniqueQueueName('group-cancel'), jobs: [Long] });
        yield* JobWorker.runGroup(group, { long: { handler: () => Effect.never } }, FAST).pipe(Effect.forkScoped);
        const { id } = yield* group.dispatch(Long, {}, { deduplication: { id: 'key' } });
        yield* eventually(group.getCounts(), (counts) => counts.active === 1);
        expect(yield* group.cancelByDeduplication('key', { reason: 'enough' })).toBe('requested');
        yield* eventually(group.getCounts(), (counts) => counts.cancelled === 1);
        expect(Option.getOrThrow(yield* group.getJob(id))).toMatchObject({ name: 'long', failedReason: 'enough' });
        expect(yield* group.cancel(id)).toBe('finished');
        expect(yield* group.cancel('missing')).toBe('not-found');
        const later = yield* group.dispatch(Long, {}, { delay: '1 minute' });
        expect(yield* group.cancel(later.id)).toBe('cancelled');
        expect(yield* countersOf(group.name)).toEqual({ dispatched: 2, 'settled cancelled': 1, cancelled: 1 });
      }),
    );
  });
}

describe('how a worker asks for cancellations', () => {
  function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>, timeout = 20_000) {
    it.live(title, () => runTest(MemoryBackend.layer, body), timeout);
  }

  test(
    'does not ask while it runs no job, and then once a second for all of them',
    Effect.gen(function* () {
      const queue = makeQueue();
      let calls = 0;
      const counting = yield* wrapBackend((backend) => ({
        getCancelRequests: (name) => {
          calls++;
          return backend.getCancelRequests(name);
        },
      }));
      yield* JobWorker.run(queue, () => Effect.never, { ...FAST, concurrency: 20, shutdownTimeout: 0 }).pipe(
        Effect.provideService(QueueBackend, counting),
        Effect.forkScoped,
      );
      yield* Effect.sleep('1200 millis');
      expect(calls).toBe(0);
      yield* queue.dispatchMany(Array.from({ length: 20 }, () => ({ payload: { kind: 'long' } })));
      yield* Effect.sleep('2500 millis');
      expect(calls).toBeGreaterThanOrEqual(2);
      expect(calls).toBeLessThanOrEqual(3);
    }),
  );

  test(
    'puts a job back that it interrupts for an old answer, and runs it again',
    Effect.gen(function* () {
      const queue = makeQueue();
      let calls = 0;
      const stale = yield* wrapBackend(() => ({
        getCancelRequests: () => Effect.sync(() => (++calls === 1 ? ['a'] : [])),
      }));
      yield* JobWorker.run(
        queue,
        ({ record }) => (record.attemptsStarted === 1 ? Effect.never : Effect.succeed('second run')),
        FAST,
      ).pipe(Effect.provideService(QueueBackend, stale), Effect.forkScoped);
      yield* queue.dispatch({ kind: 'long' }, { jobId: 'a' });
      const job = yield* awaitState(queue, 'a', JobState.COMPLETED);
      expect(job).toMatchObject({ result: 'second run', attemptsMade: 1 });
    }),
  );

  test(
    'asks again after the store failed, or never answered',
    Effect.gen(function* () {
      const queue = makeQueue();
      const messages: Array<string> = [];
      let calls = 0;
      const broken = yield* wrapBackend((backend) => ({
        getCancelRequests: (name) =>
          Effect.suspend(() => {
            calls++;
            return calls === 1
              ? Effect.fail(new QueueBackendError({ message: 'connection reset' }))
              : calls === 2
                ? Effect.uninterruptible(Effect.never)
                : backend.getCancelRequests(name);
          }),
      }));
      yield* JobWorker.run(queue, () => Effect.never, FAST).pipe(
        Effect.provideService(QueueBackend, broken),
        Effect.provide(Logger.layer([Logger.make(({ message }) => messages.push(String(message)))])),
        Effect.forkScoped,
      );
      const { id } = yield* queue.dispatch({ kind: 'long' });
      yield* awaitState(queue, id, JobState.ACTIVE);
      yield* queue.cancel(id);
      yield* awaitState(queue, id, JobState.CANCELLED, '12 seconds');
      expect(calls).toBe(3);
      expect(messages.some((message) => message.includes('Failed to read the cancel requests'))).toBe(true);
    }),
  );
});
