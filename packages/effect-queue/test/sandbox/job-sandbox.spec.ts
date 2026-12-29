import { describe, expect, it } from '@effect/vitest';
import { Effect, Fiber, Layer, Option, Schedule, Schema, Stream } from 'effect';
import type { Scope } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import * as QueueStore from '../../src/backend/queue-store.definition.ts';
import * as JobFlow from '../../src/flow/job-flow.definition.ts';
import { AttemptOutcome } from '../../src/job/job-history.type.ts';
import { JobState, QueueEventType } from '../../src/job/job.type.ts';
import { fromTraceContext } from '../../src/job/trace-context.util.ts';
import { StoreLink } from '../../src/link/store-link.service.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as Sandbox from '../../src/sandbox/job.sandbox.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { FarStore, RejectedError, SANDBOX_QUEUE, TaskResult } from '../fixture/sandbox.fixture.ts';
import { runTest, tracerLayer, uniqueQueueName } from '../support/effect-test.util.ts';
import { eventually } from '../support/job-test.util.ts';
import { awaitState, makeQueue, PLATFORMS, sandboxLayer } from './sandbox-platform.util.ts';
import type { TaskQueue } from './sandbox-platform.util.ts';

for (const [platformName, platform] of Object.entries(PLATFORMS)) {
  describe(`Sandbox on ${platformName}`, () => {
    function test(
      title: string,
      body: (queue: TaskQueue) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
      timeout = 20_000,
    ) {
      it.live(
        title,
        () => {
          const queue = makeQueue();
          return runTest(sandboxLayer(queue, platform), body(queue));
        },
        timeout,
      );
    }

    it.live(
      'continues the dispatching trace inside the sandbox',
      () => {
        const queue = makeQueue();
        return runTest(
          Layer.merge(sandboxLayer(queue, platform, { size: 1, trace: 'parent' }), tracerLayer),
          Effect.gen(function* () {
            const { id } = yield* queue.dispatch({ kind: 'trace' });
            const job = yield* awaitState(queue, id, JobState.COMPLETED);
            const dispatcher = Option.getOrThrow(fromTraceContext(job.traceContext));
            expect(job.progress).toEqual({ traceId: dispatcher.traceId });
          }),
        );
      },
      20_000,
    );

    test('runs the handler off the main thread and returns its result', (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'ok' });
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        if (platform.isProcess) {
          expect(job.result?.pid).not.toBe(process.pid);
        } else {
          expect(job.result?.isMainThread).toBe(false);
        }
      }));

    test('retries an ordinary failure, then fails the job', (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'fail' });
        const job = yield* awaitState(queue, id, JobState.FAILED);
        expect(job.attemptsMade).toBe(2);
        expect(job.failedReason).toContain('task failed in the sandbox');
      }));

    test('interrupts a handler whose job is cancelled, and takes the next job', (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'hang' });
        yield* awaitState(queue, id, JobState.ACTIVE);
        expect(yield* queue.cancel(id, { reason: 'enough' })).toBe('requested');
        const job = yield* awaitState(queue, id, JobState.CANCELLED);
        expect(job).toMatchObject({ failedReason: 'enough', attemptsMade: 0, attemptsStarted: 1 });
        const next = yield* queue.dispatch({ kind: 'ok' });
        yield* awaitState(queue, next.id, JobState.COMPLETED);
      }));

    test('fails at once on UnrecoverableError', (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'unrecoverable' });
        const job = yield* awaitState(queue, id, JobState.FAILED);
        expect(job.attemptsMade).toBe(1);
        expect(job.failedReason).toContain('cannot ever work');
      }));

    test('carries a failure that fits the error schema across the boundary', (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'rejected' });
        const job = yield* awaitState(queue, id, JobState.FAILED);
        expect(job.error).toEqual(new RejectedError({ at: new Date(5) }));
        expect(job.attemptsMade).toBe(2);
        const { id: hopeless } = yield* queue.dispatch({ kind: 'rejected-for-good' });
        const failed = yield* awaitState(queue, hopeless, JobState.FAILED);
        expect(failed.error).toEqual(new RejectedError({ at: new Date(6) }));
        expect(failed).toMatchObject({ attemptsMade: 1, failedReason: 'UnrecoverableError: no use' });
      }));

    test('carries RetryLaterError across the boundary without spending an attempt', (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'later' });
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job.attemptsMade).toBe(1);
        expect(job.attemptsStarted).toBe(2);
      }));

    test('lets a sandboxed handler add children and wait for them', (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'children' }, { attempts: 1 });
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job).toMatchObject({ attemptsStarted: 2, result: { greeting: 'waited 1 time(s), attempt 1' } });
        expect((yield* awaitState(queue, `${id}-child`, JobState.COMPLETED)).parent).toEqual({ queue: queue.name, id });
      }));

    it.live(
      'lets a sandboxed handler add children in another store, which it does not reach itself',
      () => {
        const queue = makeQueue();
        const there = JobQueue.define({
          name: `${SANDBOX_QUEUE.name}-there`,
          payload: Schema.Unknown,
          result: Schema.Unknown,
          store: FarStore,
        });
        const stores = StoreLink.layer([QueueBackend, FarStore]).pipe(
          Layer.provideMerge(QueueStore.layer(FarStore, MemoryBackend.layer)),
        );
        return runTest(
          Layer.provideMerge(stores, sandboxLayer(queue, platform)),
          Effect.gen(function* () {
            yield* Effect.forkScoped(JobWorker.run(there, () => Effect.succeed('done')));
            const { id } = yield* queue.dispatch({ kind: 'remote-child' }, { attempts: 1 });
            const job = yield* awaitState(queue, id, JobState.COMPLETED);
            expect(job).toMatchObject({ attemptsStarted: 2, result: { greeting: 'waited 1 time(s)' } });
            expect(yield* JobFlow.getChildren(queue, id, there)).toMatchObject([{ id: `${id}-child`, result: 'done' }]);
          }),
        );
      },
      20_000,
    );

    test('carries RateLimitedError across the boundary, which stops the queue', (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'rate-limited' });
        yield* queue
          .getRateLimitDelay()
          .pipe(
            Effect.repeat({ schedule: Schedule.spaced('10 millis'), until: (delay) => delay > 0 }),
            Effect.timeout('10 seconds'),
          );
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job.attemptsMade).toBe(1);
        expect(job.attemptsStarted).toBe(2);
      }));

    test('carries the scope of a RateLimitedError, which stops only the lane', (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'lane-limited' }, { lane: 'a' });
        yield* eventually(queue.getLane('a'), ({ rateLimitDelay }) => rateLimitDelay > 0, '10 seconds');
        expect(yield* queue.getRateLimitDelay()).toBe(0);
        expect(yield* awaitState(queue, id, JobState.COMPLETED)).toMatchObject({ attemptsMade: 1, attemptsStarted: 2 });
      }));

    test('forwards progress from the sandbox', (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'progress' });
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job.progress).toEqual({ percent: 50 });
      }));

    test('stores what the handler logs, and the error it fails with, of each attempt', (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'log-and-fail' });
        yield* awaitState(queue, id, JobState.FAILED);
        const steps = ['step 1', 'step 2', 'step 3', 'step 4', 'step 5', 'WARN captured'];
        const { lines } = yield* queue.getLogs(id);
        expect(lines.map(({ attempt, text }) => [attempt, text])).toEqual([
          ...steps.map((text) => [1, text]),
          ...steps.map((text) => [2, text]),
        ]);
        const attempts = yield* queue.getAttempts(id);
        expect(attempts).toMatchObject([
          { number: 1, outcome: AttemptOutcome.RETRIED, error: { tag: 'TypeError', message: 'failed after logging' } },
          { number: 2, outcome: AttemptOutcome.FAILED, error: { cause: { tag: 'Error', message: 'the cause' } } },
        ]);
        expect(attempts[0]?.error?.stack).toContain('sandbox.fixture.ts');
      }));

    test('keeps the last lines of a handler that logs a lot, and counts the others', (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'log-many' }, { keepLogs: 10 });
        const none = yield* queue.dispatch({ kind: 'log-many' }, { keepLogs: 0 });
        yield* awaitState(queue, id, JobState.COMPLETED);
        yield* awaitState(queue, none.id, JobState.COMPLETED);
        const { dropped, lines, total } = yield* queue.getLogs(id);
        expect([dropped, total, lines.length]).toEqual([4_990, 10, 10]);
        expect(lines[9]?.text).toMatch(/^5000 x+… \[\d+ characters cut\]$/);
        expect(yield* queue.getLogs(none.id)).toEqual({ lines: [], total: 0, dropped: 0 });
      }));

    test('fails only the job whose handler dies', (queue) =>
      Effect.gen(function* () {
        const [dying, healthy] = yield* queue.dispatchMany([{ payload: { kind: 'die' } }, { payload: { kind: 'ok' } }]);
        yield* awaitState(queue, healthy?.id ?? '', JobState.COMPLETED);
        const job = yield* awaitState(queue, dying?.id ?? '', JobState.FAILED);
        expect(job.failedReason).toContain('defect in the sandbox');
      }));

    test('survives a crashed sandbox and keeps processing', (queue) =>
      Effect.gen(function* () {
        const { id: crashing } = yield* queue.dispatch({ kind: 'crash' }, { attempts: 1 });
        const crashed = yield* awaitState(queue, crashing, JobState.FAILED);
        expect(crashed.failedReason).toContain('sandbox thread failed');
        // A thread reports what it threw; a child process only its exit code.
        expect(crashed.failedReason).toContain(platform.isProcess ? 'exited with code: ' : 'thread crashed');
        const { id } = yield* queue.dispatch({ kind: 'ok' });
        yield* awaitState(queue, id, JobState.COMPLETED);
      }));

    test('fails the attempt of a handler that throws before returning its Effect, and retries it', (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'throw' });
        const job = yield* awaitState(queue, id, JobState.FAILED);
        expect(job.attemptsMade).toBe(2);
        expect(job.failedReason).toContain('thrown before the effect');
        // The thread survives it.
        const { id: next } = yield* queue.dispatch({ kind: 'ok' });
        yield* awaitState(queue, next, JobState.COMPLETED);
      }));

    test('decodes dates and nested data inside the sandbox and returns them intact', (queue) =>
      Effect.gen(function* () {
        const data = {
          at: new Date('2026-02-28T23:59:59.999Z'),
          tags: ['naïve', '😀', '"quoted" \\ \n'],
          nested: { count: 0, note: null },
        };
        const { id } = yield* queue.dispatch({ kind: 'echo', data });
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job.result?.isDateDecoded).toBe(true);
        expect(job.result?.echo).toEqual(data);
        expect(job.result?.echo?.at).toBeInstanceOf(Date);
        expect(job.payload.data).toEqual(data);
      }));

    test('fails a job whose result the schema rejects, with the reason', (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'bad-result' });
        const job = yield* awaitState(queue, id, JobState.FAILED);
        expect(job.failedReason).toContain('SchemaError');
        expect(job.failedReason).toContain('pid');
        expect(job.result).toBeUndefined();
      }));

    // Regression: the sandbox used to report an invalid result as an ordinary failure, so the job was retried.
    test('fails a job whose result the schema rejects at once, as an inline handler does', (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'bad-result' }, { attempts: 3 });
        const job = yield* awaitState(queue, id, JobState.FAILED);
        expect(job.attemptsMade).toBe(1);
        expect(job.failedReason).toContain('invalid result');
      }));

    test('forwards every progress update in order', (queue) =>
      Effect.gen(function* () {
        const progress = yield* queue.events().pipe(
          Stream.filter((event) => event.type === QueueEventType.PROGRESS),
          Stream.take(5),
          Stream.runCollect,
          Effect.forkChild,
        );
        yield* Effect.sleep('50 millis');
        const { id } = yield* queue.dispatch({ kind: 'progress-many' });
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job.progress).toEqual({ step: 5 });
        const events = yield* Fiber.join(progress).pipe(Effect.timeout('5 seconds'));
        expect(events.map((event) => JSON.parse(event.detail ?? 'null') as unknown)).toEqual(
          [1, 2, 3, 4, 5].map((step) => ({ step })),
        );
        expect(events.every((event) => event.jobId === id)).toBe(true);
      }));

    test('carries the delay and the reason of a RetryLaterError across the boundary', (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'later-long' }, { attempts: 1 });
        const released = yield* awaitState(queue, id, JobState.DELAYED);
        expect(released.failedReason).toBe('rate limited by the provider');
        expect(released.attemptsMade).toBe(0);
        const waitMs = (released.processAt ?? 0) - (released.processedAt ?? 0);
        expect(waitMs).toBeGreaterThanOrEqual(400);
        expect(waitMs).toBeLessThan(3_000);

        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job.attemptsMade).toBe(1);
        expect(job.attemptsStarted).toBe(2);
        expect((job.processedAt ?? 0) - (released.processedAt ?? 0)).toBeGreaterThanOrEqual(400);
      }));

    test('keeps the last failure of a job whose RetryLaterError has no reason, as an inline handler does', (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'fail-then-later' });
        const released = yield* queue.getJob(id).pipe(
          Effect.map(Option.getOrThrow),
          Effect.repeat({
            schedule: Schedule.spaced('25 millis'),
            until: (job) => job.state === JobState.DELAYED && job.attemptsStarted === 2,
          }),
          Effect.timeout('10 seconds'),
        );
        expect(released.failedReason).toContain('task failed in the sandbox');
      }));

    test('puts a job back without spending an attempt when its sandboxed handler is interrupted', (queue) =>
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ kind: 'interrupt' }, { attempts: 1 });
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job.attemptsMade).toBe(1);
        expect(job.attemptsStarted).toBe(2);
      }));

    it.live(
      'fails a job at once when the sandbox cannot decode a payload the worker accepted',
      () => {
        // The worker's definition is looser than the sandbox's, as when the two run different versions of the code.
        const queue = JobQueue.define({
          name: uniqueQueueName('sandbox-task'),
          payload: Schema.Struct({ kind: Schema.Unknown }),
          result: TaskResult,
          defaults: { attempts: 3, backoff: { type: 'fixed', delay: 20 } },
        });
        const worker = Sandbox.layer(queue, { size: 1, blockTimeout: '200 millis' }).pipe(
          Layer.provide(platform.layer()),
          Layer.provideMerge(MemoryBackend.layer),
        );
        return runTest(
          worker,
          Effect.gen(function* () {
            const { id } = yield* queue.dispatch({ kind: 42 });
            const job = yield* queue.getJob(id).pipe(
              Effect.map(Option.getOrThrow),
              Effect.repeat({
                schedule: Schedule.spaced('25 millis'),
                until: (found) => found.state === JobState.FAILED,
              }),
              Effect.timeout('10 seconds'),
            );
            expect(job.attemptsMade).toBe(1);
            expect(job.failedReason).toContain('invalid payload');
          }),
        );
      },
      20_000,
    );

    it.live(
      'behaves the same when the handler, the pool and the worker are composed by hand',
      () => {
        const queue = makeQueue();
        const worker = Layer.unwrap(
          Effect.map(Sandbox.handler(queue), (sandboxed) =>
            JobWorker.layer(queue, sandboxed, { concurrency: 2, blockTimeout: '200 millis' }),
          ),
        ).pipe(
          Layer.provide(Sandbox.layerPool({ size: 2 })),
          Layer.provide(platform.layer()),
          Layer.provideMerge(MemoryBackend.layer),
        );
        return runTest(
          worker,
          Effect.gen(function* () {
            const [ok, failing, unrecoverable, progress] = yield* queue.dispatchMany(
              ['ok', 'fail', 'unrecoverable', 'progress'].map((kind) => ({ payload: { kind } })),
            );
            expect((yield* awaitState(queue, ok?.id ?? '', JobState.COMPLETED)).result?.pid).toBeGreaterThan(0);
            expect((yield* awaitState(queue, failing?.id ?? '', JobState.FAILED)).attemptsMade).toBe(2);
            expect((yield* awaitState(queue, unrecoverable?.id ?? '', JobState.FAILED)).attemptsMade).toBe(1);
            expect((yield* awaitState(queue, progress?.id ?? '', JobState.COMPLETED)).progress).toEqual({
              percent: 50,
            });
          }),
        );
      },
      20_000,
    );
  });
}
