import { describe, expect, it } from '@effect/vitest';
import { Effect, Exit, Layer, Option, Schema, SchemaGetter, Scope } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { LockLostError, QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import { AttemptOutcome } from '../../src/job/job-history.type.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as Sandbox from '../../src/sandbox/job.sandbox.ts';
import { JobWorkerStatus } from '../../src/worker/job-worker.type.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { RejectedError, Task, TaskResult } from '../fixture/sandbox.fixture.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { eventually } from '../support/job-test.util.ts';
import { wrapBackend } from '../support/worker-test.util.ts';
import { awaitState, makeQueue, PLATFORMS } from './sandbox-platform.util.ts';
import type { TaskQueue } from './sandbox-platform.util.ts';

const FAST = { blockTimeout: '200 millis', stalledInterval: '100 millis' } as const;

for (const [platformName, platform] of Object.entries(PLATFORMS)) {
  describe(`what a sandboxed handler has around it on ${platformName}`, () => {
    /** Tests with a pool, for the body to run a worker or a lease on. */
    function test(
      title: string,
      options: Partial<Sandbox.SandboxOptions>,
      body: (queue: TaskQueue) => Effect.Effect<void, unknown, QueueBackend | Sandbox.SandboxPool | Scope.Scope>,
    ) {
      it.live(
        title,
        () =>
          runTest(
            Sandbox.layerPool({ size: 1, ...options }).pipe(
              Layer.provide(platform.layer()),
              Layer.provideMerge(MemoryBackend.layer),
            ),
            body(makeQueue()),
          ),
        20_000,
      );
    }

    test('fails the progress of a handler whose store refuses it, as for an inline one', {}, (queue) =>
      Effect.gen(function* () {
        const errors = [new LockLostError({ jobId: 'x' }), new QueueBackendError({ message: 'the store is down' })];
        const backend = yield* wrapBackend(() => ({
          updateProgress: () => Effect.fail(errors.shift() ?? new QueueBackendError({ message: 'too many calls' })),
        }));
        yield* Effect.provideService(Sandbox.make(queue, FAST), QueueBackend, backend);
        const lost = yield* queue.dispatch({ kind: 'progress-refused' });
        const { result } = yield* awaitState(queue, lost.id, JobState.COMPLETED);
        expect(result?.greeting).toMatch(/^LockLostError: /);
        const down = yield* queue.dispatch({ kind: 'progress-refused' });
        const { result: second } = yield* awaitState(queue, down.id, JobState.COMPLETED);
        expect(second?.greeting).toMatch(/^QueueBackendError: .*the store is down/);
      }),
    );

    test('stores progress before the handler goes on', {}, (queue) =>
      Effect.gen(function* () {
        let isStored = false;
        const backend = yield* wrapBackend((real) => ({
          updateProgress: (name, update) =>
            Effect.sleep('200 millis').pipe(
              Effect.andThen(real.updateProgress(name, update)),
              Effect.tap(() =>
                Effect.sync(() => {
                  isStored = true;
                }),
              ),
            ),
          complete: (name, completion) =>
            Effect.andThen(
              Effect.sync(() => expect(isStored).toBe(true)),
              real.complete(name, completion),
            ),
        }));
        yield* Effect.provideService(Sandbox.make(queue, FAST), QueueBackend, backend);
        const { id } = yield* queue.dispatch({ kind: 'progress' });
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job.progress).toEqual({ percent: 50 });
      }),
    );

    test('logs to the job what the handler logs with Effect only if the worker captures logs', {}, (queue) =>
      Effect.gen(function* () {
        const linesOf = (id: string) =>
          Effect.map(queue.getLogs(id), ({ lines }) => lines.map(({ text }) => text).slice(-1));
        const scope = yield* Scope.make();
        yield* Scope.provide(Sandbox.make(queue, FAST), scope);
        const plain = yield* queue.dispatch({ kind: 'log-and-fail' }, { attempts: 1 });
        yield* awaitState(queue, plain.id, JobState.FAILED);
        expect(yield* linesOf(plain.id)).toEqual(['step 5']);
        yield* Scope.close(scope, Exit.void);
        // The same thread, for another worker.
        yield* Sandbox.make(queue, { ...FAST, captureLogs: true });
        const captured = yield* queue.dispatch({ kind: 'log-and-fail' }, { attempts: 1 });
        yield* awaitState(queue, captured.id, JobState.FAILED);
        expect(yield* linesOf(captured.id)).toEqual(['WARN captured']);
      }),
    );

    test("gives the handler the worker's log annotations", {}, (queue) =>
      Effect.gen(function* () {
        const worker = yield* Sandbox.make(queue, { ...FAST, name: 'cruncher' }).pipe(
          Effect.annotateLogs({ region: 'eu', client: new Map([['not', 'data']]) }),
        );
        const { id } = yield* queue.dispatch({ kind: 'annotations' });
        const { result } = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(JSON.parse(result?.greeting ?? '')).toEqual({
          queue: queue.name,
          workerId: worker.id,
          workerName: 'cruncher',
          jobId: id,
          region: 'eu',
        });
      }),
    );

    test('is controlled by the handle of its worker', { size: 2, killAfter: '1 second' }, (queue) =>
      Effect.gen(function* () {
        const worker = yield* Sandbox.make(queue, FAST);
        expect(yield* worker.state).toMatchObject({ status: JobWorkerStatus.RUNNING, concurrency: 2 });
        const { id } = yield* queue.dispatch({ kind: 'hang' });
        const { id: slow } = yield* queue.dispatch({ kind: 'slow', sleepMs: 300 });
        yield* eventually(worker.activeJobs, (jobs) => jobs.length === 2);
        const startedAt = Date.now();
        expect(yield* worker.cancel(id)).toBe('requested');
        yield* awaitState(queue, id, JobState.CANCELLED);
        // At once, and not by the check that looks once a second.
        expect(Date.now() - startedAt).toBeLessThan(700);
        yield* worker.awaitIdle;
        yield* awaitState(queue, slow, JobState.COMPLETED);
        yield* worker.pause;
        yield* queue.dispatch({ kind: 'ok' });
        yield* worker.setConcurrency(1);
        expect(yield* worker.state).toMatchObject({ status: JobWorkerStatus.PAUSED, concurrency: 1, active: 0 });
        yield* worker.resume;
        yield* worker.awaitIdle;
        expect(yield* queue.getCounts()).toMatchObject({ waiting: 0, active: 0, completed: 2 });
      }),
    );

    test('runs a job that was taken as a lease', {}, (queue) =>
      Effect.gen(function* () {
        const run = yield* Sandbox.handler(queue);
        const { id } = yield* queue.dispatch({ kind: 'progress' });
        const lease = Option.getOrThrow(yield* JobWorker.take(queue));
        expect(yield* lease.complete(yield* run(lease))).toBe(JobState.COMPLETED);
        expect((yield* awaitState(queue, id, JobState.COMPLETED)).progress).toEqual({ percent: 50 });

        const { id: failing } = yield* queue.dispatch({ kind: 'rejected' }, { attempts: 1 });
        const second = Option.getOrThrow(yield* JobWorker.take(queue));
        const error = yield* Effect.flip(run(second));
        expect(error).toEqual(new RejectedError({ at: new Date(5) }));
        expect(yield* second.fail(error)).toBe(JobState.FAILED);
        const [attempt] = yield* queue.getAttempts(failing);
        expect(attempt?.error?.stack).toContain('sandbox.fixture.ts');

        // Gives up the work when the lease is revoked, and the thread is free again.
        const { id: hanging } = yield* queue.dispatch({ kind: 'hang' });
        const third = Option.getOrThrow(yield* JobWorker.take(queue));
        yield* queue.cancel(hanging);
        const revoked = yield* Effect.raceFirst(Effect.flip(Effect.asVoid(run(third))), third.awaitRevoked);
        expect(revoked).toBe('cancelled');
        expect((yield* (yield* Sandbox.SandboxPool).state).idle).toBe(1);
      }),
    );

    test('counts the timeout of an attempt from when a thread takes it', { size: 1, minSize: 0 }, (queue) =>
      Effect.gen(function* () {
        yield* Sandbox.make(queue, { ...FAST, concurrency: 3, timeout: '700 millis' });
        // One after the other they take longer than the timeout, and the first has to start the thread.
        const jobs = yield* queue.dispatchMany(
          Array.from({ length: 3 }, () => ({ payload: { kind: 'slow', sleepMs: 400 }, options: { attempts: 1 } })),
        );
        for (const { id } of jobs) {
          yield* awaitState(queue, id, JobState.COMPLETED);
        }
        const { id } = yield* queue.dispatch({ kind: 'hang' }, { attempts: 1 });
        const hung = yield* awaitState(queue, id, JobState.FAILED);
        expect(hung.failedReason).toContain('timed out after 700ms');
      }),
    );

    test('says what the handler failed with, when that does not fit the error schema', {}, (queue) =>
      Effect.gen(function* () {
        const seen: Array<unknown> = [];
        yield* Sandbox.make(queue, {
          ...FAST,
          backoff: ({ payload }, error) => {
            seen.push([payload.kind, error]);
            return 1;
          },
        });
        const { id } = yield* queue.dispatch({ kind: 'fail' }, { attempts: 2 });
        yield* awaitState(queue, id, JobState.FAILED);
        expect(seen).toMatchObject([
          [
            'fail',
            { _tag: 'SandboxError', reason: 'failed', thrown: { tag: 'Error', message: 'task failed in the sandbox' } },
          ],
        ]);
        expect(yield* queue.getAttempts(id)).toMatchObject([
          { outcome: AttemptOutcome.RETRIED },
          { outcome: AttemptOutcome.FAILED },
        ]);
      }),
    );

    test('asks the definition whether a typed error can be retried', {}, () =>
      Effect.gen(function* () {
        const queue = JobQueue.define({
          name: uniqueQueueName('sandbox-task'),
          payload: Task,
          result: TaskResult,
          error: RejectedError,
          retryable: (error) => error.at.getTime() !== 5,
          defaults: { attempts: 3, backoff: { type: 'fixed', delay: 5 } },
        });
        yield* Sandbox.make(queue, FAST);
        const { id } = yield* queue.dispatch({ kind: 'rejected' });
        const job = yield* awaitState(queue, id, JobState.FAILED);
        expect(job).toMatchObject({ attemptsMade: 1, error: new RejectedError({ at: new Date(5) }) });
      }),
    );

    test('does not read payloads and results on the thread of the worker', {}, () =>
      Effect.gen(function* () {
        let decoded = 0;
        const Watched = Task.pipe(
          Schema.decodeTo(Task, {
            decode: SchemaGetter.transform((task) => {
              decoded++;
              return task;
            }),
            encode: SchemaGetter.passthrough(),
          }),
        );
        const queue = JobQueue.define({ name: uniqueQueueName('sandbox-task'), payload: Watched, result: TaskResult });
        yield* Sandbox.make(queue, FAST);
        const { id } = yield* queue.dispatch({ kind: 'ok' });
        yield* eventually(queue.getCounts(), (counts) => counts.completed === 1, '10 seconds');
        expect(decoded).toBe(0);
        yield* queue.getJob(id);
        expect(decoded).toBe(1);
      }),
    );
  });
}
