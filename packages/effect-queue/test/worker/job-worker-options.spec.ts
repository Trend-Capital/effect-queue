import { describe, expect, it } from '@effect/vitest';
import { Effect, ErrorReporter, Exit, Logger, References, Schema, Scope } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { RetryLaterError } from '../../src/job/job.error.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { DispatchOptions, JobDefaults } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, awaitState, eventually, FAST, NO_JOBS } from '../support/job-test.util.ts';

function makeQueue(defaults: JobDefaults = {}) {
  return JobQueue.define({
    name: uniqueQueueName('options'),
    payload: Schema.String,
    defaults: { attempts: 1, ...defaults },
  });
}

for (const [backendName, layer] of Object.entries(ALL_BACKENDS)) {
  describe(`JobWorker options on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
      it.live(title, () => runTest(layer, body), 20_000);
    }

    test(
      'fails a job that was started maxAttemptsStarted times, however those ended, without running it',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 5 });
        let runs = 0;
        const reports: Array<unknown> = [];
        const reporter = ErrorReporter.make(({ error }) => {
          reports.push(error);
        });
        yield* JobWorker.make(
          queue,
          () =>
            Effect.suspend(() => {
              runs++;
              return Effect.fail(new RetryLaterError({ delay: 0 }));
            }),
          { ...FAST, maxAttemptsStarted: 3 },
        ).pipe(Effect.provide(ErrorReporter.layer([reporter])));
        const { id } = yield* queue.dispatch('a');
        const job = yield* awaitState(queue, id, JobState.FAILED);
        expect(runs).toBe(3);
        expect(job).toMatchObject({
          attemptsStarted: 4,
          failedReason: 'UnrecoverableError: job was started more than 3 time(s)',
        });
        yield* eventually(
          Effect.sync(() => reports.length),
          (count) => count === 1,
        );
        expect(String(reports[0])).toContain('job was started more than 3 time(s)');
      }),
    );

    test(
      'counts from zero again when a job that was started too often is retried by hand',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 5 });
        let runs = 0;
        yield* JobWorker.make(
          queue,
          () =>
            Effect.suspend(() => {
              runs++;
              return Effect.fail(new RetryLaterError({ delay: 0 }));
            }),
          { ...FAST, maxAttemptsStarted: 2 },
        );
        const { id } = yield* queue.dispatch('a', { metadata: { tenant: 'b' } });
        for (let round = 1; round <= 3; round++) {
          const job = yield* awaitState(queue, id, JobState.FAILED);
          expect([runs, job.attemptsStarted, job.metadata]).toEqual([round * 2, round * 3, { tenant: 'b' }]);
          yield* queue.retryJob(id);
          yield* eventually(
            Effect.sync(() => runs),
            (count) => count > round * 2,
          );
        }
      }),
    );

    test(
      'counts the starts that ended in a shutdown',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 5 });
        const { id } = yield* queue.dispatch('a');
        for (let start = 1; start <= 2; start++) {
          const scope = yield* Scope.make();
          const worker = yield* Scope.provide(
            JobWorker.make(queue, () => Effect.never, { ...FAST, maxAttemptsStarted: 2, shutdownTimeout: 0 }),
            scope,
          );
          yield* eventually(worker.activeJobs, (jobs) => jobs.length === 1);
          yield* Scope.close(scope, Exit.void);
        }
        yield* JobWorker.make(queue, () => Effect.never, { ...FAST, maxAttemptsStarted: 2 });
        expect((yield* awaitState(queue, id, JobState.FAILED)).failedReason).toBe(
          'UnrecoverableError: job was started more than 2 time(s)',
        );
      }),
    );

    test(
      'keeps finished jobs as the worker says, where neither the dispatch nor the definition did',
      Effect.gen(function* () {
        const finishOn = (
          defaults: JobDefaults,
          options: DispatchOptions,
          worker: Pick<JobWorker.JobWorkerOptions, 'removeOnComplete' | 'removeOnFail'>,
        ) =>
          Effect.scoped(
            Effect.gen(function* () {
              const queue = makeQueue(defaults);
              for (const payload of ['ok', 'ok', 'bad', 'bad']) {
                yield* queue.dispatch(payload, options);
              }
              const handle = yield* JobWorker.make(
                queue,
                ({ payload }) => (payload === 'bad' ? Effect.fail('bad') : Effect.void),
                { ...FAST, ...worker },
              );
              yield* handle.awaitIdle;
              const { completed, failed } = yield* queue.getCounts();
              return [completed, failed];
            }),
          );
        const removeAll = { removeOnComplete: true, removeOnFail: true } as const;
        expect(yield* finishOn({}, {}, {})).toEqual([2, 2]);
        expect(yield* finishOn({}, {}, removeAll)).toEqual([0, 0]);
        expect(yield* finishOn({}, {}, { removeOnComplete: { count: 1 } })).toEqual([1, 2]);
        expect(yield* finishOn({}, {}, { removeOnComplete: { count: 1, age: '1 hour' } })).toEqual([1, 2]);
        // The job's own wish goes first, wherever it comes from.
        expect(yield* finishOn({ removeOnComplete: { count: 1 } }, {}, removeAll)).toEqual([1, 0]);
        expect(yield* finishOn({}, { removeOnFail: { count: 1 } }, removeAll)).toEqual([0, 1]);
      }),
    );
  });
}

describe('JobWorker options', () => {
  it.live('puts its name and id on every line that it logs', () =>
    runTest(
      MemoryBackend.layer,
      Effect.gen(function* () {
        const lines: Array<Record<string, unknown>> = [];
        const logger = Logger.make(({ fiber, message }) => {
          lines.push({ message, ...fiber.getRef(References.CurrentLogAnnotations) });
        });
        const queue = makeQueue();
        const worker = yield* JobWorker.make(queue, () => Effect.logInfo('in the handler'), {
          ...FAST,
          name: 'mailer',
        }).pipe(Effect.provide(Logger.layer([logger])), Effect.provideService(References.MinimumLogLevel, 'Debug'));
        const { id } = yield* queue.dispatch('a');
        yield* worker.awaitIdle;
        const own = { queue: queue.name, workerId: worker.id, workerName: 'mailer' };
        expect(lines).toEqual([
          { message: ['Worker started'], ...own },
          { message: ['in the handler'], ...own, jobId: id },
        ]);
        expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, completed: 1 });
      }),
    ),
  );

  it('rejects options that make no sense', () => {
    const queue = makeQueue();
    for (const options of [
      { maxAttemptsStarted: 0 },
      { maxAttemptsStarted: 1.5 },
      { removeOnComplete: { count: -1 } },
      { removeOnFail: { age: Number.NaN } },
      { removeOnFail: { age: Infinity } },
    ]) {
      expect(() => JobWorker.make(queue, () => Effect.void, options)).toThrow(RangeError);
    }
  });
});
