import { describe, expect, it } from '@effect/vitest';
import { Data, Duration, Effect, Option, Schema } from 'effect';
import type { Scope } from 'effect';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { RetryLaterError, UnrecoverableError } from '../../src/job/job.error.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { JobDefaults } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import type { JobContext } from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, awaitState, eventually, FAST, NO_JOBS } from '../support/job-test.util.ts';
import { timed, wrapBackend } from '../support/worker-test.util.ts';

const Task = Schema.Struct({ kind: Schema.String });
type Task = typeof Task.Type;

class PaymentDeclinedError extends Data.TaggedError('PaymentDeclinedError')<{ readonly message: string }> {}

class UnreadableError extends Error {
  public override get message(): string {
    throw new Error('no message');
  }
}

function makeQueue(defaults: JobDefaults = {}) {
  return JobQueue.define({
    name: uniqueQueueName('task-run'),
    payload: Task,
    result: Schema.String,
    defaults: { backoff: { type: 'fixed', delay: 20 }, ...defaults },
  });
}

/** Records when each run of each job started, keyed by job id. */
function makeRunLog() {
  const startedAt = new Map<string, Array<number>>();
  return {
    startedAt,
    /** Records a run and returns how many times the job has now run. */
    record: (id: string): number => {
      const runs = startedAt.get(id) ?? [];
      runs.push(Date.now());
      startedAt.set(id, runs);
      return runs.length;
    },
    runs: (id: string): number => startedAt.get(id)?.length ?? 0,
    gaps: (id: string): Array<number> => {
      const runs = startedAt.get(id) ?? [];
      return runs.slice(1).map((at, i) => at - (runs[i] ?? 0));
    },
  };
}

/** The backend in context, and the delay in milliseconds of every retry a worker given it asks for, by job id. */
function recordRetryDelays() {
  const delays = new Map<string, Array<number>>();
  return Effect.map(
    wrapBackend((backend) => ({
      retry: (queue, retry) => {
        delays.set(retry.id, [...(delays.get(retry.id) ?? []), retry.delayMs]);
        return backend.retry(queue, retry);
      },
    })),
    (backend) => ({ backend, delays }),
  );
}

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`JobWorker retries on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>, timeout = 15_000) {
      it.live(title, () => runTest(backendLayer, body), timeout);
    }

    // Regression: on Postgres the reason could not be stored, so the job was never settled and ended up stalled.
    test(
      'fails a job whose error message has a NUL character, with the message',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 2 });
        const log = makeRunLog();
        yield* JobWorker.run(
          queue,
          ({ id }) => {
            log.record(id);
            return Effect.fail(new Error('upstream replied \u0000 garbage'));
          },
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch({ kind: 'nul' });
        const job = yield* awaitState(queue, id, JobState.FAILED);
        expect(job.attemptsMade).toBe(2);
        expect(job.stalledCount).toBe(0);
        expect(job.failedReason).toContain('upstream replied');
        expect(job.failedReason).toContain('garbage');
        expect(log.runs(id)).toBe(2);
      }),
    );

    test(
      'retries, then fails, a job whose failure throws when it is read',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 2 });
        yield* JobWorker.run(
          queue,
          ({ payload }) => {
            // No prototype means no `toString`, and JSON has no BigInt.
            const noPrototype = Object.assign(Object.create(null) as object, { amount: 10n });
            return Effect.fail(payload.kind === 'getter' ? new UnreadableError() : noPrototype);
          },
          FAST,
        ).pipe(Effect.forkScoped);
        for (const [kind, reason] of [
          ['no-prototype', '{"amount":"10n"}'],
          ['getter', 'cannot be described'],
        ] as const) {
          const { id } = yield* queue.dispatch({ kind });
          const job = yield* awaitState(queue, id, JobState.FAILED);
          expect(job.attemptsMade).toBe(2);
          expect(job.stalledCount).toBe(0);
          expect(job.failedReason).toContain(reason);
        }
      }),
    );

    test(
      'retries a handler that throws before returning its Effect, then fails the job with the error',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 2 });
        const log = makeRunLog();
        yield* JobWorker.run(
          queue,
          ({ id }): Effect.Effect<string> => {
            log.record(id);
            throw new Error('thrown synchronously');
          },
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch({ kind: 'throw' });
        // With the default 30 second lock, only a settled failure gets here in time: a stalled job would not.
        const job = yield* awaitState(queue, id, JobState.FAILED);
        expect(job.attemptsMade).toBe(2);
        expect(job.stalledCount).toBe(0);
        expect(job.failedReason).toContain('thrown synchronously');
        expect(log.runs(id)).toBe(2);
      }),
    );

    test(
      'keeps processing after a handler throws synchronously',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 1 });
        yield* JobWorker.run(
          queue,
          ({ payload }) => {
            if (payload.kind === 'throw') {
              throw new TypeError('not a function');
            }
            return Effect.succeed('ok');
          },
          FAST,
        ).pipe(Effect.forkScoped);
        const [bad, good] = yield* queue.dispatchMany([{ payload: { kind: 'throw' } }, { payload: { kind: 'ok' } }]);
        expect((yield* awaitState(queue, bad?.id ?? '', JobState.FAILED)).failedReason).toContain('not a function');
        expect((yield* awaitState(queue, good?.id ?? '', JobState.COMPLETED)).result).toBe('ok');
      }),
    );

    test(
      'retries a handler that dies, then fails the job with the defect as the reason',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 2 });
        const log = makeRunLog();
        yield* JobWorker.run(
          queue,
          ({ id }) => Effect.sync(() => log.record(id)).pipe(Effect.andThen(Effect.die(new Error('defect boom')))),
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch({ kind: 'die' });
        const job = yield* awaitState(queue, id, JobState.FAILED);
        expect(job.attemptsMade).toBe(2);
        expect(job.failedReason).toContain('defect boom');
        expect(log.runs(id)).toBe(2);
      }),
    );

    test(
      'describes failures that are not Error instances in the failed reason',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 1 });
        const failures: Record<string, Effect.Effect<never, unknown>> = {
          string: Effect.fail('plain string failure'),
          object: Effect.fail({ code: 42, hint: 'object failure' }),
          tagged: Effect.fail(new PaymentDeclinedError({ message: 'card declined' })),
          nothing: Effect.fail(undefined),
        };
        yield* JobWorker.run(queue, ({ payload }) => failures[payload.kind] ?? Effect.succeed('ok'), {
          ...FAST,
          concurrency: 4,
        }).pipe(Effect.forkScoped);
        const added = yield* queue.dispatchMany(
          Object.keys(failures).map((kind) => ({ payload: { kind }, options: { jobId: kind } })),
        );
        for (const { id } of added) {
          yield* awaitState(queue, id, JobState.FAILED);
        }
        const reason = (id: string) =>
          Effect.map(queue.getJob(id), (job) => Option.getOrThrow(job).failedReason ?? '<none>');
        expect(yield* reason('string')).toContain('plain string failure');
        expect(yield* reason('object')).toContain('"code":42');
        expect(yield* reason('object')).toContain('object failure');
        expect(yield* reason('tagged')).toContain('PaymentDeclinedError');
        expect(yield* reason('tagged')).toContain('card declined');
        expect((yield* reason('nothing')).length).toBeGreaterThan(0);
        expect(yield* reason('nothing')).not.toBe('<none>');
      }),
    );

    test(
      'fails a job at once when its result does not fit the result schema',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 5 });
        const log = makeRunLog();
        yield* JobWorker.run(
          queue,
          ({ id }) => Effect.sync(() => log.record(id)).pipe(Effect.as({ not: 'a string' } as never)),
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch({ kind: 'bad-result' });
        const job = yield* awaitState(queue, id, JobState.FAILED);
        expect(job.attemptsMade).toBe(1);
        expect(job.failedReason).toContain('invalid result');
        expect(job.result).toBeUndefined();
        expect(log.runs(id)).toBe(1);
      }),
    );

    test(
      'runs a job exactly as many times as its attempts, which a dispatch can override',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 2 });
        const log = makeRunLog();
        yield* JobWorker.run(
          queue,
          ({ attempt, id, maxAttempts }) =>
            Effect.sync(() => log.record(id)).pipe(
              Effect.andThen(Effect.fail(new Error(`attempt ${attempt} of ${maxAttempts}`))),
            ),
          { ...FAST, concurrency: 3 },
        ).pipe(Effect.forkScoped);
        const { id: once } = yield* queue.dispatch({ kind: 'fail' }, { attempts: 1 });
        const { id: byDefault } = yield* queue.dispatch({ kind: 'fail' });
        const { id: fourTimes } = yield* queue.dispatch({ kind: 'fail' }, { attempts: 4 });
        const expected = [
          [once, 1],
          [byDefault, 2],
          [fourTimes, 4],
        ] as const;
        for (const [id, attempts] of expected) {
          const job = yield* awaitState(queue, id, JobState.FAILED);
          expect(job.attemptsMade).toBe(attempts);
          expect(job.attemptsStarted).toBe(attempts);
          expect(job.failedReason).toContain(`attempt ${attempts} of ${attempts}`);
        }
        // Nothing runs again once a job has failed for good.
        yield* Effect.sleep('150 millis');
        expect(expected.map(([id]) => log.runs(id))).toEqual([1, 2, 4]);
      }),
    );

    test(
      'waits out a fixed backoff in the delayed state, keeping the failure reason',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 3, backoff: { type: 'fixed', delay: 300 } });
        const log = makeRunLog();
        yield* JobWorker.run(
          queue,
          ({ id }) => (log.record(id) < 3 ? Effect.fail(new Error('not yet')) : Effect.succeed('done')),
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch({ kind: 'flaky' });
        const waiting = yield* awaitState(queue, id, JobState.DELAYED, '2 seconds');
        expect(waiting.attemptsMade).toBe(1);
        expect(waiting.failedReason).toContain('not yet');
        expect(waiting.finishedAt).toBeUndefined();
        // Due one backoff after the failure, which came no earlier than the claim.
        expect((waiting.processAt ?? 0) - (waiting.processedAt ?? 0)).toBeGreaterThanOrEqual(300);
        expect((waiting.processAt ?? 0) - (waiting.processedAt ?? 0)).toBeLessThan(1_500);

        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job.attemptsMade).toBe(3);
        expect(job.result).toBe('done');
        // The last failure stays on the job, so a completed job still shows what its retries were for.
        expect(job.failedReason).toContain('not yet');
        const gaps = log.gaps(id);
        expect(gaps).toHaveLength(2);
        for (const gap of gaps) {
          expect(gap).toBeGreaterThanOrEqual(295);
          expect(gap).toBeLessThan(1_500);
        }
      }),
    );

    test(
      'doubles the wait between attempts with exponential backoff set on the dispatch',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 2 });
        const log = makeRunLog();
        yield* JobWorker.run(
          queue,
          ({ id }) => Effect.sync(() => log.record(id)).pipe(Effect.andThen(Effect.fail(new Error('always')))),
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch(
          { kind: 'fail' },
          { attempts: 4, backoff: { type: 'exponential', delay: 80 } },
        );
        const job = yield* awaitState(queue, id, JobState.FAILED);
        expect(job.options.backoff).toEqual({ type: 'exponential', delay: 80 });
        const [first = 0, second = 0, third = 0, ...rest] = log.gaps(id);
        expect(rest).toHaveLength(0);
        expect(first).toBeGreaterThanOrEqual(75);
        expect(second).toBeGreaterThanOrEqual(155);
        expect(third).toBeGreaterThanOrEqual(315);
        // Generous upper bounds: each wait is its own delay, not the next one's.
        expect(first).toBeLessThan(155 + 400);
        expect(second).toBeLessThan(315 + 400);
        expect(third).toBeLessThan(320 + 800);
      }),
    );

    test(
      'caps exponential backoff at maxDelay',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 4, backoff: { type: 'exponential', delay: 50, maxDelay: 60 } });
        const log = makeRunLog();
        yield* JobWorker.run(
          queue,
          ({ id }) => Effect.sync(() => log.record(id)).pipe(Effect.andThen(Effect.fail(new Error('always')))),
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch({ kind: 'fail' });
        const [elapsed] = yield* timed(awaitState(queue, id, JobState.FAILED));
        // Uncapped, the three waits would total 50 + 100 + 200 = 350 ms; capped they total 170 ms.
        const total = log.gaps(id).reduce((sum, gap) => sum + gap, 0);
        expect(log.runs(id)).toBe(4);
        expect(total).toBeGreaterThanOrEqual(165);
        expect(elapsed).toBeLessThan(2_000);
        for (const gap of log.gaps(id).slice(1)) {
          expect(gap).toBeGreaterThanOrEqual(55);
        }
      }),
    );

    test(
      'retries at once, through the waiting state, when the backoff is zero',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 2, backoff: { type: 'fixed', delay: 0 } });
        const log = makeRunLog();
        yield* JobWorker.run(
          queue,
          ({ id }) =>
            // Pausing first makes the retried job observable where it lands: nothing claims it until the resume.
            log.record(id) === 1
              ? queue.pause().pipe(Effect.andThen(Effect.fail(new Error('first try'))))
              : Effect.succeed('done'),
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch({ kind: 'flaky' });
        const waiting = yield* eventually(
          Effect.map(queue.getJob(id), Option.getOrThrow),
          (job) => job.attemptsMade === 1,
        );
        expect(waiting.state).toBe(JobState.WAITING);
        expect(waiting.failedReason).toContain('first try');
        yield* Effect.sleep('250 millis');
        expect(log.runs(id)).toBe(1);
        expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, waiting: 1 });

        yield* queue.resume();
        const [elapsed, job] = yield* timed(awaitState(queue, id, JobState.COMPLETED));
        expect(job.attemptsMade).toBe(2);
        expect(elapsed).toBeLessThan(1_000);
      }),
    );

    test(
      'interrupts a handler that overruns the timeout, and leaves one that finishes in time alone',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 1 });
        const interrupted: Array<string> = [];
        yield* JobWorker.run(
          queue,
          ({ payload }) =>
            payload.kind === 'slow'
              ? Effect.never.pipe(Effect.onInterrupt(() => Effect.sync(() => interrupted.push(payload.kind))))
              : Effect.sleep('30 millis').pipe(Effect.as('in time')),
          { ...FAST, concurrency: 2, timeout: '150 millis' },
        ).pipe(Effect.forkScoped);
        const [slow, quick] = yield* queue.dispatchMany([
          { payload: { kind: 'slow' } },
          { payload: { kind: 'quick' } },
        ]);
        expect((yield* awaitState(queue, quick?.id ?? '', JobState.COMPLETED)).result).toBe('in time');
        const job = yield* awaitState(queue, slow?.id ?? '', JobState.FAILED);
        expect(job.failedReason).toContain('JobTimeoutError');
        expect(job.failedReason).toContain('timed out after');
        expect(job.attemptsMade).toBe(1);
        expect((job.finishedAt ?? 0) - (job.processedAt ?? 0)).toBeGreaterThanOrEqual(145);
        expect(interrupted).toEqual(['slow']);
      }),
    );

    test(
      'fails a job for good on an UnrecoverableError from a later attempt',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 5 });
        const log = makeRunLog();
        yield* JobWorker.run(
          queue,
          ({ id }) =>
            log.record(id) === 1
              ? Effect.fail(new Error('transient'))
              : Effect.fail(new UnrecoverableError({ message: 'account closed' })),
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch({ kind: 'fail' });
        const job = yield* awaitState(queue, id, JobState.FAILED);
        expect(job.attemptsMade).toBe(2);
        expect(job.failedReason).toContain('account closed');
        yield* Effect.sleep('100 millis');
        expect(log.runs(id)).toBe(2);
      }),
    );

    test(
      'holds a job for the delay of a RetryLaterError, storing its reason and no attempt',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 1 });
        const log = makeRunLog();
        yield* JobWorker.run(
          queue,
          ({ id }) =>
            log.record(id) === 1
              ? Effect.fail(new RetryLaterError({ delay: '300 millis', reason: 'rate limited upstream' }))
              : Effect.succeed('done'),
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch({ kind: 'later' });
        const held = yield* awaitState(queue, id, JobState.DELAYED, '2 seconds');
        expect(held.attemptsMade).toBe(0);
        expect(held.attemptsStarted).toBe(1);
        expect(held.failedReason).toBe('rate limited upstream');
        expect((held.processAt ?? 0) - (held.processedAt ?? 0)).toBeGreaterThanOrEqual(300);

        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job.attemptsMade).toBe(1);
        expect(job.attemptsStarted).toBe(2);
        expect(log.gaps(id)[0]).toBeGreaterThanOrEqual(295);
      }),
    );

    test(
      'still fails a job normally after it was released by a RetryLaterError',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 2 });
        const log = makeRunLog();
        yield* JobWorker.run(
          queue,
          ({ attempt, id }) =>
            log.record(id) <= 2
              ? Effect.fail(new RetryLaterError({ delay: '20 millis' }))
              : Effect.fail(new Error(`broken on attempt ${attempt}`)),
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch({ kind: 'later' });
        const job = yield* awaitState(queue, id, JobState.FAILED);
        // Two releases, then both real attempts.
        expect(job.attemptsStarted).toBe(4);
        expect(job.attemptsMade).toBe(2);
        expect(job.failedReason).toContain('broken on attempt 2');
      }),
    );

    test(
      'releases a job at once when a RetryLaterError carries an invalid delay',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 1 });
        const log = makeRunLog();
        const invalid: ReadonlyArray<never> = ['soon' as never, -5 as never, Number.NaN as never];
        yield* JobWorker.run(
          queue,
          ({ id }) => {
            const delay = invalid[log.record(id) - 1];
            return delay === undefined ? Effect.succeed('done') : Effect.fail(new RetryLaterError({ delay }));
          },
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch({ kind: 'later' });
        const [elapsed, job] = yield* timed(awaitState(queue, id, JobState.COMPLETED));
        expect(job.attemptsMade).toBe(1);
        expect(job.attemptsStarted).toBe(4);
        expect(elapsed).toBeLessThan(2_000);
      }),
    );

    test(
      'releases a job whose handler interrupts itself, without spending an attempt',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 1 });
        const log = makeRunLog();
        yield* JobWorker.run(
          queue,
          ({ id }) => (log.record(id) === 1 ? Effect.interrupt : Effect.succeed('done')),
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch({ kind: 'interrupt' });
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job.attemptsMade).toBe(1);
        expect(job.attemptsStarted).toBe(2);
        expect(job.failedReason).toBeUndefined();
        expect(log.runs(id)).toBe(2);
      }),
    );

    test(
      'waits as long as the worker backoff function says, and as the job says when it returns undefined',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 4 });
        const { backend, delays } = yield* recordRetryDelays();
        yield* JobWorker.run(queue, () => Effect.fail(new PaymentDeclinedError({ message: 'no' })), {
          ...FAST,
          backoff: ({ attempt, payload }) => (payload.kind === 'report' ? 4 ** attempt : undefined),
        }).pipe(Effect.provideService(QueueBackend, backend), Effect.forkScoped);
        const [report, other] = yield* queue.dispatchMany([
          { payload: { kind: 'report' } },
          { payload: { kind: 'other' } },
        ]);
        yield* awaitState(queue, report?.id ?? '', JobState.FAILED);
        yield* awaitState(queue, other?.id ?? '', JobState.FAILED);
        expect(delays.get(report?.id ?? '')).toEqual([4, 16, 64]);
        expect(delays.get(other?.id ?? '')).toEqual([20, 20, 20]);
      }),
    );

    test(
      'gives the backoff function the error, and only asks it about attempts that will be retried',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 2 });
        const asked: Array<readonly [string, number, unknown]> = [];
        const defect = new TypeError('not a function');
        yield* JobWorker.run(
          queue,
          ({
            attempt,
            payload,
          }): Effect.Effect<string, PaymentDeclinedError | UnrecoverableError | RetryLaterError> => {
            switch (payload.kind) {
              case 'declined':
                return Effect.fail(new PaymentDeclinedError({ message: 'no' }));
              case 'defect':
                return Effect.die(defect);
              case 'unrecoverable':
                return Effect.fail(new UnrecoverableError({ message: 'never' }));
              default:
                return attempt === 1 && asked.length < 2
                  ? Effect.fail(new RetryLaterError({ delay: 10 }))
                  : Effect.succeed('ok');
            }
          },
          {
            ...FAST,
            backoff: ({ attempt, payload }, error) => {
              asked.push([payload.kind, attempt, error]);
              return '5 millis';
            },
          },
        ).pipe(Effect.forkScoped);
        const { id: later } = yield* queue.dispatch({ kind: 'later' });
        const failing = yield* queue.dispatchMany(
          ['declined', 'defect', 'unrecoverable'].map((kind) => ({ payload: { kind } })),
        );
        for (const { id } of failing) {
          yield* awaitState(queue, id, JobState.FAILED);
        }
        yield* awaitState(queue, later, JobState.COMPLETED);
        expect(asked.map(([kind, attempt]) => [kind, attempt]).sort()).toEqual([
          ['declined', 1],
          ['defect', 1],
        ]);
        expect(asked.find(([kind]) => kind === 'declined')?.[2]).toBeInstanceOf(PaymentDeclinedError);
        expect(asked.find(([kind]) => kind === 'defect')?.[2]).toBe(defect);
      }),
    );

    test(
      "uses the job's own backoff when the backoff function throws or returns an invalid delay",
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 2 });
        const { backend, delays } = yield* recordRetryDelays();
        yield* JobWorker.run(queue, () => Effect.fail(new Error('boom')), {
          ...FAST,
          backoff: ({ payload }) => {
            switch (payload.kind) {
              case 'nan':
                return Number.NaN;
              case 'negative':
                return -1;
              case 'infinite':
                return Duration.infinity;
              default:
                throw new Error('bug in the backoff function');
            }
          },
        }).pipe(Effect.provideService(QueueBackend, backend), Effect.forkScoped);
        const added = yield* queue.dispatchMany(
          ['nan', 'negative', 'infinite', 'throws'].map((kind) => ({ payload: { kind } })),
        );
        for (const { id } of added) {
          const job = yield* awaitState(queue, id, JobState.FAILED);
          expect(job.attemptsMade).toBe(2);
          expect(job.stalledCount).toBe(0);
          expect(job.failedReason).toContain('boom');
        }
        expect(added.map(({ id }) => delays.get(id))).toEqual([[20], [20], [20], [20]]);
      }),
    );

    test(
      'completes every job when many fail once and wait out a backoff',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 2, backoff: { type: 'fixed', delay: 40 } });
        const log = makeRunLog();
        yield* JobWorker.run(
          queue,
          ({ id }) => (log.record(id) === 1 ? Effect.fail(new Error('first try')) : Effect.succeed('done')),
          { ...FAST, concurrency: 5 },
        ).pipe(Effect.forkScoped);
        const added = yield* queue.dispatchMany(Array.from({ length: 30 }, () => ({ payload: { kind: 'flaky' } })));
        yield* eventually(queue.getCounts(), (counts) => counts.completed === 30, '10 seconds');
        expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, completed: 30 });
        expect(added.map(({ id }) => log.runs(id))).toEqual(Array.from({ length: 30 }, () => 2));
      }),
    );

    test(
      'completes every job when many fail once with no backoff',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 2, backoff: { type: 'fixed', delay: 0 } });
        const log = makeRunLog();
        yield* JobWorker.run(
          queue,
          ({ id }) => (log.record(id) === 1 ? Effect.fail(new Error('first try')) : Effect.succeed('done')),
          { ...FAST, concurrency: 5 },
        ).pipe(Effect.forkScoped);
        const added = yield* queue.dispatchMany(Array.from({ length: 30 }, () => ({ payload: { kind: 'flaky' } })));
        yield* eventually(queue.getCounts(), (counts) => counts.completed === 30, '10 seconds');
        expect(added.map(({ id }) => log.runs(id))).toEqual(Array.from({ length: 30 }, () => 2));
      }),
    );

    test(
      'runs a failed job again with its attempts reset on retryJob, once the queue is resumed',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 2 });
        const log = makeRunLog();
        let isFixed = false;
        yield* JobWorker.run(
          queue,
          ({ attempt, id }: JobContext<Task>) =>
            Effect.sync(() => log.record(id)).pipe(
              Effect.andThen(isFixed ? Effect.succeed(`fixed on attempt ${attempt}`) : Effect.fail(new Error('bug'))),
            ),
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch({ kind: 'fail' });
        const failed = yield* awaitState(queue, id, JobState.FAILED);
        expect(failed.attemptsMade).toBe(2);

        isFixed = true;
        yield* queue.pause();
        expect(yield* queue.retryJob(id)).toBe(true);
        yield* Effect.sleep('250 millis');
        const requeued = Option.getOrThrow(yield* queue.getJob(id));
        expect(requeued.state).toBe(JobState.WAITING);
        expect(requeued.attemptsMade).toBe(0);
        expect(log.runs(id)).toBe(2);

        yield* queue.resume();
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job.result).toBe('fixed on attempt 1');
        expect(job.attemptsMade).toBe(1);
        expect(log.runs(id)).toBe(3);
        expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, completed: 1 });
        expect(yield* queue.retryJob(id)).toBe(false);
      }),
    );
  });
}
