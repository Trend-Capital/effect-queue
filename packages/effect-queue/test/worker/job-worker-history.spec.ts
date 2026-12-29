import { describe, expect, it } from '@effect/vitest';
import { Data, Deferred, Effect, Exit, Logger, Option, Schema, Scope } from 'effect';
import { QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import type { QueueBackendShape } from '../../src/backend/queue-backend.service.ts';
import { AttemptOutcome } from '../../src/job/job-history.type.ts';
import * as JobType from '../../src/job/job-type.definition.ts';
import { RateLimitedError, RetryLaterError, UnrecoverableError } from '../../src/job/job.error.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { JobDefaults } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, awaitState, eventually, FAST } from '../support/job-test.util.ts';
import { wrapBackend } from '../support/worker-test.util.ts';

class MailError extends Data.TaggedError('MailError')<{ readonly message: string; readonly password: string }> {}

function makeQueue(defaults: JobDefaults = {}) {
  return JobQueue.define({
    name: uniqueQueueName('task-history'),
    payload: Schema.String,
    defaults: { attempts: 1, backoff: { type: 'fixed', delay: 1 }, ...defaults },
  });
}
type Queue = ReturnType<typeof makeQueue>;

const textsOf = (queue: Queue, id: string, limit = 10_000) =>
  Effect.map(queue.getLogs(id, { limit }), ({ lines }) => lines.map(({ text }) => text));

/** Counts the calls of the store that a job's history takes. */
const countingBackend = Effect.gen(function* () {
  const calls = { appendLogs: 0, notes: 0 };
  const countNote = (note: unknown) => {
    calls.notes += note === undefined ? 0 : 1;
  };
  const backend = yield* wrapBackend((real): Partial<QueueBackendShape> => ({
    appendLogs: (name, options) => {
      calls.appendLogs++;
      return real.appendLogs(name, options);
    },
    complete: (name, options) => {
      countNote(options.note);
      return real.complete(name, options);
    },
  }));
  return { calls, backend };
});

for (const [backendName, layer] of Object.entries(ALL_BACKENDS)) {
  describe(`the history that a worker writes on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
      it.live(title, () => runTest(layer, body), 20_000);
    }

    test(
      'has the error of each failed attempt, with its tag, stack and spans, and none of its other fields',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 3 });
        yield* JobWorker.run(
          queue,
          ({ attempt }): Effect.Effect<void, MailError | string> =>
            attempt === 1
              ? Effect.fail(new MailError({ message: 'refused', password: 'hunter2' })).pipe(
                  Effect.withSpan('send-mail'),
                )
              : attempt === 2
                ? Effect.die(new TypeError('no such field', { cause: 'a typo' }))
                : Effect.fail('just text'),
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch('a');
        yield* awaitState(queue, id, JobState.FAILED);

        const attempts = yield* queue.getAttempts(id);
        expect(attempts).toMatchObject([
          { number: 1, outcome: AttemptOutcome.RETRIED, error: { tag: 'MailError', message: 'refused' } },
          {
            number: 2,
            outcome: AttemptOutcome.RETRIED,
            error: { tag: 'TypeError', message: 'no such field', cause: { message: 'a typo' } },
          },
          { number: 3, outcome: AttemptOutcome.FAILED, error: { message: 'just text' } },
        ]);
        expect(new Set(attempts.map(({ worker }) => worker)).size).toBe(1);
        expect(attempts[0]?.worker).toEqual(expect.any(String));
        expect(attempts[0]?.error?.stack).toContain('job-worker-history.spec.ts');
        expect(attempts[0]?.error?.stack).toContain('send-mail');
        expect(attempts[1]?.error?.stack).toContain('job-worker-history.spec.ts');
        expect(JSON.stringify(attempts)).not.toContain('hunter2');
      }),
    );

    test(
      'has the runs that end by a timeout, a release, a bad payload or an UnrecoverableError',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 2 });
        yield* JobWorker.run(
          queue,
          ({ payload, record }): Effect.Effect<void, RetryLaterError | UnrecoverableError> => {
            switch (payload) {
              case 'slow':
                return Effect.never;
              case 'later':
                return record.attemptsStarted < 3
                  ? Effect.fail(new RetryLaterError({ delay: 1, reason: `rate limited ${'x'.repeat(5_000)}` }))
                  : Effect.void;
              default:
                return Effect.fail(new UnrecoverableError({ message: 'never' }));
            }
          },
          { ...FAST, timeout: '50 millis', concurrency: 4 },
        ).pipe(Effect.forkScoped);
        const other = JobQueue.define({ name: queue.name, payload: Schema.Number, defaults: { attempts: 5 } });
        const slow = yield* queue.dispatch('slow');
        const later = yield* queue.dispatch('later');
        const never = yield* queue.dispatch('never');
        const invalid = yield* other.dispatch(1);
        yield* awaitState(queue, slow.id, JobState.FAILED);
        yield* awaitState(queue, later.id, JobState.COMPLETED);
        yield* awaitState(queue, never.id, JobState.FAILED);
        yield* awaitState(other, invalid.id, JobState.FAILED);

        expect(yield* queue.getAttempts(slow.id)).toMatchObject([
          { outcome: AttemptOutcome.RETRIED, error: { tag: 'JobTimeoutError' } },
          { outcome: AttemptOutcome.FAILED, error: { tag: 'JobTimeoutError' } },
        ]);
        expect(yield* queue.getAttempts(later.id)).toMatchObject([
          {
            number: 2,
            count: 2,
            outcome: AttemptOutcome.RELEASED,
            error: { tag: 'RetryLaterError', message: expect.stringMatching(/^rate limited x+… /) as string },
          },
        ]);
        expect(yield* queue.getAttempts(never.id)).toMatchObject([
          { outcome: AttemptOutcome.FAILED, error: { tag: 'UnrecoverableError', message: 'never' } },
        ]);
        expect(yield* other.getAttempts(invalid.id)).toMatchObject([
          { outcome: AttemptOutcome.FAILED, error: { tag: 'SchemaError' } },
        ]);
      }),
    );

    test(
      'has the run that a RateLimitedError ends',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* JobWorker.run(
          queue,
          ({ record }): Effect.Effect<void, RateLimitedError> =>
            record.attemptsStarted === 1
              ? Effect.fail(new RateLimitedError({ delay: '50 millis', reason: 'slow down' }))
              : Effect.void,
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch('a');
        yield* awaitState(queue, id, JobState.COMPLETED);
        expect(yield* queue.getAttempts(id)).toMatchObject([
          {
            number: 1,
            outcome: AttemptOutcome.RELEASED,
            worker: expect.any(String) as string,
            error: { tag: 'RateLimitedError', message: 'slow down' },
          },
        ]);
      }),
    );

    test(
      'has the runs and the log of a job that is taken by hand',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 2 });
        const { id } = yield* queue.dispatch('a');
        const next = Effect.map(JobWorker.take(queue, { waitFor: '5 seconds' }), Option.getOrThrow);
        const first = yield* next;
        yield* first.log('one');
        yield* first.fail(new MailError({ message: 'refused', password: 'hunter2' }));
        const second = yield* next;
        yield* second.log('two');
        yield* second.release({ reason: 'closed today' });
        const third = yield* next;
        yield* third.log('three');
        yield* third.complete();
        yield* third.log('too late');

        expect(yield* queue.getAttempts(id)).toMatchObject([
          { number: 1, outcome: AttemptOutcome.RETRIED, error: { tag: 'MailError', message: 'refused' } },
          { number: 2, outcome: AttemptOutcome.RELEASED, error: { message: 'closed today' } },
        ]);
        expect((yield* queue.getLogs(id)).lines).toMatchObject([
          { text: 'one', attempt: 1 },
          { text: 'two', attempt: 2 },
          { text: 'three', attempt: 3 },
        ]);
      }),
    );

    test(
      'goes on for a job taken by hand that the store could not settle',
      Effect.gen(function* () {
        const queue = makeQueue();
        const { id } = yield* queue.dispatch('a');
        let isDown = true;
        const flaky = yield* wrapBackend((real) => ({
          complete: (name, options) =>
            isDown ? Effect.fail(new QueueBackendError({ message: 'down' })) : real.complete(name, options),
        }));
        const lease = yield* Effect.provideService(
          Effect.map(JobWorker.take(queue), Option.getOrThrow),
          QueueBackend,
          flaky,
        );
        yield* lease.log('before');
        expect((yield* Effect.flip(lease.complete()))._tag).toBe('QueueBackendError');
        yield* lease.log('after');
        isDown = false;
        yield* lease.complete();
        expect(yield* textsOf(queue, id)).toEqual(['before', 'after']);
      }),
    );

    test(
      'has the runs that a cancellation or a shutdown ends, and their log',
      Effect.gen(function* () {
        const queue = makeQueue();
        const scope = yield* Scope.make();
        yield* JobWorker.run(queue, ({ log, payload }) => Effect.andThen(log(`${payload} is here`), Effect.never), {
          ...FAST,
          concurrency: 2,
          shutdownTimeout: 0,
        }).pipe(Effect.forkIn(scope));
        const cancelled = yield* queue.dispatch('cancelled');
        const released = yield* queue.dispatch('released');
        yield* awaitState(queue, cancelled.id, JobState.ACTIVE);
        yield* awaitState(queue, released.id, JobState.ACTIVE);
        yield* queue.cancel(cancelled.id, { reason: 'enough' });
        yield* awaitState(queue, cancelled.id, JobState.CANCELLED);
        yield* Scope.close(scope, Exit.void);

        expect(yield* queue.getAttempts(cancelled.id)).toMatchObject([
          { number: 1, outcome: AttemptOutcome.CANCELLED },
        ]);
        // It can be the second run: the claim for the slot of the cancelled job may be under way, take it and put it back.
        expect(yield* queue.getAttempts(released.id)).toMatchObject([
          { outcome: AttemptOutcome.RELEASED, error: undefined },
        ]);
        expect(yield* textsOf(queue, cancelled.id)).toEqual(['cancelled is here']);
        expect(yield* textsOf(queue, released.id)).toEqual(['released is here']);
      }),
    );

    test(
      'sends and stores nothing for a job that completes the first time',
      Effect.gen(function* () {
        const queue = makeQueue();
        const { backend, calls } = yield* countingBackend;
        yield* JobWorker.run(queue, () => Effect.void, FAST).pipe(
          Effect.provideService(QueueBackend, backend),
          Effect.forkScoped,
        );
        const { id } = yield* queue.dispatch('a');
        yield* awaitState(queue, id, JobState.COMPLETED);
        expect(calls).toEqual({ appendLogs: 0, notes: 0 });
        expect(yield* queue.getAttempts(id)).toEqual([]);
        expect(yield* queue.getLogs(id)).toEqual({ lines: [], total: 0, dropped: 0 });
      }),
    );

    test(
      'has the completed runs, or no runs, as recordAttempts says',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 2, recordAttempts: 'all' });
        yield* JobWorker.run(queue, ({ attempt }) => (attempt === 1 ? Effect.fail('once') : Effect.void), FAST).pipe(
          Effect.forkScoped,
        );
        const all = yield* queue.dispatch('a');
        const none = yield* queue.dispatch('a', { recordAttempts: 'none' });
        yield* awaitState(queue, all.id, JobState.COMPLETED);
        yield* awaitState(queue, none.id, JobState.COMPLETED);
        expect(yield* queue.getAttempts(all.id)).toMatchObject([
          { number: 1, outcome: AttemptOutcome.RETRIED },
          { number: 2, outcome: AttemptOutcome.COMPLETED, error: undefined },
        ]);
        expect(yield* queue.getAttempts(none.id)).toEqual([]);
      }),
    );

    test(
      'keeps every line, in order, of a handler that logs fast and then fails, in few calls',
      Effect.gen(function* () {
        const queue = makeQueue({ keepLogs: 5_000 });
        const { backend, calls } = yield* countingBackend;
        const lines = Array.from({ length: 3_000 }, (_, i) => `line ${i}`);
        yield* JobWorker.run(
          queue,
          ({ log }) => Effect.andThen(Effect.forEach(lines, log, { discard: true }), Effect.fail('after the last')),
          FAST,
        ).pipe(Effect.provideService(QueueBackend, backend), Effect.forkScoped);
        const { id } = yield* queue.dispatch('a');
        yield* awaitState(queue, id, JobState.FAILED);
        // The job is settled after its last line is stored, so there is nothing to wait for.
        expect(yield* textsOf(queue, id)).toEqual(lines);
        expect(calls.appendLogs).toBeLessThan(50);
      }),
    );

    test(
      'has a line about when it is logged, while the handler goes on',
      Effect.gen(function* () {
        const queue = makeQueue();
        const mayEnd = yield* Deferred.make<void>();
        yield* JobWorker.run(
          queue,
          ({ log }) => log('started').pipe(Effect.andThen(Deferred.await(mayEnd)), Effect.andThen(log('ended'))),
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch('a');
        yield* eventually(textsOf(queue, id), (texts) => texts.length === 1);
        yield* Deferred.succeed(mayEnd, undefined);
        yield* awaitState(queue, id, JobState.COMPLETED);
        expect(yield* textsOf(queue, id)).toEqual(['started', 'ended']);
      }),
    );

    test(
      'has the last lines of a job that logs more than keepLogs, and none for keepLogs: 0',
      Effect.gen(function* () {
        const queue = makeQueue({ keepLogs: 10 });
        yield* JobWorker.run(
          queue,
          ({ log }) =>
            Effect.forEach(
              Array.from({ length: 1_005 }, (_, i) => String(i)),
              log,
              { discard: true },
            ),
          FAST,
        ).pipe(Effect.forkScoped);
        const some = yield* queue.dispatch('a');
        const none = yield* queue.dispatch('a', { keepLogs: 0 });
        yield* awaitState(queue, some.id, JobState.COMPLETED);
        yield* awaitState(queue, none.id, JobState.COMPLETED);
        const page = yield* queue.getLogs(some.id);
        expect(page.lines.map(({ text }) => text)).toEqual(Array.from({ length: 10 }, (_, i) => String(995 + i)));
        expect(page).toMatchObject({ total: 10, dropped: 995 });
        expect(yield* queue.getLogs(none.id)).toEqual({ lines: [], total: 0, dropped: 0 });
      }),
    );

    test(
      'has nothing of a handler that lost its lock',
      Effect.gen(function* () {
        const queue = makeQueue();
        const mayLog = yield* Deferred.make<void>();
        const hasLogged = yield* Deferred.make<void>();
        // Its lock lapses, and it is not told.
        const cutOff = yield* wrapBackend(() => ({
          extendLocks: () => Effect.succeed([]),
          recoverStalled: () => Effect.succeed({ requeued: [], failed: [], cancelled: [] }),
        }));
        yield* JobWorker.run(
          queue,
          ({ log }) =>
            Deferred.await(mayLog).pipe(
              Effect.andThen(log('from the first')),
              Effect.andThen(Deferred.succeed(hasLogged, undefined)),
              Effect.uninterruptible,
            ),
          { ...FAST, lockDuration: '300 millis', shutdownTimeout: 0 },
        ).pipe(Effect.provideService(QueueBackend, cutOff), Effect.forkScoped);
        const { id } = yield* queue.dispatch('a');
        yield* awaitState(queue, id, JobState.ACTIVE);
        yield* JobWorker.run(
          queue,
          ({ log }) =>
            log('from the second').pipe(
              Effect.andThen(Deferred.succeed(mayLog, undefined)),
              Effect.andThen(Deferred.await(hasLogged)),
            ),
          FAST,
        ).pipe(Effect.forkScoped);
        yield* awaitState(queue, id, JobState.COMPLETED);
        const page = yield* queue.getLogs(id);
        expect(page.lines).toMatchObject([{ text: 'from the second', attempt: 2 }]);
        expect(yield* queue.getAttempts(id)).toMatchObject([
          { number: 1, outcome: AttemptOutcome.STALLED, worker: undefined, error: undefined },
        ]);
      }),
    );

    test(
      'loses no line to a store that fails for a while, and settles the job of one that keeps failing',
      Effect.gen(function* () {
        const queue = makeQueue();
        let failures = 2;
        const warnings: Array<string> = [];
        const flaky = yield* wrapBackend((backend) => ({
          appendLogs: (name, options) =>
            failures-- > 0
              ? Effect.fail(new QueueBackendError({ message: 'down' }))
              : backend.appendLogs(name, options),
        }));
        yield* JobWorker.run(
          queue,
          ({ log, payload }) => Effect.andThen(log(`${payload} 1`), log(`${payload} 2`)),
          FAST,
        ).pipe(
          Effect.provideService(QueueBackend, flaky),
          Effect.provide(Logger.layer([Logger.make(({ message }) => warnings.push(String(message)))])),
          Effect.forkScoped,
        );
        const kept = yield* queue.dispatch('kept');
        yield* awaitState(queue, kept.id, JobState.COMPLETED);
        expect(yield* textsOf(queue, kept.id)).toEqual(['kept 1', 'kept 2']);
        expect(warnings).toEqual([]);

        failures = Infinity;
        const lost = yield* queue.dispatch('lost');
        yield* awaitState(queue, lost.id, JobState.COMPLETED);
        expect(yield* textsOf(queue, lost.id)).toEqual([]);
        expect(warnings.join()).toContain('Lost the last 2 line(s)');
      }),
    );

    test(
      'has what the handler logs with Effect, if the worker captures it',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* JobWorker.run(
          queue,
          ({ log }) =>
            Effect.logInfo('sending', { to: 3 }).pipe(
              Effect.annotateLogs({ provider: 'ses' }),
              Effect.andThen(log('by hand')),
              Effect.andThen(Effect.logDebug('not at this level')),
              Effect.andThen(Effect.logError('refused')),
            ),
          { ...FAST, captureLogs: true },
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch('a');
        yield* awaitState(queue, id, JobState.COMPLETED);
        expect(yield* textsOf(queue, id)).toEqual(['INFO sending {"to":3} provider=ses', 'by hand', 'ERROR refused']);
      }),
    );

    test(
      'is there for the jobs of a group, also of a type that has no handler',
      Effect.gen(function* () {
        const Known = JobType.define({ name: 'known', payload: Schema.String });
        const Unknown = JobType.define({ name: 'unknown', payload: Schema.String });
        const name = uniqueQueueName('work');
        const group = JobQueue.group({ name, jobs: [Known, Unknown] });
        const older = JobQueue.group({ name, jobs: [Known] });
        yield* JobWorker.runGroup(
          older,
          {
            known: {
              handler: ({ log }) =>
                Effect.andThen(log('hello'), Effect.fail(new UnrecoverableError({ message: 'no' }))),
            },
          },
          FAST,
        ).pipe(Effect.forkScoped);
        const known = yield* group.dispatch(Known, 'a');
        const unknown = yield* group.dispatch(Unknown, 'a');
        const failed = yield* eventually(group.getAttempts(known.id), (attempts) => attempts.length === 1);
        expect(failed).toMatchObject([{ outcome: AttemptOutcome.FAILED, error: { message: 'no' } }]);
        expect(yield* group.getLogs(known.id)).toMatchObject({ lines: [{ text: 'hello', attempt: 1 }], total: 1 });
        yield* group.clearLogs(known.id);
        expect(yield* group.getLogs(known.id)).toMatchObject({ lines: [], total: 0 });
        const released = yield* eventually(group.getAttempts(unknown.id), (attempts) => attempts.length === 1);
        expect(released).toMatchObject([
          { outcome: AttemptOutcome.RELEASED, error: { message: 'no handler for job type unknown' } },
        ]);
      }),
    );
  });
}
