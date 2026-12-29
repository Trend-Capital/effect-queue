/** What a worker does when answers, shutdowns and interrupts meet at a bad moment. The store is in memory, so that each does. */
import { describe, expect, it } from '@effect/vitest';
import { Deferred, Effect, Exit, Fiber, Option, Schema, SchemaGetter, Scope, Stream } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import type { QueueBackendShape } from '../../src/backend/queue-backend.service.ts';
import { UnrecoverableError } from '../../src/job/job.error.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { JobDefaults } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { awaitState, eventually, FAST } from '../support/job-test.util.ts';
import { timed, wrapBackend } from '../support/worker-test.util.ts';

function makeQueue(defaults: JobDefaults = {}) {
  return JobQueue.define({
    name: uniqueQueueName('race'),
    payload: Schema.String,
    result: Schema.String,
    defaults: { attempts: 1, ...defaults },
  });
}

function until(isDone: () => boolean, timeout: `${number} seconds` = '5 seconds') {
  return eventually(Effect.sync(isDone), (done) => done, timeout);
}

/** A string that `encode` writes. */
function encodedBy(encode: (text: string) => Effect.Effect<string>) {
  return Schema.String.pipe(
    Schema.decodeTo(Schema.String, { decode: SchemaGetter.String(), encode: SchemaGetter.transformEffect(encode) }),
  );
}

function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
  it.live(title, () => runTest(MemoryBackend.layer, body), 30_000);
}

/** Holds jobs until they are let go by their payload. */
function makeGates() {
  const gates = new Map<string, Deferred.Deferred<void>>();
  const gateOf = (key: string) => {
    const gate = gates.get(key) ?? Deferred.makeUnsafe<void>();
    gates.set(key, gate);
    return gate;
  };
  return {
    pass: (key: string) => Deferred.await(gateOf(key)),
    open: (key: string) => {
      Deferred.doneUnsafe(gateOf(key), Exit.void);
    },
  };
}

describe('a shutdown', () => {
  test(
    'sends no claim for the slots that it frees while one is without an answer',
    Effect.gen(function* () {
      const queue = makeQueue();
      const gates = makeGates();
      const started: Array<string> = [];
      let claims = 0;
      const slow = yield* wrapBackend((backend) => ({
        claim: (name, options) =>
          Effect.suspend(() =>
            ++claims === 2
              ? Effect.andThen(gates.pass('second claim'), backend.claim(name, options))
              : backend.claim(name, options),
          ),
      }));
      yield* queue.dispatchMany(['a', 'b', 'c', 'd', 'e', 'f'].map((payload) => ({ payload })));
      const scope = yield* Scope.make();
      yield* JobWorker.make(
        queue,
        ({ payload }) =>
          Effect.andThen(
            Effect.sync(() => started.push(payload)),
            Effect.as(gates.pass(payload), 'ok'),
          ),
        { ...FAST, concurrency: 2, shutdownTimeout: '20 millis' },
      ).pipe(Effect.provideService(QueueBackend, slow), Scope.provide(scope));
      yield* until(() => started.length === 2);
      gates.open('a');
      yield* until(() => claims === 2);
      const closing = yield* Effect.forkChild(Scope.close(scope, Exit.void));
      yield* eventually(queue.getCounts(), ({ active }) => active === 0);
      yield* Effect.sleep('100 millis');
      gates.open('second claim');
      yield* Fiber.join(closing);
      expect(claims).toBe(2);
      expect(started).toEqual(['a', 'b']);
      expect((yield* queue.getCounts()).failed).toBe(0);
    }),
  );

  test(
    'puts back the job of a claim that is answered after its deadline, without running it',
    Effect.gen(function* () {
      const queue = makeQueue();
      const gates = makeGates();
      let runs = 0;
      let isClaiming = false;
      const slow = yield* wrapBackend((backend) => ({
        claim: (name, options) =>
          Effect.suspend(() => {
            isClaiming = true;
            return Effect.andThen(gates.pass('claim'), backend.claim(name, options));
          }),
      }));
      const { id } = yield* queue.dispatch('a');
      const scope = yield* Scope.make();
      yield* JobWorker.make(queue, () => Effect.sync(() => `run ${++runs}`), { ...FAST, shutdownTimeout: 0 }).pipe(
        Effect.provideService(QueueBackend, slow),
        Scope.provide(scope),
      );
      yield* until(() => isClaiming);
      const closing = yield* Effect.forkChild(Scope.close(scope, Exit.void));
      yield* Effect.sleep('100 millis');
      gates.open('claim');
      yield* Fiber.join(closing);
      expect(runs).toBe(0);
      expect(Option.getOrThrow(yield* queue.getJob(id))).toMatchObject({ state: JobState.WAITING, attemptsMade: 0 });
    }),
  );

  for (const when of ['before', 'after']) {
    test(
      `frees the shared slot of a handler that closed its own worker, if the store never answers what it was told ${when} that`,
      Effect.gen(function* () {
        const closing = makeQueue();
        const other = makeQueue();
        const concurrency = JobWorker.sharedConcurrency(1);
        const silent = yield* wrapBackend(() => ({ fail: () => Effect.never }));
        const scope = yield* Scope.make();
        const failure = Effect.fail(new UnrecoverableError({ message: 'no' }));
        yield* JobWorker.make(
          closing,
          () =>
            when === 'after'
              ? Effect.andThen(Scope.close(scope, Exit.void), failure)
              : Effect.andThen(Effect.forkDetach(Effect.delay(Scope.close(scope, Exit.void), '100 millis')), failure),
          { ...FAST, concurrency },
        ).pipe(Effect.provideService(QueueBackend, silent), Scope.provide(scope));
        yield* closing.dispatch('a');
        yield* eventually(closing.getCounts(), ({ active }) => active === 1);
        yield* JobWorker.make(other, () => Effect.succeed('ok'), { ...FAST, concurrency });
        const { id } = yield* other.dispatch('b');
        yield* awaitState(other, id, JobState.COMPLETED, '8 seconds');
      }),
    );
  }

  test(
    'puts a job back whose result is never encoded',
    Effect.gen(function* () {
      let encodings = 0;
      const queue = JobQueue.define({
        name: uniqueQueueName('race'),
        payload: Schema.String,
        result: encodedBy(() =>
          Effect.andThen(
            Effect.sync(() => encodings++),
            Effect.never,
          ),
        ),
      });
      const { id } = yield* queue.dispatch('a');
      const scope = yield* Scope.make();
      yield* JobWorker.make(queue, () => Effect.succeed('ok'), { ...FAST, shutdownTimeout: '10 millis' }).pipe(
        Scope.provide(scope),
      );
      yield* until(() => encodings > 0);
      const [elapsed] = yield* timed(Scope.close(scope, Exit.void));
      expect(elapsed).toBeLessThan(8_000);
      expect(Option.getOrThrow(yield* queue.getJob(id))).toMatchObject({ state: JobState.WAITING, attemptsMade: 0 });
    }),
  );

  test(
    'keeps a result that takes longer than its deadline to encode',
    Effect.gen(function* () {
      let runs = 0;
      let encodings = 0;
      const queue = JobQueue.define({
        name: uniqueQueueName('race'),
        payload: Schema.String,
        result: encodedBy((text) =>
          Effect.andThen(
            Effect.sync(() => encodings++),
            Effect.as(Effect.sleep('500 millis'), `encoded ${text}`),
          ),
        ),
      });
      const { id } = yield* queue.dispatch('a');
      const scope = yield* Scope.make();
      yield* JobWorker.make(queue, () => Effect.sync(() => `run ${++runs}`), {
        ...FAST,
        shutdownTimeout: '10 millis',
      }).pipe(Scope.provide(scope));
      yield* until(() => encodings > 0);
      yield* Scope.close(scope, Exit.void);
      expect(Option.getOrThrow(yield* queue.getJob(id))).toMatchObject({
        state: JobState.COMPLETED,
        result: 'encoded run 1',
      });
    }),
  );

  test(
    'fails a job without the details of an error that are never encoded',
    Effect.gen(function* () {
      let encodings = 0;
      const queue = JobQueue.define({
        name: uniqueQueueName('race'),
        payload: Schema.String,
        error: Schema.Struct({
          code: encodedBy(() =>
            Effect.andThen(
              Effect.sync(() => encodings++),
              Effect.never,
            ),
          ),
        }),
        defaults: { attempts: 1 },
      });
      const { id } = yield* queue.dispatch('a');
      const scope = yield* Scope.make();
      yield* JobWorker.make(queue, () => Effect.fail({ code: 'gone' }), {
        ...FAST,
        shutdownTimeout: '10 millis',
      }).pipe(Scope.provide(scope));
      yield* until(() => encodings > 0);
      const [elapsed] = yield* timed(Scope.close(scope, Exit.void));
      expect(elapsed).toBeLessThan(8_000);
      expect(Option.getOrThrow(yield* queue.getJob(id))).toMatchObject({ state: JobState.FAILED, attemptsMade: 1 });
    }),
  );
});

describe('claims', () => {
  test(
    'do not start a job when the answer to its renewal comes after that has lapsed as well',
    Effect.gen(function* () {
      const queue = makeQueue();
      const gates = makeGates();
      const running: Array<string> = [];
      const handler = (worker: string) => () =>
        Effect.andThen(
          Effect.sync(() => running.push(worker)),
          Effect.never,
        );
      const slow = yield* wrapBackend((backend) => ({
        claim: (name, options) => Effect.tap(backend.claim(name, options), () => Effect.sleep('150 millis')),
        extendLocks: (name, locks, lockMs) =>
          Effect.tap(backend.extendLocks(name, locks, lockMs), () =>
            locks.length === 0 ? Effect.void : gates.pass('renewal'),
          ),
      }));
      const { id } = yield* queue.dispatch('a');
      const lockDuration = '300 millis';
      yield* JobWorker.make(queue, handler('first'), { ...FAST, lockDuration, shutdownTimeout: 0 }).pipe(
        Effect.provideService(QueueBackend, slow),
      );
      yield* awaitState(queue, id, JobState.ACTIVE);
      yield* JobWorker.make(queue, handler('second'), { ...FAST, shutdownTimeout: 0 });
      yield* until(() => running.includes('second'));
      gates.open('renewal');
      yield* Effect.sleep('300 millis');
      expect(running).toEqual(['second']);
      expect(Option.getOrThrow(yield* queue.getJob(id))).toMatchObject({ state: JobState.ACTIVE, stalledCount: 1 });
    }),
  );

  test(
    'are four at once at most',
    Effect.gen(function* () {
      const queue = makeQueue();
      const gates = makeGates();
      let claims = 0;
      let underWay = 0;
      let most = 0;
      let started = 0;
      const slow = yield* wrapBackend((backend) => ({
        claim: (name, options) =>
          Effect.suspend(() => {
            const number = ++claims;
            most = Math.max(most, ++underWay);
            return Effect.andThen(
              number === 1 ? Effect.void : gates.pass(`claim ${number}`),
              backend.claim(name, options),
            ).pipe(Effect.ensuring(Effect.sync(() => underWay--)));
          }),
      }));
      yield* queue.dispatchMany(Array.from({ length: 30 }, (_, index) => ({ payload: `job ${index}` })));
      yield* JobWorker.make(
        queue,
        ({ payload }) =>
          Effect.andThen(
            Effect.sync(() => started++),
            Effect.as(gates.pass(payload), 'ok'),
          ),
        { ...FAST, concurrency: 6, shutdownTimeout: 0 },
      ).pipe(Effect.provideService(QueueBackend, slow));
      yield* until(() => started === 6);
      // One slot after the other gets free, each with a claim of its own, as many as may be.
      for (const [index, expected] of [2, 3, 4, 5].entries()) {
        gates.open(`job ${index}`);
        yield* until(() => claims === expected);
      }
      gates.open('job 4');
      yield* Effect.sleep('50 millis');
      expect(claims).toBe(5);
      // The claim of the loop is answered, and the last slot gets free once the others are taken again.
      gates.open('claim 2');
      yield* until(() => claims === 6);
      gates.open('job 5');
      yield* Effect.sleep('50 millis');
      gates.open('job 6');
      yield* Effect.sleep('50 millis');
      expect(most).toBe(4);
      expect(underWay).toBe(4);
      for (let index = 0; index < 30; index++) {
        gates.open(`job ${index}`);
        gates.open(`claim ${index}`);
      }
      yield* eventually(queue.getCounts(), ({ completed }) => completed === 30);
      expect(most).toBe(4);
    }),
  );
});

test(
  'interrupts a handler that cancels its own job before it first waits for anything',
  Effect.gen(function* () {
    const queue = makeQueue();
    // So that only the call on the worker can tell.
    const quiet = yield* wrapBackend(() => ({ getCancelRequests: () => Effect.succeed([]) }));
    const worker: JobWorker.JobWorker = yield* JobWorker.make(
      queue,
      ({ id }) => Effect.andThen(worker.cancel(id), Effect.never),
      FAST,
    ).pipe(Effect.provideService(QueueBackend, quiet));
    const { id } = yield* queue.dispatch('a');
    yield* awaitState(queue, id, JobState.CANCELLED);
  }),
);

/** Carries out the first call and loses its answer. */
function losingAnswer<Args extends ReadonlyArray<unknown>, A, E>(call: (...args: Args) => Effect.Effect<A, E>) {
  let calls = 0;
  return (...args: Args): Effect.Effect<A, E | QueueBackendError> =>
    Effect.suspend(() =>
      ++calls === 1
        ? Effect.andThen(call(...args), Effect.fail(new QueueBackendError({ message: 'the answer was lost' })))
        : call(...args),
    );
}

test(
  'a job that is cancelled and removed is cancelled for its worker too, if the answer is lost',
  Effect.gen(function* () {
    const queue = makeQueue({ removeOnCancel: true });
    const lossy = yield* wrapBackend((backend) => ({
      retry: losingAnswer(backend.retry) as QueueBackendShape['retry'],
    }));
    const settled: Array<JobState> = [];
    let isRunning = false;
    yield* JobWorker.make(
      queue,
      () =>
        Effect.suspend(() => {
          isRunning = true;
          return Effect.never;
        }),
      {
        ...FAST,
        onSettled: (_job, state) => settled.push(state),
      },
    ).pipe(Effect.provideService(QueueBackend, lossy));
    const { id } = yield* queue.dispatch('a');
    yield* until(() => isRunning);
    yield* queue.cancel(id);
    yield* until(() => settled.length > 0);
    expect(settled).toEqual([JobState.CANCELLED]);
  }),
);

test(
  'a change of a shared concurrency reaches whoever watches any of its workers',
  Effect.gen(function* () {
    const concurrency = JobWorker.sharedConcurrency(1);
    const options = { ...FAST, concurrency, startPaused: true };
    const first = yield* JobWorker.make(makeQueue(), () => Effect.succeed('ok'), options);
    const second = yield* JobWorker.make(makeQueue(), () => Effect.succeed('ok'), options);
    const seen: Array<number> = [];
    yield* second.changes.pipe(
      Stream.runForEach((state) => Effect.sync(() => seen.push(state.concurrency))),
      Effect.forkScoped,
    );
    yield* until(() => seen.length === 1);
    yield* first.setConcurrency(2);
    yield* until(() => seen.length === 2);
    expect(seen).toEqual([1, 2]);
  }),
);
