import { describe, expect, it } from '@effect/vitest';
import { Deferred, Effect, Exit, Fiber, Layer, Option, Queue, Schema, Scope, Stream } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import * as JobType from '../../src/job/job-type.definition.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { JobDefaults } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import { JobWorkerStatus } from '../../src/worker/job-worker.type.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, awaitState, eventually, FAST, NO_JOBS } from '../support/job-test.util.ts';
import { timed, wrapBackend } from '../support/worker-test.util.ts';

/** Idle waits so long that a worker which misses a wake-up, or swallows one, fails its test by time. */
const PATIENT = { blockTimeout: '30 seconds' } as const;

function makeQueue(defaults: JobDefaults = {}) {
  return JobQueue.define({
    name: uniqueQueueName('handle'),
    payload: Schema.String,
    result: Schema.String,
    defaults: { attempts: 3, backoff: { type: 'fixed', delay: 10 }, ...defaults },
  });
}

/** A handler that notes each payload it starts and holds the job until its gate opens. */
const makeGate = Effect.sync(() => {
  const started: Array<string> = [];
  const gates = new Map<string, Deferred.Deferred<void>>();
  const gateOf = (payload: string) => {
    const gate = gates.get(payload) ?? Deferred.makeUnsafe<void>();
    gates.set(payload, gate);
    return gate;
  };
  return {
    started,
    open: (payload: string) => Deferred.succeed(gateOf(payload), undefined),
    awaitStarted: (count: number) =>
      eventually(
        Effect.sync(() => started.length),
        (length) => length >= count,
      ),
    handler: ({ payload }: JobWorker.JobContext<string>) =>
      Effect.suspend(() => {
        started.push(payload);
        return Effect.as(Deferred.await(gateOf(payload)), `done ${payload}`);
      }),
  };
});

const echo = ({ payload }: JobWorker.JobContext<string>) => Effect.succeed(payload);

for (const [backendName, layer] of Object.entries(ALL_BACKENDS)) {
  describe(`JobWorker.make on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
      it.live(title, () => runTest(layer, body), 20_000);
    }

    test(
      'runs jobs until its scope closes, which waits for them',
      Effect.gen(function* () {
        const queue = makeQueue();
        const gate = yield* makeGate;
        const scope = yield* Scope.make();
        const worker = yield* Scope.provide(JobWorker.make(queue, gate.handler, { ...FAST, name: 'mailer' }), scope);
        expect(worker).toMatchObject({ name: 'mailer', queue: queue.name });
        const { id } = yield* queue.dispatch('a');
        yield* gate.awaitStarted(1);
        const closing = yield* Effect.forkChild(Scope.close(scope, Exit.void));
        yield* eventually(worker.state, ({ status }) => status === JobWorkerStatus.STOPPING);
        yield* gate.open('a');
        yield* Fiber.join(closing);
        expect(yield* worker.state).toEqual({ status: JobWorkerStatus.STOPPED, concurrency: 1, active: 0 });
        expect((yield* awaitState(queue, id, JobState.COMPLETED)).result).toBe('done a');
        // It is over: what comes now is for others, and nothing that asks the handle hangs.
        yield* queue.dispatch('b');
        yield* worker.resume;
        yield* worker.awaitIdle;
        yield* worker.pause;
        expect((yield* queue.getCounts()).waiting).toBe(1);
      }),
    );

    test(
      'claims nothing while it is paused, and at once when it resumes',
      Effect.gen(function* () {
        const queue = makeQueue();
        const gate = yield* makeGate;
        const worker = yield* JobWorker.make(queue, gate.handler, { ...PATIENT, concurrency: 2 });
        yield* queue.dispatch('running');
        yield* gate.awaitStarted(1);
        yield* worker.pause;
        yield* worker.pause;
        expect((yield* worker.state).status).toBe(JobWorkerStatus.PAUSED);
        yield* queue.dispatch('later');
        yield* Effect.sleep('200 millis');
        expect(gate.started).toEqual(['running']);
        // Its jobs go on, and finishing one does not make it claim.
        yield* gate.open('running');
        yield* eventually(queue.getCounts(), ({ completed }) => completed === 1);
        yield* Effect.sleep('100 millis');
        expect(gate.started).toEqual(['running']);

        yield* gate.open('later');
        const [took] = yield* timed(
          Effect.gen(function* () {
            yield* worker.resume;
            yield* worker.resume;
            yield* eventually(queue.getCounts(), ({ completed }) => completed === 2);
          }),
        );
        expect(took).toBeLessThan(1_000);
        expect(gate.started).toEqual(['running', 'later']);
        expect((yield* worker.state).status).toBe(JobWorkerStatus.RUNNING);
      }),
    );

    test(
      'takes up jobs that came before it resumed while it still waited',
      Effect.gen(function* () {
        const queue = makeQueue();
        const worker = yield* JobWorker.make(queue, echo, PATIENT);
        yield* worker.awaitIdle;
        yield* worker.pause;
        yield* worker.resume;
        yield* queue.dispatch('a');
        yield* eventually(queue.getCounts(), ({ completed }) => completed === 1);
      }),
    );

    test(
      'starts paused when asked to',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* queue.dispatch('a');
        const worker = yield* JobWorker.make(queue, echo, { ...PATIENT, startPaused: true });
        yield* worker.awaitIdle;
        yield* Effect.sleep('100 millis');
        expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, waiting: 1 });
        yield* worker.resume;
        yield* eventually(queue.getCounts(), ({ completed }) => completed === 1);
      }),
    );

    test(
      'leaves the work to another worker as soon as it is paused, stops or is full',
      Effect.gen(function* () {
        // Each round: a worker waits alone, so that the store counts on it, then stops claiming while a second waits.
        for (const how of ['pause', 'close', 'full'] as const) {
          const queue = makeQueue();
          const gate = yield* makeGate;
          const scope = yield* Scope.make();
          const pool = JobWorker.sharedConcurrency(1);
          const first = yield* Scope.provide(
            JobWorker.make(queue, echo, { ...PATIENT, concurrency: how === 'full' ? pool : 1 }),
            scope,
          );
          yield* first.awaitIdle;
          yield* Effect.sleep('50 millis');
          const second = yield* JobWorker.make(queue, echo, PATIENT);
          yield* second.awaitIdle;
          yield* Effect.sleep('50 millis');
          // The first has waited longest, so it alone is told of this one.
          yield* queue.dispatch('delayed', { delay: '700 millis' });
          yield* Effect.sleep('100 millis');
          if (how === 'pause') {
            yield* first.pause;
          } else if (how === 'close') {
            yield* Scope.close(scope, Exit.void);
          } else {
            const other = makeQueue();
            yield* Scope.provide(JobWorker.make(other, gate.handler, { ...PATIENT, concurrency: pool }), scope);
            yield* other.dispatch('hog');
            yield* gate.awaitStarted(1);
          }
          const [took] = yield* timed(eventually(queue.getCounts(), ({ completed }) => completed === 1, '8 seconds'));
          expect([how, took < 2_500]).toEqual([how, true]);
          yield* gate.open('hog');
          yield* Scope.close(scope, Exit.void);
        }
      }),
    );

    test(
      'runs as many jobs at once as it was last told to',
      Effect.gen(function* () {
        const queue = makeQueue();
        const gate = yield* makeGate;
        const worker = yield* JobWorker.make(queue, gate.handler, PATIENT);
        const payloads = Array.from({ length: 8 }, (_, i) => `j${i}`);
        yield* queue.dispatchMany(payloads.map((payload) => ({ payload })));
        yield* gate.awaitStarted(1);
        yield* worker.setConcurrency(4);
        yield* gate.awaitStarted(4);
        expect(yield* worker.state).toEqual({ status: JobWorkerStatus.RUNNING, concurrency: 4, active: 4 });

        // Lowered while full: those that run go on, and none starts before there is room under the new number.
        yield* worker.setConcurrency(2);
        expect(yield* worker.state).toEqual({ status: JobWorkerStatus.RUNNING, concurrency: 2, active: 4 });
        yield* gate.open('j0');
        yield* gate.open('j1');
        yield* eventually(queue.getCounts(), ({ completed }) => completed === 2);
        yield* Effect.sleep('100 millis');
        expect(gate.started).toHaveLength(4);
        yield* gate.open('j2');
        yield* gate.awaitStarted(5);
        yield* Effect.sleep('50 millis');
        expect(gate.started).toHaveLength(5);

        yield* Effect.forEach(payloads, gate.open);
        yield* worker.awaitIdle;
        expect((yield* queue.getCounts()).completed).toBe(8);
      }),
    );

    test(
      'lists the jobs it runs',
      Effect.gen(function* () {
        const queue = makeQueue();
        const gate = yield* makeGate;
        const worker = yield* JobWorker.make(queue, gate.handler, { ...PATIENT, concurrency: 2 });
        expect(yield* worker.activeJobs).toEqual([]);
        const before = Date.now();
        const { id } = yield* queue.dispatch('a');
        yield* gate.awaitStarted(1);
        const [job, ...rest] = yield* worker.activeJobs;
        expect(rest).toEqual([]);
        expect(job).toMatchObject({ id, name: undefined, attempt: 1 });
        // The store's clock need not be this one's, but it is not far off.
        expect(Math.abs((job?.startedAt ?? 0) - before)).toBeLessThan(5_000);
        yield* gate.open('a');
        yield* worker.awaitIdle;
        expect(yield* worker.activeJobs).toEqual([]);
      }),
    );

    test(
      'cancels a job that it runs at once',
      Effect.gen(function* () {
        const queue = makeQueue();
        const gate = yield* makeGate;
        const worker = yield* JobWorker.make(queue, gate.handler, PATIENT);
        const running = yield* queue.dispatch('running');
        const waiting = yield* queue.dispatch('waiting');
        yield* gate.awaitStarted(1);
        expect(yield* worker.cancel(waiting.id)).toBe('cancelled');
        const [took] = yield* timed(
          Effect.andThen(
            worker.cancel(running.id, { reason: 'enough' }),
            awaitState(queue, running.id, JobState.CANCELLED),
          ),
        );
        // Well before the check that every busy worker makes each second.
        expect(took).toBeLessThan(700);
        expect(yield* worker.cancel(running.id)).toBe('finished');
        expect(yield* worker.cancel('unheard-of')).toBe('not-found');
        yield* worker.awaitIdle;
        expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, cancelled: 2 });
      }),
    );

    test(
      'is idle once everything that was ready has run',
      Effect.gen(function* () {
        const queue = makeQueue();
        let done = 0;
        const worker = yield* JobWorker.make(
          queue,
          ({ attempt }) =>
            Effect.gen(function* () {
              yield* Effect.sleep('5 millis');
              if (attempt === 1) {
                return yield* Effect.fail('once more');
              }
              done++;
              return 'ok';
            }),
          { ...PATIENT, concurrency: 3 },
        );
        yield* worker.awaitIdle;
        for (let round = 1; round <= 5; round++) {
          yield* queue.dispatchMany(
            Array.from(
              { length: 10 },
              () => ({ payload: 'x', options: { backoff: { type: 'fixed', delay: 0 } } }) as const,
            ),
          );
          yield* worker.awaitIdle;
          expect(done).toBe(round * 10);
        }
        const [took] = yield* timed(Effect.andThen(worker.awaitIdle, worker.awaitIdle));
        expect(took).toBeLessThan(500);
        // What is only due later does not count.
        yield* queue.dispatch('later', { delay: '1 hour' });
        yield* worker.awaitIdle;
      }),
    );

    test(
      'waits for its jobs only, when it is asked to be idle while paused',
      Effect.gen(function* () {
        const queue = makeQueue();
        const gate = yield* makeGate;
        const worker = yield* JobWorker.make(queue, gate.handler, PATIENT);
        yield* queue.dispatchMany([{ payload: 'a' }, { payload: 'b' }]);
        yield* gate.awaitStarted(1);
        yield* worker.pause;
        const idle = yield* Effect.forkChild(worker.awaitIdle);
        yield* Effect.sleep('50 millis');
        expect(idle.pollUnsafe()).toBeUndefined();
        yield* gate.open('a');
        yield* Fiber.join(idle);
        expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, completed: 1, waiting: 1 });
      }),
    );

    test(
      'tells of every state it settles in, until it has stopped',
      Effect.gen(function* () {
        const queue = makeQueue();
        const gate = yield* makeGate;
        const scope = yield* Scope.make();
        const worker = yield* Scope.provide(JobWorker.make(queue, gate.handler, PATIENT), scope);
        const seen: Array<string> = [];
        const watching = yield* worker.changes.pipe(
          Stream.runForEach(({ active, concurrency, status }) =>
            Effect.sync(() => seen.push(`${status} ${active}/${concurrency}`)),
          ),
          Effect.forkChild,
        );
        const awaitSeen = (state: string) =>
          eventually(
            Effect.sync(() => seen.at(-1)),
            (last) => last === state,
          );
        yield* awaitSeen('running 0/1');
        yield* queue.dispatch('a');
        yield* awaitSeen('running 1/1');
        yield* worker.setConcurrency(3);
        yield* awaitSeen('running 1/3');
        yield* worker.pause;
        yield* awaitSeen('paused 1/3');
        const closing = yield* Effect.forkChild(Scope.close(scope, Exit.void));
        yield* awaitSeen('stopping 1/3');
        yield* gate.open('a');
        yield* Fiber.join(closing);
        yield* Fiber.join(watching);
        expect(seen).toEqual([
          'running 0/1',
          'running 1/1',
          'running 1/3',
          'paused 1/3',
          'stopping 1/3',
          'stopped 0/3',
        ]);
        expect(yield* Stream.runCollect(worker.changes)).toEqual([yield* worker.state]);
      }),
    );

    for (const shared of [1, 3]) {
      test(
        `shares a concurrency of ${shared} between queues, turn by turn`,
        Effect.gen(function* () {
          const concurrency = JobWorker.sharedConcurrency(shared);
          const queues = [makeQueue(), makeQueue()] as const;
          let running = 0;
          let most = 0;
          const order: Array<number> = [];
          const handler = (index: number) => () =>
            Effect.gen(function* () {
              order.push(index);
              most = Math.max(most, ++running);
              yield* Effect.sleep('10 millis');
              running--;
              return 'ok';
            });
          for (const queue of queues) {
            yield* queue.dispatchMany(Array.from({ length: 30 }, () => ({ payload: 'x' })));
          }
          const workers = yield* Effect.forEach(queues, (queue, index) =>
            JobWorker.make(queue, handler(index), { ...PATIENT, concurrency }),
          );
          yield* Effect.forEach(workers, (worker) => worker.awaitIdle, { concurrency: 'unbounded' });
          expect(
            yield* Effect.forEach(queues, (queue) => Effect.map(queue.getCounts(), (counts) => counts.completed)),
          ).toEqual([30, 30]);
          expect(most).toBe(shared);
          // Neither queue had to wait for the other to run dry.
          expect(order.slice(0, 30)).toContain(1);
          expect(order.slice(0, 30)).toContain(0);

          // One that is paused or gone holds no slot.
          yield* workers[0]?.pause ?? Effect.void;
          most = 0;
          yield* queues[1].dispatchMany(Array.from({ length: 9 }, () => ({ payload: 'x' })));
          yield* workers[1]?.awaitIdle ?? Effect.void;
          expect(most).toBe(shared);
        }),
      );
    }
  });
}

describe('JobWorker.make', () => {
  function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
    it.live(title, () => runTest(MemoryBackend.layer, body), 20_000);
  }

  test(
    'runs the jobs of a claim that was under way when it was paused, and has then started its last',
    Effect.gen(function* () {
      const queue = makeQueue();
      const gate = yield* makeGate;
      const isAsked = yield* Deferred.make<void>();
      const mayAnswer = yield* Deferred.make<void>();
      const backend = yield* wrapBackend(({ claim }) => ({
        claim: (name, options) =>
          Effect.andThen(Deferred.succeed(isAsked, undefined), Deferred.await(mayAnswer)).pipe(
            Effect.andThen(claim(name, options)),
          ),
      }));
      yield* queue.dispatchMany([{ payload: 'a' }, { payload: 'b' }, { payload: 'c' }]);
      const worker = yield* JobWorker.make(queue, gate.handler, { ...PATIENT, concurrency: 2 }).pipe(
        Effect.provideService(QueueBackend, backend),
      );
      yield* Deferred.await(isAsked);
      const pausing = yield* Effect.forkChild(worker.pause);
      yield* Effect.sleep('30 millis');
      expect(pausing.pollUnsafe()).toBeUndefined();
      yield* Deferred.succeed(mayAnswer, undefined);
      yield* Fiber.join(pausing);
      // They are its jobs by the time `pause` returns.
      expect((yield* worker.activeJobs).length).toBe(2);
      yield* gate.open('a');
      yield* gate.open('b');
      yield* worker.awaitIdle;
      yield* Effect.sleep('30 millis');
      expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, completed: 2, waiting: 1 });
    }),
  );

  test(
    'puts back the jobs of a claim that is only answered once the shutdown is out of patience',
    Effect.gen(function* () {
      const queue = makeQueue();
      const gate = yield* makeGate;
      const isAsked = yield* Deferred.make<void>();
      const mayAnswer = yield* Deferred.make<void>();
      const backend = yield* wrapBackend(({ claim }) => ({
        claim: (name, options) =>
          Effect.andThen(Deferred.succeed(isAsked, undefined), Deferred.await(mayAnswer)).pipe(
            Effect.andThen(claim(name, options)),
          ),
      }));
      yield* queue.dispatch('a');
      const scope = yield* Scope.make();
      yield* JobWorker.make(queue, gate.handler, { ...PATIENT, shutdownTimeout: '10 millis' }).pipe(
        Effect.provideService(QueueBackend, backend),
        Scope.provide(scope),
      );
      yield* Deferred.await(isAsked);
      const closing = yield* Effect.forkChild(Scope.close(scope, Exit.void));
      yield* Effect.sleep('50 millis');
      yield* Deferred.succeed(mayAnswer, undefined);
      yield* Effect.timeout(Fiber.join(closing), '2 seconds');
      expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, waiting: 1 });
    }),
  );

  /**
   * A worker with two slots whose first claim filled both. Both jobs have ended since, one after the other, and neither claim
   * for the slots they left has an answer before `mayAnswer`.
   */
  const withTwoClaimsUnderWay = Effect.gen(function* () {
    const queue = makeQueue();
    const gate = yield* makeGate;
    const mayAnswer = yield* Deferred.make<void>();
    const sent = yield* Queue.unbounded<number>();
    let isFirst = true;
    const backend = yield* wrapBackend(({ claim }) => ({
      claim: (name, options) => {
        if (isFirst) {
          isFirst = false;
          return claim(name, options);
        }
        return Queue.offer(sent, options.count ?? 1).pipe(
          Effect.andThen(Deferred.await(mayAnswer)),
          Effect.andThen(claim(name, options)),
        );
      },
    }));
    yield* queue.dispatchMany(['a', 'b', 'c', 'd'].map((payload) => ({ payload })));
    const scope = yield* Scope.make();
    const worker = yield* JobWorker.make(queue, gate.handler, {
      ...PATIENT,
      concurrency: 2,
      shutdownTimeout: '10 millis',
    }).pipe(Effect.provideService(QueueBackend, backend), Scope.provide(scope));
    yield* gate.open('a');
    expect(yield* Queue.take(sent)).toBe(1);
    yield* gate.open('b');
    expect(yield* Queue.take(sent)).toBe(1);
    return { gate, mayAnswer, queue, scope, worker };
  });

  test(
    'claims for a slot that gets free while another claim is under way',
    Effect.gen(function* () {
      const { gate, mayAnswer, queue, worker } = yield* withTwoClaimsUnderWay;
      const pausing = yield* Effect.forkChild(worker.pause);
      yield* Effect.sleep('30 millis');
      expect(pausing.pollUnsafe()).toBeUndefined();
      yield* Deferred.succeed(mayAnswer, undefined);
      yield* Fiber.join(pausing);
      expect((yield* worker.activeJobs).length).toBe(2);
      yield* gate.open('c');
      yield* gate.open('d');
      yield* worker.awaitIdle;
      expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, completed: 4 });
    }),
  );

  test(
    'puts back the jobs of every claim that is under way when it shuts down',
    Effect.gen(function* () {
      const { mayAnswer, queue, scope } = yield* withTwoClaimsUnderWay;
      const closing = yield* Effect.forkChild(Scope.close(scope, Exit.void));
      yield* Effect.sleep('50 millis');
      expect(closing.pollUnsafe()).toBeUndefined();
      yield* Deferred.succeed(mayAnswer, undefined);
      yield* Effect.timeout(Fiber.join(closing), '2 seconds');
      expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, completed: 2, waiting: 2 });
    }),
  );

  test(
    'claims nothing in a scope that has closed already',
    Effect.gen(function* () {
      const queue = makeQueue();
      yield* queue.dispatch('a');
      const scope = yield* Scope.make();
      yield* Scope.close(scope, Exit.void);
      const worker = yield* Scope.provide(JobWorker.make(queue, echo, PATIENT), scope);
      yield* Effect.sleep('50 millis');
      expect((yield* worker.state).status).toBe(JobWorkerStatus.STOPPED);
      expect((yield* queue.getCounts()).waiting).toBe(1);
    }),
  );

  test(
    'rejects a concurrency that is no whole number above zero',
    Effect.gen(function* () {
      const queue = makeQueue();
      const worker = yield* JobWorker.make(queue, echo);
      for (const concurrency of [0, -1, 1.5, Number.NaN, Infinity]) {
        expect(() => worker.setConcurrency(concurrency)).toThrow(RangeError);
        expect(() => JobWorker.make(queue, echo, { concurrency })).toThrow(RangeError);
        expect(() => JobWorker.sharedConcurrency(concurrency)).toThrow(RangeError);
      }
      expect((yield* worker.state).concurrency).toBe(1);
    }),
  );

  for (const how of ['make', 'layer'] as const) {
    test(
      `lets a handler close its own worker, made with ${how}`,
      Effect.gen(function* () {
        const queue = makeQueue();
        const gate = yield* makeGate;
        const scope = yield* Scope.make();
        const handler = (job: JobWorker.JobContext<string>) =>
          job.payload === 'close' ? Effect.as(Scope.close(scope, Exit.void), 'closed') : gate.handler(job);
        const options = { ...PATIENT, concurrency: 2 };
        yield* Scope.provide(
          how === 'make'
            ? JobWorker.make(queue, handler, options)
            : Effect.flatMap(Effect.context<QueueBackend>(), (context) =>
                Effect.asVoid(
                  Effect.provideContext(
                    Effect.scope.pipe(
                      Effect.flatMap((own) => Layer.buildWithScope(JobWorker.layer(queue, handler, options), own)),
                    ),
                    context,
                  ),
                ),
              ),
          scope,
        );
        yield* queue.dispatch('other');
        yield* gate.awaitStarted(1);
        const closing = yield* queue.dispatch('close');
        yield* Effect.sleep('50 millis');
        // It waits for the other job, and not for itself.
        expect((yield* queue.getCounts()).active).toBe(2);
        yield* gate.open('other');
        expect((yield* awaitState(queue, closing.id, JobState.COMPLETED, '2 seconds')).result).toBe('closed');
        expect((yield* queue.getCounts()).completed).toBe(2);
      }),
    );
  }

  test(
    'puts its jobs back when the scope closes while it is paused and its handlers do not end',
    Effect.gen(function* () {
      const queue = makeQueue();
      const gate = yield* makeGate;
      const scope = yield* Scope.make();
      const worker = yield* Scope.provide(
        JobWorker.make(queue, gate.handler, { ...PATIENT, shutdownTimeout: '20 millis' }),
        scope,
      );
      yield* queue.dispatch('a');
      yield* gate.awaitStarted(1);
      yield* worker.pause;
      yield* Scope.close(scope, Exit.void);
      const [job] = (yield* queue.getJobs(JobState.WAITING)).jobs;
      expect(job).toMatchObject({ payload: 'a', attemptsMade: 0 });
      expect((yield* worker.state).status).toBe(JobWorkerStatus.STOPPED);
    }),
  );

  test(
    'gives a group a handle too, whose jobs have a name',
    Effect.gen(function* () {
      const gate = yield* makeGate;
      const Ping = JobType.define({ name: 'ping', payload: Schema.String, result: Schema.String });
      const group = JobQueue.group({ name: uniqueQueueName('handle-group'), jobs: [Ping] });
      const worker = yield* JobWorker.makeGroup(group, { ping: { handler: gate.handler } }, PATIENT);
      const { id } = yield* group.dispatch(Ping, 'a');
      yield* gate.awaitStarted(1);
      expect(yield* worker.activeJobs).toMatchObject([{ id, name: 'ping' }]);
      yield* gate.open('a');
      yield* worker.awaitIdle;
      expect(Option.getOrThrow(yield* group.getJob(id)).state).toBe(JobState.COMPLETED);
    }),
  );
});
