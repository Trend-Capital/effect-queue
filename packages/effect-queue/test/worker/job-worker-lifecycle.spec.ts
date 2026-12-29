import { describe, expect, it } from '@effect/vitest';
import { Effect, Exit, Fiber, Metric, Option, Schema, Scope } from 'effect';
import { QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import type { QueueBackendShape } from '../../src/backend/queue-backend.service.ts';
import { RetryLaterError } from '../../src/job/job.error.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import { JobWorkerStatus } from '../../src/worker/job-worker.type.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually } from '../support/job-test.util.ts';
import { wrapBackend } from '../support/worker-test.util.ts';

// Workers and takers that are paused, resized, stopped and started at random moments, over a store that is slow and at
// times fails. Whatever happens, no job may be lost, run twice at once, or start on a worker that may not start it.

const BEHAVIOURS = ['ok', 'fail', 'later', 'slow', 'stubborn', 'close'] as const;
type Behaviour = (typeof BEHAVIOURS)[number];

/** The same sequence for the same seed (mulberry32), from 0 to 1. */
function makeRandom(seed: number) {
  let state = seed;
  const next = () => {
    state = (state + 0x6d2b79f5) | 0;
    let mixed = Math.imul(state ^ (state >>> 15), 1 | state);
    mixed = (mixed + Math.imul(mixed ^ (mixed >>> 7), 61 | mixed)) ^ mixed;
    return ((mixed ^ (mixed >>> 14)) >>> 0) / 2 ** 32;
  };
  return {
    int: (below: number) => Math.floor(next() * below),
    chance: (probability: number) => next() < probability,
    pick: <A>(items: ReadonlyArray<A>): A => items[Math.floor(next() * items.length)] as A,
  };
}

type Random = ReturnType<typeof makeRandom>;

/** The backend, with each call held up at random before and after, and at times failed before it is made or after. */
function unsteady(random: Random) {
  const unsteadily = <A, E>(call: Effect.Effect<A, E>): Effect.Effect<A, E | QueueBackendError> => {
    const pause = Effect.suspend(() => (random.chance(0.5) ? Effect.sleep(random.int(4)) : Effect.void));
    const failure = new QueueBackendError({ message: 'unsteady' });
    return Effect.suspend(() => {
      const fate = random.int(60);
      return pause.pipe(
        Effect.andThen((): Effect.Effect<A, E | QueueBackendError> => (fate === 0 ? Effect.fail(failure) : call)),
        Effect.tap(() => (fate === 1 ? Effect.fail(failure) : Effect.void)),
        Effect.tap(() => pause),
      );
    });
  };
  return wrapBackend((backend): Partial<QueueBackendShape> => ({
    // An answer that is lost here would leave its jobs to the stalled sweep, which has a test of its own.
    claim: (...args) => Effect.sleep(random.int(4)).pipe(Effect.andThen(backend.claim(...args))),
    complete: (...args) => unsteadily(backend.complete(...args)),
    fail: (...args) => unsteadily(backend.fail(...args)),
    retry: (...args) => unsteadily(backend.retry(...args)),
    getCancelRequests: (...args) => unsteadily(backend.getCancelRequests(...args)),
    wake: (...args) => unsteadily(backend.wake(...args)),
  }));
}

type Member = {
  readonly worker: JobWorker.JobWorker;
  readonly scope: Scope.Closeable;
  readonly running: { count: number };
  /** Between the return of `pause` and the call of `resume`. */
  mayNotStart: boolean;
  /** The highest concurrency it was given since it was last known to run no more than it may. */
  limit: number;
};

function scenario(seed: number, steps: number): Effect.Effect<void, unknown, QueueBackend | Scope.Scope> {
  return Effect.gen(function* () {
    const random = makeRandom(seed);
    const problems: Array<string> = [];
    const queue = JobQueue.define({
      name: uniqueQueueName('lifecycle'),
      payload: Schema.Literals(BEHAVIOURS),
      result: Schema.String,
      defaults: { attempts: 2, backoff: { type: 'fixed', delay: 1 }, removeOnComplete: false, removeOnFail: false },
    });
    const store = yield* unsteady(random);
    const holders = new Map<string, string>();
    const successes = new Map<string, number>();
    const ids: Array<string> = [];
    const members = new Set<Member>();
    let started = 0;

    const hold = (id: string, holder: string) =>
      Effect.acquireRelease(
        Effect.sync(() => {
          const other = holders.get(id);
          if (other !== undefined) {
            problems.push(`${holder} runs ${id} while ${other} does`);
          }
          holders.set(id, holder);
        }),
        () => Effect.sync(() => holders.delete(id)),
      );

    const work = (id: string, behaviour: Behaviour, starts: number, close: Effect.Effect<void>) =>
      Effect.gen(function* () {
        yield* Effect.sleep(random.int(3));
        switch (behaviour) {
          case 'fail':
            return yield* Effect.fail('meant to');
          case 'later':
            if (starts < 3) {
              return yield* new RetryLaterError({ delay: random.int(3) });
            }
            break;
          case 'slow':
            yield* Effect.sleep(10 + random.int(20));
            break;
          case 'stubborn':
            yield* Effect.uninterruptible(Effect.sleep(5 + random.int(10)));
            break;
          case 'close':
            if (starts === 1) {
              yield* close;
            }
            break;
          case 'ok':
        }
        successes.set(id, (successes.get(id) ?? 0) + 1);
        return behaviour;
      });

    const start = Effect.gen(function* () {
      const scope = yield* Scope.make();
      const concurrency = 1 + random.int(4);
      const name = `worker ${++started}`;
      const running = { count: 0 };
      const worker: JobWorker.JobWorker = yield* JobWorker.make(
        queue,
        ({ id, payload, record }) =>
          Effect.scoped(
            Effect.gen(function* () {
              yield* hold(id, name);
              yield* Effect.acquireRelease(
                Effect.sync(() => {
                  running.count++;
                  const member = [...members].find((each) => each.running === running);
                  if (member !== undefined && (member.mayNotStart || running.count > member.limit)) {
                    problems.push(
                      `${name} started ${id} as number ${running.count} of ${member.limit}, or while paused`,
                    );
                  }
                }),
                () => Effect.sync(() => running.count--),
              );
              return yield* work(id, payload, record.attemptsStarted, Scope.close(scope, Exit.void));
            }),
          ),
        { concurrency, blockTimeout: '100 millis', shutdownTimeout: random.int(20), startPaused: random.chance(0.2) },
      ).pipe(Scope.provide(scope), Effect.provideService(QueueBackend, store));
      members.add({ worker, scope, running, mayNotStart: false, limit: concurrency });
    });

    const stop = (member: Member) =>
      Effect.gen(function* () {
        members.delete(member);
        yield* Scope.close(member.scope, Exit.void);
        const { status } = yield* member.worker.state;
        // A handler that closes its own worker is still at work when this returns.
        if (status === JobWorkerStatus.RUNNING || status === JobWorkerStatus.PAUSED) {
          problems.push(`worker ${member.worker.id} is ${status} after its scope closed`);
        }
      });

    const takeOne = Effect.scoped(
      Effect.gen(function* () {
        const lease = yield* JobWorker.take(queue, { waitFor: random.int(10) });
        if (Option.isNone(lease)) {
          return;
        }
        const { complete, id, release } = lease.value;
        yield* Effect.scoped(Effect.andThen(hold(id, 'a taker'), Effect.sleep(random.int(5))));
        if (random.chance(0.4)) {
          yield* Effect.uninterruptible(
            Effect.suspend(() => {
              successes.set(id, (successes.get(id) ?? 0) + 1);
              return complete('taken');
            }),
          );
        } else if (random.chance(0.5)) {
          yield* release({ delay: random.int(3) });
        }
      }),
    ).pipe(Effect.timeoutOption(1 + random.int(20)), Effect.ignore, Effect.provideService(QueueBackend, store));

    const step = Effect.suspend((): Effect.Effect<unknown, unknown, QueueBackend | Scope.Scope> => {
      const member = members.size === 0 ? undefined : random.pick([...members]);
      const kind = random.int(12);
      if (member === undefined || (kind === 0 && members.size < 3)) {
        return start;
      }
      const { worker } = member;
      switch (kind) {
        case 1:
          return stop(member);
        case 2:
          return Effect.tap(worker.pause, () =>
            Effect.sync(() => {
              member.mayNotStart = true;
            }),
          );
        case 3:
        case 4:
          return Effect.suspend(() => {
            member.mayNotStart = false;
            return worker.resume;
          });
        case 5: {
          const concurrency = 1 + random.int(5);
          // One that was lowered stays as it was until then: a claim may be under way for all it had.
          member.limit = Math.max(member.limit, concurrency);
          return worker.setConcurrency(concurrency);
        }
        case 6:
          return ids.length === 0 ? Effect.void : Effect.ignore(worker.cancel(random.pick(ids)));
        case 7:
          return Effect.asVoid(Effect.forkScoped(takeOne));
        case 8:
          return Effect.asVoid(Effect.timeoutOption(worker.awaitIdle, random.int(20)));
        default:
          return Effect.map(
            queue.dispatchMany(
              Array.from({ length: 1 + random.int(6) }, () => ({
                payload: random.pick(BEHAVIOURS),
                options: { delay: random.chance(0.2) ? random.int(20) : 0 },
              })),
            ),
            (jobs) => void ids.push(...jobs.map(({ id }) => id)),
          );
      }
    });

    /** Nothing here waits for long, unless something is stuck. */
    const watched = <A, E, R>(what: string, effect: Effect.Effect<A, E, R>) =>
      Effect.timeoutOrElse(Effect.forkChild(effect).pipe(Effect.flatMap(Fiber.await), Effect.flatten), {
        duration: '5 seconds',
        orElse: () => Effect.die(new Error(`stuck: ${what}, with seed ${seed}`)),
      });
    for (let i = 0; i < steps; i++) {
      yield* watched(`step ${i}`, step);
      if (random.chance(0.6)) {
        yield* Effect.sleep(random.int(8));
      }
    }

    // One worker that is left alone finishes everything.
    const [last] = members;
    for (const member of members) {
      if (member !== last) {
        yield* watched('stop', stop(member));
      }
    }
    if (last !== undefined) {
      last.mayNotStart = false;
      yield* last.worker.resume;
    }
    const finisher = yield* JobWorker.make(queue, ({ id, payload }) => work(id, payload, 3, Effect.void), {
      concurrency: 5,
      blockTimeout: '100 millis',
    });
    const counts = yield* eventually(
      queue.getCounts(),
      ({ active, delayed, waiting }) => active + delayed + waiting === 0,
      '10 seconds',
    ).pipe(Effect.catchTag('TimeoutError', () => queue.getCounts()));
    if (counts.active + counts.delayed + counts.waiting > 0) {
      const unfinished = yield* Effect.forEach([JobState.ACTIVE, JobState.DELAYED, JobState.WAITING], (state) =>
        queue.getJobs(state),
      );
      problems.push(`jobs that never ended: ${JSON.stringify(unfinished.flatMap(({ jobs }) => jobs))}`);
    }
    yield* watched('awaitIdle', finisher.awaitIdle);
    if (counts.completed + counts.failed + counts.cancelled !== ids.length) {
      problems.push(`${ids.length} jobs went in, ${JSON.stringify(counts)} came out`);
    }
    for (const id of ids) {
      const job = Option.getOrThrow(yield* queue.getJob(id));
      const count = successes.get(id) ?? 0;
      if (job.state === JobState.COMPLETED && count !== 1) {
        problems.push(`${id} (${job.payload}) completed, and succeeded ${count} times`);
      }
    }
    if (last !== undefined) {
      yield* watched('stop', stop(last));
    }
    expect({ seed, problems }).toEqual({ seed, problems: [] });
  });
}

for (const [backendName, layer] of Object.entries(ALL_BACKENDS)) {
  const seeds = Number(process.env['LIFECYCLE_SEEDS'] ?? (backendName === 'memory' ? 12 : 3));
  describe(`workers under random control on ${backendName}`, () => {
    it.live(
      'lose no job, run none twice, and start none that they may not',
      () =>
        runTest(
          layer,
          Effect.forEach(
            Array.from({ length: seeds }, (_, index) => index + Number(process.env['LIFECYCLE_FROM'] ?? 1)),
            (seed) => Effect.scoped(scenario(seed, 60)),
            { concurrency: backendName === 'memory' ? 4 : 1, discard: true },
          ),
        ),
      600_000,
    );

    it.live(
      'leave no fiber behind',
      () =>
        runTest(
          layer,
          Effect.gen(function* () {
            let fibers = 0;
            const counter: Metric.FiberRuntimeMetricsService = {
              recordFiberStart: () => {
                fibers++;
              },
              recordFiberEnd: () => {
                fibers--;
              },
            };
            const queue = JobQueue.define({ name: uniqueQueueName('leak'), payload: Schema.String });
            const cycle = Effect.gen(function* () {
              const worker = yield* JobWorker.make(queue, () => Effect.void, { concurrency: 2 });
              yield* queue.dispatch('a');
              yield* worker.awaitIdle;
              yield* worker.pause;
              yield* worker.resume;
              const idle = yield* Effect.forkChild(worker.awaitIdle);
              idle.interruptUnsafe();
              yield* queue.dispatch('b');
              yield* JobWorker.take(queue, { waitFor: '50 millis' });
              yield* Effect.timeoutOption(JobWorker.take(queue, { waitFor: '10 seconds' }), '20 millis');
            }).pipe(Effect.scoped);
            const counted = Effect.gen(function* () {
              // The first may start what the backend keeps for all.
              yield* cycle;
              yield* Effect.sleep('100 millis');
              const before = fibers;
              yield* Effect.repeat(cycle, { times: 9 });
              // Without `eventually`, which has fibers of its own.
              for (let i = 0; i < 100 && fibers > before; i++) {
                yield* Effect.sleep('20 millis');
              }
              expect(fibers).toBeLessThanOrEqual(before);
            });
            yield* Effect.provideService(counted, Metric.FiberRuntimeMetrics, counter);
          }),
        ),
      30_000,
    );
  });
}
