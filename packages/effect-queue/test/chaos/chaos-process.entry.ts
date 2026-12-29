/**
 * One process of a chaos run. It works, takes, produces, cancels, retries and waits for results on all the queues at once,
 * and writes down in its journal what it is about to do and what came of it.
 */
import { BunRedis } from '@effect/platform-bun';
import { NodeRedis, NodeRuntime, NodeWorker } from '@effect/platform-node';
import { PgClient } from '@effect/sql-pg';
import { Effect, Exit, Layer, Option, Redacted, Schedule, Semaphore } from 'effect';
import type { Redis } from 'effect/persistence';
import ChildProcess from 'node:child_process';
import WorkerThreads from 'node:worker_threads';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import * as RedisBackend from '../../src/backend/redis.backend.ts';
import * as JobFlow from '../../src/flow/job-flow.definition.ts';
import type { ChildFailurePolicy } from '../../src/job/job.type.ts';
import * as RedisEndpoint from '../../src/redis/redis-endpoint.service.ts';
import * as Sandbox from '../../src/sandbox/job.sandbox.ts';
import * as JobScheduler from '../../src/scheduler/job.scheduler.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import {
  chaosQueues,
  handleTask,
  LANES,
  LIMITED_CONCURRENCY,
  makeJournal,
  realNow,
  seeded,
  SHUTDOWN_MS,
} from './chaos.fixture.ts';
import type { ChaosConfig, ChaosQueueName, ChaosTask } from './chaos.fixture.ts';

const config = JSON.parse(process.env['CHAOS'] ?? '') as ChaosConfig;
const journal = makeJournal(config);
const random = seeded(config.seed * 1_000 + config.process);
const queues = chaosQueues(config.run);
const handle = handleTask(journal, queues);
const isBun = process.versions.bun !== undefined;

if (config.shiftMs !== 0) {
  const start = realNow();
  Date.now = () => {
    const now = realNow();
    return now - start < config.shiftForMs ? now + config.shiftMs : now;
  };
}

for (const event of ['unhandledRejection', 'uncaughtException'] as const) {
  process.on(event, (error: unknown) => {
    journal({
      type: 'phase',
      name: 'unhandled',
      detail: `${event}: ${error instanceof Error ? (error.stack ?? '') : String(error)}`,
    });
  });
}

const between = (from: number, to: number) => from + Math.floor(random() * (to - from + 1));
const oneOf = <const T>(choices: ReadonlyArray<T>): T => choices[between(0, choices.length - 1)] as T;

let made = 0;
const newId = () => `p${config.process}-${++made}`;
let numbered = 0;
/** The jobs that this process dispatched last, for the ones who cancel, retry and wait. */
const known: Array<readonly [ChaosQueueName, string]> = [];

function newTask(kind: ChaosTask['kind'], label: string): ChaosTask {
  return { label, kind, millis: between(0, 60), times: between(1, 3), children: [] };
}

const newKind = () =>
  oneOf(['work', 'work', 'work', 'work', 'work', 'work', 'flaky', 'flaky', 'later', 'fatal', 'die', 'hang'] as const);

/** Dispatches with an id of its own, so that the end can tell what became of a dispatch that got no answer. */
function dispatching<E, R>(name: ChaosQueueName, id: string, dispatch: Effect.Effect<unknown, E, R>) {
  const queue = queues[name].name;
  return Effect.suspend(() => {
    journal({ type: 'dispatch', queue, id });
    return Effect.map(dispatch, () => {
      journal({ type: 'dispatched', queue, id });
      known.push([name, id]);
      if (known.length > 60) {
        known.shift();
      }
    });
  });
}

const produce = Effect.suspend(() => {
  const name = oneOf([
    'task',
    'task',
    'task',
    'task',
    'task',
    'lane',
    'lane',
    'lane',
    'limited',
    'box',
    'lease',
    'parent',
    'parent',
  ] as const);
  // Half of the jobs are for one lane, which is what lanes are for.
  const lane = name === 'lane' ? (random() < 0.5 ? LANES[1] : oneOf(LANES)) : undefined;
  const id = lane === undefined ? newId() : `${newId()}-${lane}`;
  if (name !== 'parent') {
    const kind =
      name === 'box' || name === 'limited' ? oneOf(['work', 'work', 'work', 'flaky', 'fatal'] as const) : newKind();
    return dispatching(
      name,
      id,
      queues[name].dispatch(newTask(kind, id), {
        jobId: id,
        ...(lane === undefined ? {} : { lane }),
        ...(kind === 'hang' ? { attempts: 1 } : {}),
        ...(random() < 0.2 ? { delay: between(1, 1_500) } : {}),
        ...(random() < 0.2 ? { priority: between(1, 5) } : {}),
      }),
    );
  }
  const childKinds = () =>
    Array.from({ length: between(0, 4) }, () => oneOf(['work', 'work', 'flaky', 'fatal'] as const));
  if (random() < 0.5) {
    // Its children are added as it runs.
    const task: ChaosTask = { ...newTask('family', id), children: [childKinds(), childKinds()] };
    return dispatching(name, id, queues.parent.dispatch(task, { jobId: id }));
  }
  const children = childKinds().map((kind, place) => {
    const onFailure = oneOf<ChildFailurePolicy>(['fail', 'ignore', 'continue', 'remove']);
    const label = `${id}/${place}`;
    return JobFlow.job(queues.child, newTask(kind, label), { onFailure, options: { jobId: `${id}-${place}` } });
  });
  return dispatching(
    name,
    id,
    JobFlow.dispatch(JobFlow.job(queues.parent, newTask(newKind(), id), { children, options: { jobId: id } })),
  );
});

/**
 * Tries until it works, but not for longer than a process that stops has: a connection that went silent in a transaction can
 * hold what this needs for 30 seconds. What is still paused at the end of the run is resumed then.
 */
const inTime = <E, R>(resume: Effect.Effect<void, E, R>) =>
  Effect.retry(resume, Schedule.spaced('500 millis')).pipe(
    Effect.interruptible,
    Effect.timeoutOption('5 seconds'),
    Effect.ignore,
  );

const control = Effect.suspend(() => {
  const target = known[between(0, known.length - 1)];
  if (target === undefined) {
    return Effect.void;
  }
  const [name, id] = target;
  const queue = queues[name];
  const number = ++numbered;
  const what = oneOf([
    'cancel',
    'cancel',
    'cancel-all',
    'retry',
    'retry',
    'retry',
    'promote',
    'delay',
    'remove',
    'pause',
    'pause-lane',
  ] as const);
  journal({ type: 'control', number, what, queue: queue.name, id });
  const actions = {
    cancel: () => queue.cancel(id),
    'cancel-all': () => queue.cancel(id, { children: true }),
    retry: () => queue.retryJob(id),
    promote: () => queue.promote(id),
    delay: () => queue.changeDelay(id, between(0, 500)),
    remove: () => queue.remove(id),
    'pause-lane': () => {
      const lane = { lane: oneOf(LANES) };
      return Effect.andThen(queues.lane.pause(lane), Effect.sleep(between(50, 600))).pipe(
        Effect.ensuring(inTime(queues.lane.resume(lane))),
        Effect.as('paused'),
        Effect.catchTag('InvalidLimitsError', Effect.die),
      );
    },
    pause: () =>
      Effect.andThen(queue.pause(), Effect.sleep(between(50, 300))).pipe(
        Effect.ensuring(inTime(queue.resume())),
        Effect.as('paused'),
      ),
  } satisfies Record<typeof what, () => Effect.Effect<unknown, unknown, QueueBackend>>;
  return Effect.map(Effect.exit(actions[what]()), (exit) => {
    journal({ type: 'controlled', number, answer: Exit.isSuccess(exit) ? String(exit.value) : 'error' });
  });
});

/** Waits for a result, and writes down which it was. */
function awaiting<A extends { readonly label: string }, E, R>(
  queue: string,
  id: string,
  wait: Effect.Effect<A, E, R>,
): Effect.Effect<void, never, R> {
  return Effect.suspend(() => {
    const number = ++numbered;
    journal({ type: 'await', number, queue, id });
    return Effect.matchCauseEffect(wait, {
      onSuccess: ({ label }) =>
        Effect.sync(() => {
          journal({ type: 'awaited', number, answer: 'result', echo: label });
        }),
      onFailure: (cause) =>
        Effect.sync(() => {
          const error = cause.reasons[0];
          const answer =
            error?._tag === 'Fail' ? String((error.error as { readonly _tag?: string })._tag) : 'interrupted';
          journal({ type: 'awaited', number, answer });
        }),
    });
  });
}

const call = Effect.suspend(() => {
  const id = newId();
  const kind = oneOf(['work', 'work', 'work', 'flaky', 'fatal'] as const);
  const waited = queues.call.execute(newTask(kind, id), { jobId: id, waitTimeout: '40 seconds' });
  journal({ type: 'dispatch', queue: queues.call.name, id });
  return awaiting(queues.call.name, id, waited);
});

const awaitKnown = Effect.suspend(() => {
  const target = known[between(0, known.length - 1)];
  if (target === undefined) {
    return Effect.void;
  }
  const [name, id] = target;
  return awaiting(queues[name].name, id, queues[name].awaitResult(id, { timeout: '40 seconds' }));
});

/** Does something again and again until the run is over, whatever comes of it, and waits for what it began. */
function repeatedly<E, R>(action: Effect.Effect<unknown, E, R>, longestPause: number) {
  return Effect.gen(function* () {
    while (realNow() < config.until) {
      yield* Effect.exit(action);
      yield* Effect.sleep(between(1, longestPause));
    }
  });
}

const options = {
  blockTimeout: '1 second',
  lockDuration: '2 seconds',
  stalledInterval: '700 millis',
  maxStalledCount: 3,
  shutdownTimeout: SHUTDOWN_MS,
  heartbeatInterval: '1 second',
} as const;

const settled =
  (queue: string): NonNullable<JobWorker.JobWorkerOptions<ChaosTask>['onSettled']> =>
  ({ id, record }, state) => {
    journal({ type: 'settled', queue, id, run: record.attemptsStarted, state });
  };

/** Some workers share one, as those of a program with many small queues do. */
const shared = JobWorker.sharedConcurrency(config.isDraining ? 20 : between(2, 8));
const SHARING = ['child', 'tick', 'call'] as const satisfies ReadonlyArray<ChaosQueueName>;

const slotsOf = (names: ReadonlyArray<ChaosQueueName>, concurrency: number) =>
  Effect.sync(() => {
    journal({ type: 'slots', queues: names.map((name) => queues[name].name), concurrency });
  });

type ChaosWorker = Effect.Success<ReturnType<typeof JobWorker.make>>;
/** The workers that run, each with the turn that one who pauses it takes. */
const running = new Map<ChaosQueueName, { readonly worker: ChaosWorker; readonly turn: Semaphore.Semaphore }>();

/** A worker that is paused and given another concurrency now and then. */
const workerOf = (name: ChaosQueueName) => {
  const isSharing = SHARING.some((other) => other === name);
  const group = isSharing ? SHARING : [name];
  return Layer.effectDiscard(
    Effect.gen(function* () {
      const initial = name === 'limited' ? LIMITED_CONCURRENCY : config.isDraining ? 20 : between(1, 12);
      yield* slotsOf(group, isSharing ? shared.slots.concurrency() : initial);
      const worker = yield* JobWorker.make(queues[name], handle, {
        ...options,
        concurrency: isSharing ? shared : initial,
        onSettled: settled(queues[name].name),
      });
      const turn = yield* Semaphore.make(1);
      running.set(name, { worker, turn });
      if (config.isDraining) {
        return;
      }
      const queue = queues[name].name;
      const change = Effect.gen(function* () {
        yield* Effect.sleep(between(300, 3_000));
        if ((!isSharing || name === SHARING[0]) && random() < 0.5) {
          const concurrency = between(1, 12);
          // For the check a job may use whichever is higher until the change is over.
          yield* slotsOf(group, 12);
          yield* worker.setConcurrency(concurrency);
          // Jobs over a lower one run to their end, those of a claim that is under way included. A pause waits for it.
          for (const other of group.flatMap((member) => running.get(member) ?? [])) {
            yield* other.worker.pause.pipe(Effect.andThen(other.worker.resume), other.turn.withPermits(1));
          }
          yield* Effect.sleep('2 seconds');
          yield* slotsOf(group, concurrency);
        } else {
          yield* Effect.gen(function* () {
            yield* worker.pause;
            // The jobs of the last claim begin in this turn of the event loop.
            yield* Effect.sleep(20);
            yield* Effect.sync(() => journal({ type: 'paused', queue }));
            yield* Effect.sleep(between(0, 800));
            yield* Effect.sync(() => journal({ type: 'resumed', queue }));
            yield* worker.resume;
          }).pipe(turn.withPermits(1));
        }
      });
      yield* Effect.forkScoped(Effect.forever(change));
    }),
  );
};

const workers = Layer.mergeAll(
  workerOf('task'),
  workerOf('limited'),
  workerOf('lane'),
  workerOf('parent'),
  workerOf('child'),
  workerOf('tick'),
  workerOf('call'),
);

const entry = new URL('chaos-box.entry.js', import.meta.url);
const box = Sandbox.layer(queues.box, {
  ...options,
  size: 2,
  maxJobsPerThread: 20,
  onSettled: settled(queues.box.name),
}).pipe(
  Layer.provide(
    NodeWorker.layer(() =>
      config.sandbox === 'thread' ? new WorkerThreads.Worker(entry) : ChildProcess.fork(entry, [config.run]),
    ),
  ),
);

/** Takes jobs by hand: completes them, fails them, puts them back, or walks away from them. */
const takeOne = Effect.scoped(
  Effect.gen(function* () {
    const taken = yield* JobWorker.take(queues.lease, { ...options, waitFor: '1 second' });
    if (Option.isNone(taken)) {
      return;
    }
    const job = taken.value;
    const line = { queue: job.queue, id: job.id, run: job.record.attemptsStarted };
    const exit = yield* Effect.exit(
      Effect.raceFirst(Effect.timeout(handle(job), '1500 millis'), Effect.flatMap(job.awaitRevoked, Effect.fail)),
    );
    if (random() < 0.05) {
      return;
    }
    const state = yield* Exit.isSuccess(exit)
      ? job.complete(exit.value)
      : random() < 0.2
        ? job.release({ delay: 20 })
        : job.fail(new Error('the taker failed'));
    journal({ type: 'settled', ...line, state });
  }),
);

const takers = Layer.effectDiscard(
  Effect.forkScoped(Effect.forever(Effect.andThen(Effect.exit(takeOne), Effect.sleep(20)))),
);

const schedule = JobScheduler.run(queues.tick, {
  id: 'by-process',
  every: '700 millis',
  payload: newTask('work', 'by-process'),
});

const activity = Effect.all(
  [
    // Not even one run from a process that only comes up when the others are done: it could come after the last worker.
    Effect.suspend(() => {
      const leftMs = config.until - realNow();
      return leftMs > 0 ? Effect.timeoutOption(schedule, leftMs) : Effect.void;
    }),
    ...Array.from({ length: 3 }, () => repeatedly(produce, 300)),
    ...Array.from({ length: 2 }, () => repeatedly(control, 200)),
    ...Array.from({ length: 4 }, () => repeatedly(call, 400)),
    ...Array.from({ length: 3 }, () => repeatedly(awaitKnown, 200)),
  ],
  { concurrency: 'unbounded', discard: true },
);

const client: Layer.Layer<Redis.Redis, unknown> = isBun
  ? BunRedis.layer({ url: config.url })
  : NodeRedis.layer({ url: config.url });
const redis = config.hasEndpoint ? RedisEndpoint.layer({ connect: client }) : client;
const backend: Layer.Layer<QueueBackend, unknown> =
  config.store === 'redis'
    ? RedisBackend.layer().pipe(Layer.provide(redis))
    : PostgresBackend.layer().pipe(
        Layer.provide(PgClient.layer({ url: Redacted.make(config.url), maxConnections: 12 })),
      );

/** Built after the workers, so it closes just before them: once what the process does besides has ended. */
const stopping = Layer.effectDiscard(
  Effect.addFinalizer(() =>
    Effect.sync(() => {
      journal({ type: 'phase', name: 'stopping' });
    }),
  ),
);

const program = Effect.gen(function* () {
  yield* Effect.sync(() => {
    journal({ type: 'phase', name: 'up' });
  });
  if (!config.isDraining) {
    yield* activity;
  }
  return yield* Effect.never;
}).pipe(
  Effect.provide(stopping.pipe(Layer.provideMerge(Layer.mergeAll(workers, box, takers)), Layer.provideMerge(backend))),
  Effect.onExit(() =>
    Effect.sync(() => {
      journal({ type: 'phase', name: 'stopped' });
    }),
  ),
);

NodeRuntime.runMain(program);
