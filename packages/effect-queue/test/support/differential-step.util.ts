import { Effect, Option } from 'effect';
import type { Fiber, Scope } from 'effect';
import type { SchedulePut } from '../../src/backend/contract/schedule.type.ts';
import type {
  ClaimResult,
  NewFlow,
  NewFlowChild,
  NewJob,
  QueueBackendShape,
  StalledResult,
} from '../../src/backend/queue-backend.service.ts';
import type { AttemptRecording } from '../../src/job/job-history.type.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { ChildFailurePolicy, DeduplicationMode, JobRecord, Retention } from '../../src/job/job.type.ts';
import { VIRTUAL_START } from './virtual-clock.util.ts';
import type { VirtualStore } from './virtual-clock.util.ts';

// Random operations, the same on every backend at the same times, to compare what each answers and stores.

const ID_COUNT = 8;
const IDS = Array.from({ length: ID_COUNT }, (_, i) => `j${i}`);
export const KEYS = ['k1', 'k2'];
const SCHEDULES = ['s1', 's2', 's3'];
export const LANES = ['l1', 'l2', 'l3'];
export const GROUPS = ['g1', 'g2'];
export const STATES = Object.values(JobState);
const FINISHED = [JobState.COMPLETED, JobState.FAILED, JobState.CANCELLED] as const;
export const UNFINISHED = STATES.filter((state) => !FINISHED.some((finished) => finished === state));
// What becomes of a parent whose child is cleaned too depends on which of them goes first.
const CLEANABLE = STATES.filter((state) => state !== JobState.ACTIVE && state !== JobState.WAITING_CHILDREN);
/** What changes many jobs in one step, in an order of the store's own. */
const LOOSE: ReadonlySet<string> = new Set<keyof QueueBackendShape>([
  'clean',
  'drain',
  'promoteAll',
  'recoverStalled',
  'removeMany',
  'removePendingChildren',
  'retryJobs',
]);

/** What a run has of its own on one store, besides what is stored there. */
export type StoreRun = {
  readonly backend: QueueBackendShape;
  readonly setTime: VirtualStore['setTime'];
  /** What it settles together with others, which has to come to the same as one by one. */
  readonly batching: 'all' | 'completions' | 'none';
  /** The ids that were ever awaited, as `queue/id`: a dispatch may have been set aside with that until later. */
  readonly awaited: Set<string>;
  /** The jobs claimed with a key or a parent and not completed since. Postgres remembers them, also if another has the id by now. */
  readonly linked: Set<string>;
  /** The ends of the jobs that are waited for, in the order the waits began. */
  readonly ends: Array<Fiber.Fiber<unknown, unknown>>;
};

/** One operation. The label says what it does, with every argument. */
export type Step = {
  readonly label: string;
  /** The time that it sets. */
  readonly time?: number;
  /** Whether it can change several jobs, in an order of its own. */
  readonly isLoose?: boolean;
  /** The job that it completes without a note. */
  readonly completes?: { readonly queue: string; readonly id: string; readonly isRemoved: boolean };
  readonly isClaim?: boolean;
  readonly run: (store: StoreRun) => Effect.Effect<unknown, unknown, Scope.Scope>;
};

/** The parent of a job, unless it is gone: whether a child still names that one depends on which of the two a store sees to first. */
export function presentParent(
  backend: QueueBackendShape,
  { createdAt, parent }: Pick<JobRecord, 'createdAt' | 'parent'>,
) {
  return parent === undefined
    ? Effect.undefined
    : Effect.map(backend.getJob(parent.queue, parent.id), (job) =>
        // Its id may belong to another job by now.
        Option.isSome(job) && job.value.createdAt <= createdAt ? parent : undefined,
      );
}

function withPresentParents(
  { backend, linked }: StoreRun,
  queue: string,
  result: ClaimResult,
): Effect.Effect<unknown, unknown> {
  for (const job of result._tag === 'Claimed' ? result.jobs : []) {
    if (job.parent !== undefined || job.deduplicationId !== undefined) {
      linked.add(`${queue}/${job.id}`);
    }
  }
  return result._tag !== 'Claimed'
    ? Effect.succeed(result)
    : Effect.map(
        Effect.forEach(result.jobs, (job) => Effect.map(presentParent(backend, job), (parent) => ({ ...job, parent }))),
        (jobs) => ({ ...result, jobs }),
      );
}

/** Whether Postgres completes the job in one statement with others. The rest goes in transactions of their own, in any order. */
function isPlainCompletion({ awaited, backend, linked }: StoreRun, { completes }: Step) {
  return Effect.gen(function* () {
    if (completes === undefined) {
      return false;
    }
    const { id, isRemoved, queue } = completes;
    if (awaited.has(`${queue}/${id}`) || linked.has(`${queue}/${id}`)) {
      return false;
    }
    const job = Option.getOrUndefined(yield* backend.getJob(queue, id));
    if (job === undefined || job.deduplicationId !== undefined || job.parent !== undefined) {
      return false;
    }
    return (
      !(yield* backend.getCancelRequests(queue)).includes(id) &&
      (!isRemoved ||
        (job.waits === undefined &&
          // Its index, which only jobs with metadata have here.
          job.metadata === undefined &&
          (yield* backend.getChildren(queue, id)).length === 0 &&
          (yield* backend.getLogs(queue, id, { offset: 0, limit: 1 })).lines.length === 0))
    );
  });
}

/** Numbers that only depend on the seed (mulberry32). */
export function makeDice(seed: number) {
  let state = seed >>> 0;
  const next = () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = state;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4_294_967_296;
  };
  const upTo = (max: number) => Math.floor(next() * max);
  return {
    upTo,
    chance: (probability: number) => next() < probability,
    pick: <A>(values: ReadonlyArray<A>): A => values[upTo(values.length)] as A,
    times: <A>(max: number, make: (i: number) => A): ReadonlyArray<A> =>
      Array.from({ length: 1 + upTo(max) }, (_, i) => make(i)),
  };
}

type Dice = ReturnType<typeof makeDice>;

/**
 * Makes `count` steps on `queues`. They run on `model` as they are made, so that they can settle the jobs that were
 * claimed, and not only guess.
 */
export function makeSteps(
  dice: Dice,
  queues: ReadonlyArray<string>,
  model: StoreRun,
  count: number,
): Effect.Effect<ReadonlyArray<Step>, unknown, Scope.Scope> {
  const { chance, pick, times, upTo } = dice;
  /** The latest claims, held or not any more. */
  const claims: Array<{ readonly queue: string; readonly id: string; readonly token: string }> = [];
  let now = VIRTUAL_START;
  let made = 0;
  /** The value written last to any state group. */
  let written: string | undefined;

  /**
   * An operation on many jobs may end them in any order. Which of them a retention by count keeps depends on that, so a run
   * has either of the two.
   */
  const isOneByOne = chance(0.5);
  /** Which of a parent and its child is retried first depends on which of them ended first, so a run has either of the two. */
  const isCancellingFlows = chance(0.5);

  /** Whether some jobs have a lane. A run without any is what a queue without lanes does. */
  const hasLanes = chance(0.5);

  const maybe = <A>(probability: number, value: () => A): A | undefined => (chance(probability) ? value() : undefined);
  const retention = (): Retention =>
    pick<Retention>([
      false,
      false,
      true,
      { count: 0 },
      { count: 1 },
      { count: 2 },
      { age: 0 },
      { age: 100 },
      { count: 2, age: 100 },
    ]);
  const failureRetention = () =>
    isOneByOne ? retention() : pick<Retention>([false, false, true, { age: 0 }, { age: 100 }]);
  const newValue = () => {
    written = String(made++);
    return written;
  };
  const stateCheck = () => ({ key: pick(['a', 'b']), value: pick([undefined, written, written]) });
  const delay = () => pick([0, 0, 0, 0, 1, 10, 100, 60_000]);

  const newJob = (hasKey = true, id = pick(IDS)): NewJob => {
    const key = hasKey && chance(0.35) ? pick(KEYS) : undefined;
    const mode = pick<DeduplicationMode>(['until-finished', 'throttle', 'debounce', 'keep-last', 'keep-last']);
    const isTagged = chance(0.3);
    made += 1;
    return {
      id,
      data: JSON.stringify({ made }),
      priority: pick([0, 0, 0, 1, 2]),
      delayMs: delay(),
      atMs: maybe(0.1, () => now + pick([-10, 0, 5, 100])),
      isLifo: maybe(0.2, () => true),
      traceContext: maybe(0.1, () => `trace-${made}`),
      options: {
        attempts: 3,
        backoff: { type: 'fixed', delay: 10 },
        removeOnComplete: retention(),
        removeOnFail: failureRetention(),
        ...(chance(0.3) ? { removeOnCancel: failureRetention() } : {}),
        ...(hasLanes && chance(0.7) ? { lane: pick(LANES) } : {}),
        ...(chance(0.2) ? { recordAttempts: pick<AttemptRecording>(['failed', 'all', 'none']) } : {}),
      },
      ...(isTagged
        ? {
            metadata: { tenant: pick(['a', 'b']), note: 'n,;%' },
            index: ['tenant'],
            name: maybe(0.5, () => pick(['x', 'y'])),
          }
        : {}),
      ...(key === undefined
        ? {}
        : { deduplication: { id: key, mode, ttlMs: pick([10, 1_000]), isExtended: maybe(0.3, () => true) } }),
    };
  };

  /** No two jobs of a call may have the same id, so they are taken from `ids`, which are enough for two levels. */
  const flow = (depth: number, ids = shuffled(IDS)): NewFlow => ({
    queue: pick(queues),
    job: newJob(false, ids.pop()),
    children: depth === 0 ? [] : children(depth, ids),
  });
  const children = (depth: number, ids: Array<string>) =>
    times(2, (): NewFlowChild => ({
      ...flow(chance(0.4) ? depth - 1 : 0, ids),
      onFailure: pick<ChildFailurePolicy>(
        isOneByOne ? ['fail', 'fail', 'ignore', 'continue', 'remove'] : ['fail', 'ignore', 'remove'],
      ),
    }));
  const shuffled = (ids: ReadonlyArray<string>) => {
    const left = [...ids];
    return ids.flatMap(() => left.splice(upTo(left.length), 1));
  };

  /** With a revision that is out of date by `ifRevision`: revisions are only the same within one store. */
  const schedulePut = (): SchedulePut => {
    const { atMs: _at, delayMs: _delay, id: _id, index, isLifo, metadata, name, options, priority } = newJob(false);
    const id = pick(SCHEDULES);
    const isPaused = chance(0.2);
    return {
      id,
      ifRevision: chance(0.85) ? 0 : 1,
      isPaused,
      dueAt: isPaused ? undefined : pick(['now', now + 10, now + 1_000, now - 5, undefined]),
      timing: { everyMs: 1_000 },
      data: `"${id}"`,
      options,
      priority,
      isLifo,
      tags: metadata === undefined ? undefined : { metadata, index, name },
      deduplication: maybe(0.2, () => ({ id: pick(KEYS), mode: pick(['until-finished', 'keep-last'] as const) })),
      jobName: maybe(0.3, () => 'named'),
    };
  };

  /** A step that calls one method, with arguments that are all in its label. */
  const call = <Name extends Exclude<keyof QueueBackendShape, 'getQueues'>>(
    name: Name,
    ...args: Parameters<QueueBackendShape[Name]>
  ): Step => ({
    label: `${name}(${args.map((arg) => JSON.stringify(arg)).join(', ')})`,
    isLoose: LOOSE.has(name),
    run: ({ backend }) => {
      const method = backend[name] as (...input: ReadonlyArray<unknown>) => Effect.Effect<unknown, unknown>;
      return method(...args);
    },
  });

  const claimStep = (queue: string): Step => {
    const token = `t${made++}`;
    const options = {
      token,
      lockMs: pick([5, 1_000, 100_000]),
      count: 1 + upTo(4),
      ...(chance(0.1) ? { limiter: { max: 1 + upTo(2), durationMs: 50 } } : {}),
    };
    const step = call('claim', queue, options);
    return {
      ...step,
      isClaim: true,
      run: (store) =>
        store === model
          ? Effect.tap(step.run(store), (result) => {
              const { jobs = [] } = result as { readonly jobs?: ReadonlyArray<{ readonly id: string }> };
              claims.push(...jobs.map((job) => ({ queue, id: job.id, token })));
              return Effect.void;
            })
          : Effect.flatMap(step.run(store), (result): Effect.Effect<unknown, unknown> =>
              withPresentParents(store, queue, result as ClaimResult),
            ),
    };
  };

  /** Claims a job by its id, wherever it is in line. */
  const claimOne = (): Step => {
    const [queue, id, token] = [pick(queues), pick(IDS), `t${made++}`];
    const step = call('claimJobs', queue, [id], { token, lockMs: pick([5, 1_000, 100_000]) });
    return {
      ...step,
      run: (store) =>
        Effect.flatMap(step.run(store), (result) => {
          const [first] = result as ReadonlyArray<JobRecord>;
          if (first === undefined) {
            return Effect.succeed('none');
          }
          if (store === model) {
            claims.push({ queue, id, token });
          }
          return withPresentParents(store, queue, { _tag: 'Claimed', jobs: [first] });
        }),
    };
  };

  const held = () =>
    claims.length > 0 && chance(0.95) ? pick(claims.slice(-6)) : { queue: pick(queues), id: pick(IDS), token: 'none' };

  const settlement = ({ id, queue, token }: ReturnType<typeof held>, isPlain = false): Step => {
    const lock = { id, token };
    made += 1;
    const note = maybe(isPlain ? 0 : 0.5, () => ({
      worker: 'w',
      error: maybe(0.5, () => ({ message: `error ${made}` })),
    }));
    switch (isPlain ? 0 : upTo(6)) {
      case 0:
      case 1:
      case 2: {
        const kept = retention();
        const step = call('complete', queue, {
          ...lock,
          result: String(made),
          retention: kept,
          ...(note ? { note } : {}),
        });
        return {
          ...step,
          run: (store) => Effect.tap(step.run(store), () => Effect.sync(() => store.linked.delete(`${queue}/${id}`))),
          ...(note ? {} : { completes: { queue, id, isRemoved: kept === true } }),
        };
      }
      case 3:
      case 4:
        return call('fail', queue, {
          ...lock,
          reason: `reason ${made}`,
          error: maybe(0.3, () => `"error ${made}"`),
          retention: retention(),
          ...(note ? { note } : {}),
        });
      default:
        return call('retry', queue, {
          ...lock,
          delayMs: pick([0, 0, 10, 100]),
          reason: maybe(0.7, () => `again ${made}`),
          isAttempt: chance(0.6),
          rateLimitMs: maybe(0.15, () => pick([10, 100])),
          laneLimitMs: hasLanes ? maybe(0.3, () => pick([1, 10, 100])) : undefined,
          ...(note ? { note } : {}),
        });
    }
  };

  /** Several settlements of one queue, and maybe a claim, at the same moment. */
  const batch = (): Step => {
    const { queue } = held();
    const locks = claims.filter((claim) => claim.queue === queue).slice(-5);
    // As they mostly are.
    const isPlain = chance(0.5);
    const steps = [...locks.map((lock) => settlement(lock, isPlain)), ...(chance(0.5) ? [claimStep(queue)] : [])];
    return {
      label: `together(\n    ${steps.map((step) => step.label).join(',\n    ')}\n  )`,
      run: (store) =>
        Effect.gen(function* () {
          const groups: Array<Array<Step>> = store.batching === 'all' ? [steps] : [];
          // With a limit on the concurrency such a claim takes only as many jobs as there were completions.
          const isLimited = (yield* store.backend.getLimits(queue)).concurrency !== undefined;
          let isBatch = false;
          for (const step of store.batching === 'all' ? [] : steps) {
            const isPlain = store.batching === 'completions' && (yield* isPlainCompletion(store, step));
            // A claim goes with the completions that it follows.
            if (isBatch && (isPlain || (step.isClaim === true && !isLimited))) {
              groups.at(-1)?.push(step);
            } else {
              groups.push([step]);
            }
            isBatch = isPlain;
          }
          if (groups.length < steps.length && store.batching === 'completions') {
            // Postgres learns from an answer whether the queue counts what ends, and completes one by one until it knows.
            yield* Effect.exit(
              store.backend.complete(queue, { id: 'none', token: 'none', result: '0', retention: false }),
            );
          }
          const answers = yield* Effect.forEach(groups, (group) =>
            Effect.forEach(group, (step) => answerOf(step.run(store)), { concurrency: 'unbounded' }),
          );
          return answers.flat();
        }),
    };
  };

  const moveTime = (): Step => {
    now += pick([1, 1, 5, 10, 50, 100, 1_000, 60_000]);
    const time = now;
    return { label: `setTime(+${time - VIRTUAL_START})`, time, run: ({ setTime }) => setTime(time) };
  };

  const addAwaited = (): Step => {
    const queue = pick(queues);
    const job = newJob();
    return {
      label: `addAwaited(${JSON.stringify(queue)}, ${JSON.stringify(job)})`,
      run: ({ awaited, backend, ends }) =>
        Effect.gen(function* () {
          const { end, id, isDuplicate } = yield* backend.addAwaited(queue, job);
          ends.push(yield* Effect.forkScoped(end));
          awaited.add(`${queue}/${id}`);
          return { id, isDuplicate };
        }),
    };
  };

  /** Two flows whose jobs have different ids. */
  const distinctFlows = () => {
    const ids = shuffled(IDS);
    return [flow(1, ids), flow(1, ids)];
  };

  const putSchedules = (): Step => {
    const queue = pick(queues);
    const puts = [...new Map(times(2, schedulePut).map((put) => [put.id, put])).values()];
    const group = maybe(0.4, () => ({ name: pick(GROUPS), version: maybe(0.5, () => upTo(4)) }));
    return {
      label: `putSchedules(${JSON.stringify([queue, puts, group])})`,
      run: ({ backend }) =>
        Effect.gen(function* () {
          const { schedules } = yield* backend.getSchedules(
            queue,
            puts.map((put) => put.id),
          );
          return yield* backend.putSchedules(
            queue,
            puts.map((put, i) => ({ ...put, ifRevision: (schedules[i]?.revision ?? 0) + put.ifRevision })),
            group,
          );
        }),
    };
  };

  const fireSchedules = (): Step => {
    const queue = pick(queues);
    const kinds = SCHEDULES.map(() => ({
      late: chance(0.1) ? 1 : 0,
      nextAt: maybe(0.8, () => now + pick([10, 1_000])),
      isSkipped: chance(0.2),
    }));
    return {
      label: `fireSchedules(${JSON.stringify([queue, kinds])})`,
      run: ({ backend }) =>
        Effect.gen(function* () {
          const { schedules } = yield* backend.getDueSchedules(queue, { limit: SCHEDULES.length, spread: 0 });
          return yield* backend.fireSchedules(
            queue,
            schedules.map(({ dueAt, id, revision }, i) => {
              const { isSkipped = false, late = 0, nextAt } = kinds[i] ?? {};
              return { id, dueAt, revision: revision - late, nextAt, isSkipped };
            }),
          );
        }),
    };
  };

  /** It answers with the ids in any order. */
  const recoverStalled = (): Step => {
    const queue = pick(queues);
    const step = call('recoverStalled', queue, {
      maxStalledCount: isOneByOne ? 100 : upTo(2),
      intervalMs: pick([1, 1, 100]),
    });
    return {
      ...step,
      run: (store) =>
        Effect.gen(function* () {
          if (isOneByOne && (yield* store.backend.getCancelRequests(queue)).length > 1) {
            // It would end them in an order of its own.
            return 'skipped';
          }
          if (hasLanes && (yield* store.backend.getCounts(queue)).active > 1) {
            // The first lane that it gives a job back is served first.
            return 'skipped';
          }
          const { cancelled, failed, requeued } = (yield* step.run(store)) as StalledResult;
          return { cancelled: cancelled.toSorted(), failed: failed.toSorted(), requeued: requeued.toSorted() };
        }),
    };
  };

  /** A flow's jobs may be taken in any order. */
  const withChildren = (step: Step): Step => ({ ...step, isLoose: true });

  /** Which jobs a limit leaves is only told for finished ones. */
  const clean = (): Step => {
    const state = pick(CLEANABLE);
    const isFinished = FINISHED.some((finished) => finished === state);
    const limit = isFinished ? maybe(0.5, () => 1 + upTo(2)) : undefined;
    return call('clean', pick(queues), { state, olderThanMs: pick([0, 0, 10, 100]), limit });
  };

  const suspend = (): Step => {
    const { queue, ...lock } = held();
    const options = { ...lock, key: pick(['w1', 'w2']), children: chance(0.8) ? children(1, shuffled(IDS)) : [] };
    return call('suspend', queue, { ...options, ...(chance(0.5) ? { note: { worker: 'w' } } : {}) });
  };

  const laneLimits = () => ({
    concurrency: maybe(0.5, () => 1 + upTo(2)),
    rate: maybe(0.4, () => ({ max: 1 + upTo(2), durationMs: pick([10, 100]) })),
  });

  const changeLane = (): Step => {
    if (!hasLanes) {
      return moveTime();
    }
    const lane = pick(LANES);
    switch (upTo(7)) {
      case 0:
        return call('pauseLane', queue(), lane);
      case 1:
      case 2:
        return call('resumeLane', queue(), lane);
      case 3:
        return call('rateLimitLane', queue(), lane, pick([1, 10, 100]));
      case 4:
        return call('clearLaneRateLimit', queue(), lane);
      default:
        return call(
          'setLaneLimits',
          queue(),
          lane,
          maybe(0.7, () => laneLimits()),
        );
    }
  };

  const queue = () => pick(queues);
  const id = () => pick(IDS);
  const weighted: ReadonlyArray<readonly [weight: number, make: () => Step]> = [
    [
      14,
      () =>
        call(
          'add',
          queue(),
          times(3, () => newJob()),
        ),
    ],
    [4, () => call('addFlow', flow(2))],
    [2, () => call('addFlows', distinctFlows())],
    [4, suspend],
    [1, () => call('detachChild', queue(), id())],
    [1, () => call('removePendingChildren', queue(), id())],
    [3, addAwaited],
    [14, () => claimStep(queue())],
    [2, claimOne],
    [14, () => settlement(held())],
    [5, batch],
    [12, moveTime],
    [
      3,
      () => {
        const { queue: name, ...lock } = held();
        return call('extendLocks', name, [lock], pick([1, 100]));
      },
    ],
    [
      2,
      () => {
        const { queue: name, ...lock } = held();
        return call('updateProgress', name, { ...lock, progress: String(made) });
      },
    ],
    [5, recoverStalled],
    [2, () => call(pick(['pause', 'resume', 'resume']), queue())],
    [2, () => call('releaseDeduplication', queue(), pick(KEYS))],
    [5, () => call('cancel', queue(), id(), { reason: maybe(0.5, () => 'why') })],
    [2, () => withChildren(call('cancel', queue(), id(), { children: isCancellingFlows }))],
    [1, () => call('cancelByDeduplication', queue(), pick(KEYS), {})],
    [2, () => call('promote', queue(), id())],
    [2, () => call('changeDelay', queue(), id(), delay())],
    [2, () => call('changePriority', queue(), id(), upTo(3))],
    [
      2,
      () => {
        const { data, index, metadata, name } = newJob();
        return call('updatePayload', queue(), id(), data, ...(chance(0.5) ? [{ metadata, index, name }] : []));
      },
    ],
    [3, () => call('remove', queue(), id())],
    [1.5, () => withChildren(call('remove', queue(), id(), { children: true }))],
    [5, () => call('retryJob', queue(), id())],
    [1, () => call('copyJob', queue(), id(), id())],
    [1, () => call('promoteAll', queue())],
    [
      2,
      () =>
        call('retryJobs', queue(), {
          state: pick(isCancellingFlows ? [JobState.COMPLETED, JobState.FAILED] : FINISHED),
          limit: maybe(0.5, () => 1 + upTo(2)),
        }),
    ],
    [2, () => call('removeMany', queue(), times(4, id))],
    [1, () => call('drain', queue(), { delayed: maybe(0.5, () => true) })],
    [2, clean],
    [
      2,
      () =>
        call('setLimits', queue(), {
          concurrency: maybe(0.4, () => 1 + upTo(3)),
          rate: maybe(0.4, () => ({ max: 1 + upTo(3), durationMs: pick([10, 100]) })),
          perLane: hasLanes ? maybe(0.7, laneLimits) : undefined,
        }),
    ],
    [6, changeLane],
    [1, () => call('rateLimit', queue(), pick([1, 10, 100]))],
    [1, () => call('clearRateLimit', queue())],
    [
      3,
      () => {
        const { queue: name, ...lock } = held();
        return call('appendLogs', name, {
          ...lock,
          lines: times(4, (i) => `line ${made}.${i}`),
          keep: 1 + upTo(5),
          skipped: maybe(0.2, () => upTo(3)),
        });
      },
    ],
    [1, () => call('clearLogs', queue(), id())],
    [
      2,
      () =>
        call('putState', queue(), pick(GROUPS), {
          // Always the first key, as a store may list a group by when that key was written.
          writes: ['a', ...times(2, () => pick(['a', 'b']))].map((key) => ({
            key,
            value: newValue(),
            ifVersion: maybe(0.3, () => upTo(3)),
          })),
          jobs: maybe(0.5, () => times(2, () => newJob())),
          checks: maybe(0.3, () => times(2, stateCheck)),
        }),
    ],
    [1, () => call('removeState', queue(), pick(GROUPS), maybe(0.3, stateCheck))],
    [4, putSchedules],
    [1, () => call('removeSchedule', queue(), pick(SCHEDULES))],
    [1, () => call('pauseSchedule', queue(), pick(SCHEDULES))],
    [1, () => call('triggerSchedule', queue(), pick(SCHEDULES), id())],
    [3, fireSchedules],
    [2, () => call('keepMinuteCounts', queue(), pick([60_000, 180_000, undefined]))],
    [1, () => call('publishEvent', queue(), { detail: String(made++), jobId: maybe(0.5, id) })],
    [
      2,
      () => {
        const i = upTo(3);
        const report = {
          id: `w${i}`,
          name: maybe(0.5, () => 'näme'),
          host: maybe(0.5, () => 'host'),
          processId: maybe(0.5, () => 42),
          version: `1.${i}.0`,
          status: pick(['running', 'paused', 'stopping'] as const),
          concurrency: 5,
          active: upTo(5),
        };
        return call('reportWorker', queue(), report, pick([10, 1_000, 100_000]));
      },
    ],
    [0.5, () => call('forgetWorker', queue(), `w${upTo(3)}`)],
    [0.3, () => call('trimEvents', queue(), 0)],
  ];
  const total = weighted.reduce((sum, [weight]) => sum + weight, 0);
  const choose = () => {
    let left = (dice.upTo(1_000_000) / 1_000_000) * total;
    for (const [weight, make] of weighted) {
      left -= weight;
      if (left < 0) {
        const step = make();
        return isOneByOne && step.isLoose === true && make !== recoverStalled ? moveTime() : step;
      }
    }
    return moveTime();
  };

  return Effect.gen(function* () {
    const steps: Array<Step> = [];
    while (steps.length < count) {
      const step = choose();
      steps.push(step);
      yield* answerOf(step.run(model));
    }
    return steps;
  });
}

/** What a step came to: its answer, or its error by what every backend has to agree on. */
export function answerOf<R>(effect: Effect.Effect<unknown, unknown, R>): Effect.Effect<unknown, never, R> {
  return Effect.match(effect, {
    onSuccess: (value) => value ?? null,
    onFailure: (error) => {
      const {
        _tag: tag,
        jobId,
        message,
      } = error as { readonly _tag?: string; readonly jobId?: string; readonly message?: string };
      return tag === 'LockLostError' ? { tag, jobId } : { tag, message };
    },
  });
}
