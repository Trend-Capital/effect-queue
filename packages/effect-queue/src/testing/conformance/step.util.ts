import { Duration, Effect, Fiber, Option, Schedule, Stream } from 'effect';
import type { JobEnd } from '../../backend/contract/results.type.ts';
import { LockLostError, QueueBackend } from '../../backend/queue-backend.service.ts';
import type { ClaimResult, NewJob, QueueBackendError, Waiter } from '../../backend/queue-backend.service.ts';
import type { JobCounts, JobRecord, JobState, QueueEvent, Retention, StoredJobOptions } from '../../job/job.type.ts';
import { expect } from './suite.util.ts';

// The steps that the conformance suites of every slice are written in.

export const OPTIONS: StoredJobOptions = {
  attempts: 3,
  backoff: { type: 'fixed', delay: 10 },
  removeOnComplete: false,
  removeOnFail: false,
};
export const LOCK_MS = 5_000;

export function newJob(id: string, overrides: Partial<NewJob> = {}): NewJob {
  return { id, data: JSON.stringify({ id }), options: OPTIONS, priority: 0, delayMs: 0, ...overrides };
}

export function expectClaimedMany(result: ClaimResult): ReadonlyArray<JobRecord> {
  if (result._tag !== 'Claimed') {
    throw new Error(`Expected claimed jobs, got ${result._tag}`);
  }
  return result.jobs;
}

export function expectClaimed(result: ClaimResult): JobRecord {
  const [job, ...rest] = expectClaimedMany(result);
  if (job === undefined || rest.length > 0) {
    throw new Error(`Expected exactly one claimed job, got ${rest.length + (job === undefined ? 0 : 1)}`);
  }
  return job;
}

export function claim(queue: string, token: string, lockMs = LOCK_MS) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.claim(queue, { token, lockMs }));
}

export function getJobOrFail(queue: string, id: string) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.getJob(queue, id)).pipe(
    Effect.map(Option.getOrThrow),
  );
}

export const MAX_PRIORITY = 2 ** 21 - 1;

export function claimMany(queue: string, token: string, count: number, lockMs = LOCK_MS) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.claim(queue, { token, lockMs, count }));
}

/** Claims `count` jobs one at a time, each under its own token `<prefix><n>`, and returns their ids in claim order. */
export function claimIds(queue: string, count: number, prefix = 'order-') {
  return Effect.forEach(
    Array.from({ length: count }, (_, i) => `${prefix}${i}`),
    (token) => Effect.map(claim(queue, token), (result) => expectClaimed(result).id),
  );
}

export function complete(queue: string, id: string, token: string, retention: Retention = false) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) =>
    backend.complete(queue, { id, token, result: 'null', retention }),
  );
}

export function fail(queue: string, id: string, token: string, retention: Retention = false) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) =>
    backend.fail(queue, { id, token, reason: 'boom', retention }),
  );
}

export function release(queue: string, id: string, token: string) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) =>
    backend.retry(queue, { id, token, delayMs: 0, reason: undefined, isAttempt: false }),
  );
}

/** Claims the next job, checks it is `id`, and settles it: completed, or failed when `isFailure`. */
export function finish(
  queue: string,
  id: string,
  options: { readonly isFailure?: boolean; readonly retention?: Retention },
) {
  return Effect.gen(function* () {
    const token = `finish-${id}`;
    expect(expectClaimed(yield* claim(queue, token)).id).toBe(id);
    yield* options.isFailure === true
      ? fail(queue, id, token, options.retention)
      : complete(queue, id, token, options.retention);
  });
}

export function idsIn(queue: string, state: JobState, page = { offset: 0, limit: 100 }) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.getJobs(queue, state, page)).pipe(
    Effect.map((jobs) => jobs.map((job) => job.id)),
  );
}

export function expectLockLost<A>(effect: Effect.Effect<A, QueueBackendError | LockLostError, QueueBackend>) {
  return Effect.map(Effect.flip(effect), (error) => {
    expect(error).toBeInstanceOf(LockLostError);
  });
}

/** Every settlement a lock holder can make, to show none of them goes through without the lock. */
export function expectEverySettlementRejected(queue: string, id: string, token: string) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    yield* expectLockLost(backend.complete(queue, { id, token, result: '"late"', retention: false }));
    yield* expectLockLost(backend.fail(queue, { id, token, reason: 'late', retention: false }));
    yield* expectLockLost(backend.retry(queue, { id, token, delayMs: 0, reason: 'late', isAttempt: true }));
    yield* expectLockLost(backend.updateProgress(queue, { id, token, progress: '"late"' }));
    expect(yield* backend.extendLocks(queue, [{ id, token }], LOCK_MS)).toEqual([id]);
  });
}

/**
 * Event ids are backend-specific (`7`, `1731-0`, `812-44`) but always dash-separated numbers that grow, so they
 * compare part by part.
 */
export function compareEventIds(left: string, right: string): number {
  const a = left.split('-').map(BigInt);
  const b = right.split('-').map(BigInt);
  for (let i = 0; i < Math.max(a.length, b.length); i++) {
    const difference = (a[i] ?? 0n) - (b[i] ?? 0n);
    if (difference !== 0n) {
      return difference < 0n ? -1 : 1;
    }
  }
  return 0;
}

/**
 * Subscribes to the queue's events and returns an Effect that yields the next `count` of them. With no `after`, the
 * stream starts "from now", so this waits for it to find its starting point before the caller emits anything.
 */
export function collectEvents(queue: string, count: number, options?: { readonly after?: string | undefined }) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    const fiber = yield* backend.events(queue, options).pipe(Stream.take(count), Stream.runCollect, Effect.forkChild);
    yield* Effect.sleep('100 millis');
    // oxlint-disable-next-line effecttsgo/return-effect-in-gen -- the caller emits first, then waits with this
    return Fiber.join(fiber).pipe(Effect.timeout(Duration.seconds(5)));
  });
}

export function summarize(events: ReadonlyArray<QueueEvent>) {
  return events.map((event) => [event.type, event.jobId, event.detail]);
}

/** Uses up wake-up tokens left by earlier adds, so the next wait only returns for something new. */
export function drain(waiter: Waiter) {
  return Effect.andThen(waiter.await(20), waiter.await(20));
}

/** Waits on `waiter` in the background while `trigger` runs, and returns how long the wait took. */
export function timeWait<E>(waiter: Waiter, timeoutMs: number, trigger: Effect.Effect<unknown, E, QueueBackend>) {
  return Effect.gen(function* () {
    const started = Date.now();
    const fiber = yield* Effect.forkChild(waiter.await(timeoutMs));
    yield* Effect.sleep('50 millis');
    yield* trigger;
    yield* Fiber.join(fiber);
    return Date.now() - started;
  });
}

/** The counts of an empty queue, to spread under the ones a test expects. */
export const NO_JOBS: JobCounts = {
  waiting: 0,
  delayed: 0,
  active: 0,
  completed: 0,
  failed: 0,
  'waiting-children': 0,
  cancelled: 0,
};

/** Polls `effect` every 20 ms until `until` holds, failing after `timeout`. */
export function eventually<A, E, R>(
  effect: Effect.Effect<A, E, R>,
  until: (value: A) => boolean,
  timeout: Duration.Input = '5 seconds',
) {
  return effect.pipe(Effect.repeat({ schedule: Schedule.spaced('20 millis'), until }), Effect.timeout(timeout));
}

/** The deduplication modes that keep nothing for later. */
export const HOLDING_MODES = ['until-finished', 'throttle', 'debounce'] as const;

/**
 * Starts to wait for the end of each job. Returns once the store knows of the waits, with an Effect that yields the
 * ends.
 */
export function awaitingEnd(queue: string, ids: ReadonlyArray<string>, timeout: Duration.Input = '3 seconds') {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    const fibers = yield* Effect.forEach(ids, (id) =>
      Effect.forkChild(Effect.timeout(backend.awaitResult(queue, id), timeout), { startImmediately: true }),
    );
    // Registered with them or after them, and answered at once.
    const none: JobEnd = yield* backend.awaitResult(queue, 'nothing-has-this-id');
    if (none.state !== 'not-found') {
      throw new Error(`Expected no such job, got ${none.state}`);
    }
    // oxlint-disable-next-line effecttsgo/return-effect-in-gen -- the caller ends the jobs first, then waits with this
    return Fiber.joinAll(fibers);
  });
}
