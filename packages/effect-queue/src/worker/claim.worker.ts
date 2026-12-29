import { Duration, Effect, Option } from 'effect';
import type { Fiber, Scope } from 'effect';
import type { ClaimResult } from '../backend/queue-backend.service.ts';
import type { JobRecord } from '../job/job.type.ts';
import { BACKEND_RETRY_DELAY } from './internal.worker.ts';
import type { InFlight, WorkerInternals } from './internal.worker.ts';
import type { Slots } from './slot.worker.ts';
import { makeResilientWaiter } from './waiter.worker.ts';

/**
 * Makes the claim loop: it waits for a free slot, claims jobs for all that are free and starts them, or waits for work if
 * there is none. `forkJob` runs a job in a fiber of its own, which outlives this loop.
 */
export function makeClaimLoop(
  internals: WorkerInternals,
  slots: Slots,
  forkJob: (record: JobRecord, job: InFlight) => Fiber.Fiber<unknown>,
): Effect.Effect<Effect.Effect<never>, never, Scope.Scope> {
  const { backend, callStore, config, inFlight, loseLock, monotonicMillis, notify, queue, workerId } = internals;
  let claims = 0;

  const startJob = (record: JobRecord, token: string, lapsesAt: number) => {
    const job: InFlight = {
      id: record.id,
      token,
      lapsesAt,
      isLockLost: false,
      isSettling: false,
      hasLeftSlot: false,
      isUnconfirmed: false,
      name: undefined,
      fiber: undefined,
    };
    inFlight.set(record.id, job);
    notify();
    job.fiber = forkJob(record, job);
    job.fiber.addObserver(() => {
      // Only its own entry: this worker may have claimed the job again since, after this claim's lock lapsed.
      if (inFlight.get(record.id) === job) {
        inFlight.delete(record.id);
      }
      slots.end(job);
    });
  };

  /**
   * Claims a job for every free slot, so that one round trip to the store can fill them all. Uninterruptible, so
   * shutdown can never land between claiming a job and tracking it. Returns undefined if the claim failed.
   */
  const claim = Effect.uninterruptible(
    Effect.gen(function* () {
      const count = slots.takeFree();
      const token = `${workerId}:${++claims}`;
      const sentAt = monotonicMillis();
      const answer = yield* callStore(
        token,
        backend.claim(queue, { token, lockMs: config.lockMs, limiter: config.limiter, count }),
      ).pipe(
        Effect.catchTag('QueueBackendError', (error) =>
          Effect.as(Effect.logError('Failed to claim a job', error), Option.some(undefined)),
        ),
      );
      if (Option.isNone(answer)) {
        yield* Effect.logWarning(
          'Shutting down without an answer from the store on a claim; the stalled sweep will recover what it claimed',
        );
      }
      const result: ClaimResult | undefined = Option.getOrUndefined(answer);
      let jobs: ReadonlyArray<JobRecord> = result?._tag === 'Claimed' ? result.jobs : [];
      let lapsesAt = sentAt + config.lockMs;
      const answeredAt = monotonicMillis();
      if (jobs.length > 0 && answeredAt - sentAt >= config.lockMs / 3) {
        const renewed = yield* renewLate(jobs, token);
        if (renewed !== undefined) {
          jobs = renewed;
          lapsesAt = answeredAt + config.lockMs;
        }
      }
      for (const record of jobs) {
        const earlier = inFlight.get(record.id);
        // One that is being settled ends by itself: the store may have settled it, and been given its id again since.
        if (earlier !== undefined && !earlier.isSettling) {
          // The store gave this worker a job it still runs: the earlier claim's lock lapsed, and the renewal that
          // would have said so has not run or could not reach the store. That handler no longer owns the job.
          yield* loseLock(earlier, 'Claimed a job this worker was still running; interrupting the earlier run');
        }
        startJob(record, token, lapsesAt);
      }
      if (jobs.length < count) {
        slots.release(count - jobs.length);
      }
      return result;
    }),
  );

  /**
   * After a slow claim the locks may lapse very soon, or seem past when the claim only reached the store late. So
   * they are renewed before the jobs start. Returns the jobs that are still held, or undefined if it failed.
   */
  const renewLate = (records: ReadonlyArray<JobRecord>, token: string) =>
    callStore(
      token,
      backend.extendLocks(
        queue,
        records.map(({ id }) => ({ id, token })),
        config.lockMs,
      ),
    ).pipe(
      Effect.map((answer) =>
        Option.match(answer, {
          onNone: () => undefined,
          onSome: (lostIds) => records.filter(({ id }) => !lostIds.includes(id)),
        }),
      ),
      Effect.catchTag('QueueBackendError', (error) =>
        Effect.as(Effect.logError('Failed to renew locks', error), undefined),
      ),
    );

  return Effect.map(makeResilientWaiter(backend, queue), (waiter) =>
    Effect.gen(function* () {
      yield* slots.awaitFree;
      const result = yield* claim;
      switch (result?._tag) {
        case undefined:
          return yield* Effect.sleep(BACKEND_RETRY_DELAY);
        case 'Claimed':
          return;
        case 'RateLimited':
          return yield* Effect.sleep(Duration.millis(result.retryInMs));
        case 'Paused':
          return yield* waiter.await(config.blockTimeoutMs);
        case 'Empty':
          return yield* waiter.await(Math.min(config.blockTimeoutMs, result.nextDelayedInMs ?? Infinity));
      }
    }).pipe(Effect.forever),
  );
}
