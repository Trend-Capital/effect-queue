import { Clock, Effect, Layer, Option, Queue, Stream } from 'effect';
import { AttemptOutcome } from '../job/job-history.type.ts';
import type { JobCounts, QueueEvent } from '../job/job.type.ts';
import { JobState, QueueEventType } from '../job/job.type.ts';
import { flattenFlow, stalledReason } from './backend.util.ts';
import { roomFor, rateLimitDelay, windowAt } from './limits.util.ts';
import { cancelOperations } from './memory/cancel.memory.ts';
import { controlOperations } from './memory/control.memory.ts';
import { copyOperations } from './memory/copy.memory.ts';
import { countOperations } from './memory/counts.memory.ts';
import { flowOperations } from './memory/flow.memory.ts';
import { historyOperations } from './memory/history.memory.ts';
import {
  NO_RATE_STATE,
  REMOVED,
  addFlow,
  addJobs,
  addKept,
  answerWaiters,
  applyRetention,
  cancelIfAsked,
  claimStored,
  emit,
  failJob,
  insertDelayed,
  insertReady,
  isLockHeld,
  isReady,
  jobsIn,
  limiterRoom,
  liveKey,
  makeMemoryInternals,
  MemoryQueueObserver,
  nextDueOf,
  promoteDue,
  recordAttempt,
  release,
  settleKey,
  settleParent,
  toRecord,
  wake,
  wakeFreed,
  wakeIfReady,
} from './memory/internal.memory.ts';
import type { EventListener, MemoryQueue } from './memory/internal.memory.ts';
import { makeLanes, releaseHeld, takeInTurn } from './memory/lane-ring.memory.ts';
import { laneOperations } from './memory/lanes.memory.ts';
import { limitOperations } from './memory/limits.memory.ts';
import { linkOperations } from './memory/link.memory.ts';
import { overviewOperations } from './memory/overview.memory.ts';
import { resultOperations } from './memory/results.memory.ts';
import { nextScheduleInMs, scheduleOperations } from './memory/schedule.memory.ts';
import { searchOperations } from './memory/search.memory.ts';
import { wakeOperations } from './memory/wake.memory.ts';
import { workerOperations } from './memory/workers.memory.ts';
import { QueueBackend, QueueBackendError } from './queue-backend.service.ts';
import type { ClaimResult, QueueBackendShape, StalledResult, StateEntry } from './queue-backend.service.ts';
import { defaultOrder } from './search.util.ts';

/**
 * Process-local `QueueBackend`. State lives in the layer, and timestamps come from `Clock`. Use it for tests and
 * single-process apps; nothing survives a restart.
 */
export const layer: Layer.Layer<QueueBackend> = Layer.effect(
  QueueBackend,
  Effect.map(Effect.service(MemoryQueueObserver), makeMemoryBackend),
);

function makeMemoryBackend(observe: ((queue: MemoryQueue) => void) | undefined): QueueBackendShape {
  const internals = makeMemoryInternals(observe);
  const { queueState, queues, settle, withLock, withQueue } = internals;

  const backend: QueueBackendShape = {
    time: () => Clock.currentTimeMillis,

    add: (name, newJobs) => withQueue(name, (state, now) => addJobs(state, newJobs, now)),

    addFlow: (flow) => {
      const entries = flattenFlow(flow);
      return Effect.andThen(
        Effect.forEach(new Set(entries.map((entry) => entry.queue)), queueState, { discard: true }),
        withQueue(flow.queue, (_, now) => addFlow(queues, entries, now)),
      );
    },

    getChildren: (name, id) =>
      withQueue(name, (state) =>
        (state.jobs.get(id)?.children ?? []).flatMap((child) => (child === undefined ? [] : [{ ...child }])),
      ),

    claim: (name, { count = 1, limiter, lockMs, token }) =>
      withQueue(name, (state, now): ClaimResult => {
        const schedule = { nextScheduleInMs: nextScheduleInMs(state, now) };
        if (state.isPaused) {
          return { _tag: 'Paused', ...schedule };
        }
        promoteDue(state, now);
        releaseHeld(state.lanes, now);
        if (!isReady(state)) {
          state.awaitedDue = nextDueOf(state);
          return {
            _tag: 'Empty',
            nextDelayedInMs: state.awaitedDue === undefined ? undefined : state.awaitedDue - now,
            ...schedule,
          };
        }
        const ownRoom = limiter === undefined || limiter.max <= 0 ? Infinity : limiterRoom(state, limiter, now);
        if (ownRoom <= 0) {
          // A worker without this limiter may take what this one was woken for.
          wake(state);
          return { _tag: 'RateLimited', retryInMs: state.limiterWindowEndsAt - now, ...schedule };
        }
        const retryInMs = rateLimitDelay(state.limits, state.rate, now);
        if (retryInMs > 0) {
          return { _tag: 'RateLimited', retryInMs, isQueueWide: true, ...schedule };
        }
        const room = roomFor(state.limits, state.rate, state.active.size, now);
        if (room <= 0) {
          state.awaitedDue = nextDueOf(state);
          return {
            _tag: 'AtCapacity',
            nextDelayedInMs: state.awaitedDue === undefined ? undefined : state.awaitedDue - now,
            ...schedule,
          };
        }
        const taken = takeInTurn(
          state.lanes,
          state.ready,
          Math.min(Math.max(1, Math.floor(count)), ownRoom, room),
          now,
        );
        if (limiter !== undefined) {
          state.limiterCount += taken.length;
        }
        if (state.limits.rate !== undefined) {
          const window = windowAt(state.limits.rate, state.rate, now);
          state.rate = { ...state.rate, startedAt: window.startedAt, count: window.count + taken.length };
        }
        const claimed = taken.map((job) => {
          claimStored(state, job, { token, lockMs }, now);
          return toRecord(job);
        });
        // Work is left that no idle worker knows of: a ready job, or a delayed one that none was told to wait for.
        const nextDue = nextDueOf(state);
        if (isReady(state) || (nextDue !== undefined && nextDue !== state.awaitedDue)) {
          wake(state);
        }
        const [first, ...rest] = claimed;
        return first === undefined
          ? { _tag: 'Empty', nextDelayedInMs: undefined, ...schedule }
          : { _tag: 'Claimed', jobs: [first, ...rest], ...schedule };
      }),

    waiter: (name) =>
      Effect.map(queueState(name), ({ marker }) => {
        return {
          await: (timeoutMs) => Queue.take(marker).pipe(Effect.timeoutOption(timeoutMs), Effect.asVoid),
        };
      }),

    complete: (name, lock) =>
      settle(name, lock, (state, job, now) => {
        job.state = JobState.COMPLETED;
        job.attemptsMade += 1;
        job.finishedAt = now;
        job.result = lock.result;
        job.finishSequence = state.finishSequence++;
        if (lock.note !== undefined) {
          recordAttempt(job, AttemptOutcome.COMPLETED, now, lock.note);
        }
        state.completed.push(job.id);
        emit(state, QueueEventType.COMPLETED, job.id, undefined, now);
        answerWaiters(job);
        settleKey(state, job, now);
        applyRetention(state, 'completed', lock.retention, now);
        const outcome = { state: 'completed', result: lock.result, failedReason: undefined, error: undefined } as const;
        settleParent(state, job, outcome, now);
        return JobState.COMPLETED;
      }),

    retry: (name, lock) =>
      settle(name, lock, (state, job, now) => {
        if (lock.isAttempt) {
          job.attemptsMade += 1;
        }
        recordAttempt(job, lock.isAttempt ? AttemptOutcome.RETRIED : AttemptOutcome.RELEASED, now, lock.note);
        if (lock.reason !== undefined) {
          job.failedReason = lock.reason;
        }
        emit(state, QueueEventType.RETRYING, job.id, lock.reason, now);
        if (lock.delayMs > 0) {
          job.state = JobState.DELAYED;
          job.processAt = now + lock.delayMs;
          insertDelayed(state, job);
        } else {
          job.state = JobState.WAITING;
          insertReady(state, job, now);
        }
        wake(state);
        return job.state;
      }),

    fail: (name, lock) =>
      settle(name, lock, (state, job, now) => {
        recordAttempt(job, AttemptOutcome.FAILED, now, lock.note);
        failJob(state, job, lock.reason, lock.retention, now, lock.error);
        return JobState.FAILED;
      }),

    extendLocks: (name, locks, lockMs) =>
      withQueue(name, (state, now) => {
        const lost: Array<string> = [];
        for (const lock of locks) {
          const job = state.jobs.get(lock.id);
          if (job !== undefined && isLockHeld(job, lock.token, now)) {
            job.lockExpiresAt = now + lockMs;
          } else {
            lost.push(lock.id);
          }
        }
        return lost;
      }),

    updateProgress: (name, lock) =>
      withLock(name, lock, (state, job, now) => {
        job.progress = lock.progress;
        emit(state, QueueEventType.PROGRESS, job.id, lock.progress, now);
      }),

    recoverStalled: (name, { intervalMs, maxStalledCount }) =>
      withQueue(name, (state, now): StalledResult => {
        if (now < state.nextStalledSweepAt) {
          return { requeued: [], failed: [], cancelled: [] };
        }
        state.nextStalledSweepAt = now + intervalMs;
        const requeued: Array<string> = [];
        const failed: Array<string> = [];
        const cancelled: Array<string> = [];
        for (const id of [...state.active]) {
          const job = state.jobs.get(id);
          if (job === undefined || job.lockExpiresAt > now) {
            continue;
          }
          release(state, job, now);
          job.stalledCount += 1;
          emit(state, QueueEventType.STALLED, id, undefined, now);
          if (cancelIfAsked(state, job, now)) {
            cancelled.push(id);
            continue;
          }
          recordAttempt(job, AttemptOutcome.STALLED, now);
          if (job.stalledCount > maxStalledCount) {
            failJob(state, job, stalledReason(maxStalledCount), job.options.removeOnFail, now);
            failed.push(id);
          } else {
            job.state = JobState.WAITING;
            insertReady(state, job, now);
            requeued.push(id);
          }
        }
        wakeIfReady(state);
        wakeFreed(state, now);
        return { requeued, failed, cancelled };
      }),

    getJob: (name, id) => withQueue(name, (state) => Option.map(Option.fromUndefinedOr(state.jobs.get(id)), toRecord)),

    getJobs: (name, jobState, { limit, offset, order = defaultOrder(jobState) }) =>
      withQueue(name, (state) => {
        const jobs = jobsIn(state, jobState);
        const ordered = order === defaultOrder(jobState) ? jobs : jobs.toReversed();
        const start = Math.max(0, Math.floor(offset));
        return ordered.slice(start, start + Math.max(0, Math.floor(limit))).map(toRecord);
      }),

    getCounts: (name) =>
      withQueue(name, (state): JobCounts => ({
        [JobState.WAITING]: state.ready.length + state.lanes.waiting.length,
        [JobState.DELAYED]: state.delayed.length,
        [JobState.ACTIVE]: state.active.size,
        [JobState.COMPLETED]: state.completed.length,
        [JobState.FAILED]: state.failed.length,
        [JobState.WAITING_CHILDREN]: state.waitingChildren.length,
        [JobState.CANCELLED]: state.cancelled.length,
      })),

    pause: (name) =>
      withQueue(name, (state, now) => {
        state.isPaused = true;
        emit(state, QueueEventType.PAUSED, undefined, undefined, now);
      }),

    resume: (name) =>
      withQueue(name, (state, now) => {
        state.isPaused = false;
        emit(state, QueueEventType.RESUMED, undefined, undefined, now);
        Queue.offerUnsafe(state.marker, undefined);
      }),

    isPaused: (name) => withQueue(name, (state) => state.isPaused),

    getDeduplicationJob: (name, id) => withQueue(name, (state, now) => liveKey(state, id, now)?.jobId),

    releaseDeduplication: (name, id) =>
      withQueue(name, (state, now) => {
        const key = liveKey(state, id, now);
        state.keys.delete(id);
        if (key?.next !== undefined) {
          addKept(state, key, key.next, now);
        }
        return key !== undefined;
      }),

    events: (name, options) =>
      options?.after !== undefined && !/^\d+$/.test(options.after)
        ? Stream.fail(new QueueBackendError({ message: `Memory backend: invalid event id ${options.after}` }))
        : Stream.callback<QueueEvent>((output) =>
            Effect.acquireRelease(
              withQueue(name, (state) => {
                const after = options?.after === undefined ? undefined : Number(options.after);
                if (after !== undefined) {
                  for (const event of state.events) {
                    if (Number(event.id) > after) {
                      Queue.offerUnsafe(output, event);
                    }
                  }
                }
                const listener: EventListener = (event) => {
                  Queue.offerUnsafe(output, event);
                };
                state.listeners.add(listener);
                return () => state.listeners.delete(listener);
              }),
              (unsubscribe) => Effect.sync(unsubscribe),
            ),
          ),

    getState: (name, group, keys) =>
      withQueue(name, (state) => {
        const entries = state.state.get(group)?.entries;
        return keys.map((key) => entries?.get(key));
      }),

    getStateGroup: (name, group) => withQueue(name, (state) => new Map(state.state.get(group)?.entries)),

    putState: (name, group, { checks = [], jobs = [], writes }) =>
      withQueue(name, (state, now) => {
        const stored = state.state.get(group);
        const entries = stored?.entries ?? new Map<string, StateEntry>();
        const isCurrent =
          checks.every(({ key, value }) => entries.get(key)?.value === value) &&
          writes.every(
            (write) => write.ifVersion === undefined || (entries.get(write.key)?.version ?? 0) === write.ifVersion,
          );
        if (!isCurrent) {
          return false;
        }
        for (const write of writes) {
          entries.set(write.key, { value: write.value, version: (entries.get(write.key)?.version ?? 0) + 1 });
        }
        if (stored === undefined && entries.size > 0) {
          state.state.set(group, { sequence: state.nextGroupSequence++, entries });
        }
        addJobs(state, jobs, now);
        return true;
      }),

    listState: (name, { after, key, limit, prefix = '' }) =>
      after !== undefined && !/^\d+$/.test(after)
        ? Effect.fail(new QueueBackendError({ message: `Memory backend: invalid state cursor ${after}` }))
        : withQueue(name, (state) => {
            const before = after === undefined ? Infinity : Number(after);
            const found = [...state.state].toReversed().flatMap(([group, { entries, sequence }]) => {
              const entry = entries.get(key);
              return entry === undefined || sequence >= before || !group.startsWith(prefix)
                ? []
                : [{ ...entry, group, cursor: String(sequence) }];
            });
            const groups = found.slice(0, Math.max(1, Math.floor(limit)));
            return { groups, next: groups.length < found.length ? groups.at(-1)?.cursor : undefined };
          }),

    removeState: (name, group, check) =>
      withQueue(name, (state) => {
        if (check === undefined || state.state.get(group)?.entries.get(check.key)?.value === check.value) {
          state.state.delete(group);
        }
      }),

    ...cancelOperations(internals),
    ...searchOperations(internals),
    ...laneOperations(internals),
    ...limitOperations(internals),
    ...copyOperations(internals),
    ...linkOperations(internals),
    ...countOperations(internals),
    ...workerOperations(internals),
    ...overviewOperations(internals),
    ...controlOperations(internals),
    ...flowOperations(internals),
    ...wakeOperations(internals),
    ...scheduleOperations(internals),
    ...resultOperations(internals),

    ...historyOperations(internals),

    obliterate: (name) =>
      withQueue(name, (state, now) => {
        const orphans = [...state.jobs.values()].filter(
          (job) => job.parent !== undefined && job.parent.queue !== name && job.finishedAt === undefined,
        );
        const awaited = [...state.jobs.values()].filter((job) => job.waiters !== undefined);
        const kept = [...state.keys.values()].flatMap((key) => [...(key.nextWaiters ?? [])]);
        state.jobs.clear();
        state.state.clear();
        state.keys.clear();
        state.schedules.clear();
        state.scheduleGroups.clear();
        state.scheduleDue = undefined;
        state.ready = [];
        state.lanes = makeLanes();
        state.delayed = [];
        state.waitingChildren = [];
        state.active.clear();
        state.completed = [];
        state.failed = [];
        state.cancelled = [];
        state.isPaused = false;
        state.awaitedDue = undefined;
        state.limiterCount = 0;
        state.limiterWindowEndsAt = 0;
        state.limits = {};
        state.counts = undefined;
        state.workers.clear();
        state.version = undefined;
        state.rate = NO_RATE_STATE;
        state.nextStalledSweepAt = 0;
        state.events.length = 0;
        for (const job of awaited) {
          answerWaiters(job, { state: 'removed' });
        }
        for (const waiter of kept) {
          waiter({ state: 'removed' });
        }
        for (const job of orphans) {
          settleParent(state, job, REMOVED, now);
        }
      }),
  };
  return backend;
}
