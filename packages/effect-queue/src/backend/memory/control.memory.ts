import { Clock, Effect } from 'effect';
import { indexedValues } from '../../job/job-metadata.util.ts';
import { JobState, QueueEventType } from '../../job/job.type.ts';
import { sumBatches } from '../backend.util.ts';
import type { ControlOperations, EditResult, RemoveResult, RetryResult } from '../contract/control.type.ts';
import { isReporterQueue, isStandInQueue } from '../link.util.ts';
import {
  answerWaiters,
  descendantsOf,
  detach,
  detachAll,
  detachJobs,
  dropKept,
  emit,
  findParent,
  heldKey,
  insertDelayed,
  insertReady,
  insertSorted,
  isFailure,
  isPending,
  isRunning,
  PENDING,
  placeDue,
  release,
  REMOVED,
  setPriority,
  settleKey,
  settleParent,
  waitForChildren,
  wakeIfReady,
} from './internal.memory.ts';
import type { MemoryInternals, MemoryQueue, StoredJob } from './internal.memory.ts';
import { changeInPlace } from './lane-ring.memory.ts';

/** Jobs dealt with before other fibers get a turn. */
const BATCH = 1_000;

/** Where a parent is once it has the results of its children. */
const UNDER_WAY: ReadonlySet<JobState> = new Set([JobState.WAITING, JobState.DELAYED, JobState.ACTIVE]);

type JobPass = {
  /** The jobs to go through. */
  readonly find: (state: MemoryQueue) => ReadonlyArray<StoredJob>;
  /** Whether a job is one to deal with. Asked again when its turn comes. */
  readonly matches: (state: MemoryQueue, job: StoredJob) => boolean;
  /** Moves a job on that is in no list any more. */
  readonly act: (state: MemoryQueue, job: StoredJob, now: number) => void;
  readonly limit?: number | undefined;
  /** Looks for jobs again until there are none, because dealing with one can put another there. */
  readonly isRepeated?: boolean;
};

export function controlOperations({ queueState, withQueue }: MemoryInternals): ControlOperations {
  /** Deals with many jobs, in batches. Returns how many it dealt with. */
  function forEachJob(
    name: string,
    { act, find, isRepeated = false, limit = Infinity, matches }: JobPass,
  ): Effect.Effect<number> {
    return Effect.gen(function* () {
      const state = yield* queueState(name);
      // With what tells whether one has run, or ended, again since.
      const look = () =>
        find(state).map((job) => ({ job, attempts: job.attemptsStarted, finishSequence: job.finishSequence }));
      let jobs = look();
      let at = 0;
      return yield* sumBatches((done) =>
        Effect.gen(function* () {
          if (at > 0) {
            yield* Effect.yieldNow;
          }
          const now = yield* Clock.currentTimeMillis;
          // A job may be gone since it was found, and its id in use again.
          const isDue = (job: StoredJob) => state.jobs.get(job.id) === job && matches(state, job);
          const batch = jobs
            .slice(at, at + BATCH)
            .filter(
              ({ attempts, finishSequence, job }) =>
                job.attemptsStarted === attempts && job.finishSequence === finishSequence && isDue(job),
            )
            .map(({ job }) => job)
            .slice(0, limit - done);
          at += BATCH;
          detachAll(state, new Set(batch.map((job) => job.id)), now);
          let count = 0;
          for (const job of batch) {
            // Dealing with the ones before it may have moved it on.
            if (isDue(job)) {
              act(state, job, now);
              count += 1;
            }
          }
          if (at >= jobs.length && isRepeated) {
            jobs = look();
            at = 0;
          }
          return { count, isLast: at >= jobs.length || done + count >= limit };
        }),
      );
    });
  }

  /** Whether a job was dispatched before now. */
  function makeIsOld({ sequence }: MemoryQueue): (job: StoredJob) => boolean {
    return (job) => Math.abs(job.sequence) <= sequence;
  }

  function edit<A extends EditResult>(
    name: string,
    id: string,
    f: (state: MemoryQueue, job: StoredJob, now: number) => A,
  ): Effect.Effect<A | 'active' | 'not-found'> {
    return withQueue(name, (state, now) => {
      const job = state.jobs.get(id);
      if (job === undefined) {
        return 'not-found';
      }
      return job.state === JobState.ACTIVE ? 'active' : f(state, job, now);
    });
  }

  return {
    promote: (name, id) =>
      withQueue(name, (state, now) => {
        const job = state.jobs.get(id);
        if (job === undefined) {
          return 'not-found';
        }
        if (job.state !== JobState.DELAYED) {
          return 'not-delayed';
        }
        detach(state, job, now);
        promote(state, job, now);
        return 'promoted';
      }),

    changeDelay: (name, id, delayMs) =>
      edit(name, id, (state, job, now) => {
        if (job.finishedAt !== undefined) {
          return 'finished';
        }
        if (job.state === JobState.WAITING_CHILDREN) {
          job.releaseDue = delayMs;
          return 'changed';
        }
        const isInLine = job.state === JobState.WAITING;
        const delay = changeInPlace(state.lanes, job, now, () => {
          detach(state, job, now);
          return placeDue(state, job, delayMs, now);
        });
        if (delay > 0) {
          emit(state, QueueEventType.DELAYED, id, String(delay), now);
        } else if (!isInLine) {
          emit(state, QueueEventType.ADDED, id, undefined, now);
        }
        return 'changed';
      }),

    changePriority: (name, id, priority) =>
      edit(name, id, (state, job, now) => {
        if (job.finishedAt !== undefined) {
          return 'finished';
        }
        if (job.state === JobState.WAITING) {
          changeInPlace(state.lanes, job, now, () => {
            detach(state, job, now);
            setPriority(job, priority);
            insertReady(state, job, now);
          });
          return 'changed';
        }
        detach(state, job, now);
        setPriority(job, priority);
        if (job.state === JobState.DELAYED) {
          insertDelayed(state, job);
        } else {
          insertSorted(state.waitingChildren, job, (a, b) => a.score - b.score);
        }
        return 'changed';
      }),

    updatePayload: (name, id, data, tags) =>
      edit(name, id, (_, job) => {
        job.data = data;
        if (tags !== undefined) {
          job.metadata = tags.metadata;
          job.indexed = indexedValues(tags);
        }
        return 'changed';
      }),

    remove: (name, id, { children = false } = {}) =>
      withQueue(name, (state, now): RemoveResult => {
        const job = state.jobs.get(id);
        if (job === undefined) {
          return 'not-found';
        }
        const jobs = [{ state, job }, ...(children ? descendantsOf(state, job) : [])];
        if (job.state === JobState.ACTIVE || (children && jobs.some((each) => isRunning(each.state, each.job)))) {
          return 'active';
        }
        detachJobs(jobs, now);
        // From the top, so that a parent is not failed by the children that are removed with it.
        for (const each of jobs) {
          remove(each.state, each.job, now);
        }
        return 'removed';
      }),

    retryJob: (name, id) =>
      withQueue(name, (state, now): RetryResult => {
        const job = state.jobs.get(id);
        if (job === undefined) {
          return 'not-found';
        }
        if (job.finishedAt === undefined) {
          return 'unfinished';
        }
        if (job.childCounts.fatal > 0 && !excuseGoneChildren(state, job)) {
          return 'failed-by-child';
        }
        detach(state, job, now);
        retry(state, job, now);
        return 'retried';
      }),

    promoteAll: (name) =>
      forEachJob(name, {
        find: (state) => state.delayed.slice(),
        matches: (_, job) => job.state === JobState.DELAYED,
        act: promote,
      }),

    retryJobs: (name, { limit, state: from }) =>
      Effect.flatMap(
        withQueue(name, (state) => state.finishSequence),
        (end) => {
          // One that fails again meanwhile gets a higher number, so it is not retried twice.
          const matches = (_: MemoryQueue, job: StoredJob) =>
            job.state === from && job.finishSequence < end && job.childCounts.fatal === 0;
          return forEachJob(name, {
            find: (state) => jobsIn(state, from).filter((job) => matches(state, job)),
            matches,
            act: retry,
            limit,
            isRepeated: true, // Retrying a child can make its parent one of them.
          });
        },
      ),

    removeMany: (name, ids) =>
      withQueue(name, (state, now) => {
        const jobs = new Set(
          ids.flatMap((id) => state.jobs.get(id) ?? []).filter((job) => job.state !== JobState.ACTIVE),
        );
        detachAll(state, new Set(Array.from(jobs, (job) => job.id)), now);
        return ids.map((id): RemoveResult => {
          const job = state.jobs.get(id);
          if (job === undefined) {
            return 'not-found';
          }
          if (job.state === JobState.ACTIVE) {
            return 'active';
          }
          // Removing the ones before it may have put it in another list, or added a job with its id.
          detach(state, job, now);
          remove(state, job, now);
          return 'removed';
        });
      }),

    drain: (name, { delayed = false }) =>
      Effect.flatMap(withQueue(name, makeIsOld), (isOld) =>
        forEachJob(name, {
          find: (state) => [...jobsIn(state, JobState.WAITING), ...(delayed ? state.delayed : [])].filter(isOld),
          matches: (_, job) => job.state === JobState.WAITING || (delayed && job.state === JobState.DELAYED),
          act: (state, job, now) => {
            const held = heldKey(state, job);
            if (held !== undefined) {
              dropKept(state, held.key);
            }
            remove(state, job, now);
          },
          isRepeated: true,
        }),
      ),

    clean: (name, { limit, olderThanMs, state: from }) =>
      Effect.flatMap(
        withQueue(name, (state, now) => ({ isOld: makeIsOld(state), before: now - olderThanMs })),
        ({ before, isOld }) => {
          const matches = (_: MemoryQueue, job: StoredJob) =>
            job.state === from && (job.finishedAt ?? job.createdAt) <= before && isOld(job);
          return forEachJob(name, {
            find: (state) => jobsIn(state, from).filter((job) => matches(state, job)),
            matches,
            act: (state, job, now) => {
              if (job.finishedAt === undefined) {
                remove(state, job, now);
              } else {
                state.jobs.delete(job.id);
              }
            },
            limit,
            isRepeated: true,
          });
        },
      ),

    trimEvents: (name, count) =>
      withQueue(name, (state) => state.events.splice(0, Math.max(0, state.events.length - count)).length),
  };
}

function jobsIn(
  state: MemoryQueue,
  from: Parameters<ControlOperations['clean']>[1]['state'],
): ReadonlyArray<StoredJob> {
  switch (from) {
    case JobState.WAITING:
      return [...state.ready, ...state.lanes.waiting];
    case JobState.DELAYED:
      return state.delayed.slice();
    case JobState.WAITING_CHILDREN:
      return state.waitingChildren.slice();
    default:
      return state[from].flatMap((id) => state.jobs.get(id) ?? []);
  }
}

function promote(state: MemoryQueue, job: StoredJob, now: number): void {
  placeDue(state, job, 0, now);
  emit(state, QueueEventType.ADDED, job.id, undefined, now);
}

/** Deletes a job that is in no list any more. */
function remove(state: MemoryQueue, job: StoredJob, now: number): void {
  settleKey(state, job, now, true);
  state.jobs.delete(job.id);
  emit(state, QueueEventType.REMOVED, job.id, undefined, now);
  answerWaiters(job, { state: 'removed' });
  settleParent(state, job, REMOVED, now);
}

/** Puts a finished job that is in no list any more back in line, or to wait for its children again. */
function retry(state: MemoryQueue, job: StoredJob, now: number): void {
  reset(job);
  if (job.childCounts.pending > 0) {
    waitForChildren(state, job, now);
  } else {
    job.state = JobState.WAITING;
    insertReady(state, job, now);
    emit(state, QueueEventType.ADDED, job.id, undefined, now);
    wakeIfReady(state);
  }
  reopenParent(state, job, now);
}

/** Makes a finished job as if it had never run. */
function reset(job: StoredJob): void {
  if (job.state === JobState.CANCELLED) {
    job.failedReason = undefined;
  }
  if (job.attemptsStarted > 0) {
    job.options = { ...job.options, startsBefore: job.attemptsStarted - (job.waits?.length ?? 0) };
  }
  job.attemptsMade = 0;
  job.stalledCount = 0;
  job.finishedAt = undefined;
  job.result = undefined;
  job.error = undefined;
  job.cancelReason = undefined;
}

/**
 * Lets a job run although children have failed it, if none of those is there any more to be retried. Returns false if one is.
 * It finds their failures among the outcomes then, as if they had been added with `ignore`.
 */
function excuseGoneChildren(state: MemoryQueue, job: StoredJob): boolean {
  const failed = job.children.flatMap((child) => (child !== undefined && isFailure(child) ? [child] : []));
  const isThere = ({ id, queue }: { readonly id: string; readonly queue: string }) => {
    const link = state.queues.get(queue)?.jobs.get(id)?.parent;
    return isStandInQueue(queue) || (link?.id === job.id && link.queue === state.name);
  };
  if (failed.some(isThere)) {
    return false;
  }
  for (const child of failed) {
    Object.assign(child, { onFailure: 'ignore' });
  }
  job.childCounts.fatal = 0;
  return true;
}

/** Makes the parent of a finished job that is retried wait for it again. */
function reopenParent(state: MemoryQueue, job: StoredJob, now: number): void {
  const found = findParent(state, job);
  if (found === undefined || isPending(found.child)) {
    return;
  }
  const { child, parent, parentState } = found;
  const isUnderWay = UNDER_WAY.has(parent.state);
  if (child.state === 'completed' && isUnderWay) {
    return;
  }
  const isCause = isFailure(child);
  if (!isCause && job.childPosition < (parent.waits?.at(-1)?.from ?? 0)) {
    // Its outcome was used, before the handler of the parent added the children that it waits for now.
    return;
  }
  parent.childCounts.pending += 1;
  parent.childCounts.failed -= child.state === 'failed' ? 1 : 0;
  parent.childCounts.fatal -= isCause ? 1 : 0;
  Object.assign(child, PENDING);
  const isReopened = isReporterQueue(parentState.name)
    ? parent.state !== JobState.WAITING_CHILDREN
    : isCause && parent.state === JobState.FAILED && parent.childCounts.fatal === 0;
  if (isReopened) {
    release(parentState, parent, now);
    detach(parentState, parent, now);
    reset(parent);
    waitForChildren(parentState, parent, now);
    reopenParent(parentState, parent, now);
  }
}
