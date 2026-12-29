import { Effect } from 'effect';
import { AttemptOutcome } from '../../job/job-history.type.ts';
import { QueueEventType } from '../../job/job.type.ts';
import type { JobState } from '../../job/job.type.ts';
import { flattenChildren, flattenFlow, LATE_REASON } from '../backend.util.ts';
import type { FlowEntry } from '../backend.util.ts';
import type { AddFlowsResult, FlowOperations, SuspendResult } from '../contract/flow.type.ts';
import type { AttemptNote } from '../contract/history.type.ts';
import { QueueBackendError } from '../queue-backend.service.ts';
import {
  answerWaiters,
  cancelIfAsked,
  descendantsOf,
  detachJobs,
  emit,
  failByChild,
  forgetChild,
  isFailure,
  isPending,
  isRunning,
  recordAttempt,
  release,
  settleKey,
  stopWaiting,
  storeEntries,
  toRecord,
  waitForChildren,
  wakeFreed,
} from './internal.memory.ts';
import type { MemoryInternals, MemoryQueue, StoredJob } from './internal.memory.ts';

export function flowOperations({ queueState, queues, withLock, withQueue }: MemoryInternals): FlowOperations {
  /** Makes the state of every queue that the jobs are on, so that adding them takes no step in between. */
  const openQueues = (entries: ReadonlyArray<FlowEntry>) =>
    Effect.forEach(new Set(entries.map((entry) => entry.queue)), queueState, { discard: true });

  const findExisting = (entries: ReadonlyArray<FlowEntry>) =>
    entries.find(({ job, queue }) => queues.get(queue)?.jobs.has(job.id) === true);

  /** Ends the claim of a job, whose children were added if there were any. */
  const suspend = (state: MemoryQueue, job: StoredJob, now: number, note: AttemptNote | undefined): JobState => {
    release(state, job, now);
    if (!cancelIfAsked(state, job, now, note)) {
      if (note !== undefined) {
        recordAttempt(job, AttemptOutcome.SUSPENDED, now, note);
      }
      const cause = job.childCounts.fatal > 0 ? job.children.find((child) => child && isFailure(child)) : undefined;
      job.releaseDue = 0;
      if (cause !== undefined) {
        failByChild(state, job, cause, now);
      } else if (job.childCounts.pending > 0) {
        waitForChildren(state, job, now);
      } else {
        stopWaiting(state, job, now);
      }
    }
    wakeFreed(state, now);
    return job.state;
  };

  return {
    addFlows: (flows, { notAfter = Infinity } = {}) => {
      const entries = flows.map(flattenFlow);
      const add = (now: number): Effect.Effect<AddFlowsResult, QueueBackendError> => {
        if (now > notAfter) {
          return Effect.fail(new QueueBackendError({ message: `Memory backend: ${LATE_REASON}` }));
        }
        const existing = entries.map(findExisting);
        const conflict = existing.find((entry) => entry?.parent !== undefined);
        if (conflict !== undefined) {
          return Effect.succeed({ _tag: 'Conflict', queue: conflict.queue, id: conflict.job.id });
        }
        entries.forEach((flow, i) => {
          if (existing[i] === undefined) {
            storeEntries(queues, flow, now);
          }
        });
        return Effect.succeed({ _tag: 'Added', isDuplicate: existing.map((entry) => entry !== undefined) });
      };
      return Effect.andThen(
        Effect.forEach(entries, openQueues, { discard: true }),
        Effect.flatten(withQueue(flows[0]?.queue ?? '', (_, now) => add(now))),
      );
    },

    suspend: (name, { children, id, key, note, token }) =>
      Effect.andThen(
        openQueues(flattenChildren({ queue: name, id }, children, 0)),
        withLock(name, { id, token }, (state, job, now): SuspendResult => {
          const waits = job.waits ?? [];
          if (
            !waits.some((wait) => wait.key === key) &&
            job.cancelReason === undefined &&
            job.childCounts.fatal === 0
          ) {
            const from = job.children.length;
            const entries = flattenChildren({ queue: name, id }, children, from);
            const existing = findExisting(entries);
            if (existing !== undefined) {
              return { _tag: 'Conflict', queue: existing.queue, id: existing.job.id };
            }
            job.waits = [...waits, { key, from, count: children.length }];
            storeEntries(queues, entries, now);
          }
          return { _tag: 'Settled', state: suspend(state, job, now, note) };
        }),
      ),

    getChildPage: (name, id, { from, limit, withJobs = false }) =>
      withQueue(name, (state) => {
        const job = state.jobs.get(id);
        const children = job?.children ?? [];
        const { failed, forgotten, pending } = job?.childCounts ?? { failed: 0, forgotten: 0, pending: 0 };
        const next = from + limit;
        return {
          children: children.slice(from, next).flatMap((record, i) => {
            const child = withJobs && record ? queues.get(record.queue)?.jobs.get(record.id) : undefined;
            return record === undefined
              ? []
              : [{ position: from + i, record: { ...record }, job: child && toRecord(child) }];
          }),
          next: next < children.length ? next : undefined,
          counts: { pending, failed, completed: children.length - forgotten - pending - failed },
        };
      }),

    detachChild: (name, id) =>
      withQueue(name, (state, now) => {
        const job = state.jobs.get(id);
        if (job?.parent === undefined) {
          return job === undefined ? 'not-found' : 'no-parent';
        }
        forgetChild(state, job, now);
        return 'detached';
      }),

    removePendingChildren: (name, id) =>
      withQueue(name, (parentState, now) => {
        const parent = parentState.jobs.get(id);
        const trees = (parent === undefined ? [] : childrenOf(parentState, parent))
          .map((child) => [child, ...descendantsOf(child.state, child.job)])
          .filter((jobs) => !jobs.some(({ job, state }) => isRunning(state, job)));
        detachJobs(trees.flat(), now);
        for (const jobs of trees) {
          // From the top, so that nothing is settled for the jobs that go away with it.
          jobs.slice(0, 1).forEach(({ job, state }) => forgetChild(state, job, now));
          for (const each of jobs) {
            settleKey(each.state, each.job, now, true);
            answerWaiters(each.job, { state: 'removed' });
            each.state.jobs.delete(each.job.id);
            emit(each.state, QueueEventType.REMOVED, each.job.id, undefined, now);
          }
        }
        return trees.length;
      }),
  };
}

/** The jobs of a parent's pending children. */
function childrenOf(state: MemoryQueue, parent: StoredJob) {
  return parent.children.flatMap((record) => {
    const childState = record && isPending(record) ? state.queues.get(record.queue) : undefined;
    const job = record && childState?.jobs.get(record.id);
    return childState === undefined || job?.parent?.id !== parent.id || job.parent.queue !== state.name
      ? []
      : [{ state: childState, job }];
  });
}
