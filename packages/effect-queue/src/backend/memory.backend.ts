import { Clock, Effect, Layer, Option, Queue, Stream } from 'effect';
import type { DeduplicationMode, JobCounts, JobRecord, QueueEvent, Retention } from '../job/job.type.ts';
import { JobState, QueueEventType } from '../job/job.type.ts';
import { childFailedReason, flattenFlow, REMOVED_REASON, stalledReason } from './backend.util.ts';
import type { FlowEntry } from './backend.util.ts';
import { LockLostError, QueueBackend, QueueBackendError } from './queue-backend.service.ts';
import type {
  AddFlowResult,
  AddResult,
  ChildRecord,
  ClaimResult,
  Limiter,
  Lock,
  NewDeduplication,
  NewJob,
  QueueBackendShape,
  RemoveResult,
  StalledResult,
  StateEntry,
} from './queue-backend.service.ts';

const PRIORITY_SHIFT = 2 ** 32;
const MAX_EVENTS = 10_000;
const MIN_KEY_SWEEP = 1_000;

type Mutable<T> = { -readonly [K in keyof T]: T[K] };

type StoredJob = Mutable<JobRecord> & {
  score: number;
  lockToken: string | undefined;
  lockExpiresAt: number;
  /** For a job in a flow: its place among its siblings. */
  childPosition: number;
  /** For a parent: the delay that starts once its children have finished. */
  releaseDelayMs: number;
  readonly children: Array<Mutable<ChildRecord>>;
};

/** A deduplication key. */
type StoredKey = {
  jobId: string;
  mode: DeduplicationMode;
  /** Only for `throttle`; `Infinity` otherwise. */
  expiresAt: number;
  /** The dispatch that `keep-last` adds once the job finishes. */
  next: NewJob | undefined;
};

type StoredGroup = {
  /** Increases with every new group, so the map, which keeps insertion order, is sorted by it. */
  readonly sequence: number;
  readonly entries: Map<string, StateEntry>;
};

type EventListener = (event: QueueEvent) => void;

type MemoryQueue = {
  readonly name: string;
  /** Every queue of the backend, for the jobs whose parent or children are on another one. */
  readonly queues: ReadonlyMap<string, MemoryQueue>;
  readonly jobs: Map<string, StoredJob>;
  /** Ready jobs, sorted by score. */
  ready: Array<StoredJob>;
  /** Delayed jobs, sorted by due time, then score. */
  delayed: Array<StoredJob>;
  /** Jobs that wait for their children, sorted by score. */
  waitingChildren: Array<StoredJob>;
  readonly active: Set<string>;
  /** Finished job ids, oldest first. */
  completed: Array<string>;
  failed: Array<string>;
  isPaused: boolean;
  sequence: number;
  /** The due time that the last worker with nothing to claim was told to wait for. */
  awaitedDue: number | undefined;
  limiterWindowEndsAt: number;
  limiterCount: number;
  nextStalledSweepAt: number;
  /** Holds at most one wake-up token, like the Redis marker list. */
  readonly marker: Queue.Queue<void>;
  readonly events: Array<QueueEvent>;
  nextEventId: number;
  readonly listeners: Set<EventListener>;
  readonly keys: Map<string, StoredKey>;
  /** How many keys there may be before the expired ones are looked for. */
  keySweepSize: number;
  readonly state: Map<string, StoredGroup>;
  nextGroupSequence: number;
};

/**
 * Process-local `QueueBackend`. State lives in the layer, and timestamps come from `Clock`. Use it for tests and
 * single-process apps; nothing survives a restart.
 */
export const layer: Layer.Layer<QueueBackend> = Layer.effect(QueueBackend, Effect.sync(makeMemoryBackend));

function makeMemoryBackend(): QueueBackendShape {
  const queues = new Map<string, MemoryQueue>();

  function queueState(name: string): Effect.Effect<MemoryQueue> {
    const existing = queues.get(name);
    if (existing !== undefined) {
      return Effect.succeed(existing);
    }
    return Effect.map(Queue.make<void>({ capacity: 1, strategy: 'dropping' }), (marker) => {
      // Queue.make completes synchronously, so no other fiber can have created the state in between.
      const state: MemoryQueue = queues.get(name) ?? {
        name,
        queues,
        jobs: new Map(),
        ready: [],
        delayed: [],
        waitingChildren: [],
        active: new Set(),
        completed: [],
        failed: [],
        isPaused: false,
        sequence: 0,
        awaitedDue: undefined,
        limiterWindowEndsAt: 0,
        limiterCount: 0,
        nextStalledSweepAt: 0,
        marker,
        events: [],
        nextEventId: 1,
        listeners: new Set(),
        keys: new Map(),
        keySweepSize: MIN_KEY_SWEEP,
        state: new Map(),
        nextGroupSequence: 1,
      };
      queues.set(name, state);
      return state;
    });
  }

  /** Runs `f` with the queue's state and the current time, atomically: nothing else runs in between. */
  function withQueue<A>(name: string, f: (state: MemoryQueue, now: number) => A): Effect.Effect<A> {
    return Effect.zipWith(queueState(name), Clock.currentTimeMillis, f);
  }

  function withLock<A>(
    name: string,
    lock: Lock,
    f: (state: MemoryQueue, job: StoredJob, now: number) => A,
  ): Effect.Effect<A, LockLostError> {
    return Effect.flatMap(
      withQueue(name, (state, now) => [state, now] as const),
      ([state, now]) =>
        Effect.suspend(() => {
          const job = state.jobs.get(lock.id);
          if (job === undefined || !isLockHeld(job, lock.token, now)) {
            return Effect.fail(new LockLostError({ jobId: lock.id }));
          }
          return Effect.succeed(f(state, job, now));
        }),
    );
  }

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
      withQueue(name, (state) => (state.jobs.get(id)?.children ?? []).map((child) => ({ ...child }))),

    claim: (name, { count = 1, limiter, lockMs, token }) =>
      withQueue(name, (state, now): ClaimResult => {
        if (state.isPaused) {
          return { _tag: 'Paused' };
        }
        promoteDue(state, now);
        if (state.ready.length === 0) {
          state.awaitedDue = state.delayed[0]?.processAt;
          return {
            _tag: 'Empty',
            nextDelayedInMs: state.awaitedDue === undefined ? undefined : state.awaitedDue - now,
          };
        }
        let granted = Math.min(Math.max(1, Math.floor(count)), state.ready.length);
        if (limiter !== undefined && limiter.max > 0) {
          granted = takeRateLimitSlots(state, limiter, granted, now);
          if (granted === 0) {
            return { _tag: 'RateLimited', retryInMs: state.limiterWindowEndsAt - now };
          }
        }
        const claimed = state.ready.splice(0, granted).map((job) => {
          job.state = JobState.ACTIVE;
          job.attemptsStarted += 1;
          job.processedAt = now;
          job.lockToken = token;
          job.lockExpiresAt = now + lockMs;
          state.active.add(job.id);
          const held = heldKey(state, job);
          if (held?.key.mode === 'debounce') {
            state.keys.delete(held.id);
          }
          emit(state, QueueEventType.ACTIVE, job.id, undefined, now);
          return toRecord(job);
        });
        // Work is left that no idle worker knows of: a ready job, or a delayed one that none was told to wait for.
        const nextDue = state.delayed[0]?.processAt;
        if (state.ready.length > 0 || (nextDue !== undefined && nextDue !== state.awaitedDue)) {
          wake(state);
        }
        const [first, ...rest] = claimed;
        return first === undefined
          ? { _tag: 'Empty', nextDelayedInMs: undefined }
          : { _tag: 'Claimed', jobs: [first, ...rest] };
      }),

    waiter: (name) =>
      Effect.map(queueState(name), ({ marker }) => {
        return {
          await: (timeoutMs) => Queue.take(marker).pipe(Effect.timeoutOption(timeoutMs), Effect.asVoid),
        };
      }),

    complete: (name, lock) =>
      withLock(name, lock, (state, job, now) => {
        finish(state, job, now);
        job.state = JobState.COMPLETED;
        job.result = lock.result;
        state.completed.push(job.id);
        emit(state, QueueEventType.COMPLETED, job.id, undefined, now);
        settleKey(state, job, now);
        applyRetention(state, 'completed', lock.retention, now);
        settleParent(state, job, { state: 'completed', result: lock.result, failedReason: undefined }, now);
      }),

    retry: (name, lock) =>
      withLock(name, lock, (state, job, now) => {
        state.active.delete(job.id);
        clearLock(job);
        if (lock.isAttempt) {
          job.attemptsMade += 1;
        }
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
          insertReady(state, job);
        }
        wake(state);
      }),

    fail: (name, lock) =>
      withLock(name, lock, (state, job, now) => {
        failJob(state, job, lock.reason, lock.retention, now);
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
          return { requeued: [], failed: [] };
        }
        state.nextStalledSweepAt = now + intervalMs;
        const requeued: Array<string> = [];
        const failed: Array<string> = [];
        for (const id of [...state.active]) {
          const job = state.jobs.get(id);
          if (job === undefined || job.lockExpiresAt > now) {
            continue;
          }
          state.active.delete(id);
          clearLock(job);
          job.stalledCount += 1;
          emit(state, QueueEventType.STALLED, id, undefined, now);
          if (job.stalledCount > maxStalledCount) {
            failJob(state, job, stalledReason(maxStalledCount), job.options.removeOnFail, now);
            failed.push(id);
          } else {
            job.state = JobState.WAITING;
            insertReady(state, job);
            requeued.push(id);
          }
        }
        wakeIfReady(state);
        return { requeued, failed };
      }),

    getJob: (name, id) => withQueue(name, (state) => Option.map(Option.fromUndefinedOr(state.jobs.get(id)), toRecord)),

    getJobs: (name, jobState, { limit, offset }) =>
      withQueue(name, (state) => {
        const jobs = (ids: ReadonlyArray<string>) =>
          ids.flatMap((id) => Option.toArray(Option.fromUndefinedOr(state.jobs.get(id))));
        const ordered: ReadonlyArray<StoredJob> =
          jobState === JobState.WAITING
            ? state.ready
            : jobState === JobState.DELAYED
              ? state.delayed
              : jobState === JobState.WAITING_CHILDREN
                ? state.waitingChildren
                : jobState === JobState.ACTIVE
                  ? jobs([...state.active]).sort(
                      (a, b) => (a.processedAt ?? 0) - (b.processedAt ?? 0) || a.score - b.score,
                    )
                  : jobs((jobState === JobState.COMPLETED ? state.completed : state.failed).toReversed());
        const start = Math.max(0, Math.floor(offset));
        return ordered.slice(start, start + Math.max(0, Math.floor(limit))).map(toRecord);
      }),

    getCounts: (name) =>
      withQueue(name, (state): JobCounts => ({
        [JobState.WAITING]: state.ready.length,
        [JobState.DELAYED]: state.delayed.length,
        [JobState.ACTIVE]: state.active.size,
        [JobState.COMPLETED]: state.completed.length,
        [JobState.FAILED]: state.failed.length,
        [JobState.WAITING_CHILDREN]: state.waitingChildren.length,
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
        if (key?.next !== undefined && !state.jobs.has(key.next.id)) {
          storeJob(state, key.next, now);
          wake(state);
        }
        return key !== undefined;
      }),

    remove: (name, id) =>
      withQueue(name, (state, now): RemoveResult => {
        const job = state.jobs.get(id);
        if (job === undefined) {
          return 'not-found';
        }
        if (job.state === JobState.ACTIVE) {
          return 'active';
        }
        detach(state, job);
        settleKey(state, job, now, true);
        state.jobs.delete(id);
        emit(state, QueueEventType.REMOVED, id, undefined, now);
        settleParent(state, job, REMOVED, now);
        return 'removed';
      }),

    retryJob: (name, id) =>
      withQueue(name, (state, now) => {
        const job = state.jobs.get(id);
        if (job?.state !== JobState.FAILED || job.children.some(isFailure)) {
          return false;
        }
        reopen(state, job);
        if (job.children.some(isPending)) {
          waitForChildren(state, job, now);
        } else {
          job.state = JobState.WAITING;
          insertReady(state, job);
          emit(state, QueueEventType.ADDED, id, undefined, now);
          wakeIfReady(state);
        }
        reopenWithParent(state, job, now);
        return true;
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

    putState: (name, group, { jobs = [], writes }) =>
      withQueue(name, (state, now) => {
        const stored = state.state.get(group);
        const entries = stored?.entries ?? new Map<string, StateEntry>();
        const isCurrent = writes.every(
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

    removeState: (name, group) =>
      withQueue(name, (state) => {
        state.state.delete(group);
      }),

    obliterate: (name) =>
      withQueue(name, (state, now) => {
        const orphans = [...state.jobs.values()].filter(
          (job) => job.parent !== undefined && job.parent.queue !== name && job.finishedAt === undefined,
        );
        state.jobs.clear();
        state.state.clear();
        state.keys.clear();
        state.ready = [];
        state.delayed = [];
        state.waitingChildren = [];
        state.active.clear();
        state.completed = [];
        state.failed = [];
        state.isPaused = false;
        state.awaitedDue = undefined;
        state.limiterCount = 0;
        state.limiterWindowEndsAt = 0;
        state.nextStalledSweepAt = 0;
        state.events.length = 0;
        for (const job of orphans) {
          settleParent(state, job, REMOVED, now);
        }
      }),
  };
  return backend;
}

function addJobs(state: MemoryQueue, newJobs: ReadonlyArray<NewJob>, now: number): ReadonlyArray<AddResult> {
  const results = newJobs.map((newJob): AddResult => {
    if (state.jobs.has(newJob.id)) {
      return { id: newJob.id, isDuplicate: true };
    }
    const { deduplication } = newJob;
    if (deduplication !== undefined) {
      const absorbed = absorb(state, newJob, deduplication, now);
      if (absorbed !== undefined) {
        return absorbed;
      }
      takeKey(state, newJob.id, deduplication, now);
    }
    storeJob(state, newJob, now);
    return { id: newJob.id, isDuplicate: false };
  });
  wakeIfReady(state);
  return results;
}

/** Stores a new job and puts it in line. */
function storeJob(state: MemoryQueue, newJob: NewJob, now: number): void {
  const job = createJob(state, newJob, now);
  state.jobs.set(job.id, job);
  enqueue(state, job, newJob.delayMs, now);
}

/** Puts a job that is new, or done waiting for its children, in line. */
function enqueue(state: MemoryQueue, job: StoredJob, delayMs: number, now: number): void {
  if (delayMs > 0) {
    job.state = JobState.DELAYED;
    job.processAt = now + delayMs;
    insertDelayed(state, job);
    emit(state, QueueEventType.DELAYED, job.id, String(delayMs), now);
    wake(state);
  } else {
    job.state = JobState.WAITING;
    insertReady(state, job);
    emit(state, QueueEventType.ADDED, job.id, undefined, now);
  }
}

function addFlow(
  queues: ReadonlyMap<string, MemoryQueue>,
  entries: ReadonlyArray<FlowEntry>,
  now: number,
): AddFlowResult {
  const existing = entries.find(({ job, queue }) => queues.get(queue)?.jobs.has(job.id) === true);
  if (existing !== undefined) {
    return existing.parent === undefined
      ? { _tag: 'Duplicate' }
      : { _tag: 'Conflict', queue: existing.queue, id: existing.job.id };
  }
  for (const { childCount, job: newJob, parent, queue } of entries) {
    const state = queues.get(queue);
    if (state === undefined) {
      continue;
    }
    const job = createJob(state, newJob, now);
    state.jobs.set(job.id, job);
    if (parent !== undefined) {
      job.parent = { queue: parent.queue, id: parent.id };
      job.childPosition = parent.position;
      queues.get(parent.queue)?.jobs.get(parent.id)?.children.push({
        queue,
        id: job.id,
        onFailure: parent.onFailure,
        state: 'pending',
        result: undefined,
        failedReason: undefined,
      });
    }
    if (childCount > 0) {
      job.releaseDelayMs = newJob.delayMs;
      waitForChildren(state, job, now);
    } else {
      enqueue(state, job, newJob.delayMs, now);
      wakeIfReady(state);
    }
  }
  return { _tag: 'Added' };
}

type ChildOutcome = Pick<ChildRecord, 'state' | 'result' | 'failedReason'>;

const REMOVED: ChildOutcome = { state: 'failed', result: undefined, failedReason: REMOVED_REASON };

function isPending(child: ChildRecord): boolean {
  return child.state === 'pending';
}

/** Whether the child's failure fails its parent. */
function isFailure(child: ChildRecord): boolean {
  return child.state === 'failed' && child.onFailure === 'fail';
}

/** The parent of a job in a flow, with what it has recorded of the job, unless the parent is gone. */
function findParent(state: MemoryQueue, job: StoredJob) {
  const parentState = job.parent === undefined ? undefined : state.queues.get(job.parent.queue);
  const parent = job.parent === undefined ? undefined : parentState?.jobs.get(job.parent.id);
  const child = parent?.children[job.childPosition];
  return parentState === undefined || parent === undefined || child?.id !== job.id || child.queue !== state.name
    ? undefined
    : { parentState, parent, child };
}

/** Records how a child ended with its parent, and fails the parent or puts it in line if that decides it. */
function settleParent(state: MemoryQueue, job: StoredJob, outcome: ChildOutcome, now: number): void {
  const found = findParent(state, job);
  if (found === undefined || !isPending(found.child)) {
    return;
  }
  const { child, parent, parentState } = found;
  Object.assign(child, outcome);
  if (parent.state !== JobState.WAITING_CHILDREN) {
    return;
  }
  if (isFailure(child)) {
    detach(parentState, parent);
    parent.finishedAt = now;
    markFailed(
      parentState,
      parent,
      childFailedReason(child.queue, child.id, child.failedReason ?? ''),
      parent.options.removeOnFail,
      now,
    );
  } else if (!parent.children.some(isPending)) {
    detach(parentState, parent);
    // Set without a delay as well: it is due from now, not from when it was dispatched.
    parent.processAt = now + parent.releaseDelayMs;
    enqueue(parentState, parent, parent.releaseDelayMs, now);
    wakeIfReady(parentState);
  }
}

/** Takes a job out of the failed ones, as if it had never run. */
function reopen(state: MemoryQueue, job: StoredJob): void {
  detach(state, job);
  job.attemptsMade = 0;
  job.stalledCount = 0;
  job.finishedAt = undefined;
}

/** Makes the parent of a failed job that is retried wait for it again. */
function reopenWithParent(state: MemoryQueue, job: StoredJob, now: number): void {
  const found = findParent(state, job);
  if (found?.child.state !== 'failed') {
    return;
  }
  const { child, parent, parentState } = found;
  const isCause = isFailure(child);
  child.state = 'pending';
  child.failedReason = undefined;
  if (isCause && parent.state === JobState.FAILED && !parent.children.some(isFailure)) {
    reopen(parentState, parent);
    waitForChildren(parentState, parent, now);
    reopenWithParent(parentState, parent, now);
  }
}

function waitForChildren(state: MemoryQueue, job: StoredJob, now: number): void {
  job.state = JobState.WAITING_CHILDREN;
  insertSorted(state.waitingChildren, job, (a, b) => a.score - b.score);
  emit(state, QueueEventType.WAITING_CHILDREN, job.id, undefined, now);
}

function takeKey(state: MemoryQueue, jobId: string, { id, mode, ttlMs = 0 }: NewDeduplication, now: number): void {
  if (state.keys.size >= state.keySweepSize) {
    for (const [other, key] of state.keys) {
      if (key.expiresAt <= now) {
        state.keys.delete(other);
      }
    }
    state.keySweepSize = Math.max(MIN_KEY_SWEEP, state.keys.size * 2);
  }
  state.keys.set(id, { jobId, mode, expiresAt: mode === 'throttle' ? now + ttlMs : Infinity, next: undefined });
}

/** The key, if a job holds it. Drops it if it expired. */
function liveKey(state: MemoryQueue, id: string, now: number): StoredKey | undefined {
  const key = state.keys.get(id);
  if (key !== undefined && key.expiresAt <= now) {
    state.keys.delete(id);
    return undefined;
  }
  return key;
}

/** The key this job was dispatched with, if it still holds it. */
function heldKey(state: MemoryQueue, job: StoredJob): { readonly id: string; readonly key: StoredKey } | undefined {
  const id = job.deduplicationId;
  const key = id === undefined ? undefined : state.keys.get(id);
  return id === undefined || key?.jobId !== job.id ? undefined : { id, key };
}

/** What a dispatch comes to when another job holds its key, or undefined when it may take the key. */
function absorb(
  state: MemoryQueue,
  newJob: NewJob,
  { id, isExtended, mode, ttlMs = 0 }: NewDeduplication,
  now: number,
): AddResult | undefined {
  const key = liveKey(state, id, now);
  if (key === undefined) {
    return undefined;
  }
  const duplicateOf = (jobId: string): AddResult => {
    emit(state, QueueEventType.DEDUPLICATED, jobId, id, now);
    return { id: jobId, isDuplicate: true };
  };
  if (mode === 'until-finished' || mode === 'throttle') {
    if (isExtended === true && key.mode === 'throttle') {
      key.expiresAt = now + ttlMs;
    }
    return duplicateOf(key.jobId);
  }
  // A throttle key outlives its job, whose id may belong to another job by now.
  const named = state.jobs.get(key.jobId);
  const holder = named?.deduplicationId === id ? named : undefined;
  if (holder?.attemptsStarted === 0) {
    replaceJob(state, holder, newJob, now);
    return duplicateOf(holder.id);
  }
  const isUnfinished = holder !== undefined && holder.finishedAt === undefined;
  const kept = key.next;
  // A dispatch kept for later has not started either, so `debounce` replaces it like `keep-last` does.
  if ((mode === 'debounce' && kept === undefined) || !isUnfinished) {
    return undefined;
  }
  key.mode = 'keep-last';
  key.expiresAt = Infinity;
  key.next = { ...newJob, id: kept?.id ?? newJob.id };
  return kept === undefined ? { id: newJob.id, isDuplicate: false } : duplicateOf(kept.id);
}

/** Puts a dispatch in the place of a job that has not started. Its id, age and place in line stay. */
function replaceJob(state: MemoryQueue, job: StoredJob, newJob: NewJob, now: number): void {
  detach(state, job);
  job.data = newJob.data;
  job.options = newJob.options;
  job.score = newJob.priority * PRIORITY_SHIFT + (job.score % PRIORITY_SHIFT);
  job.priority = newJob.priority;
  job.traceContext = newJob.traceContext;
  if (newJob.delayMs > 0) {
    job.state = JobState.DELAYED;
    job.processAt = now + newJob.delayMs;
    insertDelayed(state, job);
  } else {
    job.state = JobState.WAITING;
    job.processAt = undefined;
    insertReady(state, job);
  }
  wake(state);
}

/**
 * Frees the key of a job that finished or was removed, and adds the dispatch that `keep-last` set aside, which takes
 * the key over. A throttle key outlives a job that finished.
 */
function settleKey(state: MemoryQueue, job: StoredJob, now: number, isRemoved = false): void {
  const held = heldKey(state, job);
  if (held === undefined || (held.key.mode === 'throttle' && !isRemoved)) {
    return;
  }
  state.keys.delete(held.id);
  const { next } = held.key;
  if (next !== undefined && !state.jobs.has(next.id)) {
    storeJob(state, next, now);
    takeKey(state, next.id, { id: held.id, mode: 'keep-last' }, now);
    wake(state);
  }
}

function createJob(state: MemoryQueue, newJob: NewJob, now: number): StoredJob {
  const sequence = state.sequence++;
  return {
    id: newJob.id,
    data: newJob.data,
    state: JobState.WAITING,
    priority: newJob.priority,
    options: newJob.options,
    attemptsMade: 0,
    attemptsStarted: 0,
    stalledCount: 0,
    createdAt: now,
    processAt: undefined,
    processedAt: undefined,
    finishedAt: undefined,
    result: undefined,
    failedReason: undefined,
    progress: undefined,
    traceContext: newJob.traceContext,
    deduplicationId: newJob.deduplication?.id,
    parent: undefined,
    score: newJob.priority * PRIORITY_SHIFT + sequence,
    lockToken: undefined,
    lockExpiresAt: 0,
    childPosition: 0,
    releaseDelayMs: 0,
    children: [],
  };
}

function toRecord(job: StoredJob): JobRecord {
  const {
    childPosition: _childPosition,
    children: _children,
    lockExpiresAt: _lockExpiresAt,
    lockToken: _lockToken,
    releaseDelayMs: _releaseDelayMs,
    score: _score,
    ...record
  } = job;
  return { ...record };
}

function isLockHeld(job: StoredJob, token: string, now: number): boolean {
  return job.state === JobState.ACTIVE && job.lockToken === token && job.lockExpiresAt > now;
}

function clearLock(job: StoredJob): void {
  job.lockToken = undefined;
  job.lockExpiresAt = 0;
}

function finish(state: MemoryQueue, job: StoredJob, now: number): void {
  state.active.delete(job.id);
  clearLock(job);
  job.attemptsMade += 1;
  job.finishedAt = now;
}

function failJob(state: MemoryQueue, job: StoredJob, reason: string, retention: Retention, now: number): void {
  finish(state, job, now);
  markFailed(state, job, reason, retention, now);
}

/** Makes a job that is in no list a failed one. */
function markFailed(state: MemoryQueue, job: StoredJob, reason: string, retention: Retention, now: number): void {
  job.state = JobState.FAILED;
  job.failedReason = reason;
  state.failed.push(job.id);
  emit(state, QueueEventType.FAILED, job.id, reason, now);
  settleKey(state, job, now);
  // Before the parent: `removeOnFail: true` removes the newest failed job, which the parent may be next.
  applyRetention(state, 'failed', retention, now);
  settleParent(state, job, { state: 'failed', result: undefined, failedReason: reason }, now);
}

/** Inserts `job` after every job that does not sort after it. */
function insertSorted(jobs: Array<StoredJob>, job: StoredJob, compare: (a: StoredJob, b: StoredJob) => number): void {
  let low = 0;
  let high = jobs.length;
  while (low < high) {
    const middle = (low + high) >>> 1;
    const other = jobs[middle];
    if (other !== undefined && compare(other, job) <= 0) {
      low = middle + 1;
    } else {
      high = middle;
    }
  }
  jobs.splice(low, 0, job);
}

function insertReady(state: MemoryQueue, job: StoredJob): void {
  insertSorted(state.ready, job, (a, b) => a.score - b.score);
}

function insertDelayed(state: MemoryQueue, job: StoredJob): void {
  // Due time first; the score breaks ties, so jobs due together are listed in the order they will be claimed.
  insertSorted(state.delayed, job, (a, b) => (a.processAt ?? 0) - (b.processAt ?? 0) || a.score - b.score);
}

function promoteDue(state: MemoryQueue, now: number): void {
  while (state.delayed[0] !== undefined && (state.delayed[0].processAt ?? 0) <= now) {
    const job = state.delayed.shift();
    if (job !== undefined) {
      job.state = JobState.WAITING;
      insertReady(state, job);
    }
  }
}

/** Takes up to `wanted` claims from the limiter's window. Returns how many it got: 0 when the window is used up. */
function takeRateLimitSlots(state: MemoryQueue, limiter: Limiter, wanted: number, now: number): number {
  if (now >= state.limiterWindowEndsAt) {
    state.limiterWindowEndsAt = now + limiter.durationMs;
    state.limiterCount = 0;
  }
  const granted = Math.max(0, Math.min(wanted, limiter.max - state.limiterCount));
  state.limiterCount += granted;
  return granted;
}

function wakeIfReady(state: MemoryQueue): void {
  if (state.ready.length > 0) {
    wake(state);
  }
}

function wake(state: MemoryQueue): void {
  if (!state.isPaused) {
    Queue.offerUnsafe(state.marker, undefined);
  }
}

/** Removes a job from whichever collection holds it. */
function detach(state: MemoryQueue, job: StoredJob): void {
  state.ready = state.ready.filter((stored) => stored !== job);
  state.delayed = state.delayed.filter((stored) => stored !== job);
  state.waitingChildren = state.waitingChildren.filter((stored) => stored !== job);
  state.active.delete(job.id);
  state.completed = state.completed.filter((id) => id !== job.id);
  state.failed = state.failed.filter((id) => id !== job.id);
}

function applyRetention(state: MemoryQueue, list: 'completed' | 'failed', retention: Retention, now: number): void {
  if (retention === false) {
    return;
  }
  const ids = state[list];
  const removed = new Set<string>();
  if (retention === true) {
    const last = ids.at(-1);
    if (last !== undefined) {
      removed.add(last);
    }
  } else {
    if (retention.age !== undefined) {
      const cutoff = now - retention.age;
      for (const id of ids) {
        const finishedAt = state.jobs.get(id)?.finishedAt ?? 0;
        if (finishedAt >= cutoff) {
          break;
        }
        removed.add(id);
      }
    }
    if (retention.count !== undefined) {
      const keep = Math.max(0, Math.floor(retention.count));
      for (const id of ids.slice(0, Math.max(0, ids.length - keep))) {
        removed.add(id);
      }
    }
  }
  if (removed.size > 0) {
    state[list] = ids.filter((id) => !removed.has(id));
    for (const id of removed) {
      state.jobs.delete(id);
    }
  }
}

function emit(
  state: MemoryQueue,
  type: QueueEventType,
  jobId: string | undefined,
  detail: string | undefined,
  now: number,
): void {
  const event: QueueEvent = { id: String(state.nextEventId++), type, jobId, detail, timestamp: now };
  state.events.push(event);
  if (state.events.length > MAX_EVENTS) {
    state.events.shift();
  }
  for (const listener of state.listeners) {
    listener(event);
  }
}
