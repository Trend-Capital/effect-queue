import { Clock, Context, Effect, Queue } from 'effect';
import { AttemptOutcome, MAX_ATTEMPTS_KEPT } from '../../job/job-history.type.ts';
import type { JobAttempt, JobLogLine } from '../../job/job-history.type.ts';
import { indexedValues } from '../../job/job-metadata.util.ts';
import type { DeduplicationMode, JobMetadata, JobRecord, QueueEvent, Retention } from '../../job/job.type.ts';
import { JobState, QueueEventType } from '../../job/job.type.ts';
import { cancelledReason, childFailedReason, delayFrom, dueCode, REMOVED_REASON } from '../backend.util.ts';
import type { FlowEntry } from '../backend.util.ts';
import type { AttemptNote } from '../contract/history.type.ts';
import type { StoredLimits } from '../contract/limits.type.ts';
import type { JobEnd } from '../contract/results.type.ts';
import type { ScheduleRecord } from '../contract/schedule.type.ts';
import { isEnd } from '../counts.util.ts';
import type { RateState } from '../limits.util.ts';
import { isStandInQueue } from '../link.util.ts';
import { LockLostError } from '../queue-backend.service.ts';
import type {
  AddFlowResult,
  AddResult,
  ChildRecord,
  Limiter,
  Lock,
  NewDeduplication,
  NewJob,
  StateEntry,
} from '../queue-backend.service.ts';
import { countEnded } from './counts.memory.ts';
import type { MemoryCounts } from './counts.memory.ts';
import { changeInPlace, enterLane, leaveActive, leaveLanes, makeLanes, placeLane } from './lane-ring.memory.ts';
import type { MemoryLanes } from './lane-ring.memory.ts';
import type { StoredWorker } from './workers.memory.ts';

const PRIORITY_SHIFT = 2 ** 32;
const MAX_EVENTS = 10_000;
const MIN_KEY_SWEEP = 1_000;
export const NO_RATE_STATE: RateState = { stoppedUntil: 0, startedAt: 0, count: 0 };

export type Mutable<T> = { -readonly [K in keyof T]: T[K] };

export type StoredJob = Mutable<JobRecord> & {
  score: number;
  lockToken: string | undefined;
  lockExpiresAt: number;
  /** Set once an active job is to be cancelled: the reason, or an empty string. */
  cancelReason: string | undefined;
  /** For a job in a flow: its place among its siblings. */
  childPosition: number;
  /** For a parent: the delay that starts once its children have finished, as a `dueCode`. */
  releaseDue: number;
  /** Its place among the jobs that were added, from 1 on. Below zero for a last-in, first-out job. */
  readonly sequence: number;
  /** What `search` finds it by. */
  indexed: JobMetadata;
  /** Its place among the jobs that finished. */
  finishSequence: number;
  /** The runs that were recorded, oldest first. */
  attempts: ReadonlyArray<JobAttempt>;
  log: { readonly lines: ReadonlyArray<JobLogLine>; readonly dropped: number } | undefined;
  /** By position. Undefined for one that the job has forgotten. */
  readonly children: Array<Mutable<ChildRecord> | undefined>;
  readonly childCounts: Mutable<StoredChildCounts>;
  /** Those who wait for its end. */
  waiters: Set<ResultWaiter> | undefined;
};

/** Kept, so that the end of a child does not have to look at its siblings. */
type StoredChildCounts = {
  readonly pending: number;
  /** Whatever their failure means for the parent. */
  readonly failed: number;
  /** Those whose failure fails the parent. */
  readonly fatal: number;
  readonly forgotten: number;
};

export type ResultWaiter = (end: JobEnd) => void;

/** A deduplication key. */
export type StoredKey = {
  jobId: string;
  mode: DeduplicationMode;
  /** Only for `throttle`; `Infinity` otherwise. */
  expiresAt: number;
  /** The dispatch that `keep-last` adds once the job finishes. */
  next: NewJob | undefined;
  /** Those who wait for the end of the job that `next` will be. */
  nextWaiters: Set<ResultWaiter> | undefined;
};

export type StoredGroup = {
  /** Increases with every new group, so the map, which keeps insertion order, is sorted by it. */
  readonly sequence: number;
  readonly entries: Map<string, StateEntry>;
};

export type EventListener = (event: QueueEvent) => void;

export type MemoryQueue = {
  readonly name: string;
  /** Every queue of the backend, for the jobs whose parent or children are on another one. */
  readonly queues: ReadonlyMap<string, MemoryQueue>;
  readonly jobs: Map<string, StoredJob>;
  /** Ready jobs without a lane, sorted by score. */
  ready: Array<StoredJob>;
  /** The other ready jobs. */
  lanes: MemoryLanes;
  /** Delayed jobs, sorted by due time, then score. */
  delayed: Array<StoredJob>;
  /** Jobs that wait for their children, sorted by score. */
  waitingChildren: Array<StoredJob>;
  readonly active: Set<string>;
  /** Finished job ids, oldest first. */
  completed: Array<string>;
  failed: Array<string>;
  cancelled: Array<string>;
  isPaused: boolean;
  sequence: number;
  finishSequence: number;
  /** The due time that the last worker with nothing to claim was told to wait for. */
  awaitedDue: number | undefined;
  limiterWindowEndsAt: number;
  limiterCount: number;
  limits: StoredLimits;
  rate: RateState;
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
  readonly schedules: Map<string, ScheduleRecord>;
  /** The declared groups of schedules, with the version that wrote them last. */
  readonly scheduleGroups: Map<string, number | undefined>;
  scheduleRevision: number;
  /** When the first schedule is due, so that a claim need not look for it. */
  scheduleDue: number | undefined;
  /** The jobs that ended, by the minute, if the queue counts them. */
  counts: MemoryCounts | undefined;
  readonly workers: Map<string, StoredWorker>;
  /** Of the worker that started last. */
  version: string | undefined;
};

/** Is given every queue of a backend when it is made, for `TestQueue` to see what goes on. Read as the backend is built. */
export const MemoryQueueObserver = Context.Reference<((queue: MemoryQueue) => void) | undefined>(
  'effect-queue/MemoryBackend/MemoryQueueObserver',
  { defaultValue: () => undefined },
);

export type MemoryInternals = ReturnType<typeof makeMemoryInternals>;

/** What the backend and its slices build their transitions from. The steps they share are the functions below. */
export function makeMemoryInternals(observe?: (queue: MemoryQueue) => void) {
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
        lanes: makeLanes(),
        delayed: [],
        waitingChildren: [],
        active: new Set(),
        completed: [],
        failed: [],
        cancelled: [],
        isPaused: false,
        sequence: 0,
        finishSequence: 0,
        awaitedDue: undefined,
        limiterWindowEndsAt: 0,
        limiterCount: 0,
        limits: {},
        rate: NO_RATE_STATE,
        nextStalledSweepAt: 0,
        marker,
        events: [],
        nextEventId: 1,
        listeners: new Set(),
        keys: new Map(),
        keySweepSize: MIN_KEY_SWEEP,
        state: new Map(),
        nextGroupSequence: 1,
        schedules: new Map(),
        scheduleGroups: new Map(),
        scheduleRevision: 0,
        scheduleDue: undefined,
        counts: undefined,
        workers: new Map(),
        version: undefined,
      };
      if (!queues.has(name)) {
        queues.set(name, state);
        observe?.(state);
      }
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

  /**
   * Ends a job's claim: `f` moves the job on and returns the state it is in then, unless it is to be cancelled. The job
   * is no longer active or locked when `f` runs. `rateLimitMs` stops the queue's claims, and `laneLimitMs` those of the
   * job's lane, whatever becomes of the job.
   */
  function settle(
    name: string,
    lock: Lock & {
      readonly note?: AttemptNote | undefined;
      readonly rateLimitMs?: number | undefined;
      readonly laneLimitMs?: number | undefined;
    },
    f: (state: MemoryQueue, job: StoredJob, now: number) => JobState,
  ): Effect.Effect<JobState, LockLostError> {
    return withLock(name, lock, (state, job, now) => {
      const lane = job.options.lane === undefined ? undefined : state.lanes.byName.get(job.options.lane);
      if (lane !== undefined) {
        lane.rate = stoppedFor(lane.rate, lock.laneLimitMs ?? 0, now);
        placeLane(state.lanes, lane, now);
      }
      release(state, job, now);
      stopClaims(state, lock.rateLimitMs ?? 0, now);
      const settled = cancelIfAsked(state, job, now, lock.note) ? JobState.CANCELLED : f(state, job, now);
      wakeFreed(state, now);
      return settled;
    });
  }

  return { queueState, withQueue, withLock, settle, queues };
}

export function addJobs(state: MemoryQueue, newJobs: ReadonlyArray<NewJob>, now: number): ReadonlyArray<AddResult> {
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
export function storeJob(state: MemoryQueue, newJob: NewJob, now: number): void {
  const job = createJob(state, newJob, now);
  state.jobs.set(job.id, job);
  enqueue(state, job, dueCode(newJob), now);
}

/** Puts a job that is new, or done waiting for its children, in line. `due` is a `dueCode`. */
export function enqueue(state: MemoryQueue, job: StoredJob, due: number, now: number): void {
  const delayMs = delayFrom(due, now);
  if (delayMs > 0) {
    job.state = JobState.DELAYED;
    job.processAt = now + delayMs;
    insertDelayed(state, job);
    emit(state, QueueEventType.DELAYED, job.id, String(delayMs), now);
    wake(state);
  } else {
    job.state = JobState.WAITING;
    insertReady(state, job, now);
    emit(state, QueueEventType.ADDED, job.id, undefined, now);
  }
}

export function addFlow(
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
  storeEntries(queues, entries, now);
  return { _tag: 'Added' };
}

/** Stores the jobs of flows, whose ids are free, each after its parent. */
export function storeEntries(
  queues: ReadonlyMap<string, MemoryQueue>,
  entries: ReadonlyArray<FlowEntry>,
  now: number,
): void {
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
      const above = queues.get(parent.queue)?.jobs.get(parent.id);
      if (above !== undefined) {
        above.children.push({ queue, id: job.id, onFailure: parent.onFailure, ...PENDING });
        above.childCounts.pending += 1;
      }
    }
    if (childCount > 0) {
      job.releaseDue = dueCode(newJob);
      waitForChildren(state, job, now);
    } else {
      enqueue(state, job, dueCode(newJob), now);
      wakeIfReady(state);
    }
  }
}

export type ChildOutcome = Pick<ChildRecord, 'state' | 'result' | 'failedReason' | 'error'>;

export const PENDING: ChildOutcome = {
  state: 'pending',
  result: undefined,
  failedReason: undefined,
  error: undefined,
};

export const REMOVED: ChildOutcome = {
  state: 'failed',
  result: undefined,
  failedReason: REMOVED_REASON,
  error: undefined,
};

/** Whether a job is a stand-in whose child may be in the other store by now. */
export function isCarriedOver(state: MemoryQueue, job: StoredJob): boolean {
  return isStandInQueue(state.name) && job.attemptsStarted > 0 && job.finishedAt === undefined;
}

/** Whether a job is left alone by those who remove its flow. */
export function isRunning(state: MemoryQueue, job: StoredJob): boolean {
  return job.state === JobState.ACTIVE || isCarriedOver(state, job);
}

export function isPending(child: ChildRecord): boolean {
  return child.state === 'pending';
}

/** Whether the child's failure fails its parent. */
export function isFailure(child: ChildRecord): boolean {
  return child.state === 'failed' && child.onFailure === 'fail';
}

/** The parent of a job in a flow, with what it has recorded of the job, unless the parent is gone. */
export function findParent(state: MemoryQueue, job: StoredJob) {
  const parentState = job.parent === undefined ? undefined : state.queues.get(job.parent.queue);
  const parent = job.parent === undefined ? undefined : parentState?.jobs.get(job.parent.id);
  const child = parent?.children[job.childPosition];
  return parentState === undefined || parent === undefined || child?.id !== job.id || child.queue !== state.name
    ? undefined
    : { parentState, parent, child };
}

/** Records how a child ended with its parent, and fails the parent or puts it in line if that decides it. */
export function settleParent(state: MemoryQueue, job: StoredJob, outcome: ChildOutcome, now: number): void {
  const found = findParent(state, job);
  if (found === undefined || !isPending(found.child)) {
    return;
  }
  const { child, parent, parentState } = found;
  if (outcome.state === 'failed' && child.onFailure === 'remove') {
    forgetChild(state, job, now);
    return;
  }
  Object.assign(child, outcome);
  parent.childCounts.pending -= 1;
  parent.childCounts.failed += child.state === 'failed' ? 1 : 0;
  parent.childCounts.fatal += isFailure(child) ? 1 : 0;
  if (parent.state !== JobState.WAITING_CHILDREN) {
    return;
  }
  if (isFailure(child)) {
    detach(parentState, parent, now);
    failByChild(parentState, parent, child, now);
  } else if (parent.childCounts.pending === 0 || (child.state === 'failed' && child.onFailure === 'continue')) {
    detach(parentState, parent, now);
    stopWaiting(parentState, parent, now);
  }
}

/** Fails a job that is in no list, because of one of its children. */
export function failByChild(state: MemoryQueue, job: StoredJob, child: ChildRecord, now: number): void {
  const reason = childFailedReason(child.queue, child.id, child.failedReason ?? '');
  endJob(state, job, JobState.FAILED, reason, job.options.removeOnFail, now);
}

/** Puts a job that is in no list in line, now that it has no children to wait for. */
export function stopWaiting(state: MemoryQueue, job: StoredJob, now: number): void {
  // Set without a delay as well: it is due from now, not from when it was dispatched.
  job.processAt = now + delayFrom(job.releaseDue, now);
  enqueue(state, job, job.releaseDue, now);
  wakeIfReady(state);
}

/** Makes the parent of a job, if there is one, forget it, and puts the parent in line if it waited for nothing else. */
export function forgetChild(state: MemoryQueue, job: StoredJob, now: number): void {
  const found = findParent(state, job);
  job.parent = undefined;
  if (found === undefined) {
    return;
  }
  const { child, parent, parentState } = found;
  parent.children[job.childPosition] = undefined;
  parent.childCounts.forgotten += 1;
  parent.childCounts.pending -= isPending(child) ? 1 : 0;
  parent.childCounts.failed -= child.state === 'failed' ? 1 : 0;
  parent.childCounts.fatal -= isFailure(child) ? 1 : 0;
  if (parent.state === JobState.WAITING_CHILDREN && parent.childCounts.pending === 0) {
    detach(parentState, parent, now);
    stopWaiting(parentState, parent, now);
  }
}

/** The jobs below one in its flow, each after its parent. */
export function descendantsOf(
  state: MemoryQueue,
  job: StoredJob,
): ReadonlyArray<{ readonly state: MemoryQueue; readonly job: StoredJob }> {
  return job.children.flatMap((record) => {
    const childState = record && state.queues.get(record.queue);
    const child = record && childState?.jobs.get(record.id);
    // The child may be gone, and its id in use again.
    return childState === undefined || child?.parent?.id !== job.id || child.parent.queue !== state.name
      ? []
      : [{ state: childState, job: child }, ...descendantsOf(childState, child)];
  });
}

export function waitForChildren(state: MemoryQueue, job: StoredJob, now: number): void {
  job.state = JobState.WAITING_CHILDREN;
  insertSorted(state.waitingChildren, job, (a, b) => a.score - b.score);
  emit(state, QueueEventType.WAITING_CHILDREN, job.id, undefined, now);
}

export function takeKey(
  state: MemoryQueue,
  jobId: string,
  { id, mode, ttlMs = 0 }: NewDeduplication,
  now: number,
): void {
  if (state.keys.size >= state.keySweepSize) {
    for (const [other, key] of state.keys) {
      if (key.expiresAt <= now) {
        state.keys.delete(other);
      }
    }
    state.keySweepSize = Math.max(MIN_KEY_SWEEP, state.keys.size * 2);
  }
  state.keys.set(id, {
    jobId,
    mode,
    expiresAt: mode === 'throttle' ? now + ttlMs : Infinity,
    next: undefined,
    nextWaiters: undefined,
  });
}

/** The key, if a job holds it. Drops it if it expired. */
export function liveKey(state: MemoryQueue, id: string, now: number): StoredKey | undefined {
  const key = state.keys.get(id);
  if (key !== undefined && key.expiresAt <= now) {
    state.keys.delete(id);
    return undefined;
  }
  return key;
}

/** The key this job was dispatched with, if it still holds it. */
export function heldKey(
  state: MemoryQueue,
  job: StoredJob,
): { readonly id: string; readonly key: StoredKey } | undefined {
  const id = job.deduplicationId;
  const key = id === undefined ? undefined : state.keys.get(id);
  return id === undefined || key?.jobId !== job.id ? undefined : { id, key };
}

/** What a dispatch comes to when another job holds its key, or undefined when it may take the key. */
export function absorb(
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
  const holder = named?.deduplicationId === id && named.finishedAt === undefined ? named : undefined;
  if (holder?.attemptsStarted === 0) {
    changeInPlace(state.lanes, holder, now, () => {
      detach(state, holder, now);
      if (isExtended !== true) {
        replaceJob(holder, newJob);
      }
      placeDue(state, holder, dueCode(newJob), now);
    });
    return duplicateOf(holder.id);
  }
  const kept = key.next;
  // A dispatch kept for later has not started either, so `debounce` replaces it like `keep-last` does.
  if ((mode === 'debounce' && kept === undefined) || holder === undefined) {
    return undefined;
  }
  key.mode = 'keep-last';
  key.expiresAt = Infinity;
  key.next =
    kept !== undefined && isExtended === true
      ? { ...kept, delayMs: newJob.delayMs, atMs: newJob.atMs }
      : { ...newJob, id: kept?.id ?? newJob.id };
  return kept === undefined ? { id: newJob.id, isDuplicate: false } : duplicateOf(kept.id);
}

/** Puts a dispatch in the place of a job that has not started, but for when it is due. Its id, age and place stay. */
function replaceJob(job: StoredJob, newJob: NewJob): void {
  job.data = newJob.data;
  job.options = newJob.options;
  setPriority(job, newJob.priority);
  job.processAt = undefined;
  job.traceContext = newJob.traceContext;
  job.metadata = newJob.metadata;
  job.indexed = indexedValues(newJob);
}

export function setPriority(job: StoredJob, priority: number): void {
  job.priority = priority;
  job.score = priority * PRIORITY_SHIFT + job.sequence;
}

/** Puts a job that is in no list any more in line for when it is due, a `dueCode`. Returns the delay that comes to. */
export function placeDue(state: MemoryQueue, job: StoredJob, due: number, now: number): number {
  const delayMs = delayFrom(due, now);
  if (delayMs > 0) {
    job.state = JobState.DELAYED;
    job.processAt = now + delayMs;
    insertDelayed(state, job);
  } else {
    // One that never had a delay is due since it was dispatched.
    job.processAt = job.processAt === undefined ? undefined : now;
    job.state = JobState.WAITING;
    insertReady(state, job, now);
  }
  wake(state);
  return delayMs;
}

/**
 * Frees the key of a job that finished or was removed, and adds the dispatch that `keep-last` set aside, which takes
 * the key over. A throttle key outlives a job that finished.
 */
export function settleKey(state: MemoryQueue, job: StoredJob, now: number, isRemoved = false): void {
  const held = heldKey(state, job);
  if (held === undefined || (held.key.mode === 'throttle' && !isRemoved)) {
    return;
  }
  state.keys.delete(held.id);
  const { next } = held.key;
  if (next !== undefined && addKept(state, held.key, next, now)) {
    takeKey(state, next.id, { id: held.id, mode: 'keep-last' }, now);
  }
}

/** Adds the dispatch that a key kept for later, if its id is still free. Returns whether it is. */
export function addKept(
  state: MemoryQueue,
  { nextWaiters = new Set() }: StoredKey,
  next: NewJob,
  now: number,
): boolean {
  const isFree = !state.jobs.has(next.id);
  if (isFree) {
    storeJob(state, next, now);
    wake(state);
  }
  for (const waiter of nextWaiters) {
    awaitJob(state, next.id, waiter);
  }
  return isFree;
}

/** Forgets the dispatch that a key kept for later, and tells those who wait for its job, unless there is one with its id. */
export function dropKept(state: MemoryQueue, key: StoredKey): void {
  const { next, nextWaiters = new Set() } = key;
  key.next = undefined;
  key.nextWaiters = undefined;
  for (const waiter of nextWaiters) {
    if (next !== undefined && state.jobs.has(next.id)) {
      awaitJob(state, next.id, waiter);
    } else {
      waiter({ state: 'removed' });
    }
  }
}

/** Has `waiter` called when the job ends, or at once if it has. */
export function awaitJob(state: MemoryQueue, id: string, waiter: ResultWaiter): void {
  const job = state.jobs.get(id);
  const kept = job === undefined ? [...state.keys.values()].find((key) => key.next?.id === id) : undefined;
  if (kept !== undefined) {
    (kept.nextWaiters ??= new Set()).add(waiter);
  } else if (job === undefined) {
    waiter({ state: 'not-found' });
  } else if (job.finishedAt === undefined) {
    (job.waiters ??= new Set()).add(waiter);
  } else {
    waiter(endOf(job));
  }
}

function endOf({ error, failedReason, result, state }: StoredJob): JobEnd {
  switch (state) {
    case JobState.COMPLETED:
      return { state, result: result ?? 'null' };
    case JobState.CANCELLED:
      return { state, reason: failedReason };
    default:
      return { state: 'failed', reason: failedReason ?? '', error };
  }
}

/** Tells everyone who waits for a job how it ended: as it is now, or that it is removed. */
export function answerWaiters(job: StoredJob, end: JobEnd = endOf(job)): void {
  const { waiters } = job;
  if (waiters === undefined) {
    return;
  }
  job.waiters = undefined;
  for (const waiter of waiters) {
    waiter(end);
  }
}

/** The jobs in a state, in the order that `getJobs` lists them in when none is asked for. */
export function jobsIn(state: MemoryQueue, jobState: JobState): ReadonlyArray<StoredJob> {
  const jobs = (ids: Iterable<string>) =>
    Array.from(ids, (id) => state.jobs.get(id)).filter((job) => job !== undefined);
  switch (jobState) {
    case JobState.WAITING:
      return state.lanes.waiting.length === 0 ? state.ready : [...state.ready, ...state.lanes.waiting];
    case JobState.DELAYED:
      return state.delayed;
    case JobState.WAITING_CHILDREN:
      return state.waitingChildren;
    case JobState.ACTIVE:
      return jobs(state.active).sort((a, b) => (a.processedAt ?? 0) - (b.processedAt ?? 0) || a.score - b.score);
    default:
      return jobs(state[jobState].toReversed());
  }
}

export function createJob(state: MemoryQueue, newJob: NewJob, now: number): StoredJob {
  const place = ++state.sequence;
  const sequence = newJob.isLifo === true ? -place : place;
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
    error: undefined,
    progress: undefined,
    traceContext: newJob.traceContext,
    deduplicationId: newJob.deduplication?.id,
    metadata: newJob.metadata,
    parent: undefined,
    waits: undefined,
    score: newJob.priority * PRIORITY_SHIFT + sequence,
    sequence,
    lockToken: undefined,
    lockExpiresAt: 0,
    cancelReason: undefined,
    childPosition: 0,
    releaseDue: 0,
    indexed: indexedValues(newJob),
    finishSequence: 0,
    children: [],
    attempts: [],
    log: undefined,
    waiters: undefined,
    childCounts: { pending: 0, failed: 0, fatal: 0, forgotten: 0 },
  };
}

export function toRecord(job: StoredJob): JobRecord {
  const {
    attempts: _attempts,
    cancelReason: _cancelReason,
    childCounts: _childCounts,
    childPosition: _childPosition,
    children: _children,
    finishSequence: _finishSequence,
    indexed: _indexed,
    lockExpiresAt: _lockExpiresAt,
    lockToken: _lockToken,
    log: _log,
    releaseDue: _releaseDue,
    score: _score,
    sequence: _sequence,
    waiters: _waiters,
    ...record
  } = job;
  return { ...record };
}

export function isLockHeld(job: StoredJob, token: string, now: number): boolean {
  return job.state === JobState.ACTIVE && job.lockToken === token && job.lockExpiresAt > now;
}

/** Gives a job that is in no list to whoever claims it. */
export function claimStored(
  state: MemoryQueue,
  job: StoredJob,
  { lockMs, token }: { readonly token: string; readonly lockMs: number },
  now: number,
): void {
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
}

/** Takes a job from whoever claimed it. It is in no list then. Wakes a worker if that lets another job of its lane run. */
export function release(state: MemoryQueue, job: StoredJob, now: number): void {
  const { lane } = job.options;
  if (state.active.delete(job.id) && lane !== undefined && leaveActive(state.lanes, lane, now)) {
    wake(state);
  }
  job.lockToken = undefined;
  job.lockExpiresAt = 0;
}

/** Records how the run of a job ended, unless the job wants none recorded. */
export function recordAttempt(job: StoredJob, outcome: AttemptOutcome, now: number, note: AttemptNote = {}): void {
  if (job.options.recordAttempts === 'none') {
    return;
  }
  const last = job.attempts.at(-1);
  const isRepeated = outcome === AttemptOutcome.RELEASED && last?.outcome === AttemptOutcome.RELEASED;
  const attempt: JobAttempt = {
    number: job.attemptsStarted,
    outcome,
    startedAt: job.processedAt ?? 0,
    endedAt: now,
    worker: note.worker,
    error: note.error,
    count: isRepeated ? last.count + 1 : 1,
  };
  job.attempts = [...(isRepeated ? job.attempts.slice(0, -1) : job.attempts), attempt].slice(-MAX_ATTEMPTS_KEPT);
}

/** Fails a job that was claimed, and that nobody holds any more. */
export function failJob(
  state: MemoryQueue,
  job: StoredJob,
  reason: string,
  retention: Retention,
  now: number,
  error?: string,
): void {
  job.attemptsMade += 1;
  job.error = error;
  endJob(state, job, JobState.FAILED, reason, retention, now);
}

/** Cancels a job that is in no list. An empty reason is none. */
export function cancelJob(state: MemoryQueue, job: StoredJob, reason: string, now: number): void {
  const { removeOnCancel, removeOnFail } = job.options;
  endJob(state, job, JobState.CANCELLED, reason === '' ? undefined : reason, removeOnCancel ?? removeOnFail, now);
}

/** Cancels a job that was claimed, and that nobody holds any more, if that was asked for. Returns whether it was. */
export function cancelIfAsked(state: MemoryQueue, job: StoredJob, now: number, note?: AttemptNote): boolean {
  const reason = job.cancelReason;
  if (reason === undefined) {
    return false;
  }
  job.cancelReason = undefined;
  recordAttempt(job, AttemptOutcome.CANCELLED, now, note);
  cancelJob(state, job, reason, now);
  return true;
}

/** Ends a job that is in no list as failed or cancelled. Only a cancelled one can have no reason. */
function endJob(
  state: MemoryQueue,
  job: StoredJob,
  end: JobState.FAILED | JobState.CANCELLED,
  reason: string | undefined,
  retention: Retention,
  now: number,
): void {
  job.state = end;
  job.failedReason = reason;
  job.finishedAt = now;
  job.finishSequence = state.finishSequence++;
  state[end].push(job.id);
  emit(state, end === JobState.FAILED ? QueueEventType.FAILED : QueueEventType.CANCELLED, job.id, reason, now);
  settleKey(state, job, now);
  answerWaiters(job);
  // Before the parent: `removeOnFail: true` removes the newest failed job, which the parent may be next.
  applyRetention(state, end, retention, now);
  const failedReason = end === JobState.FAILED ? (reason ?? '') : cancelledReason(reason);
  settleParent(state, job, { state: 'failed', result: undefined, failedReason, error: job.error }, now);
}

/** Inserts `job` after every job that does not sort after it. */
export function insertSorted(
  jobs: Array<StoredJob>,
  job: StoredJob,
  compare: (a: StoredJob, b: StoredJob) => number,
): void {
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

/** Puts a job behind the ready ones that do not sort after it, in its lane if it has one. */
export function insertReady(state: MemoryQueue, job: StoredJob, now: number): void {
  if (job.options.lane !== undefined) {
    enterLane(state.lanes, job, job.options.lane, now);
    return;
  }
  insertSorted(state.ready, job, (a, b) => a.score - b.score);
}

export function insertDelayed(state: MemoryQueue, job: StoredJob): void {
  // Due time first; the score breaks ties, so jobs due together are listed in the order they will be claimed.
  insertSorted(state.delayed, job, (a, b) => (a.processAt ?? 0) - (b.processAt ?? 0) || a.score - b.score);
}

export function promoteDue(state: MemoryQueue, now: number): void {
  while (state.delayed[0] !== undefined && (state.delayed[0].processAt ?? 0) <= now) {
    const job = state.delayed.shift();
    if (job !== undefined) {
      job.state = JobState.WAITING;
      insertReady(state, job, now);
    }
  }
}

/** How many claims are left in the window of a worker's `limiter`, after opening a new one if the last is over. */
export function limiterRoom(state: MemoryQueue, limiter: Limiter, now: number): number {
  if (now >= state.limiterWindowEndsAt) {
    state.limiterWindowEndsAt = now + limiter.durationMs;
    state.limiterCount = 0;
  }
  return limiter.max - state.limiterCount;
}

/** Stops all claims for a time, unless they are stopped for longer. */
export function stopClaims(state: MemoryQueue, durationMs: number, now: number): void {
  state.rate = stoppedFor(state.rate, durationMs, now);
}

/** A state that is stopped for a time from now, unless it is for longer. */
export function stoppedFor(rate: RateState, durationMs: number, now: number): RateState {
  return durationMs > 0 ? { ...rate, stoppedUntil: Math.max(rate.stoppedUntil, now + durationMs) } : rate;
}

/**
 * Wakes a worker once a job is no longer active, if the queue has a `concurrency` and work that it may have held back.
 * Whatever takes jobs out of `active` has to call this, because nothing else wakes a worker for them.
 */
export function wakeFreed(state: MemoryQueue, now: number): void {
  const nextDue = nextDueOf(state);
  const hasWork = isReady(state) || (nextDue !== undefined && (nextDue <= now || nextDue !== state.awaitedDue));
  if (state.limits.concurrency !== undefined && hasWork) {
    wake(state);
  }
}

/** Wakes a worker for a waiting job: to claim it, or to hear until when time holds back its lane. */
export function wakeIfReady(state: MemoryQueue): void {
  if (isReady(state) || (state.lanes.held.length > 0 && nextDueOf(state) !== state.awaitedDue)) {
    wake(state);
  }
}

/** Whether there is a job that could be claimed, if the queue's limits allow it. */
export function isReady({ lanes, ready }: MemoryQueue): boolean {
  return ready.length > 0 || lanes.first !== undefined;
}

/** When the first delayed job is due, or time lets the first lane go on that it holds back. */
export function nextDueOf({ delayed, lanes }: MemoryQueue): number | undefined {
  const due = Math.min(delayed[0]?.processAt ?? Infinity, lanes.held[0]?.heldUntil ?? Infinity);
  return due === Infinity ? undefined : due;
}

/** Wakes an idle worker, unless it could do nothing. When there is room again, `wakeFreed` wakes one. */
export function wake(state: MemoryQueue): void {
  if (!state.isPaused && state.active.size < (state.limits.concurrency ?? Infinity)) {
    Queue.offerUnsafe(state.marker, undefined);
  }
}

/** Wakes a worker to hear of a schedule. Also while the queue is paused, which stops claims and not schedules. */
export function wakeForSchedule(state: MemoryQueue): void {
  Queue.offerUnsafe(state.marker, undefined);
}

/** Removes a job from whichever collection holds it. */
export function detach(state: MemoryQueue, job: StoredJob, now: number): void {
  detachAll(state, new Set([job.id]), now);
}

/** `detach` for the jobs of a flow, in one pass over each queue however many they are. */
export function detachJobs(
  jobs: ReadonlyArray<{ readonly state: MemoryQueue; readonly job: StoredJob }>,
  now: number,
): void {
  const idsOf = new Map<MemoryQueue, Set<string>>();
  for (const { job, state } of jobs) {
    const ids = idsOf.get(state) ?? new Set();
    idsOf.set(state, ids.add(job.id));
  }
  idsOf.forEach((ids, state) => detachAll(state, ids, now));
}

/** Removes jobs from whichever collections hold them, for the price of one. */
export function detachAll(state: MemoryQueue, ids: ReadonlySet<string>, now: number): void {
  if (state.lanes.waiting.length > 0) {
    const waiting = Array.from(ids).flatMap((id) => {
      const job = state.jobs.get(id);
      return job?.state === JobState.WAITING && job.options.lane !== undefined ? [job] : [];
    });
    leaveLanes(state.lanes, waiting, now);
  }
  const isOtherJob = (stored: StoredJob) => !ids.has(stored.id);
  const isOther = (id: string) => !ids.has(id);
  state.ready = state.ready.filter(isOtherJob);
  state.delayed = state.delayed.filter(isOtherJob);
  state.waitingChildren = state.waitingChildren.filter(isOtherJob);
  ids.forEach((id) => state.active.delete(id));
  state.completed = state.completed.filter(isOther);
  state.failed = state.failed.filter(isOther);
  state.cancelled = state.cancelled.filter(isOther);
}

export function applyRetention(
  state: MemoryQueue,
  list: 'completed' | 'failed' | 'cancelled',
  retention: Retention,
  now: number,
): void {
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

export function emit(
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
  if (state.counts !== undefined && isEnd(type)) {
    countEnded(state.counts, type, now);
  }
}
