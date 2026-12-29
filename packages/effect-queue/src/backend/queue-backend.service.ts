import { Context, Schema } from 'effect';
import type { Effect, Option, Scope, Stream } from 'effect';
import type { JobTags } from '../job/job-metadata.util.ts';
import type {
  ChildFailurePolicy,
  DeduplicationMode,
  JobCounts,
  JobOrder,
  JobRecord,
  JobState,
  QueueEvent,
  Retention,
  StoredJobOptions,
} from '../job/job.type.ts';
import type { CancelOperations } from './contract/cancel.type.ts';
import type { ControlOperations } from './contract/control.type.ts';
import type { CopyOperations } from './contract/copy.type.ts';
import type { CountOperations } from './contract/counts.type.ts';
import type { FlowOperations } from './contract/flow.type.ts';
import type { AttemptNote, HistoryOperations } from './contract/history.type.ts';
import type { LaneOperations } from './contract/lanes.type.ts';
import type { LimitOperations } from './contract/limits.type.ts';
import type { LinkOperations } from './contract/link.type.ts';
import type { OverviewOperations } from './contract/overview.type.ts';
import type { ResultOperations } from './contract/results.type.ts';
import type { ScheduleOperations } from './contract/schedule.type.ts';
import type { SearchOperations } from './contract/search.type.ts';
import type { WakeOperations } from './contract/wake.type.ts';
import type { WorkerOperations } from './contract/workers.type.ts';

export class QueueBackendError extends Schema.TaggedError<QueueBackendError, { readonly brand: unique symbol }>()(
  'QueueBackendError',
  {
    message: Schema.String,
    cause: Schema.optional(Schema.Defect()),
    /** Whether the same call fails again however often it is made, because the store cannot do what it asks for. */
    isPermanent: Schema.optional(Schema.Boolean),
  },
) {}

/** The job's lock expired or was taken over by another worker, so this worker may no longer settle it. */
export class LockLostError extends Schema.TaggedError<LockLostError, { readonly brand: unique symbol }>()(
  'LockLostError',
  {
    jobId: Schema.String,
  },
) {}

/** What it takes to add a job. Of its `JobTags`, `metadata` is stored and returned, the others only decide its indexes. */
export type NewJob = JobTags & {
  readonly id: string;
  /** The id was made up for this job, so no other one has it. */
  readonly hasOwnId?: boolean | undefined;
  readonly data: string;
  readonly options: StoredJobOptions;
  readonly priority: number;
  readonly delayMs: number;
  /** When the job is due, in epoch milliseconds of the store's clock. `delayMs` is not used then. */
  readonly atMs?: number | undefined;
  /** Goes in front of the jobs of its priority that wait, in place of behind them. */
  readonly isLifo?: boolean | undefined;
  /** W3C `traceparent` of the span that dispatched the job. Opaque to the backend: stored and returned as is. */
  readonly traceContext?: string | undefined;
  readonly deduplication?: NewDeduplication | undefined;
};

/** `Deduplication`, resolved. */
export type NewDeduplication = {
  readonly id: string;
  readonly mode: DeduplicationMode;
  /** Only for `throttle`. */
  readonly ttlMs?: number | undefined;
  /** A dispatch that finds the key held only starts its time again: the `ttl` of `throttle`, the delay of `debounce`. */
  readonly isExtended?: boolean | undefined;
};

export type AddResult = {
  /**
   * The job that stands for this dispatch: the new one, or the one that was already there. With `keep-last`
   * deduplication it may be a job that is only added when the running one finishes.
   */
  readonly id: string;
  /** The dispatch led to no job of its own: its job id existed, or another job holds its deduplication key. */
  readonly isDuplicate: boolean;
};

/** A job with the jobs it waits for, each of which can have children of its own, on any queue. */
export type NewFlow = {
  readonly queue: string;
  /** Its `delayMs` starts once its children have finished. Flows take no `deduplication`. */
  readonly job: NewJob;
  readonly children: ReadonlyArray<NewFlowChild>;
};

export type NewFlowChild = NewFlow & { readonly onFailure: ChildFailurePolicy };

export type AddFlowResult =
  | { readonly _tag: 'Added' }
  /** The root's id exists. Nothing was added. */
  | { readonly _tag: 'Duplicate' }
  /** The root is new, but the id of one of its descendants exists. Nothing was added. */
  | { readonly _tag: 'Conflict'; readonly queue: string; readonly id: string };

/** What a parent job knows of one of its children. It stays when the child itself is deleted. */
export type ChildRecord = {
  readonly queue: string;
  readonly id: string;
  readonly onFailure: ChildFailurePolicy;
  readonly state: 'pending' | 'completed' | 'failed';
  /** The child's result as JSON, once it completed. */
  readonly result: string | undefined;
  /** Why it failed, or that it was cancelled, or removed before it finished. */
  readonly failedReason: string | undefined;
  /** What its handler failed with as JSON, if it was a failure that the `error` schema of its queue fits. */
  readonly error: string | undefined;
};

export type Limiter = {
  /** At most `max` claims per `durationMs` window, across every worker on the queue. */
  readonly max: number;
  readonly durationMs: number;
};

export type ClaimResult = ClaimOutcome & {
  /**
   * How long until a stored schedule of the queue is due: 0 if one is, and undefined if there is none. Whether the queue
   * has jobs, is paused or limited makes no difference to that.
   */
  readonly nextScheduleInMs?: number | undefined;
};

export type ClaimOutcome =
  /**
   * One to `count` jobs, in claim order. Each is ACTIVE, locked with the claim's token, and its `attemptsStarted`
   * already counts this claim.
   */
  | { readonly _tag: 'Claimed'; readonly jobs: readonly [JobRecord, ...Array<JobRecord>] }
  /**
   * There is no job that may run: none waits, or only in lanes that are held back. `nextDelayedInMs` is when the earliest
   * delayed job becomes due, or time lets the first of those lanes go on, if any.
   */
  | { readonly _tag: 'Empty'; readonly nextDelayedInMs: number | undefined }
  /**
   * There are jobs, but a rate limit lets none be claimed for `retryInMs`. With `isQueueWide` it is one of the queue's own,
   * and a waiter is woken if that changes. Without, it is the claim's `limiter`, which only time gives room.
   */
  | { readonly _tag: 'RateLimited'; readonly retryInMs: number; readonly isQueueWide?: boolean | undefined }
  /**
   * There are jobs, but as many are ACTIVE as the queue's `concurrency` allows. A waiter is woken when one of them ends, or
   * the limit is raised. `nextDelayedInMs` is as for `Empty`.
   */
  | { readonly _tag: 'AtCapacity'; readonly nextDelayedInMs: number | undefined }
  | { readonly _tag: 'Paused' };

export type Lock = {
  readonly id: string;
  readonly token: string;
};

export type StalledResult = {
  /** Jobs moved back to waiting. */
  readonly requeued: ReadonlyArray<string>;
  /** Jobs that stalled more than `maxStalledCount` times and were failed. */
  readonly failed: ReadonlyArray<string>;
  /** Jobs that had been asked to be cancelled. */
  readonly cancelled: ReadonlyArray<string>;
};

/** A value in a queue's state, with how many times its key has been written. */
export type StateEntry = {
  readonly value: string;
  /** 1 after the first write, and one more after each write since. */
  readonly version: number;
};

export type StateWrite = {
  readonly key: string;
  readonly value: string;
  /**
   * The version the key must be at for the write to happen: `0` means the key must not exist yet. Leave it out to
   * write whatever is there.
   */
  readonly ifVersion?: number | undefined;
};

/** What a key of a state group must hold for something to be done to the group: `undefined` for a key that is not there. */
export type StateCheck = {
  readonly key: string;
  readonly value: string | undefined;
};

/** A state group found by one of its keys. */
export type StateGroup = StateEntry & {
  readonly group: string;
  /** Pass it back as `after` to go on from this group. */
  readonly cursor: string;
};

export type StateGroupPage = {
  readonly groups: ReadonlyArray<StateGroup>;
  /** Where the next page starts, or undefined after the last one. */
  readonly next: string | undefined;
};

/** Blocks until work may be available. Each waiter owns a connection, so it never delays other commands. */
export type Waiter = {
  readonly await: (timeoutMs: number) => Effect.Effect<void, QueueBackendError>;
};

/**
 * Storage for queues. Every method that moves a job is atomic. Methods that settle a held job take its lock
 * `token` and fail with `LockLostError` when the token no longer holds the job. They return the state that the job is
 * really in afterwards, which is not the one asked for when, say, the job was cancelled meanwhile.
 *
 * Timestamps come from the store's clock (Redis `TIME`, or `Clock` in memory), never from the caller.
 *
 * A group of operations that belong together has a type of its own in `contract/`, and a file per backend.
 */
export type QueueBackendShape = CoreOperations &
  CancelOperations &
  ControlOperations &
  CopyOperations &
  FlowOperations &
  HistoryOperations &
  CountOperations &
  OverviewOperations &
  WorkerOperations &
  LaneOperations &
  LimitOperations &
  LinkOperations &
  SearchOperations &
  WakeOperations &
  ScheduleOperations &
  ResultOperations;

type CoreOperations = {
  /** The store's clock, in epoch milliseconds: the clock that delays and due times are measured against. */
  readonly time: (queue: string) => Effect.Effect<number, QueueBackendError>;

  /**
   * Adds jobs in order, in one atomic step. A job with a `deduplication` whose key is held is absorbed as
   * `Deduplication` describes. Several `isLifo` jobs are added one by one like any others, so the last one is in front.
   * The key is checked, taken and freed in the same step as the job it belongs to changes.
   */
  readonly add: (
    queue: string,
    jobs: ReadonlyArray<NewJob>,
  ) => Effect.Effect<ReadonlyArray<AddResult>, QueueBackendError>;

  /**
   * Adds a job and its descendants in one atomic step, across their queues, or none of them. A job with children is
   * `WAITING_CHILDREN` until none of them is pending. The step that ends a child, on whichever queue, also records its
   * outcome with the parent, and then:
   *
   * - puts the parent in line, if that was the last pending child;
   * - fails the parent, if the child failed for good with `onFailure: 'fail'`. That is the parent's own failure for a
   *   parent above it. The other children carry on, and still report to the parent;
   * - puts the parent in line, if the child failed for good with `onFailure: 'continue'`. The other children carry on;
   * - forgets the child, if it failed for good with `onFailure: 'remove'`.
   *
   * A child that is removed, or whose queue is obliterated, before it finished counts as failed. Removing a parent
   * leaves its children to run on their own.
   */
  readonly addFlow: (flow: NewFlow) => Effect.Effect<AddFlowResult, QueueBackendError>;

  /** The children of a job, in the order they were added. Empty if it has none or does not exist. */
  readonly getChildren: (queue: string, id: string) => Effect.Effect<ReadonlyArray<ChildRecord>, QueueBackendError>;

  /**
   * Promotes due delayed jobs, then claims up to `count` (default 1) ready jobs in claim order and locks each with
   * `token` for `lockMs`. Under a `limiter`, or limits of the queue (`setLimits`), a batch gets no more than what all of
   * them have room for, and is refused only when one has none. A refused claim uses nothing up. Settlements check the job
   * id with the token, so a batch can share one.
   */
  readonly claim: (
    queue: string,
    options: {
      readonly token: string;
      readonly lockMs: number;
      readonly limiter?: Limiter | undefined;
      readonly count?: number | undefined;
    },
  ) => Effect.Effect<ClaimResult, QueueBackendError>;

  readonly waiter: (queue: string) => Effect.Effect<Waiter, QueueBackendError, Scope.Scope>;

  /** With a `note`, the run is recorded for `getAttempts`. `retry` and `fail` record theirs also without one. */
  readonly complete: (
    queue: string,
    options: Lock & {
      readonly result: string;
      readonly retention: Retention;
      readonly note?: AttemptNote | undefined;
    },
  ) => Effect.Effect<JobState, QueueBackendError | LockLostError>;

  /**
   * Puts an active job back: waiting when `delayMs` is 0, delayed otherwise. `isAttempt` false releases the job
   * without counting the attempt, for interrupted handlers and `RetryLaterError`. `rateLimitMs` also stops the queue's
   * claims for that long, as `rateLimit` does, in the same step: no claim that follows it gets a job, also not one that is
   * sent together with it. That holds for a job that is to be cancelled too. `laneLimitMs` does that for the job's lane, as
   * `rateLimitLane` does, and nothing for a job without one.
   */
  readonly retry: (
    queue: string,
    options: Lock & {
      readonly delayMs: number;
      readonly reason: string | undefined;
      readonly isAttempt: boolean;
      readonly rateLimitMs?: number | undefined;
      readonly laneLimitMs?: number | undefined;
      readonly note?: AttemptNote | undefined;
    },
  ) => Effect.Effect<JobState, QueueBackendError | LockLostError>;

  readonly fail: (
    queue: string,
    options: Lock & {
      readonly reason: string;
      /** The failure as JSON, if it is typed. It is kept with the job, and with what its parent knows of it. */
      readonly error?: string | undefined;
      readonly retention: Retention;
      readonly note?: AttemptNote | undefined;
    },
  ) => Effect.Effect<JobState, QueueBackendError | LockLostError>;

  /** Extends every lock still held by its token. Returns the ids whose lock was lost. */
  readonly extendLocks: (
    queue: string,
    locks: ReadonlyArray<Lock>,
    lockMs: number,
  ) => Effect.Effect<ReadonlyArray<string>, QueueBackendError>;

  readonly updateProgress: (
    queue: string,
    options: Lock & { readonly progress: string },
  ) => Effect.Effect<void, QueueBackendError | LockLostError>;

  /**
   * Requeues, fails or cancels active jobs whose lock expired. Runs at most once per `intervalMs` per queue across all
   * workers; other calls return empty results.
   */
  readonly recoverStalled: (
    queue: string,
    options: { readonly maxStalledCount: number; readonly intervalMs: number },
  ) => Effect.Effect<StalledResult, QueueBackendError>;

  readonly getJob: (queue: string, id: string) => Effect.Effect<Option.Option<JobRecord>, QueueBackendError>;

  /**
   * Jobs in one state. Order: waiting, and waiting for children, in claim order; delayed by due time; active by claim
   * time, oldest first; completed, failed and cancelled newest first. Delayed jobs due at the same millisecond, and
   * active jobs claimed in the same millisecond, are in the order they would be claimed from waiting: by priority, then
   * insertion. A store may give up that order among many thousands due at the same millisecond. `order` chooses the direction: `asc` has the next to run, or the first to have been claimed or finished,
   * first, and `desc` the last.
   */
  readonly getJobs: (
    queue: string,
    state: JobState,
    page: { readonly offset: number; readonly limit: number; readonly order?: JobOrder | undefined },
  ) => Effect.Effect<ReadonlyArray<JobRecord>, QueueBackendError>;

  readonly getCounts: (queue: string) => Effect.Effect<JobCounts, QueueBackendError>;

  readonly pause: (queue: string) => Effect.Effect<void, QueueBackendError>;
  readonly resume: (queue: string) => Effect.Effect<void, QueueBackendError>;
  readonly isPaused: (queue: string) => Effect.Effect<boolean, QueueBackendError>;

  /** The id of the job that holds a deduplication key, if any does. */
  readonly getDeduplicationJob: (queue: string, id: string) => Effect.Effect<string | undefined, QueueBackendError>;

  /**
   * Frees a deduplication key, so that the next dispatch with it adds a job. A `keep-last` dispatch that was waiting
   * for the running job is added at once. Returns false if no job held the key.
   */
  readonly releaseDeduplication: (queue: string, id: string) => Effect.Effect<boolean, QueueBackendError>;

  /**
   * Reads the queue's events for the lifetime of the scope. The stream gives every event from after this has ended, or from
   * just after the event id `after`. Bounded: old events are trimmed. It is for one reader.
   */
  readonly subscribe: (
    queue: string,
    options?: { readonly after?: string | undefined },
  ) => Effect.Effect<Stream.Stream<QueueEvent, QueueBackendError>, QueueBackendError, Scope.Scope>;

  /**
   * Reads keys of one state group; a key that was never written is `undefined`. State is small durable values kept
   * beside a queue's jobs, in named groups, for code that has to remember something between jobs. The workflow engine
   * keeps each execution in a group. Values are opaque strings.
   */
  readonly getState: (
    queue: string,
    group: string,
    keys: ReadonlyArray<string>,
  ) => Effect.Effect<ReadonlyArray<StateEntry | undefined>, QueueBackendError>;

  /** Reads every key of one state group in one call. A group that was never written is empty. */
  readonly getStateGroup: (
    queue: string,
    group: string,
  ) => Effect.Effect<ReadonlyMap<string, StateEntry>, QueueBackendError>;

  /**
   * Writes keys of one state group and adds `jobs` to the queue, all in one atomic step. If any write's `ifVersion`
   * does not match, nothing is written, no job is added and the result is false. So a reader can change a value it
   * read without losing someone else's change, and a job that depends on a write exists exactly when the write does.
   *
   * `checks` are conditions on keys that are not written. They go by value and not by version, because the versions of a
   * group that was removed and written again start over.
   */
  readonly putState: (
    queue: string,
    group: string,
    options: {
      readonly writes: ReadonlyArray<StateWrite>;
      readonly jobs?: ReadonlyArray<NewJob> | undefined;
      readonly checks?: ReadonlyArray<StateCheck> | undefined;
    },
  ) => Effect.Effect<boolean, QueueBackendError>;

  /**
   * A page of the state groups that have `key`, with its value, optionally only those whose name starts with
   * `prefix`. Newest first, by when the group was first written; a store may go by when `key` was. A page can hold
   * fewer than `limit` groups, or none, and still have a `next`: a store looks at a bounded number of groups at once.
   */
  readonly listState: (
    queue: string,
    options: {
      readonly key: string;
      readonly prefix?: string | undefined;
      readonly after?: string | undefined;
      readonly limit: number;
    },
  ) => Effect.Effect<StateGroupPage, QueueBackendError>;

  /** Deletes every key of a state group, in one atomic step. With a `check` that does not hold, it deletes nothing. */
  readonly removeState: (queue: string, group: string, check?: StateCheck) => Effect.Effect<void, QueueBackendError>;

  /**
   * Deletes every job, schedule, lock, event, setting and state group of the queue. Not one atomic step on every backend: a big
   * queue may go in batches, each deleting whole jobs. Stop what adds to the queue first.
   */
  readonly obliterate: (queue: string) => Effect.Effect<void, QueueBackendError>;
};

export class QueueBackend extends Context.Service<QueueBackend, QueueBackendShape>()('effect-queue/QueueBackend') {}
