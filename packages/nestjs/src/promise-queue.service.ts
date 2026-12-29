import { Inject } from '@nestjs/common';
import { JobScheduler } from '@trendcapital/effect-queue';
import type {
  AddResult,
  AwaitResultOptions,
  CancelOptions,
  CancelResult,
  CleanableState,
  DispatchOptions,
  EditResult,
  EventOptions,
  FinishedState,
  ExecuteOptions,
  GroupDispatchItem,
  GroupJob,
  GroupSchedule,
  GroupScheduleOptions,
  JobAttempt,
  JobCounts,
  JobLogPage,
  JobPage,
  JobPageOptions,
  JobQueueGroup,
  JobSearchPage,
  JobState,
  LaneLimits,
  LaneOverview,
  LanePage,
  LanePageOptions,
  LaneScope,
  LiveWorker,
  MinuteCounts,
  PriorityCount,
  PromoteResult,
  QueueEvent,
  QueueLimits,
  QueueOverview,
  RemoveResult,
  RetryResult,
  StoredQueueLimits,
  TakeOptions,
  SchedulePage,
  SchedulePageOptions,
  StoredScheduleOptions,
  SyncResult,
  UpsertResult,
} from '@trendcapital/effect-queue';
import { Effect, Option } from 'effect';
import type { Duration } from 'effect';
import type { AnyJobType } from './job-processor.type.ts';
import { takeJob } from './promise-lease.service.ts';
import type { PromiseLease } from './promise-lease.service.ts';
import type { QueueRuntime, Subscription } from './queue-runtime.service.ts';
import { getQueueToken } from './token.util.ts';
import type { QueueReference } from './token.util.ts';

type WithSignal = { readonly signal?: AbortSignal | undefined };

/** The job types of a group. */
export type JobTypeOf<Group> = Group extends { readonly jobs: ReadonlyArray<infer T> } ? T : never;

/** What `search` of a group takes. */
type SearchOf<Group> = Group extends { readonly search: (options: infer Options) => unknown } ? Options : never;

/**
 * A queue as Nest code uses it: `JobQueueGroup` with promises. Rejections are the library's own errors
 * (`InvalidJobOptionsError`, `InvalidLimitsError`, `InvalidScheduleError`, `SchemaError`, `QueueBackendError`). Write it as
 * `PromiseQueue<typeof Work>`.
 */
export type PromiseQueue<Group, T extends AnyJobType = Extract<JobTypeOf<Group>, AnyJobType>> = {
  readonly name: string;
  readonly dispatch: <U extends T>(
    type: U,
    payload: U['payload']['Type'],
    options?: DispatchOptions,
  ) => Promise<AddResult>;
  /**
   * Waits until a job of `type` has finished and returns its result. Rejects with the error of its processor if the type's
   * `error` schema has it, and else with `JobFailedError`, `JobCancelledError`, `JobRemovedError`, `JobNotFoundError` or
   * `AwaitTimeoutError`. When `signal` aborts, it stops waiting and rejects with the signal's reason.
   */
  readonly awaitResult: <U extends T>(
    type: U,
    id: string,
    options?: AwaitResultOptions & WithSignal,
  ) => Promise<U['result']['Type']>;
  /**
   * Dispatches a job of `type` and waits for its result, as `awaitResult` does. With `cancelOnInterrupt` the job is
   * cancelled when `signal` aborts.
   */
  readonly execute: <U extends T>(
    type: U,
    payload: U['payload']['Type'],
    options?: ExecuteOptions & WithSignal,
  ) => Promise<U['result']['Type']>;
  /** Adds many jobs in one atomic call. */
  readonly dispatchMany: (items: ReadonlyArray<GroupDispatchItem<T>>) => Promise<ReadonlyArray<AddResult>>;
  readonly getJob: (id: string) => Promise<GroupJob<T> | undefined>;
  /** Reads a page of jobs. The ones whose payload or result no longer decodes are in `unreadable`. */
  readonly getJobs: (state: JobState, page?: JobPageOptions) => Promise<JobPage<GroupJob<T>>>;
  /**
   * Finds jobs by state, creation time, and what the group indexes: metadata fields and, with `indexName`, the name of the
   * job type. Pass the `next` of a page as the `after` of the following one.
   */
  readonly search: (options: SearchOf<Group>) => Promise<JobSearchPage<GroupJob<T>>>;
  readonly getCounts: () => Promise<JobCounts>;
  /** How many jobs wait with each priority, the first to run first. */
  readonly getCountsByPriority: () => Promise<ReadonlyArray<PriorityCount>>;
  /**
   * Takes one job for a loop of your own, or resolves to undefined if there is none. With `waitFor` it waits for one. Use
   * `await using`, so that the job is put back if the block ends without settling it.
   */
  readonly take: (options?: Omit<TakeOptions, 'backoff'>) => Promise<PromiseLease<T> | undefined>;
  /** Lets no worker start a job of the queue until `resume`, or none of one lane: `pause({ lane })`. */
  readonly pause: (scope?: LaneScope) => Promise<void>;
  readonly resume: (scope?: LaneScope) => Promise<void>;
  readonly isPaused: () => Promise<boolean>;
  /** Removes a job that is not active, and with `children` the jobs below it in its flow, if none of them is active. */
  readonly remove: (id: string, options?: { readonly children?: boolean }) => Promise<RemoveResult>;
  /** `remove` for several jobs. Returns what came of each, in order. */
  readonly removeMany: (ids: ReadonlyArray<string>) => Promise<ReadonlyArray<RemoveResult>>;
  /** Moves a finished job back to waiting, as if it had never run. */
  readonly retryJob: (id: string) => Promise<RetryResult>;
  /** `retryJob` for the jobs in a state, or the first `limit` of them to have ended. Returns how many. */
  readonly retryJobs: (options: { readonly state: FinishedState; readonly limit?: number }) => Promise<number>;
  /** Puts a delayed job in line at once. */
  readonly promote: (id: string) => Promise<PromoteResult>;
  /** Promotes every delayed job. Returns how many. */
  readonly promoteAll: () => Promise<number>;
  /** Makes a job that has not started due after `delay` from now. */
  readonly changeDelay: (id: string, delay: Duration.Input) => Promise<EditResult>;
  readonly changePriority: (id: string, priority: number) => Promise<EditResult>;
  /** Replaces the payload of a job that is not running. The job is one of `type` from then on. */
  readonly updatePayload: <U extends T>(
    type: U,
    id: string,
    payload: U['payload']['Type'],
  ) => Promise<Exclude<EditResult, 'finished'>>;
  /** Removes every waiting job, and with `delayed` every delayed one. Returns how many. */
  readonly drain: (options?: { readonly delayed?: boolean }) => Promise<number>;
  /** Removes the jobs in a state that ended, or for one that is not final were dispatched, at least `olderThan` ago. */
  readonly clean: (options: {
    readonly state: CleanableState;
    readonly olderThan: Duration.Input;
    readonly limit?: number;
  }) => Promise<number>;
  /** Deletes the queue's events but the last `count`. Returns how many. */
  readonly trimEvents: (count: number) => Promise<number>;
  /** The id of the job that holds a deduplication key. */
  readonly getDeduplicationJob: (id: string) => Promise<string | undefined>;
  /** Frees a deduplication key before its time. Returns whether a job held it. */
  readonly releaseDeduplication: (id: string) => Promise<boolean>;
  /**
   * Cancels a job, so that it does not run, or not again. A running one is interrupted within about a second: its
   * handler's `signal` aborts.
   */
  readonly cancel: (id: string, options?: CancelOptions) => Promise<CancelResult>;
  /** `cancel` for the job that holds a deduplication key. */
  readonly cancelByDeduplication: (id: string, options?: Pick<CancelOptions, 'reason'>) => Promise<CancelResult>;
  /** What went wrong on each run of a job, oldest first, with the error and its stack. */
  readonly getAttempts: (id: string) => Promise<ReadonlyArray<JobAttempt>>;
  /** Reads what a job's processor logged with `job.log`, oldest first: up to `limit` lines (100 by default). */
  readonly getLogs: (
    id: string,
    page?: { readonly offset?: number | undefined; readonly limit?: number | undefined },
  ) => Promise<JobLogPage>;
  readonly clearLogs: (id: string) => Promise<void>;
  /**
   * Sets how much of the queue may run, on all workers together, from now on. It replaces all the limits: `{}` lifts them.
   * With a `lane` it gives that lane limits of its own, in place of `perLane`, until undefined takes them away.
   */
  readonly setLimits: {
    (limits: QueueLimits): Promise<void>;
    (limits: LaneLimits | undefined, scope: LaneScope): Promise<void>;
  };
  /** The limits as `setLimits` stored them, with `duration` in milliseconds. */
  readonly getLimits: () => Promise<StoredQueueLimits>;
  /** Lets no worker start a job of this queue, or of one `lane`, for `duration`. Jobs that run already go on. */
  readonly rateLimit: (duration: Duration.Input, scope?: LaneScope) => Promise<void>;
  /** Milliseconds until `rateLimit` and the queue's `rate` let a job start: 0 if they do now. */
  readonly getRateLimitDelay: () => Promise<number>;
  /** Ends what `rateLimit` or a `RateLimitedError` began, and starts the window of the `rate` afresh, of the queue or a lane. */
  readonly clearRateLimit: (scope?: LaneScope) => Promise<void>;
  /** Reads one lane: its jobs, its limits, and whether it is paused or stopped. */
  readonly getLane: (lane: string) => Promise<LaneOverview>;
  /** Lists the lanes that have waiting jobs, by name, a page at a time. */
  readonly listLanes: (page?: LanePageOptions) => Promise<LanePage>;
  /**
   * Has the store count the jobs that end from now on, by the minute, and keep each minute for `keepFor`, up to 366 days.
   * `false` stops it and deletes the counts.
   */
  readonly keepMinuteCounts: (keepFor: Duration.Input | false) => Promise<void>;
  /** The counts of the `last` hour, or as long as you say. Undefined if the queue keeps none. */
  readonly getMinuteCounts: (options?: {
    readonly last?: Duration.Input | undefined;
  }) => Promise<MinuteCounts | undefined>;
  /** The queue's counts and settings, and how long its jobs wait. `MonitorService` reads many queues at once. */
  readonly getOverview: () => Promise<QueueOverview>;
  /** The workers of the queue that are alive, in every process. One that died is listed for up to 30 seconds. */
  readonly getWorkers: () => Promise<ReadonlyArray<LiveWorker>>;
  /** Sends an event of your own, of the type `custom`, to everyone who reads the queue's `events`. */
  readonly publishEvent: (detail: string, options?: { readonly jobId?: string | undefined }) => Promise<void>;
  /**
   * The queue's events from when the loop starts, or from after an event id. Leaving the `for await` loop ends the stream,
   * and closing the app ends the loop.
   */
  readonly events: (options?: EventOptions) => AsyncIterable<QueueEvent>;
  /**
   * The same, but this resolves once it listens, so that nothing is missed of what happens next.
   *
   * ```ts
   * await using events = await queue.subscribe();
   * await queue.dispatch(LeadProcess, { leadId });
   * for await (const event of events) { ... }
   * ```
   */
  readonly subscribe: (options?: EventOptions & WithSignal) => Promise<Subscription<QueueEvent>>;
  /** Stores a schedule that adds jobs of `type`, or changes the one with this id. The workers of the queue run it. */
  readonly upsertSchedule: <U extends T>(
    type: U,
    schedule: StoredScheduleOptions<U['payload']['Type']>,
  ) => Promise<UpsertResult>;
  /**
   * Makes the stored schedules of a named group the ones that are given, and removes the others that it has. For the
   * schedules that the app declares in code, when it starts. A lower `version` than the last one does nothing.
   */
  readonly syncSchedules: (
    group: string,
    schedules: ReadonlyArray<GroupScheduleOptions<T>>,
    options?: { readonly version?: number | undefined },
  ) => Promise<SyncResult>;
  readonly getSchedule: (id: string) => Promise<GroupSchedule<T> | undefined>;
  readonly listSchedules: (page?: SchedulePageOptions) => Promise<SchedulePage<GroupSchedule<T>>>;
  /** Removes a schedule. Jobs that it added stay. Returns false if there is none with this id. */
  readonly removeSchedule: (id: string) => Promise<boolean>;
  /** Adds a job of the schedule now. Its next run stays when it is. */
  readonly triggerSchedule: (id: string) => Promise<AddResult | undefined>;
  readonly pauseSchedule: (id: string) => Promise<boolean>;
  /** Lets a schedule run again from its next due time on. */
  readonly resumeSchedule: (id: string) => Promise<boolean>;
  /** Deletes every job, schedule and setting of this queue. */
  readonly obliterate: () => Promise<void>;
};

export function makePromiseQueue<T extends AnyJobType, Field extends string, Name extends string, Store>(
  group: JobQueueGroup<T, Field, Name, Store>,
  runtime: QueueRuntime,
): PromiseQueue<JobQueueGroup<T, Field, Name, Store>, T> {
  const run = async <A, E>(effect: Effect.Effect<A, E, Store>, signal?: AbortSignal) =>
    await runtime.run(effect, signal);
  return {
    name: group.name,
    dispatch: async (type, payload, options) => await run(group.dispatch(type, payload, options)),
    awaitResult: async (type, id, { signal, ...options } = {}) =>
      await run(group.awaitResult(type, id, options), signal),
    execute: async (type, payload, { signal, ...options } = {}) =>
      await run(group.execute(type, payload, options), signal),
    dispatchMany: async (items) => await run(group.dispatchMany(items)),
    getJob: async (id) => await run(Effect.map(group.getJob(id), Option.getOrUndefined)),
    getJobs: async (state, page) => await run(group.getJobs(state, page)),
    search: async (options) => await run(group.search(options)),
    getCountsByPriority: async () => await run(group.getCountsByPriority()),
    getCounts: async () => await run(group.getCounts()),
    take: async (options) => await takeJob(group, options, runtime),
    pause: async (scope) => await run(scope === undefined ? group.pause() : group.pause(scope)),
    resume: async (scope) => await run(scope === undefined ? group.resume() : group.resume(scope)),
    isPaused: async () => await run(group.isPaused()),
    remove: async (id, options) => await run(group.remove(id, options)),
    removeMany: async (ids) => await run(group.removeMany(ids)),
    retryJob: async (id) => await run(group.retryJob(id)),
    retryJobs: async (options) => await run(group.retryJobs(options)),
    promote: async (id) => await run(group.promote(id)),
    promoteAll: async () => await run(group.promoteAll()),
    changeDelay: async (id, delay) => await run(group.changeDelay(id, delay)),
    changePriority: async (id, priority) => await run(group.changePriority(id, priority)),
    updatePayload: async (type, id, payload) => await run(group.updatePayload(type, id, payload)),
    drain: async (options) => await run(group.drain(options)),
    clean: async (options) => await run(group.clean(options)),
    trimEvents: async (count) => await run(group.trimEvents(count)),
    getDeduplicationJob: async (id) => await run(Effect.map(group.getDeduplicationJob(id), Option.getOrUndefined)),
    releaseDeduplication: async (id) => await run(group.releaseDeduplication(id)),
    cancel: async (id, options) => await run(group.cancel(id, options)),
    cancelByDeduplication: async (id, options) => await run(group.cancelByDeduplication(id, options)),
    getAttempts: async (id) => await run(group.getAttempts(id)),
    getLogs: async (id, page) => await run(group.getLogs(id, page)),
    clearLogs: async (id) => await run(group.clearLogs(id)),
    setLimits: async (limits: QueueLimits | undefined, scope?: LaneScope) =>
      await run(scope === undefined ? group.setLimits(limits ?? {}) : group.setLimits(limits, scope)),
    getLimits: async () => await run(group.getLimits()),
    rateLimit: async (duration, scope) => await run(group.rateLimit(duration, scope)),
    getRateLimitDelay: async () => await run(group.getRateLimitDelay()),
    clearRateLimit: async (scope) =>
      await run(scope === undefined ? group.clearRateLimit() : group.clearRateLimit(scope)),
    getLane: async (lane) => await run(group.getLane(lane)),
    listLanes: async (page) => await run(group.listLanes(page)),
    upsertSchedule: async (type, schedule) => await run(JobScheduler.upsert(group.producer(type), schedule)),
    syncSchedules: async (name, schedules, options) => await run(JobScheduler.sync(group, name, schedules, options)),
    getSchedule: async (id) => await run(Effect.map(JobScheduler.get(group, id), Option.getOrUndefined)),
    listSchedules: async (page) => await run(JobScheduler.list(group, page)),
    removeSchedule: async (id) => await run(JobScheduler.remove(group, id)),
    triggerSchedule: async (id) => await run(Effect.map(JobScheduler.trigger(group, id), Option.getOrUndefined)),
    pauseSchedule: async (id) => await run(JobScheduler.pause(group, id)),
    resumeSchedule: async (id) => await run(JobScheduler.resume(group, id)),
    keepMinuteCounts: async (keepFor) => await run(group.keepMinuteCounts(keepFor)),
    getMinuteCounts: async (options) => await run(group.getMinuteCounts(options)),
    getOverview: async () => await run(group.getOverview()),
    getWorkers: async () => await run(group.getWorkers()),
    publishEvent: async (detail, options) => await run(group.publishEvent(detail, options)),
    events: (options) => runtime.iterate(group.events(options)),
    subscribe: async ({ signal, ...options } = {}) => await runtime.subscribe(group.subscribe(options), signal),
    obliterate: async () => await run(group.obliterate()),
  };
}

/** Injects the `PromiseQueue` of a group registered with `EffectQueueModule.forFeature`. */
export function InjectQueue(group: QueueReference): ParameterDecorator & PropertyDecorator {
  return Inject(getQueueToken(group));
}
