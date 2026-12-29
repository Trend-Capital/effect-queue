// The root entry: the core that every consumer needs. What needs more of Effect is in the subpaths `@trendcapital/effect-queue/redis`,
// `/postgres`, `/sandbox`, `/workflow`, `/relay` and `/testing`, so a consumer only loads (and type checks)
// `effect/persistence`, `effect/sql`, `effect/workers` or `effect/workflow` when it imports one of them.
// Every error that the library fails with is exported by the entry itself, never from a namespace.
export * as JobQueue from './queue/job-queue.definition.ts';
export type {
  DispatchItem,
  EventOptions,
  GroupDispatchItem,
  GroupJob,
  JobPageOptions,
  JobProducer,
  JobQueueGroup,
  PreparedJob,
} from './queue/job-queue.definition.ts';
export type { MinuteCount, MinuteCounts } from './queue/counts.queue.ts';
export type { QueueOverview } from './queue/overview.queue.ts';
export type { LaneLimits, LaneScope, QueueLimits, StoredLaneLimits, StoredQueueLimits } from './queue/limits.queue.ts';
export type { LaneOverview, LanePage, LanePageOptions } from './queue/lanes.queue.ts';
export type { JobSearch, JobSearchPage } from './queue/search.queue.ts';
export type { AwaitResultError, AwaitResultOptions, ExecuteOptions } from './queue/results.queue.ts';
export * as JobFlow from './flow/job-flow.definition.ts';
export type { FlowChild, FlowChildPage, FlowChildPageOptions, OutcomeDecoder } from './flow/child.flow.ts';
export type { AnyJobFlow, FlowJobOptions } from './flow/job-flow.definition.ts';
export type { PreparedFlow } from './flow/prepared-flow.util.ts';
export type { ChildOutcome, RunChildrenMode, RunChildrenOptions, RunChildrenOutput } from './flow/run.flow.ts';
export type { FlowTree, FlowTreeOptions } from './flow/tree.flow.ts';
export type { MetadataOf } from './job/job-definition.util.ts';
export * as JobType from './job/job-type.definition.ts';
export type { JobTypeDefaults } from './job/job-type.definition.ts';
export * as JobWorker from './worker/job.worker.ts';
export { JobWorkerStatus } from './worker/job-worker.type.ts';
export type {
  ActiveJob,
  GroupHandler,
  GroupHandlers,
  GroupJobContext,
  GroupJobLease,
  JobContext,
  JobGroupWorkerOptions,
  JobHandler,
  JobLease,
  JobWorkerOptions,
  JobWorkerState,
  LeaseRevocation,
  SharedConcurrency,
  TakeOptions,
} from './worker/job.worker.ts';
export * as JobScheduler from './scheduler/job.scheduler.ts';
export type { JobSchedulerOptions } from './scheduler/job.scheduler.ts';
export type { JobSchedule } from './scheduler/job-schedule.util.ts';
export type {
  GroupSchedule,
  GroupScheduleOptions,
  ScheduleJobOptions,
  SchedulePage,
  SchedulePageOptions,
  StoredSchedule,
  StoredScheduleOptions,
  SyncResult,
  UnreadableSchedule,
  UpsertResult,
} from './scheduler/stored-schedule.scheduler.ts';
export type { ScheduleTimes } from './scheduler/schedule-timing.util.ts';
export * as QueueMonitor from './monitor/queue-monitor.definition.ts';
export type { QueueSelection } from './monitor/queue-monitor.definition.ts';
export * as JobMetric from './job/job.metric.ts';
export * as QueueStore from './backend/queue-store.definition.ts';
export type { QueueAddress } from './backend/queue-store.definition.ts';
export { StoreLink } from './link/store-link.service.ts';
export type { StoreLinkShape } from './link/store-link.service.ts';
export * as MemoryBackend from './backend/memory.backend.ts';
export type { CancelOptions, CancelResult } from './backend/contract/cancel.type.ts';
export type {
  AddFlowsResult,
  ChildCounts,
  ChildEntry,
  ChildPage,
  DetachResult,
  SuspendResult,
} from './backend/contract/flow.type.ts';
export type { AttemptNote, LogPageOptions } from './backend/contract/history.type.ts';
export type { EndedCounts, StoredCounts } from './backend/contract/counts.type.ts';
export type { StoredOverview } from './backend/contract/overview.type.ts';
export type { LiveWorker, WorkerReport } from './backend/contract/workers.type.ts';
export type { StoredLane } from './backend/contract/lanes.type.ts';
export type { StoredLimits } from './backend/contract/limits.type.ts';
export type {
  CleanableState,
  EditResult,
  FinishedState,
  PromoteResult,
  RemoveResult,
  RetryResult,
} from './backend/contract/control.type.ts';
export type { PriorityCount, RecordSearch, RecordSearchPage } from './backend/contract/search.type.ts';
export type {
  DueSchedule,
  Firing,
  FiringOutcome,
  PutSchedulesResult,
  ScheduleGroupVersion,
  SchedulePut,
  ScheduleRecord,
  ScheduleTemplate,
  ScheduleTiming,
} from './backend/contract/schedule.type.ts';
export type { AwaitedJob, JobEnd } from './backend/contract/results.type.ts';
export { LockLostError, QueueBackend, QueueBackendError } from './backend/queue-backend.service.ts';
export type {
  AddFlowResult,
  AddResult,
  ChildRecord,
  ClaimResult,
  Limiter,
  Lock,
  NewDeduplication,
  NewFlow,
  NewFlowChild,
  NewJob,
  QueueBackendShape,
  StalledResult,
  StateGroup,
  StateGroupPage,
  Waiter,
} from './backend/queue-backend.service.ts';
export {
  AwaitTimeoutError,
  JobCancelledError,
  JobFailedError,
  JobNotFoundError,
  JobRemovedError,
  RateLimitedError,
  RetryLaterError,
  UnrecoverableError,
  WaitForChildrenError,
} from './job/job.error.ts';
export { ChildResultMissingError } from './flow/run.flow.ts';
export { InvalidJobOptionsError } from './queue/invalid-job-options.error.ts';
export { InvalidLimitsError } from './queue/limits.queue.ts';
export { InvalidMinuteCountsError } from './queue/counts.queue.ts';
export { InvalidScheduleError } from './scheduler/stored-schedule.scheduler.ts';
export { InvalidSearchError } from './backend/search.util.ts';
export { JobStalledError } from './worker/stalled.worker.ts';
export { JobTimeoutError } from './worker/process.worker.ts';
export { AttemptOutcome } from './job/job-history.type.ts';
export type { AttemptRecording, JobAttempt, JobError, JobLogLine, JobLogPage } from './job/job-history.type.ts';
export { JobState, QueueEventType } from './job/job.type.ts';
export type {
  Backoff,
  BackoffOptions,
  ChildFailurePolicy,
  ChildWait,
  Deduplication,
  DispatchOptions,
  Job,
  JobCounts,
  JobDefaults,
  JobMetadata,
  JobOrder,
  JobPage,
  JobRecord,
  JobReference,
  JobScheduleReference,
  QueueEvent,
  Retention,
  RetentionOptions,
  StoredJobOptions,
  UnreadableJob,
} from './job/job.type.ts';
