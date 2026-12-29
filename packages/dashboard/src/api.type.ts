// What the API answers with. The page is compiled against these types, so the two cannot drift apart. All times are epoch
// milliseconds of the store's clock.
import type {
  AttemptOutcome,
  AttemptRecording,
  Backoff,
  ChildCounts,
  ChildFailurePolicy,
  EndedCounts,
  JobCounts,
  JobMetadata,
  JobReference,
  JobScheduleReference,
  JobState,
  LaneOverview,
  LiveWorker,
  Retention,
  StoredQueueLimits,
} from '@trendcapital/effect-queue';
import type { DashboardAction } from './action.definition.ts';

export type QueueRow = {
  readonly name: string;
  readonly counts: JobCounts;
  readonly isPaused: boolean;
  readonly limits: StoredQueueLimits;
  readonly oldestWaitingMs: number;
  readonly workers: number;
  /** Whether the queue counts the jobs that end by the minute (`keepMinuteCounts`). */
  readonly isCounting: boolean;
  readonly version: string | undefined;
};

/** `GET queue-api/config` */
export type ConfigResponse = {
  readonly title: string;
  /** How often the page should ask again. */
  readonly refreshMs: number;
  /** What whoever asks may do. */
  readonly actions: ReadonlyArray<DashboardAction>;
};

/** `GET queue-api/overview?filter=` */
export type OverviewResponse = {
  readonly now: number;
  readonly queues: ReadonlyArray<QueueRow>;
  /** How many queues there are beyond those in `queues`, which `filter` can find. */
  readonly omitted: number;
};

/** The jobs that ended in a stretch of time: completed, failed, cancelled. */
export type Bucket = readonly [completed: number, failed: number, cancelled: number];

export type ActivitySeries = {
  /** The start of the first bucket. */
  readonly startsAt: number;
  readonly bucketMs: number;
  /** Oldest first. The last one is not over yet. */
  readonly buckets: ReadonlyArray<Bucket>;
  /** From when on the counts are complete. Before that, a zero says nothing. */
  readonly countedFrom: number;
};

/** `GET queue-api/activity`: the last hour of all queues together, and in short of each. */
export type ActivityResponse = {
  readonly total: ActivitySeries | undefined;
  readonly queues: Readonly<Record<string, ReadonlyArray<Bucket>>>;
  /** Queues that count their jobs and are not in here, as there are too many. */
  readonly omitted: number;
};

/** `GET queue-api/queue?queue=&minutes=` */
export type QueueResponse = {
  readonly now: number;
  readonly queue: QueueRow;
  readonly workers: ReadonlyArray<LiveWorker>;
  /** How long a rate limit holds the queue up. */
  readonly rateLimitDelayMs: number;
  readonly hasWorkflows: boolean;
  /** Whether jobs wait in lanes, or there are limits for each lane. */
  readonly hasLanes: boolean;
  /** Undefined if the queue does not count its jobs. */
  readonly activity: ActivitySeries | undefined;
  readonly ended: { readonly since: number; readonly total: EndedCounts; readonly keepFor: number } | undefined;
};

/** `GET queue-api/lanes?queue=&cursor=`: the lanes that have waiting jobs, or with `&lane=` that one, whatever it has. */
export type LanesResponse = {
  readonly lanes: ReadonlyArray<LaneOverview>;
  readonly next: string | undefined;
};

export type JobRow = {
  readonly id: string;
  /** The job's type, on a queue that holds several. */
  readonly name: string | undefined;
  readonly state: JobState;
  readonly lane: string | undefined;
  readonly priority: number;
  readonly attemptsMade: number;
  readonly maxAttempts: number;
  readonly createdAt: number;
  readonly processAt: number | undefined;
  readonly processedAt: number | undefined;
  readonly finishedAt: number | undefined;
  readonly failedReason: string | undefined;
  readonly progress: string | undefined;
  readonly metadata: JobMetadata | undefined;
  /** The start of its payload. */
  readonly preview: string;
};

/** `GET queue-api/jobs?queue=&state=&name=&metadata=&after=&before=&order=&cursor=` */
export type JobsResponse = {
  readonly now: number;
  readonly jobs: ReadonlyArray<JobRow>;
  /** Where the next page starts. There can be one after a page that is short or empty. */
  readonly next: string | undefined;
};

/** A stored value as indented JSON. */
export type Body = {
  readonly text: string;
  /** The characters of the whole text. More than `text` has if it is cut. */
  readonly length: number;
};

export type ErrorView = {
  readonly tag: string | undefined;
  readonly message: string;
  readonly stack: string | undefined;
  readonly cause: ErrorView | undefined;
  readonly others: ReadonlyArray<ErrorView>;
};

export type AttemptView = {
  readonly number: number;
  readonly outcome: AttemptOutcome;
  readonly startedAt: number;
  readonly endedAt: number;
  readonly worker: string | undefined;
  readonly count: number;
  readonly error: ErrorView | undefined;
};

export type LogsView = {
  readonly lines: ReadonlyArray<{ readonly text: string; readonly at: number; readonly attempt: number }>;
  /** The place of the first of `lines`. */
  readonly offset: number;
  readonly total: number;
  readonly dropped: number;
};

/** `GET queue-api/job?queue=&id=` */
export type JobResponse = {
  readonly now: number;
  readonly job: Omit<JobRow, 'preview' | 'progress'> & {
    readonly queue: string;
    readonly attemptsStarted: number;
    readonly stalledCount: number;
    readonly payload: Body;
    readonly result: Body | undefined;
    readonly error: Body | undefined;
    readonly progress: Body | undefined;
    readonly traceContext: string | undefined;
    readonly deduplicationId: string | undefined;
    readonly parent: JobReference | undefined;
    readonly schedule: JobScheduleReference | undefined;
    readonly backoff: Backoff;
    readonly timeoutMs: number | undefined;
    readonly recordAttempts: AttemptRecording;
    readonly retention: {
      readonly completed: Retention;
      readonly failed: Retention;
      readonly cancelled: Retention;
    };
  };
  readonly attempts: ReadonlyArray<AttemptView>;
  /** The last lines. */
  readonly logs: LogsView;
  readonly children: ChildCounts;
};

export type FlowNode = {
  /** Empty, like the id, for a job on a queue that is not to be seen. */
  readonly queue: string;
  readonly id: string;
  readonly name: string | undefined;
  /** The job's state, or what its parent knows of a job that is deleted, or in a queue that is not to be seen. */
  readonly state: JobState | 'pending';
  /** Undefined for the root. */
  readonly onFailure: ChildFailurePolicy | undefined;
  readonly isStored: boolean;
  readonly failedReason: string | undefined;
  readonly children: ReadonlyArray<FlowNode>;
  /** How many children there are that `children` leaves out. */
  readonly omitted: number;
};

/** `GET queue-api/flow?queue=&id=`: the whole flow that a job is part of, from its root. */
export type FlowResponse = {
  readonly root: FlowNode;
  /** The parent of `root` was deleted, or there were too many levels above it. */
  readonly hasMoreAbove: boolean;
};

export type ScheduleRow = {
  readonly id: string;
  readonly name: string | undefined;
  readonly group: string | undefined;
  readonly cron: string | undefined;
  readonly timeZone: string | undefined;
  readonly everyMs: number | undefined;
  readonly startAt: number | undefined;
  readonly endAt: number | undefined;
  readonly limit: number | undefined;
  readonly isPaused: boolean;
  readonly dueAt: number | undefined;
  readonly runs: number;
  readonly lastDueAt: number | undefined;
  readonly createdAt: number;
  readonly preview: string;
};

/** `GET queue-api/schedules?queue=&cursor=` */
export type SchedulesResponse = {
  readonly now: number;
  readonly schedules: ReadonlyArray<ScheduleRow>;
  readonly next: string | undefined;
};

export type WorkflowRow = {
  readonly workflowName: string;
  readonly executionId: string;
  readonly status: 'running' | 'suspended' | 'suspended-on-failure' | 'succeeded' | 'failed' | 'interrupted';
  readonly startedAt: number | undefined;
};

/** `GET queue-api/workflows?queue=&cursor=` */
export type WorkflowsResponse = {
  readonly now: number;
  readonly executions: ReadonlyArray<WorkflowRow>;
  readonly next: string | undefined;
};

/** `POST queue-api/action` */
export type ActionResponse = {
  /** What the operation answered: a word for one job, or how many jobs it was for. */
  readonly result: string | number;
  /** The id of the job that was added, if one was. */
  readonly jobId?: string | undefined;
  /** It takes long, and goes on in the background. `result` is empty. */
  readonly isUnfinished?: boolean | undefined;
};

/** Any answer that is not a 2xx. */
export type ErrorResponse = { readonly error: string };
