import type { Effect } from 'effect';
import type { JobTags } from '../../job/job-metadata.util.ts';
import type { StoredJobOptions } from '../../job/job.type.ts';
import type { AddResult, NewDeduplication, QueueBackendError } from '../queue-backend.service.ts';

/**
 * When a stored schedule is due. Times are epoch milliseconds of the store's clock. It has a `cron` or an `everyMs`. A
 * store keeps it as it is and never reads it: workers work out the due times.
 */
export type ScheduleTiming = {
  readonly cron?: string | undefined;
  /** IANA time zone the cron expression is read in. UTC if there is none. */
  readonly timeZone?: string | undefined;
  /** Due at every multiple of this, counted from `startAt`, or from the Unix epoch. */
  readonly everyMs?: number | undefined;
  /** Not due before this. */
  readonly startAt?: number | undefined;
  /** Not due after this. */
  readonly endAt?: number | undefined;
  /** How often it runs in all. */
  readonly limit?: number | undefined;
  /** A run that would be added later than this after it was due is left out. */
  readonly maxLatenessMs?: number | undefined;
};

/** What a schedule makes its jobs from. */
export type ScheduleTemplate = {
  readonly data: string;
  readonly options: StoredJobOptions;
  readonly priority: number;
  /** `NewJob.isLifo` of its jobs. */
  readonly isLifo?: boolean | undefined;
  readonly deduplication?: NewDeduplication | undefined;
  /** What its jobs can be found by, if anything. */
  readonly tags?: JobTags | undefined;
  /** The name of the job's type, on a queue that holds several. */
  readonly jobName?: string | undefined;
};

/** A schedule as the backend stores it. */
export type ScheduleRecord = ScheduleTemplate & {
  readonly id: string;
  /** Changes with everything that happens to the schedule, and is never used again on this queue. */
  readonly revision: number;
  readonly timing: ScheduleTiming;
  /** The declared group it belongs to, if any. */
  readonly group: string | undefined;
  readonly isPaused: boolean;
  /** When its next run is due. Undefined while it is paused, and once it has ended. */
  readonly dueAt: number | undefined;
  /** How often it ran, without the runs that were left out or triggered. */
  readonly runs: number;
  /** When the last of those runs was due. */
  readonly lastDueAt: number | undefined;
  readonly createdAt: number;
};

export type SchedulePut = ScheduleTemplate &
  Pick<ScheduleRecord, 'id' | 'timing' | 'isPaused'> & {
    /** The revision that `dueAt` was worked out from: 0 for a schedule that must not exist yet. */
    readonly ifRevision: number;
    /** `'now'` is the store's own time. Any other has to be in the future, unless the schedule is due then already. */
    readonly dueAt: number | 'now' | undefined;
  };

export type ScheduleGroupVersion = {
  readonly name: string;
  /** Refused as outdated if the group was last written with a higher one. */
  readonly version: number | undefined;
};

export type PutSchedulesResult =
  | { readonly _tag: 'Stored'; readonly removed: ReadonlyArray<string> }
  /** Something changed since it was read. Nothing was written: read it again. */
  | { readonly _tag: 'Conflict' }
  /** The group belongs to a newer version. Nothing was written. */
  | { readonly _tag: 'Outdated' };

/** What a worker needs to fire a schedule that is due. */
export type DueSchedule = Pick<ScheduleRecord, 'id' | 'revision' | 'runs' | 'timing' | 'jobName'> & {
  readonly dueAt: number;
};

/** One due time of a schedule, dealt with. */
export type Firing = Pick<DueSchedule, 'id' | 'revision' | 'dueAt'> & {
  /** When it is due next, if ever. */
  readonly nextAt: number | undefined;
  /** The run is too late: go on to `nextAt` without a job. */
  readonly isSkipped: boolean;
};

/**
 * - `added`: its job was added.
 * - `absorbed`: the job stands for another one, by its deduplication key.
 * - `skipped`: it was too late.
 * - `refused`: the schedule changed, or another worker was first. Nothing happened.
 */
export type FiringOutcome = 'added' | 'absorbed' | 'skipped' | 'refused';

export type ScheduleOperations = {
  /**
   * Reads schedules, with the store's time: what a change of one is worked out from. With a `group`, also what the store
   * has of that: the version that wrote it last, and the ids of its schedules, in no order.
   */
  readonly getSchedules: (
    queue: string,
    ids: ReadonlyArray<string>,
    group?: string,
  ) => Effect.Effect<
    {
      readonly now: number;
      readonly schedules: ReadonlyArray<ScheduleRecord | undefined>;
      readonly group: { readonly version: number | undefined; readonly ids: ReadonlyArray<string> } | undefined;
    },
    QueueBackendError
  >;

  /** Up to `limit` schedules, of one group or of the queue, sorted by id (in code point order), after the id `after`. */
  readonly listSchedules: (
    queue: string,
    page: { readonly group?: string | undefined; readonly after?: string | undefined; readonly limit: number },
  ) => Effect.Effect<ReadonlyArray<ScheduleRecord>, QueueBackendError>;

  /**
   * Creates or changes schedules, all of them or none. Each `ifRevision` is checked, so whoever works out a due time
   * from what they read never overwrites a run or a change they did not see. A schedule keeps its runs and its group.
   *
   * With a `group`, the schedules join it, and every other schedule of the group is removed in the same step.
   */
  readonly putSchedules: (
    queue: string,
    puts: ReadonlyArray<SchedulePut>,
    group?: ScheduleGroupVersion,
  ) => Effect.Effect<PutSchedulesResult, QueueBackendError>;

  /** Jobs it added stay. Returns false if there is no such schedule. */
  readonly removeSchedule: (queue: string, id: string) => Effect.Effect<boolean, QueueBackendError>;

  /** Takes away its due time. Returns false if there is no such schedule. */
  readonly pauseSchedule: (queue: string, id: string) => Effect.Effect<boolean, QueueBackendError>;

  /** Adds a job of the schedule with the id `jobId`. Its due time and runs stay. Undefined if there is no such schedule. */
  readonly triggerSchedule: (
    queue: string,
    id: string,
    jobId: string,
  ) => Effect.Effect<AddResult | undefined, QueueBackendError>;

  /**
   * Up to `limit` schedules that are due, longest first. With a `spread` above 0, up to 1, the page starts that far into
   * the ones that are due, so that workers that fire at the same time get in each other's way less.
   */
  readonly getDueSchedules: (
    queue: string,
    page: { readonly limit: number; readonly spread: number },
  ) => Effect.Effect<
    {
      readonly now: number;
      readonly schedules: ReadonlyArray<DueSchedule>;
      /** How long until the first schedule of the queue is due: 0 if one is. */
      readonly nextInMs: number | undefined;
    },
    QueueBackendError
  >;

  /**
   * Adds the jobs of due schedules and sets when they are due next, in one atomic step per schedule, or one for all.
   * It only happens if the schedule still has the revision and the due time of the firing. So each due time gives one
   * job, whoever fires it, however often, and whatever became of the job before it. The job's id is
   * `<schedule id>:<due time>`.
   */
  readonly fireSchedules: (
    queue: string,
    firings: ReadonlyArray<Firing>,
  ) => Effect.Effect<
    { readonly outcomes: ReadonlyArray<FiringOutcome>; readonly nextInMs: number | undefined },
    QueueBackendError
  >;
};
