/** What a run of a job failed with, as data. `job-error.util.ts` says how much of it is kept. */
export type JobError = {
  /** The error's `_tag` or name. Undefined for what is not an error, such as a string. */
  readonly tag?: string | undefined;
  readonly message: string;
  /**
   * Where it was thrown, one frame to a line, without the frames inside Effect. The spans that the error passed through
   * come last. Undefined for an error without a stack.
   */
  readonly stack?: string | undefined;
  /** The error that caused this one. */
  readonly cause?: JobError | undefined;
  /** What else failed: the errors of an `AggregateError`, or of the fibers that failed next to this one. */
  readonly others?: ReadonlyArray<JobError> | undefined;
};

/** How a run of a job ended. */
export enum AttemptOutcome {
  /** Only recorded with `recordAttempts: 'all'`. */
  COMPLETED = 'completed',
  /** The job went on to wait for its children. Only recorded with `recordAttempts: 'all'`. */
  SUSPENDED = 'suspended',
  /** It failed, and the job was put back to be tried again. */
  RETRIED = 'retried',
  /** It failed, and the job with it. */
  FAILED = 'failed',
  /** The job was put back without counting the attempt: `RetryLaterError`, `RateLimitedError`, or a worker that shut down. */
  RELEASED = 'released',
  /** Its worker stopped renewing the lock: it crashed, or was cut off from the store. */
  STALLED = 'stalled',
  /** The job was to be cancelled, whatever the run itself came to. */
  CANCELLED = 'cancelled',
}

/** One run of a job. */
export type JobAttempt = {
  /** 1 for the first time the job was claimed, and one more each time since, also after `retryJob`. */
  readonly number: number;
  readonly outcome: AttemptOutcome;
  readonly startedAt: number;
  readonly endedAt: number;
  /** The worker that ran it, unless the store was not told: a stalled run ends without its worker. */
  readonly worker: string | undefined;
  readonly error: JobError | undefined;
  /**
   * Runs that end as `released` one after another are one entry, which describes the last of them: this is how many. It
   * is 1 for every other outcome.
   */
  readonly count: number;
};

/** Which runs `getAttempts` finds later: those that did not complete, all of them, or none. */
export type AttemptRecording = 'failed' | 'all' | 'none';

export const ATTEMPT_RECORDINGS: ReadonlyArray<AttemptRecording> = ['failed', 'all', 'none'];

export type JobLogLine = {
  readonly text: string;
  /** When the store got it. */
  readonly at: number;
  /** The run that wrote it: `JobAttempt.number`. */
  readonly attempt: number;
};

/** A page of a job's log. */
export type JobLogPage = {
  /** Oldest first. */
  readonly lines: ReadonlyArray<JobLogLine>;
  /** The lines there are, which `offset` counts from the oldest of. */
  readonly total: number;
  /** The older lines that are gone, because the job logged more than `keepLogs`. */
  readonly dropped: number;
};

/** The most runs that are kept of a job: the last ones. */
export const MAX_ATTEMPTS_KEPT = 20;
/** The most lines that are kept of a job's log, unless it has a `keepLogs`. */
export const DEFAULT_KEEP_LOGS = 1_000;
