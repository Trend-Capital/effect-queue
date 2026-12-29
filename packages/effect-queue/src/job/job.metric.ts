// When the queue is a group, every metric below except `jobsStalled` and `jobsCancelled` also carries `job`, the job
// type's name.
import { Metric } from 'effect';

/** How a worker settled a job, the `outcome` attribute of `jobsSettled`. */
export enum JobOutcome {
  COMPLETED = 'completed',
  /** Retried after a failed attempt. */
  RETRIED = 'retried',
  /** Put back without counting an attempt: `RetryLaterError` or interruption. */
  RELEASED = 'released',
  /** Put aside until the children that its handler added are done. */
  SUSPENDED = 'suspended',
  FAILED = 'failed',
  /** Ended because it was asked to be cancelled while it ran, whatever its handler came to. */
  CANCELLED = 'cancelled',
}

/** What the stalled sweep did with a job whose lock expired, the `outcome` attribute of `jobsStalled`. */
export enum StalledOutcome {
  REQUEUED = 'requeued',
  FAILED = 'failed',
  /** It had been asked to be cancelled. */
  CANCELLED = 'cancelled',
}

// From a millisecond to more than two hours.
const SECONDS_BOUNDARIES = Metric.exponentialBoundaries({ start: 0.001, factor: 2, count: 24 });

// Effect's OTLP exporter sends it as the metric's unit, and its Prometheus one leaves it out: the name has it there.
const SECONDS = { unit: 'seconds' };

/** Jobs added, by `queue`. Duplicate ids are not counted. */
export const jobsDispatched = Metric.counter('effect_queue_jobs_dispatched_total', {
  description: 'Jobs added to a queue, excluding duplicate ids',
  incremental: true,
});

/** Settlements, by `queue` and `outcome` (`JobOutcome`). */
export const jobsSettled = Metric.counter('effect_queue_jobs_settled_total', {
  description: 'Jobs settled by workers, by outcome',
  incremental: true,
});

/**
 * Jobs that `cancel` ended while they were not running, by `queue`. The others are the outcome `cancelled` of
 * `jobsSettled` and `jobsStalled`. The jobs that were cancelled along with one above them are not counted.
 */
export const jobsCancelled = Metric.counter('effect_queue_jobs_cancelled_total', {
  description: 'Jobs cancelled while they were not running',
  incremental: true,
});

/** Jobs recovered from crashed or stuck workers, by `queue` and `outcome` (`StalledOutcome`). */
export const jobsStalled = Metric.counter('effect_queue_jobs_stalled_total', {
  description: 'Jobs whose lock expired, requeued, failed or cancelled by the stalled sweep',
  incremental: true,
});

/** How long each attempt's handler ran, in seconds, by `queue`. */
export const jobDuration = Metric.histogram('effect_queue_job_duration_seconds', {
  description: 'Handler run time per attempt, in seconds',
  boundaries: SECONDS_BOUNDARIES,
  attributes: SECONDS,
});

/** How long a job waited between becoming due and its first claim, in seconds, by `queue`. */
export const jobWait = Metric.histogram('effect_queue_job_wait_seconds', {
  description: 'Time from a job becoming due to its first claim, in seconds',
  boundaries: SECONDS_BOUNDARIES,
  attributes: SECONDS,
});

// What `QueueMonitor.record` and `QueueMonitor.prometheus` say of a queue in the store, whichever process looks.

/** Jobs in the store, by `queue` and `state`. */
export const storedJobs = Metric.gauge('effect_queue_stored_jobs', {
  description: 'Jobs in the store, by state',
});

/** How long the job has waited that has done so the longest, in seconds, by `queue`. */
export const oldestWaitingJobAge = Metric.gauge('effect_queue_oldest_waiting_job_age_seconds', {
  description: 'How long the job has waited that has done so the longest, 0 if none waits',
  attributes: SECONDS,
});

/** Whether a queue is paused, 1 or 0, by `queue`. */
export const queuePaused = Metric.gauge('effect_queue_paused', {
  description: 'Whether the queue is paused, 1 or 0',
});

/** Workers that are alive, in every process, by `queue`. */
export const liveWorkers = Metric.gauge('effect_queue_workers', {
  description: 'Workers that are alive, in every process',
});
