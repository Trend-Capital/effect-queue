import { Schema } from 'effect';

/**
 * The job of a step failed for good, or was removed before it finished. It has a schema, so a workflow can have it in
 * its own `error`.
 */
export class JobStepError extends Schema.TaggedError<JobStepError, { readonly brand: unique symbol }>()(
  'JobStepError',
  {
    queue: Schema.String,
    jobId: Schema.String,
    /** The job's `failedReason`. */
    reason: Schema.String,
  },
) {
  public override get message(): string {
    return `Job ${this.jobId} on ${this.queue} failed: ${this.reason}`;
  }
}
