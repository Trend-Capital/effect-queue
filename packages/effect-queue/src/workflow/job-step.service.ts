import { Context, Effect, Option, Schema } from 'effect';
import type { Exit } from 'effect';
import { Activity, DurableDeferred, Workflow } from 'effect/workflow';
import type { WorkflowEngine } from 'effect/workflow';
import type { DispatchOptions } from '../job/job.type.ts';
import type { InvalidJobOptionsError, JobProducer, PreparedJob } from '../queue/job-queue.definition.ts';
import { invalidName } from './workflow-state.util.ts';

/** Leaves room in the job's id, which also holds the workflow's name and the execution's id. */
const MAX_STEP_NAME_LENGTH = 255;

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

/** Options of a step's job. Its id is the engine's to choose: it is how a replay finds the job again. */
export type JobStepOptions = Omit<DispatchOptions, 'jobId' | 'deduplication'>;

/** What `run` needs from the engine. `QueueWorkflowEngine.layer` provides it. */
export class JobStepRunner extends Context.Service<
  JobStepRunner,
  {
    /** Dispatches the step's job unless that was done before, and returns how it ended if it has. */
    readonly start: (step: {
      readonly name: string;
      readonly attempt: number;
      /** The deferred that gets the job's outcome. */
      readonly deferredName: string;
      readonly prepare: (jobId: string) => Effect.Effect<PreparedJob>;
    }) => Effect.Effect<Option.Option<Exit.Exit<string, JobStepError>>, never, WorkflowEngine.WorkflowInstance>;
  }
>()('effect-queue/workflow/JobStepRunner') {}

/**
 * A step of a workflow that runs as a job on a queue, or as a job type of a group (`Work.producer(LeadProcess)`), so it
 * has the queue's own workers, concurrency, rate limit, retries and sandbox. The workflow suspends until the job has
 * finished, and gets its result.
 *
 * ```ts
 * const receipt = yield* JobStep.run(EmailQueue, { name: 'receipt', payload: { to, subject } });
 * ```
 *
 * `name` identifies the step in its workflow, as an activity's does: a replay finds the job it dispatched by it, and
 * two steps with one name are one step. The job is retried by its own `attempts` and `backoff`; when those run out,
 * this fails with a `JobStepError`. `Activity.retry` dispatches a new job for each of its attempts.
 *
 * A payload that does not encode, and invalid options, are defects. Interrupting the workflow does not stop the job.
 */
export function run<P extends Schema.Constraint, R extends Schema.Constraint>(
  target: Pick<JobProducer<P, R>, 'name' | 'payload' | 'result' | 'prepare' | 'decodeResult'>,
  step: {
    readonly name: string;
    readonly payload: P['Type'];
    readonly options?: JobStepOptions | undefined;
  },
): Effect.Effect<
  R['Type'],
  JobStepError,
  | JobStepRunner
  | WorkflowEngine.WorkflowEngine
  | WorkflowEngine.WorkflowInstance
  | P['EncodingServices']
  | R['DecodingServices']
> {
  const { name, options, payload } = step;
  return Effect.gen(function* () {
    const invalid = invalidName(name, MAX_STEP_NAME_LENGTH);
    if (invalid !== undefined) {
      return yield* Effect.die(new RangeError(`JobStep.run: name (${name}) ${invalid}`));
    }
    const runner = yield* JobStepRunner;
    const attempt = yield* Activity.CurrentAttempt;
    const services = yield* Effect.context<P['EncodingServices']>();
    const deferred = DurableDeferred.make(`JobStep/${name}/${attempt}`, {
      success: Schema.String,
      error: JobStepError,
    });
    const prepare = (jobId: string) =>
      (
        target.prepare(payload, { ...options, jobId }) as Effect.Effect<
          PreparedJob,
          Schema.SchemaError | InvalidJobOptionsError,
          P['EncodingServices']
        >
      ).pipe(Effect.orDie, Effect.provideContext(services));
    const known = yield* Workflow.wrapActivityResult(
      // Counted as a running activity, so that a sibling that suspends the run waits until this job is dispatched.
      runner.start({ name, attempt, deferredName: deferred.name, prepare }),
      () => false,
    );
    const result = Option.isSome(known) ? yield* known.value : yield* DurableDeferred.await(deferred);
    return yield* Effect.orDie(target.decodeResult(result));
  }).pipe(Effect.withSpan(name, { attributes: { 'messaging.destination.name': target.name } }));
}
