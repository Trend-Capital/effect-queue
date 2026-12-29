import { Effect, Option } from 'effect';
import type { Schema } from 'effect';
import { flattenFlow } from '../backend/backend.util.ts';
import { QueueBackend } from '../backend/queue-backend.service.ts';
import type { AddResult, NewFlow, QueueBackendError } from '../backend/queue-backend.service.ts';
import { count } from '../job/job-metric.util.ts';
import { jobsDispatched } from '../job/job.metric.ts';
import type { ChildFailurePolicy, DispatchOptions } from '../job/job.type.ts';
import { InvalidJobOptionsError } from '../queue/job-queue.definition.ts';
import type { JobProducer, JobQueue, PreparedJob } from '../queue/job-queue.definition.ts';

/** Options of a job in a flow. Its `delay` starts once its children have finished. */
export type FlowJobOptions = Omit<DispatchOptions, 'deduplication'>;

type PreparedFlow = PreparedJob & {
  readonly onFailure: ChildFailurePolicy;
  readonly children: ReadonlyArray<PreparedFlow>;
};

/** A job to dispatch together with the jobs it waits for. `R` is what encoding their payloads needs. */
export type JobFlow<out R = never> = {
  readonly prepare: Effect.Effect<PreparedFlow, Schema.SchemaError | InvalidJobOptionsError, R>;
};

type ServicesOf<Flow> = Flow extends JobFlow<infer R> ? R : never;

/** What a parent knows of one of its children. */
export type FlowChild<Result, E = never> = {
  readonly id: string;
  readonly onFailure: ChildFailurePolicy;
} & (
  | { readonly state: 'pending' }
  | { readonly state: 'completed'; readonly result: Result }
  /** It failed for good, was cancelled, or was removed before it finished. `error` is set if the `error` schema fits. */
  | { readonly state: 'failed'; readonly failedReason: string; readonly error: E | undefined }
);

/**
 * Describes a job of a flow, on a queue or on a job type of a group (`Work.producer(LeadProcess)`). It is stored at
 * once, but no worker gets it before all of its `children` have finished. They can be on other queues, and can have
 * children of their own.
 *
 * `onFailure` says what this job's failure means for its parent: `fail` (the default) fails the parent at once, and
 * `ignore` lets it run, to find the failure in `getChildren`.
 */
export function job<P extends Schema.Constraint, const Children extends ReadonlyArray<JobFlow<unknown>> = readonly []>(
  target: Pick<JobProducer<P>, 'payload' | 'prepare'>,
  payload: P['Type'],
  config: {
    readonly options?: FlowJobOptions | undefined;
    readonly children?: Children | undefined;
    readonly onFailure?: ChildFailurePolicy | undefined;
  } = {},
): JobFlow<P['EncodingServices'] | ServicesOf<Children[number]>> {
  const children = (config.children ?? []) as ReadonlyArray<JobFlow<ServicesOf<Children[number]>>>;
  return {
    prepare: Effect.gen(function* () {
      const prepared = yield* target.prepare(payload, config.options);
      if (prepared.job.deduplication !== undefined) {
        return yield* new InvalidJobOptionsError({ message: 'a job in a flow cannot have a deduplication key' });
      }
      return {
        ...prepared,
        onFailure: config.onFailure ?? 'fail',
        children: yield* Effect.forEach(children, (child) => child.prepare),
      };
    }),
  };
}

/**
 * Adds every job of a flow in one atomic step, and returns the id of its root. If a job with the root's id exists,
 * nothing is added and `isDuplicate` is true. If only the id of a job below it exists, nothing is added and the
 * dispatch fails: that job may have finished already, or belong to another parent.
 */
export function dispatch<R>(
  flow: JobFlow<R>,
): Effect.Effect<AddResult, QueueBackendError | Schema.SchemaError | InvalidJobOptionsError, QueueBackend | R> {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    const root = yield* flow.prepare;
    const newFlow = toNewFlow(root);
    const entries = flattenFlow(newFlow);
    yield* Effect.annotateCurrentSpan({ queue: root.queue, count: entries.length });
    const seen = new Set<string>();
    for (const entry of entries) {
      const key = JSON.stringify([entry.queue, entry.job.id]);
      if (seen.has(key)) {
        return yield* new InvalidJobOptionsError({
          message: `two jobs of the flow have the id ${entry.job.id} on ${entry.queue}`,
        });
      }
      seen.add(key);
    }
    const result = yield* backend.addFlow(newFlow);
    if (result._tag === 'Conflict') {
      return yield* new InvalidJobOptionsError({
        message: `the flow's job ${result.id} on ${result.queue} exists already`,
      });
    }
    if (result._tag === 'Added') {
      yield* countDispatched(root);
    }
    return { id: root.job.id, isDuplicate: result._tag === 'Duplicate' };
  }).pipe(Effect.withSpan('effect-queue.dispatch', { kind: 'producer' }));
}

/**
 * The children of a job that are on one queue, in the order they were dispatched, with their results. A handler calls
 * it with its own job's id to read what it waited for. For a group, pass `Work.queue`: a result carries its type's
 * name. The outcomes are stored with the parent, so they are there even if the children have been deleted.
 */
export function getChildren<R extends Schema.Constraint, E extends Schema.Constraint>(
  parent: { readonly name: string },
  parentId: string,
  child: Pick<JobQueue<Schema.Constraint, R, E>, 'name' | 'result' | 'error' | 'decodeResult' | 'decodeError'>,
): Effect.Effect<
  ReadonlyArray<FlowChild<R['Type'], E['Type']>>,
  QueueBackendError | Schema.SchemaError,
  QueueBackend | R['DecodingServices'] | E['DecodingServices']
> {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    const records = yield* backend.getChildren(parent.name, parentId);
    return yield* Effect.forEach(
      records.filter((record) => record.queue === child.name),
      ({ error, failedReason, id, onFailure, result, state }) =>
        Effect.gen(function* (): Effect.fn.Return<
          FlowChild<R['Type'], E['Type']>,
          Schema.SchemaError,
          R['DecodingServices'] | E['DecodingServices']
        > {
          switch (state) {
            case 'pending':
              return { id, onFailure, state };
            case 'completed':
              return { id, onFailure, state, result: yield* child.decodeResult(result ?? 'null') };
            case 'failed':
              return {
                id,
                onFailure,
                state,
                failedReason: failedReason ?? '',
                error: error === undefined ? undefined : Option.getOrUndefined(yield* child.decodeError(error)),
              };
          }
        }),
    );
  });
}

function toNewFlow({ children, job, queue }: PreparedFlow): NewFlow {
  return { queue, job, children: children.map((child) => ({ ...toNewFlow(child), onFailure: child.onFailure })) };
}

function countDispatched(flow: PreparedFlow): Effect.Effect<void> {
  const { jobName, queue } = flow;
  return Effect.andThen(
    count(jobsDispatched, jobName === undefined ? { queue } : { queue, job: jobName }, 1),
    Effect.forEach(flow.children, countDispatched, { discard: true }),
  );
}
