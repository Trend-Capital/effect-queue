import { Effect } from 'effect';
import type { Schema } from 'effect';
import type {
  AddResult,
  QueueBackend,
  QueueBackendError,
  QueueBackendShape,
} from '../backend/queue-backend.service.ts';
import { nameOf } from '../backend/queue-store.definition.ts';
import type { ChildFailurePolicy, DispatchOptions } from '../job/job.type.ts';
import { sendAttributes, spanName } from '../job/messaging-span.util.ts';
import { InvalidJobOptionsError } from '../queue/job-queue.definition.ts';
import type { JobProducer } from '../queue/job-queue.definition.ts';
import type { OutcomeDecoder } from './child.flow.ts';
import { checkStore, countDispatched, flowsIn, repeatedId, toNewFlow } from './prepared-flow.util.ts';
import type { PreparedFlow } from './prepared-flow.util.ts';

export { detach, getChildren, getChildrenPage, removeUnprocessedChildren, streamChildren } from './child.flow.ts';
export { ChildResultMissingError, runChildren, waitForChildren } from './run.flow.ts';
export { getFlow } from './tree.flow.ts';

/** Options of a job in a flow. Its `delay` starts once its children have finished. */
export type FlowJobOptions = Omit<DispatchOptions, 'deduplication'>;

/**
 * A job to dispatch together with the jobs it waits for. `R` is what encoding their payloads needs. `Result`, `E` and
 * `DecodeR` are the job's result and error, and what decoding them needs. `Store` is where its queue is kept.
 */
export type JobFlow<
  out R = never,
  out Result = unknown,
  out E = unknown,
  out DecodeR = unknown,
  out Store = QueueBackend,
> = {
  /** The queue that the job is on. */
  readonly queue: string;
  /** The name of its store. */
  readonly store: string;
  readonly backend: Effect.Effect<QueueBackendShape, never, Store>;
  readonly prepare: Effect.Effect<PreparedFlow, Schema.SchemaError | InvalidJobOptionsError, R>;
  readonly outcome: OutcomeDecoder<Result, E, DecodeR>;
};

/** A job of a flow, whatever it needs and wherever it is kept. */
export type AnyJobFlow<R = unknown> = JobFlow<R, unknown, unknown, unknown, unknown>;

type ServicesOf<Flow> = Flow extends AnyJobFlow<infer R> ? R : never;

/**
 * Describes a job of a flow, on a queue or on a job type of a group (`Work.producer(LeadProcess)`). It is stored at
 * once, but no worker gets it before all of its `children` have finished. They can be on other queues, and can have
 * children of their own.
 *
 * `onFailure` says what this job's failure means for its parent, see `ChildFailurePolicy`. By default it fails the parent.
 */
export function job<
  P extends Schema.Constraint,
  R extends Schema.Constraint,
  E extends Schema.Constraint,
  const Children extends ReadonlyArray<AnyJobFlow> = readonly [],
  Store = QueueBackend,
>(
  target: Pick<
    JobProducer<P, R, E, Store>,
    'name' | 'store' | 'payload' | 'result' | 'error' | 'prepare' | 'decodeResult' | 'decodeError'
  >,
  payload: P['Type'],
  config: {
    readonly options?: FlowJobOptions | undefined;
    readonly children?: Children | undefined;
    readonly onFailure?: ChildFailurePolicy | undefined;
  } = {},
): JobFlow<
  P['EncodingServices'] | ServicesOf<Children[number]>,
  R['Type'],
  E['Type'],
  R['DecodingServices'] | E['DecodingServices'],
  Store
> {
  const children = (config.children ?? []) as ReadonlyArray<AnyJobFlow<ServicesOf<Children[number]>>>;
  const store = nameOf(target.store);
  return {
    queue: target.name,
    store,
    backend: Effect.service(target.store),
    outcome: target,
    prepare: Effect.gen(function* () {
      const prepared = yield* target.prepare(payload, config.options);
      if (prepared.job.deduplication !== undefined) {
        return yield* new InvalidJobOptionsError({ message: 'a job in a flow cannot have a deduplication key' });
      }
      yield* checkStore(store, children);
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
export function dispatch<R, Store = QueueBackend>(
  flow: JobFlow<R, unknown, unknown, unknown, Store>,
): Effect.Effect<AddResult, QueueBackendError | Schema.SchemaError | InvalidJobOptionsError, Store | R> {
  return Effect.map(dispatchMany([flow]), ([result]) => result as AddResult);
}

/**
 * Adds many flows in one atomic step, and returns the id of each root, in order. A flow whose root exists is left out, with
 * `isDuplicate` true. If the id of a job below a new root exists, or two of the jobs have the same id, nothing at all is
 * added and the dispatch fails. The roots have to be in one store.
 */
export function dispatchMany<R = never, Store = QueueBackend>(
  flows: ReadonlyArray<JobFlow<R, unknown, unknown, unknown, Store>>,
): Effect.Effect<ReadonlyArray<AddResult>, QueueBackendError | Schema.SchemaError | InvalidJobOptionsError, Store | R> {
  const [first] = flows;
  // A batch for several queues has no destination to name.
  const queue = flows.every((flow) => flow.queue === first?.queue) ? first?.queue : undefined;
  return Effect.gen(function* () {
    if (first === undefined) {
      return [];
    }
    yield* checkStore(first.store, flows);
    const backend = yield* first.backend;
    const roots = yield* Effect.forEach(flows, (flow) => flow.prepare);
    yield* Effect.annotateCurrentSpan(sendAttributes({ queue, count: flowsIn(roots).length }));
    const repeated = repeatedId(roots);
    if (repeated !== undefined) {
      return yield* new InvalidJobOptionsError({ message: repeated });
    }
    const added = yield* backend.addFlows(roots.map(toNewFlow));
    if (added._tag === 'Conflict') {
      return yield* new InvalidJobOptionsError({
        message: `the flow's job ${added.id} on ${added.queue} exists already`,
      });
    }
    const results = roots.map((root, i) => ({ id: root.job.id, isDuplicate: added.isDuplicate[i] === true }));
    yield* countDispatched(roots.filter((_, i) => results[i]?.isDuplicate === false));
    return results;
  }).pipe(Effect.withSpan(spanName('send', queue), { kind: 'producer' }));
}
