import { Clock, Data, Effect, Formatter, Option, Schema, Stream } from 'effect';
import { QueueBackend } from '../backend/queue-backend.service.ts';
import type {
  AddResult,
  NewDeduplication,
  NewJob,
  QueueBackendError,
  RemoveResult,
} from '../backend/queue-backend.service.ts';
import { bytesOver, idOfKey, invalidJobTraits, keyOfType } from '../job/job-definition.util.ts';
import type { JobTraits } from '../job/job-definition.util.ts';
import { generateJobId, invalidJobId } from '../job/job-id.util.ts';
import { count } from '../job/job-metric.util.ts';
import { invalidDeduplication, invalidJobOptions, toMillis, toStoredOptions } from '../job/job-options.util.ts';
import { invalidPriority } from '../job/job-priority.util.ts';
import { invalidJobTypeDefaults, withDefaults } from '../job/job-type.definition.ts';
import type { Any as AnyJobType, JobTypeDefaults } from '../job/job-type.definition.ts';
import { jobsDispatched } from '../job/job.metric.ts';
import { DEFAULT_JOB_OPTIONS } from '../job/job.type.ts';
import type {
  Deduplication,
  DispatchOptions,
  Job,
  JobCounts,
  JobDefaults,
  JobPage,
  JobRecord,
  JobState,
  QueueEvent,
  StoredJobOptions,
} from '../job/job.type.ts';
import { currentTraceContext } from '../job/trace-context.util.ts';
import { cancelMethods } from './cancel.queue.ts';
import type { CancelMethods } from './cancel.queue.ts';
import { invalidQueueName } from './queue-name.util.ts';

export { MAX_PRIORITY } from '../job/job-priority.util.ts';
export { DEFAULT_JOB_OPTIONS } from '../job/job.type.ts';

export class InvalidJobOptionsError extends Data.TaggedError('InvalidJobOptionsError')<{
  readonly message: string;
}> {}

export type DispatchItem<Payload> = {
  readonly payload: Payload;
  readonly options?: DispatchOptions | undefined;
};

/** A job as `dispatch` would store it, with the queue it goes to. */
export type PreparedJob = {
  readonly queue: string;
  /** The name of the job's type, on a queue that holds several. */
  readonly jobName: string | undefined;
  readonly job: NewJob;
};

/**
 * A typed queue. It holds no state: every method reads or writes through the `QueueBackend` in context, so the same
 * definition serves producers, workers and dashboards in any process.
 */
export type JobQueue<
  P extends Schema.Constraint,
  R extends Schema.Constraint,
  E extends Schema.Constraint = typeof Schema.Never,
> = CancelMethods & {
  readonly name: string;
  readonly payload: P;
  readonly result: R;
  /** `Schema.Never` for a queue without an `error` schema. */
  readonly error: E;
  readonly defaults: StoredJobOptions;

  /**
   * Adds a job. With a custom `jobId` that already exists, or a `deduplication` key that another job holds, nothing is
   * added and `isDuplicate` is true.
   */
  readonly dispatch: (
    payload: P['Type'],
    options?: DispatchOptions,
  ) => Effect.Effect<
    AddResult,
    QueueBackendError | Schema.SchemaError | InvalidJobOptionsError,
    QueueBackend | P['EncodingServices']
  >;

  /** Adds many jobs in one atomic call. */
  readonly dispatchMany: (
    items: ReadonlyArray<DispatchItem<P['Type']>>,
  ) => Effect.Effect<
    ReadonlyArray<AddResult>,
    QueueBackendError | Schema.SchemaError | InvalidJobOptionsError,
    QueueBackend | P['EncodingServices']
  >;

  /** Checks and encodes a job without adding it. `JobFlow` builds its flows from these. */
  readonly prepare: (
    payload: P['Type'],
    options?: DispatchOptions,
  ) => Effect.Effect<PreparedJob, Schema.SchemaError | InvalidJobOptionsError, P['EncodingServices']>;

  /** Reads one job. Fails with a SchemaError for a job that the schemas cannot decode. */
  readonly getJob: (
    id: string,
  ) => Effect.Effect<
    Option.Option<Job<P['Type'], R['Type'], E['Type']>>,
    QueueBackendError | Schema.SchemaError,
    QueueBackend | P['DecodingServices'] | R['DecodingServices'] | E['DecodingServices']
  >;

  /**
   * Reads a page of the jobs in a state, of up to `limit` jobs (100 by default). Jobs that the schemas cannot decode
   * are in the page's `unreadable`, and count for `offset` and `limit` like the others.
   */
  readonly getJobs: (
    state: JobState,
    page?: { readonly offset?: number; readonly limit?: number },
  ) => Effect.Effect<
    JobPage<Job<P['Type'], R['Type'], E['Type']>>,
    QueueBackendError,
    QueueBackend | P['DecodingServices'] | R['DecodingServices'] | E['DecodingServices']
  >;

  readonly getCounts: () => Effect.Effect<JobCounts, QueueBackendError, QueueBackend>;
  readonly pause: () => Effect.Effect<void, QueueBackendError, QueueBackend>;
  readonly resume: () => Effect.Effect<void, QueueBackendError, QueueBackend>;
  readonly isPaused: () => Effect.Effect<boolean, QueueBackendError, QueueBackend>;
  /** Removes a job that is not active, and frees its deduplication key. */
  readonly remove: (id: string) => Effect.Effect<RemoveResult, QueueBackendError, QueueBackend>;
  /** The id of the job that holds a deduplication key. */
  readonly getDeduplicationJob: (id: string) => Effect.Effect<Option.Option<string>, QueueBackendError, QueueBackend>;
  /**
   * Frees a deduplication key before its time, and returns whether a job held it. A `keep-last` dispatch that was
   * waiting for the running job is added at once.
   */
  readonly releaseDeduplication: (id: string) => Effect.Effect<boolean, QueueBackendError, QueueBackend>;
  /**
   * Moves a failed job back to waiting with its attempts reset. If its failure failed its parent in a flow, the parent
   * waits for it again. A parent that failed because of a child returns false: retry the child.
   */
  readonly retryJob: (id: string) => Effect.Effect<boolean, QueueBackendError, QueueBackend>;
  readonly events: (options?: {
    readonly after?: string | undefined;
  }) => Stream.Stream<QueueEvent, QueueBackendError, QueueBackend>;
  /** Deletes every job and setting of this queue. */
  readonly obliterate: () => Effect.Effect<void, QueueBackendError, QueueBackend>;

  /** Encodes a value with the payload schema, as stored. Used by workers and sandboxes. */
  readonly encodePayload: (payload: P['Type']) => Effect.Effect<string, Schema.SchemaError, P['EncodingServices']>;
  readonly decodePayload: (data: string) => Effect.Effect<P['Type'], Schema.SchemaError, P['DecodingServices']>;
  readonly encodeResult: (result: R['Type']) => Effect.Effect<string, Schema.SchemaError, R['EncodingServices']>;
  readonly decodeResult: (data: string) => Effect.Effect<R['Type'], Schema.SchemaError, R['DecodingServices']>;
  /** A handler's failure as it is stored, or none if the `error` schema does not fit it, or there is none. */
  readonly encodeError: (error: unknown) => Effect.Effect<Option.Option<string>, never, E['EncodingServices']>;
  /** None if the schema does not fit what is stored, as after a change of it. */
  readonly decodeError: (data: string) => Effect.Effect<Option.Option<E['Type']>, never, E['DecodingServices']>;
  readonly retryable: ((error: E['Type']) => boolean) | undefined;
};

/**
 * Defines a queue. `name` identifies it in the store, so producers and workers must agree on it; queue names are
 * noun-first by convention (`email-send`).
 *
 * `error` is the schema of the failures that a handler is expected to have. One that fits is stored with the failed job, for
 * `awaitResult`, `getJob` and `JobFlow.getChildren` to give back typed. Handlers can still fail with anything.
 *
 * Throws a RangeError for invalid defaults, an invalid `maxPayloadBytes`, or a name that is empty, longer than 255
 * characters, or contains a control character, `{` or `}`.
 */
export function define<
  P extends Schema.Constraint,
  R extends Schema.Constraint = typeof Schema.Void,
  E extends Schema.Constraint = typeof Schema.Never,
>(config: QueueConfig<P, R, E> & JobTraits<P, E>): JobQueue<P, R, E> {
  const { idempotencyKey, maxPayloadBytes, retryable } = config;
  const invalidTraits = invalidJobTraits(config);
  if (invalidTraits !== undefined) {
    throw new RangeError(`JobQueue.define(${config.name}): ${invalidTraits}`);
  }
  return make(config, {
    jobNameOf: () => undefined,
    keyOf: (payload) => (idempotencyKey === undefined ? undefined : [idempotencyKey(payload)]),
    maxBytesOf: () => maxPayloadBytes ?? Infinity,
    retryable,
  });
}

type QueueConfig<P extends Schema.Constraint, R extends Schema.Constraint, E extends Schema.Constraint> = {
  readonly name: string;
  readonly payload: P;
  readonly result?: R;
  readonly error?: E;
  readonly defaults?: JobDefaults;
};

/** What depends on the type of a job, on a queue that holds several. */
type PayloadTraits<P extends Schema.Constraint, E extends Schema.Constraint> = {
  /** The name of the job type, for the metrics and span of a dispatch. */
  readonly jobNameOf: (payload: P['Type']) => string | undefined;
  /** The payload's idempotency key, or undefined if its job type has none. */
  readonly keyOf: (payload: P['Type']) => readonly [key: string] | undefined;
  readonly maxBytesOf: (payload: P['Type']) => number;
  readonly retryable: ((error: E['Type']) => boolean) | undefined;
};

function make<P extends Schema.Constraint, R extends Schema.Constraint, E extends Schema.Constraint>(
  config: QueueConfig<P, R, E>,
  { jobNameOf, keyOf, maxBytesOf, retryable }: PayloadTraits<P, E>,
): JobQueue<P, R, E> {
  const name = config.name;
  const invalidName = invalidQueueName(name);
  if (invalidName !== undefined) {
    throw new RangeError(`JobQueue.define: ${invalidName}`);
  }
  const resultSchema = (config.result ?? Schema.Void) as R;
  const errorSchema = (config.error ?? Schema.Never) as E;
  const defaults = toStoredOptions(DEFAULT_JOB_OPTIONS, config.defaults ?? {});
  const invalidDefaults = invalidJobOptions(defaults);
  if (invalidDefaults !== undefined) {
    throw new RangeError(`JobQueue.define(${name}): ${invalidDefaults}`);
  }
  // fromJsonString over the JSON codec: one schema that parses, decodes, encodes and serialises the stored string.
  const payloadJson = Schema.fromJsonString(Schema.toCodecJson(config.payload));
  const resultJson = Schema.fromJsonString(Schema.toCodecJson(resultSchema));
  const encodePayload = Schema.encodeUnknownEffect(payloadJson) as (
    payload: P['Type'],
  ) => Effect.Effect<string, Schema.SchemaError, P['EncodingServices']>;
  const decodePayload = Schema.decodeUnknownEffect(payloadJson) as (
    data: string,
  ) => Effect.Effect<P['Type'], Schema.SchemaError, P['DecodingServices']>;
  const encodeResult = Schema.encodeUnknownEffect(resultJson) as (
    result: R['Type'],
  ) => Effect.Effect<string, Schema.SchemaError, R['EncodingServices']>;
  const decodeResult = Schema.decodeUnknownEffect(resultJson) as (
    data: string,
  ) => Effect.Effect<R['Type'], Schema.SchemaError, R['DecodingServices']>;

  const errorJson = Schema.fromJsonString(Schema.toCodecJson(errorSchema));
  const hasErrors = config.error !== undefined;
  const encodeFitting = Schema.encodeUnknownEffect(errorJson) as (
    error: unknown,
  ) => Effect.Effect<string, Schema.SchemaError, E['EncodingServices']>;
  const decodeFitting = Schema.decodeUnknownEffect(errorJson) as (
    data: string,
  ) => Effect.Effect<E['Type'], Schema.SchemaError, E['DecodingServices']>;
  // A defect in a transformation of the schema also only means that it does not fit: there is the text to fall back on.
  const encodeError: JobQueue<P, R, E>['encodeError'] = (error) =>
    hasErrors ? Effect.catchCause(Effect.asSome(encodeFitting(error)), () => Effect.succeedNone) : Effect.succeedNone;
  const decodeError: JobQueue<P, R, E>['decodeError'] = (data) =>
    hasErrors ? Effect.catchCause(Effect.asSome(decodeFitting(data)), () => Effect.succeedNone) : Effect.succeedNone;

  /** The id that a payload's idempotency key gives its job, or a new one. */
  const makeId = (payload: P['Type'], now: number): Effect.Effect<string, InvalidJobOptionsError> => {
    const key = keyOf(payload);
    return key === undefined
      ? Effect.succeed(generateJobId(now))
      : idOfKey(key[0]).pipe(
          Effect.filterOrFail(
            (id) => id !== undefined,
            () => new InvalidJobOptionsError({ message: 'idempotencyKey must return a non-empty string' }),
          ),
        );
  };

  const toNewJob = (item: DispatchItem<P['Type']>, now: number, traceContext: string | undefined) =>
    Effect.gen(function* () {
      const options = item.options ?? {};
      const resolved = yield* resolveOptions(defaults, options);
      const data = yield* encodePayload(item.payload);
      const maxBytes = maxBytesOf(item.payload);
      const bytes = bytesOver(data, maxBytes);
      if (bytes !== undefined) {
        return yield* new InvalidJobOptionsError({
          message: `the payload takes ${bytes} bytes, and maxPayloadBytes is ${maxBytes}`,
        });
      }
      return {
        ...resolved,
        id: options.jobId ?? (yield* makeId(item.payload, now)),
        data,
        traceContext,
      } satisfies NewJob;
    });

  const dispatchMany = (items: ReadonlyArray<DispatchItem<P['Type']>>) => {
    const jobNames = items.map((item) => jobNameOf(item.payload));
    const [firstName] = jobNames;
    const isOneType = firstName !== undefined && jobNames.every((jobName) => jobName === firstName);
    return Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const now = yield* Clock.currentTimeMillis;
      const traceContext = yield* currentTraceContext;
      const jobs = yield* Effect.forEach(items, (item) => toNewJob(item, now, traceContext));
      const results = yield* backend.add(name, jobs);
      const added = jobNames.filter((_, i) => results[i]?.isDuplicate === false);
      for (const jobName of new Set(added)) {
        const amount = added.filter((other) => other === jobName).length;
        yield* count(jobsDispatched, jobName === undefined ? { queue: name } : { queue: name, job: jobName }, amount);
      }
      return results;
    }).pipe(
      Effect.withSpan('effect-queue.dispatch', {
        kind: 'producer',
        attributes: { queue: name, count: items.length, ...(isOneType ? { jobName: firstName } : {}) },
      }),
    );
  };

  const decodeJob = (record: JobRecord) =>
    Effect.gen(function* () {
      const { data, error, progress, result, ...rest } = record;
      return {
        ...rest,
        payload: yield* decodePayload(data),
        result: result === undefined ? undefined : yield* decodeResult(result),
        error: error === undefined ? undefined : Option.getOrUndefined(yield* decodeError(error)),
        progress: progress === undefined ? undefined : safeParse(progress),
      } satisfies Job<P['Type'], R['Type'], E['Type']>;
    });

  const withBackend = <A, E>(f: (backend: QueueBackend['Service']) => Effect.Effect<A, E>) =>
    Effect.flatMap(Effect.service(QueueBackend), f);

  return {
    name,
    payload: config.payload,
    result: resultSchema,
    error: errorSchema,
    retryable,
    defaults,
    dispatch: (payload, options) =>
      Effect.map(dispatchMany([{ payload, options }]), ([result]) => result ?? { id: '', isDuplicate: false }),
    dispatchMany,
    prepare: (payload, options) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        const job = yield* toNewJob({ payload, options }, now, yield* currentTraceContext);
        return { queue: name, jobName: jobNameOf(payload), job };
      }),
    getJob: (id) =>
      withBackend((backend) => backend.getJob(name, id)).pipe(
        Effect.flatMap(
          Option.match({
            onNone: () => Effect.succeedNone,
            onSome: (record) => Effect.asSome(decodeJob(record)),
          }),
        ),
      ),
    getJobs: (state, page) =>
      withBackend((backend) =>
        backend.getJobs(name, state, {
          offset: Math.max(0, Math.floor(page?.offset ?? 0)),
          // The stores take a whole number only, so `limit: Infinity`, for every job, becomes the largest one.
          limit: Math.min(Number.MAX_SAFE_INTEGER, Math.max(0, Math.floor(page?.limit ?? 100))),
        }),
      ).pipe(
        Effect.flatMap((records) =>
          Effect.partition(records, (record) => Effect.mapError(decodeJob(record), (error) => ({ record, error }))),
        ),
        Effect.map(([jobs, unreadable]) => ({ jobs, unreadable })),
      ),
    getCounts: () => withBackend((backend) => backend.getCounts(name)),
    pause: () => withBackend((backend) => backend.pause(name)),
    resume: () => withBackend((backend) => backend.resume(name)),
    isPaused: () => withBackend((backend) => backend.isPaused(name)),
    remove: (id) => withBackend((backend) => backend.remove(name, id)),
    getDeduplicationJob: (id) =>
      Effect.map(
        withBackend((backend) => backend.getDeduplicationJob(name, id)),
        Option.fromUndefinedOr,
      ),
    releaseDeduplication: (id) => withBackend((backend) => backend.releaseDeduplication(name, id)),
    retryJob: (id) => withBackend((backend) => backend.retryJob(name, id)),
    events: (options) =>
      Stream.unwrap(Effect.map(Effect.service(QueueBackend), (backend) => backend.events(name, options))),
    obliterate: () => withBackend((backend) => backend.obliterate(name)),
    ...cancelMethods(name),
    encodePayload,
    decodePayload,
    encodeResult,
    decodeResult,
    encodeError,
    decodeError,
  };
}

/** What dispatches one kind of job: a queue, or one job type of a group (`JobQueueGroup.producer`). */
export type JobProducer<
  P extends Schema.Constraint,
  R extends Schema.Constraint = Schema.Constraint,
  E extends Schema.Constraint = Schema.Constraint,
> = {
  readonly name: string;
  readonly payload: P;
  readonly result: R;
  readonly error: E;
  readonly dispatch: JobQueue<P, Schema.Constraint>['dispatch'];
  readonly dispatchMany: JobQueue<P, Schema.Constraint>['dispatchMany'];
  readonly prepare: JobQueue<P, Schema.Constraint>['prepare'];
  /** Decodes the stored result of one of its jobs. Fails for a job of another type. */
  readonly decodeResult: JobQueue<P, R>['decodeResult'];
  /** Decodes the stored error of one of its jobs. None for a job of another type. */
  readonly decodeError: JobQueue<P, R, E>['decodeError'];
};

/** A group's job as application code sees it: a job with its type's name, payload and result. */
export type GroupJob<T extends AnyJobType> = T extends AnyJobType
  ? Job<T['payload']['Type'], T['result']['Type'], T['error']['Type']> & { readonly name: T['name'] }
  : never;

export type GroupDispatchItem<T extends AnyJobType> = T extends AnyJobType
  ? DispatchItem<T['payload']['Type']> & { readonly type: T }
  : never;

/** How a group's payload is stored: the job type's name next to its payload. */
export type GroupPayload<T extends AnyJobType> = T extends AnyJobType
  ? { readonly name: T['name']; readonly payload: T['payload']['Type'] }
  : never;

export type GroupResult<T extends AnyJobType> = T extends AnyJobType
  ? { readonly name: T['name']; readonly result: T['result']['Type'] }
  : never;

export type GroupError<T extends AnyJobType> = T extends AnyJobType
  ? { readonly name: T['name']; readonly error: T['error']['Type'] }
  : never;

type GroupQueue<T extends AnyJobType> = JobQueue<
  Schema.Codec<GroupPayload<T>, unknown, T['payload']['DecodingServices'], T['payload']['EncodingServices']>,
  Schema.Codec<GroupResult<T>, unknown, T['result']['DecodingServices'], T['result']['EncodingServices']>,
  Schema.Codec<GroupError<T>, unknown, T['error']['DecodingServices'], T['error']['EncodingServices']>
>;

/**
 * One queue holding several named job types, which share its workers, their concurrency and one priority order. Like
 * `JobQueue`, it holds no state.
 */
export type JobQueueGroup<T extends AnyJobType> = Pick<
  GroupQueue<T>,
  | 'name'
  | 'getCounts'
  | 'pause'
  | 'resume'
  | 'isPaused'
  | 'remove'
  | 'retryJob'
  | 'getDeduplicationJob'
  | 'releaseDeduplication'
  | 'events'
  | 'obliterate'
> &
  CancelMethods & {
    readonly jobs: ReadonlyArray<T>;
    /** The queue underneath, whose payloads and results carry the job type's name. `JobWorker.runGroup` processes it. */
    readonly queue: GroupQueue<T>;

    /** Adds a job of `type`. Its options come from `options`, then the type's defaults, then the group's. */
    readonly dispatch: <U extends T>(
      type: U,
      payload: U['payload']['Type'],
      options?: DispatchOptions,
    ) => Effect.Effect<
      AddResult,
      QueueBackendError | Schema.SchemaError | InvalidJobOptionsError,
      QueueBackend | U['payload']['EncodingServices']
    >;

    /** Adds many jobs, of any of the types, in one atomic call. */
    readonly dispatchMany: (
      items: ReadonlyArray<GroupDispatchItem<T>>,
    ) => Effect.Effect<
      ReadonlyArray<AddResult>,
      QueueBackendError | Schema.SchemaError | InvalidJobOptionsError,
      QueueBackend | T['payload']['EncodingServices']
    >;

    /** `dispatch` and `dispatchMany` for one job type, for `JobScheduler` or anything else that needs only that type. */
    readonly producer: <U extends T>(type: U) => JobProducer<U['payload'], U['result'], U['error']>;

    readonly getJob: (
      id: string,
    ) => Effect.Effect<
      Option.Option<GroupJob<T>>,
      QueueBackendError | Schema.SchemaError,
      QueueBackend | T['payload']['DecodingServices'] | T['result']['DecodingServices'] | T['error']['DecodingServices']
    >;

    readonly getJobs: (
      state: JobState,
      page?: { readonly offset?: number; readonly limit?: number },
    ) => Effect.Effect<
      JobPage<GroupJob<T>>,
      QueueBackendError,
      QueueBackend | T['payload']['DecodingServices'] | T['result']['DecodingServices'] | T['error']['DecodingServices']
    >;
  };

/**
 * Defines a queue that holds several job types. Each job is stored with its type's name, inside its payload, so every
 * backend stores a group like any other queue. A group and a plain queue cannot share a queue name.
 *
 * Throws a RangeError for an invalid queue name, defaults or `maxPayloadBytes`, for no job types, or for two with the same
 * name.
 */
export function group<const Jobs extends ReadonlyArray<AnyJobType>>(config: {
  readonly name: string;
  readonly jobs: Jobs;
  /** Defaults of every type in the group, below the type's own. */
  readonly defaults?: JobTypeDefaults;
  /** The most bytes any payload may take as it is stored, with the name of its type. A type can set a lower limit. */
  readonly maxPayloadBytes?: number | undefined;
}): JobQueueGroup<Jobs[number]> {
  type T = Jobs[number];
  const groupDefaults = config.defaults ?? {};
  const types = new Map<string, AnyJobType>(config.jobs.map((type) => [type.name, type]));
  const invalid =
    invalidQueueName(config.name) ??
    (config.jobs.length === 0 ? 'jobs must list at least one job type' : undefined) ??
    (types.size < config.jobs.length ? 'jobs must not list two job types with the same name' : undefined) ??
    invalidJobTypeDefaults(groupDefaults) ??
    invalidJobTraits(config);
  if (invalid !== undefined) {
    throw new RangeError(`JobQueue.group(${config.name}): ${invalid}`);
  }
  const { priority: _, ...queueDefaults } = groupDefaults;
  // Typed as plain constraints: TypeScript cannot follow the map from the job types to the union of their structs.
  const payload: Schema.Constraint = Schema.Union(
    config.jobs.map((type) => Schema.Struct({ name: Schema.Literal(type.name), payload: type.payload })),
  );
  const result: Schema.Constraint = Schema.Union(
    config.jobs.map((type) => Schema.Struct({ name: Schema.Literal(type.name), result: type.result })),
  );
  const withErrors = config.jobs.filter((type) => type.error !== Schema.Never);
  const error: Schema.Constraint = Schema.Union(
    withErrors.map((type) => Schema.Struct({ name: Schema.Literal(type.name), error: type.error })),
  );
  const queue: GroupQueue<T> = make(
    {
      name: config.name,
      payload: payload as GroupQueue<T>['payload'],
      result: result as GroupQueue<T>['result'],
      ...(withErrors.length === 0 ? {} : { error: error as GroupQueue<T>['error'] }),
      defaults: queueDefaults,
    },
    {
      jobNameOf: (stored) => stored.name,
      keyOf: (stored) => {
        const key = types.get(stored.name)?.idempotencyKey?.(stored.payload as never);
        return key === undefined ? undefined : [keyOfType(stored.name, key)];
      },
      maxBytesOf: (stored) =>
        Math.min(config.maxPayloadBytes ?? Infinity, types.get(stored.name)?.maxPayloadBytes ?? Infinity),
      retryable: config.jobs.some((type) => type.retryable !== undefined)
        ? (stored) => types.get(stored.name)?.retryable?.(stored.error as never) ?? true
        : undefined,
    },
  );

  const toItem = ({ options, payload, type }: GroupDispatchItem<AnyJobType>) => ({
    payload: { name: type.name, payload } as GroupPayload<T>,
    options: withDefaults(withDefaults(groupDefaults, type.defaults), options),
  });
  const toGroupJob = ({ error, payload, result, ...job }: Job<GroupPayload<T>, GroupResult<T>, GroupError<T>>) =>
    ({
      ...job,
      name: payload.name,
      payload: payload.payload,
      result: result?.result,
      error: error?.error,
    }) as GroupJob<T>;

  const producer = <U extends T>(type: U): JobProducer<U['payload'], U['result'], U['error']> => ({
    name: queue.name,
    payload: type.payload,
    result: type.result,
    error: type.error,
    dispatch: (payload, options) => {
      const item = toItem({ type, payload, options });
      return queue.dispatch(item.payload, item.options);
    },
    dispatchMany: (items) => queue.dispatchMany(items.map((item) => toItem({ ...item, type }))),
    prepare: (payload, options) => {
      const item = toItem({ type, payload, options });
      return queue.prepare(item.payload, item.options);
    },
    decodeResult: (data) => decodeResultOf(type, data),
    decodeError: (data) =>
      Effect.map(
        queue.decodeError(data),
        Option.flatMap((stored) => (stored.name === type.name ? Option.some(stored.error) : Option.none())),
      ),
  });

  const { name, getCounts, isPaused, pause, resume, remove, retryJob, events, obliterate } = queue;
  const { getDeduplicationJob, releaseDeduplication } = queue;
  return {
    name,
    getCounts,
    isPaused,
    pause,
    resume,
    remove,
    retryJob,
    getDeduplicationJob,
    releaseDeduplication,
    events,
    obliterate,
    ...cancelMethods(name),
    jobs: config.jobs,
    queue,
    producer,
    dispatch: (type, payload, options) => producer(type).dispatch(payload, options),
    dispatchMany: (items) => queue.dispatchMany(items.map(toItem)),
    getJob: (id) => Effect.map(queue.getJob(id), Option.map(toGroupJob)),
    getJobs: (state, page) =>
      Effect.map(queue.getJobs(state, page), ({ jobs, unreadable }) => ({ jobs: jobs.map(toGroupJob), unreadable })),
  };
}

/** Decodes a group's stored result, which carries the name of its job type, as the result of `type`. */
function decodeResultOf<U extends AnyJobType>(
  type: U,
  data: string,
): Effect.Effect<U['result']['Type'], Schema.SchemaError, U['result']['DecodingServices']> {
  const stored: Schema.Constraint = Schema.Struct({ name: Schema.Literal(type.name), result: type.result });
  const decode = Schema.decodeUnknownEffect(Schema.fromJsonString(Schema.toCodecJson(stored))) as (
    text: string,
  ) => Effect.Effect<{ readonly result: U['result']['Type'] }, Schema.SchemaError, U['result']['DecodingServices']>;
  return Effect.map(decode(data), ({ result }) => result);
}

function resolveOptions(
  defaults: StoredJobOptions,
  options: DispatchOptions,
): Effect.Effect<Omit<NewJob, 'id' | 'data'>, InvalidJobOptionsError> {
  const invalid = (message: string) => Effect.fail(new InvalidJobOptionsError({ message }));
  const priority = options.priority ?? 0;
  const badPriority = invalidPriority(priority);
  if (badPriority !== undefined) {
    return invalid(badPriority);
  }
  const delayMs = options.delay === undefined ? 0 : toMillis(options.delay);
  if (delayMs === undefined) {
    return invalid(`delay must be a valid, finite, non-negative duration, got ${Formatter.format(options.delay)}`);
  }
  const invalidId = options.jobId === undefined ? undefined : invalidJobId(options.jobId);
  if (invalidId !== undefined) {
    return invalid(invalidId);
  }
  const stored = toStoredOptions(defaults, options);
  const reason = invalidJobOptions(stored);
  if (reason !== undefined) {
    return invalid(reason);
  }
  const { deduplication } = options;
  if (deduplication === undefined) {
    return Effect.succeed({ priority, delayMs, options: stored });
  }
  const badDeduplication = invalidDeduplication(deduplication);
  if (badDeduplication !== undefined) {
    return invalid(badDeduplication);
  }
  return Effect.succeed({ priority, delayMs, options: stored, deduplication: resolveDeduplication(deduplication) });
}

function resolveDeduplication(deduplication: Deduplication): NewDeduplication {
  const { id, mode = 'until-finished' } = deduplication;
  return deduplication.mode === 'throttle'
    ? { id, mode, ttlMs: toMillis(deduplication.ttl), isExtended: deduplication.extend }
    : { id, mode };
}

function safeParse(data: string): unknown {
  try {
    return JSON.parse(data);
  } catch {
    return data;
  }
}
