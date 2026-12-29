import { Clock, Effect, Formatter, Metric, Option, Schema, Stream } from 'effect';
import type { Scope } from 'effect';
import type { EditResult } from '../backend/contract/control.type.ts';
import type {
  AddResult,
  NewDeduplication,
  NewJob,
  QueueBackend,
  QueueBackendError,
  QueueBackendShape,
} from '../backend/queue-backend.service.ts';
import { storeOf } from '../backend/queue-store.definition.ts';
import type { QueueStore } from '../backend/queue-store.definition.ts';
import type { InvalidSearchError } from '../backend/search.util.ts';
import { bytesOver, idOfKey, invalidJobTraits, keyOfType } from '../job/job-definition.util.ts';
import type { JobTraits, MetadataOf } from '../job/job-definition.util.ts';
import { generateJobId, invalidJobId } from '../job/job-id.util.ts';
import { invalidFields, invalidMetadata, invalidMetadataValue, mergeMetadata } from '../job/job-metadata.util.ts';
import {
  invalidDeduplication,
  invalidJobOptions,
  toEpochMillis,
  toMillis,
  toStoredOptions,
} from '../job/job-options.util.ts';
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
  JobMetadata,
  JobOrder,
  JobPage,
  JobRecord,
  JobState,
  QueueEvent,
  StoredJobOptions,
} from '../job/job.type.ts';
import { sendAttributes, spanName } from '../job/messaging-span.util.ts';
import { currentTraceContext } from '../job/trace-context.util.ts';
import { cancelMethods } from './cancel.queue.ts';
import type { CancelMethods } from './cancel.queue.ts';
import { controlMethods } from './control.queue.ts';
import type { ControlMethods } from './control.queue.ts';
import { countMethods } from './counts.queue.ts';
import type { CountMethods } from './counts.queue.ts';
import { historyMethods } from './history.queue.ts';
import type { HistoryMethods } from './history.queue.ts';
import { InvalidJobOptionsError } from './invalid-job-options.error.ts';
import { laneMethods } from './lanes.queue.ts';
import type { LaneMethods } from './lanes.queue.ts';
import { limitMethods } from './limits.queue.ts';
import type { LimitMethods } from './limits.queue.ts';
import { overviewMethods } from './overview.queue.ts';
import type { OverviewMethods } from './overview.queue.ts';
import { invalidQueueName } from './queue-name.util.ts';
import { resultMethods } from './results.queue.ts';
import type { AwaitResultError, AwaitResultOptions, ExecuteOptions, ResultMethods } from './results.queue.ts';
import { searchMethods, searchRecords } from './search.queue.ts';
import type { JobSearch, JobSearchPage, SearchMethods, UncheckedSearch } from './search.queue.ts';

export { InvalidSearchError } from '../backend/search.util.ts';
export { InvalidJobOptionsError } from './invalid-job-options.error.ts';
export { MAX_PRIORITY } from '../job/job-priority.util.ts';
export { DEFAULT_JOB_OPTIONS } from '../job/job.type.ts';
export { InvalidMinuteCountsError } from './counts.queue.ts';
export { InvalidLimitsError } from './limits.queue.ts';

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

export type EventOptions = {
  /** The `id` of an event, to go on after it. Old events are deleted, so there can be fewer than there were. */
  readonly after?: string | undefined;
};

export type JobPageOptions = {
  readonly offset?: number | undefined;
  readonly limit?: number | undefined;
  readonly order?: JobOrder | undefined;
};

/** What a queue and a group both get from the slices of the store. */
type SharedMethods<Store> = CancelMethods<Store> &
  ControlMethods<Store> &
  CountMethods<Store> &
  HistoryMethods<Store> &
  LaneMethods<Store> &
  LimitMethods<Store> &
  OverviewMethods<Store> &
  SearchMethods<Store>;

/** What a queue gets from them. */
type QueueMethods<
  P extends Schema.Constraint,
  R extends Schema.Constraint,
  E extends Schema.Constraint,
  Store,
> = SharedMethods<Store> & ResultMethods<P, R, E, Store>;

/**
 * A typed queue. It holds no state: every method reads or writes through its `store` in context, by default the
 * `QueueBackend`, so the same
 * definition serves producers, workers and dashboards in any process.
 *
 * `Field` and `Name` are the metadata fields and the job type names that `search` can find jobs by.
 */
export type JobQueue<
  P extends Schema.Constraint,
  R extends Schema.Constraint,
  E extends Schema.Constraint = typeof Schema.Never,
  Field extends string = never,
  Name extends string = never,
  Store = QueueBackend,
> = QueueMethods<P, R, E, Store> & {
  readonly name: string;
  /** Where its jobs are: `QueueBackend`, or the `store` of its definition. */
  readonly store: QueueStore<Store>;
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
    Store | P['EncodingServices']
  >;

  /** Adds many jobs in one atomic call. */
  readonly dispatchMany: (
    items: ReadonlyArray<DispatchItem<P['Type']>>,
  ) => Effect.Effect<
    ReadonlyArray<AddResult>,
    QueueBackendError | Schema.SchemaError | InvalidJobOptionsError,
    Store | P['EncodingServices']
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
    Store | P['DecodingServices'] | R['DecodingServices'] | E['DecodingServices']
  >;

  /**
   * Reads a page of the jobs in a state, of up to `limit` jobs (100 by default). Jobs that the schemas cannot decode
   * are in the page's `unreadable`, and count for `offset` and `limit` like the others. Without an `order`, finished jobs
   * come newest first, `desc`, and the others in the order they are to run, or were claimed in, `asc`.
   */
  readonly getJobs: (
    state: JobState,
    page?: JobPageOptions,
  ) => Effect.Effect<
    JobPage<Job<P['Type'], R['Type'], E['Type']>>,
    QueueBackendError,
    Store | P['DecodingServices'] | R['DecodingServices'] | E['DecodingServices']
  >;

  /**
   * Finds jobs by their state, creation time and the metadata fields in the definition's `index`, a page at a time. A job
   * that matches from the first page to the last is on exactly one of them, whatever is added, finishes or is removed
   * meanwhile. Fails with `InvalidSearchError` for a field that is not indexed, or a `cursor` that is not one.
   */
  readonly search: (
    options: JobSearch<Field, Name>,
  ) => Effect.Effect<
    JobSearchPage<Job<P['Type'], R['Type'], E['Type']>>,
    QueueBackendError | InvalidSearchError,
    Store | P['DecodingServices'] | R['DecodingServices'] | E['DecodingServices']
  >;

  readonly getCounts: () => Effect.Effect<JobCounts, QueueBackendError, Store>;
  readonly isPaused: () => Effect.Effect<boolean, QueueBackendError, Store>;
  /**
   * Replaces the payload of a job that is not running. That of a finished job is replaced too, for `retryJob`. `'changed'`
   * means that its next run gets the new one, also if a worker is about to claim it. The job's id stays. The fields that
   * the definition's `metadata` gives for the new payload replace the job's, and its other metadata stays.
   */
  readonly updatePayload: (
    id: string,
    payload: P['Type'],
  ) => Effect.Effect<
    Exclude<EditResult, 'finished'>,
    QueueBackendError | InvalidJobOptionsError | Schema.SchemaError,
    Store | P['EncodingServices']
  >;
  /** The id of the job that holds a deduplication key. */
  readonly getDeduplicationJob: (id: string) => Effect.Effect<Option.Option<string>, QueueBackendError, Store>;
  /**
   * Frees a deduplication key before its time, and returns whether a job held it. A `keep-last` dispatch that was
   * waiting for the running job is added at once.
   */
  readonly releaseDeduplication: (id: string) => Effect.Effect<boolean, QueueBackendError, Store>;
  /**
   * The queue's events from when the stream starts to run, or from just after the event with the id `after`. To know that
   * it listens before you do something, use `subscribe`.
   */
  readonly events: (options?: EventOptions) => Stream.Stream<QueueEvent, QueueBackendError, Store>;
  /**
   * `events` for the lifetime of the scope. Once this ends it listens: the stream has every event that comes after. It is for
   * one reader.
   */
  readonly subscribe: (
    options?: EventOptions,
  ) => Effect.Effect<Stream.Stream<QueueEvent, QueueBackendError>, QueueBackendError, Store | Scope.Scope>;
  /** Deletes every job and setting of this queue. */
  readonly obliterate: () => Effect.Effect<void, QueueBackendError, Store>;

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
 * Throws a RangeError for invalid defaults or `index` fields, an invalid `maxPayloadBytes`, or a name that is empty, longer
 * than 255 characters, or contains a control character, `{` or `}`.
 */
export function define<
  P extends Schema.Constraint,
  R extends Schema.Constraint = typeof Schema.Void,
  E extends Schema.Constraint = typeof Schema.Never,
  const Field extends string = never,
  Store = QueueBackend,
>(config: QueueConfig<P, R, E, Field, Store> & JobTraits<P, E>): JobQueue<P, R, E, Field, never, Store> {
  const { idempotencyKey, lane, maxPayloadBytes, metadata, retryable } = config;
  const invalidTraits = invalidJobTraits(config);
  if (invalidTraits !== undefined) {
    throw new RangeError(`JobQueue.define(${config.name}): ${invalidTraits}`);
  }
  return make(config, {
    jobNameOf: () => undefined,
    keyOf: (payload) => (idempotencyKey === undefined ? undefined : [idempotencyKey(payload)]),
    maxBytesOf: () => maxPayloadBytes ?? Infinity,
    retryable,
    metadataOf: metadata,
    laneOf: lane,
    isNamed: false,
  }).queue;
}

type QueueConfig<
  P extends Schema.Constraint,
  R extends Schema.Constraint,
  E extends Schema.Constraint,
  Field extends string,
  Store,
> = {
  readonly name: string;
  /** Where its jobs are kept, if not in the default store. See `QueueStore.named`. */
  readonly store?: QueueStore<Store> | undefined;
  readonly payload: P;
  readonly result?: R;
  readonly error?: E;
  readonly defaults?: JobDefaults;
  /** The metadata fields that `search` can find jobs by. Each one that a job has costs the store an index entry. */
  readonly index?: ReadonlyArray<Field>;
};

/** What depends on the type of a job, on a queue that holds several. */
type PayloadTraits<P extends Schema.Constraint, E extends Schema.Constraint> = {
  /** The name of the job type, for the metrics and span of a dispatch. */
  readonly jobNameOf: (payload: P['Type']) => string | undefined;
  /** The payload's idempotency key, or undefined if its job type has none. */
  readonly keyOf: (payload: P['Type']) => readonly [key: string] | undefined;
  readonly maxBytesOf: (payload: P['Type']) => number;
  readonly retryable: ((error: E['Type']) => boolean) | undefined;
  readonly metadataOf: MetadataOf<P['Type']> | undefined;
  readonly laneOf: ((payload: P['Type']) => string | undefined) | undefined;
  /** Whether `search` can find a job by what `jobNameOf` says. */
  readonly isNamed: boolean;
};

function make<
  P extends Schema.Constraint,
  R extends Schema.Constraint,
  E extends Schema.Constraint,
  Field extends string,
  Name extends string,
  Store,
>(
  config: QueueConfig<P, R, E, Field, Store>,
  { isNamed, jobNameOf, keyOf, laneOf, maxBytesOf, metadataOf, retryable }: PayloadTraits<P, E>,
) {
  const name = config.name;
  const store = storeOf(config);
  const invalidName = invalidQueueName(name);
  if (invalidName !== undefined) {
    throw new RangeError(`JobQueue.define: ${invalidName}`);
  }
  const index: ReadonlyArray<string> = config.index ?? [];
  const invalidIndex = invalidFields(index);
  if (invalidIndex !== undefined) {
    throw new RangeError(`JobQueue.define(${name}): index: ${invalidIndex}`);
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
  const makeId = (
    payload: P['Type'],
    now: number,
  ): Effect.Effect<Pick<NewJob, 'id' | 'hasOwnId'>, InvalidJobOptionsError> => {
    const key = keyOf(payload);
    return key === undefined
      ? Effect.succeed({ id: generateJobId(now), hasOwnId: true })
      : idOfKey(key[0]).pipe(
          Effect.filterOrFail(
            (id) => id !== undefined,
            () => new InvalidJobOptionsError({ message: 'idempotencyKey must return a non-empty string' }),
          ),
          Effect.map((id) => ({ id })),
        );
  };

  /** The payload as it is stored, if it is not too large. */
  const toData = (payload: P['Type']) =>
    Effect.flatMap(encodePayload(payload), (data) => {
      const maxBytes = maxBytesOf(payload);
      const bytes = bytesOver(data, maxBytes);
      return bytes === undefined
        ? Effect.succeed(data)
        : Effect.fail(
            new InvalidJobOptionsError({
              message: `the payload takes ${bytes} bytes, and maxPayloadBytes is ${maxBytes}`,
            }),
          );
    });

  const toNewJob = (item: DispatchItem<P['Type']>, now: number, traceContext: string | undefined) =>
    Effect.gen(function* () {
      const options = item.options ?? {};
      const resolved = yield* resolveOptions(defaults, options, options.lane ?? laneOf?.(item.payload));
      const data = yield* toData(item.payload);
      const job = {
        ...resolved,
        ...(options.jobId === undefined ? yield* makeId(item.payload, now) : { id: options.jobId }),
        data,
        traceContext,
      } satisfies NewJob;
      const hasTags = metadataOf !== undefined || options.metadata !== undefined || isNamed;
      return hasTags
        ? { ...job, ...(yield* tagsFor(item.payload, mergeMetadata(metadataOf?.(item.payload), options.metadata))) }
        : job;
    });

  /** What a job is found by and shown with. */
  const tagsFor = (payload: P['Type'], metadata: JobMetadata | undefined) => {
    const invalid = metadata === undefined ? undefined : invalidMetadata(metadata);
    return invalid === undefined
      ? Effect.succeed({ metadata, index, ...(isNamed ? { name: jobNameOf(payload) } : {}) })
      : Effect.fail(new InvalidJobOptionsError({ message: invalid }));
  };

  // Kept, because a metric looks up its series again for every new set of attributes.
  const dispatched = new Map<string | undefined, Metric.Metric<number, unknown>>();
  const dispatchedOf = (jobName: string | undefined) => {
    const known = dispatched.get(jobName);
    if (known !== undefined) {
      return known;
    }
    const attributes = jobName === undefined ? { queue: name } : { queue: name, job: jobName };
    const metric = Metric.withAttributes(jobsDispatched, attributes);
    dispatched.set(jobName, metric);
    return metric;
  };

  /** Checks and encodes jobs, and has `add` store them. The span of a batch has its size, and any other its job's id. */
  const dispatchWith = <A extends AddResult, Services>(
    items: ReadonlyArray<DispatchItem<P['Type']>>,
    isBatch: boolean,
    add: (
      backend: QueueBackendShape,
      jobs: ReadonlyArray<NewJob>,
    ) => Effect.Effect<ReadonlyArray<A>, QueueBackendError, Services>,
  ) => {
    const jobNames = items.map((item) => jobNameOf(item.payload));
    const [firstName] = jobNames;
    const isOneType = firstName !== undefined && jobNames.every((jobName) => jobName === firstName);
    return Effect.gen(function* () {
      const backend = yield* Effect.service(store);
      const now = yield* Clock.currentTimeMillis;
      const traceContext = yield* currentTraceContext;
      const jobs = yield* Effect.forEach(items, (item) => toNewJob(item, now, traceContext));
      const [first] = jobs;
      if (!isBatch && first !== undefined) {
        yield* Effect.annotateCurrentSpan('messaging.message.id', first.id);
      }
      const results = yield* add(backend, jobs);
      const added = jobNames.filter((_, i) => results[i]?.isDuplicate === false);
      for (const jobName of new Set(added)) {
        const amount = added.filter((other) => other === jobName).length;
        yield* Metric.update(dispatchedOf(jobName), amount);
      }
      return results;
    }).pipe(
      Effect.withSpan(spanName('send', name), {
        kind: 'producer',
        // It would only show this file.
        captureStackTrace: false,
        attributes: sendAttributes({
          queue: name,
          count: isBatch ? items.length : undefined,
          jobName: isOneType ? firstName : undefined,
        }),
      }),
    );
  };

  const dispatchAll = (items: ReadonlyArray<DispatchItem<P['Type']>>, isBatch: boolean) =>
    dispatchWith(items, isBatch, (backend, jobs) => backend.add(name, jobs));

  const dispatchAwaited = (payload: P['Type'], options: DispatchOptions) =>
    dispatchWith([{ payload, options }], false, (backend, jobs) =>
      Effect.forEach(jobs, (job) => backend.addAwaited(name, job)),
    ).pipe(
      Effect.flatMap(([awaited]) =>
        awaited === undefined ? Effect.die('nothing was dispatched') : Effect.succeed(awaited),
      ),
    );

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

  const decodePage = (records: ReadonlyArray<JobRecord>) =>
    Effect.map(
      Effect.partition(records, (record) => Effect.mapError(decodeJob(record), (error) => ({ record, error }))),
      ([jobs, unreadable]) => ({ jobs, unreadable }),
    );

  const withBackend = <A, E, Services = never>(f: (backend: QueueBackendShape) => Effect.Effect<A, E, Services>) =>
    Effect.flatMap(Effect.service(store), f);

  const queue: JobQueue<P, R, E, Field, Name, Store> = {
    name,
    store,
    payload: config.payload,
    result: resultSchema,
    error: errorSchema,
    retryable,
    defaults,
    dispatch: (payload, options) =>
      Effect.map(dispatchAll([{ payload, options }], false), ([result]) => result ?? { id: '', isDuplicate: false }),
    dispatchMany: (items) => dispatchAll(items, true),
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
          order: page?.order,
        }),
      ).pipe(Effect.flatMap(decodePage)),
    search: (options) =>
      Effect.flatMap(
        searchRecords({ queue: name, store, index, isNamed }, options as UncheckedSearch),
        ({ jobs, next }) => Effect.map(decodePage(jobs), (page) => ({ ...page, next })),
      ),
    getCounts: () => withBackend((backend) => backend.getCounts(name)),
    isPaused: () => withBackend((backend) => backend.isPaused(name)),
    updatePayload: (id, payload) =>
      Effect.gen(function* () {
        const backend = yield* Effect.service(store);
        const data = yield* toData(payload);
        if (metadataOf === undefined && !isNamed) {
          return yield* backend.updatePayload(name, id, data);
        }
        const record = yield* backend.getJob(name, id);
        if (Option.isNone(record)) {
          return 'not-found' as const;
        }
        const tags = yield* tagsFor(payload, mergeMetadata({ ...record.value.metadata, ...metadataOf?.(payload) }));
        return yield* backend.updatePayload(name, id, data, tags);
      }),
    getDeduplicationJob: (id) =>
      Effect.map(
        withBackend((backend) => backend.getDeduplicationJob(name, id)),
        Option.fromUndefinedOr,
      ),
    releaseDeduplication: (id) => withBackend((backend) => backend.releaseDeduplication(name, id)),
    events: (options) => Stream.unwrap(withBackend((backend) => backend.subscribe(name, options))),
    subscribe: (options) => withBackend((backend) => backend.subscribe(name, options)),
    obliterate: () => withBackend((backend) => backend.obliterate(name)),
    ...cancelMethods({ name, store }),
    ...historyMethods({ name, store }),
    ...laneMethods({ name, store }),
    ...limitMethods({ name, store }),
    ...countMethods({ name, store }),
    ...overviewMethods({ name, store }),
    ...searchMethods({ name, store }),
    ...controlMethods({ name, store }),
    ...resultMethods<P, R, E, Store>({ name, store, decodeResult, decodeError, dispatchAwaited }),
    encodePayload,
    decodePayload,
    encodeResult,
    decodeResult,
    encodeError,
    decodeError,
  };
  return { queue, dispatchAwaited };
}

/** What dispatches one kind of job: a queue, or one job type of a group (`JobQueueGroup.producer`). */
export type JobProducer<
  P extends Schema.Constraint,
  R extends Schema.Constraint = Schema.Constraint,
  E extends Schema.Constraint = Schema.Constraint,
  Store = QueueBackend,
> = {
  readonly name: string;
  readonly store: QueueStore<Store>;
  readonly payload: P;
  readonly result: R;
  readonly error: E;
  readonly dispatch: JobQueue<P, Schema.Constraint, Schema.Constraint, never, never, Store>['dispatch'];
  readonly dispatchMany: JobQueue<P, Schema.Constraint, Schema.Constraint, never, never, Store>['dispatchMany'];
  readonly prepare: JobQueue<P, Schema.Constraint>['prepare'];
  /** Decodes the stored result of one of its jobs. Fails for a job of another type. */
  readonly decodeResult: JobQueue<P, R>['decodeResult'];
  /** Decodes the stored error of one of its jobs. None for a job of another type. */
  readonly decodeError: JobQueue<P, R, E>['decodeError'];
} & ResultMethods<P, R, E, Store>;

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

type GroupQueue<T extends AnyJobType, Field extends string, Name extends string, Store> = JobQueue<
  Schema.Codec<GroupPayload<T>, unknown, T['payload']['DecodingServices'], T['payload']['EncodingServices']>,
  Schema.Codec<GroupResult<T>, unknown, T['result']['DecodingServices'], T['result']['EncodingServices']>,
  Schema.Codec<GroupError<T>, unknown, T['error']['DecodingServices'], T['error']['EncodingServices']>,
  Field,
  Name,
  Store
>;

/**
 * One queue holding several named job types, which share its workers, their concurrency and one priority order. Like
 * `JobQueue`, it holds no state.
 */
export type JobQueueGroup<
  T extends AnyJobType,
  Field extends string = never,
  Name extends string = never,
  Store = QueueBackend,
> = Pick<
  GroupQueue<T, Field, Name, Store>,
  | 'name'
  | 'store'
  | 'getCounts'
  | 'isPaused'
  | 'getDeduplicationJob'
  | 'releaseDeduplication'
  | 'events'
  | 'subscribe'
  | 'obliterate'
> &
  SharedMethods<Store> & {
    readonly jobs: ReadonlyArray<T>;
    /** The queue underneath, whose payloads and results carry the job type's name. `JobWorker.runGroup` processes it. */
    readonly queue: GroupQueue<T, Field, Name, Store>;

    /** Adds a job of `type`. Its options come from `options`, then the type's defaults, then the group's. */
    readonly dispatch: <U extends T>(
      type: U,
      payload: U['payload']['Type'],
      options?: DispatchOptions,
    ) => Effect.Effect<
      AddResult,
      QueueBackendError | Schema.SchemaError | InvalidJobOptionsError,
      Store | U['payload']['EncodingServices']
    >;

    /** Adds many jobs, of any of the types, in one atomic call. */
    readonly dispatchMany: (
      items: ReadonlyArray<GroupDispatchItem<T>>,
    ) => Effect.Effect<
      ReadonlyArray<AddResult>,
      QueueBackendError | Schema.SchemaError | InvalidJobOptionsError,
      Store | T['payload']['EncodingServices']
    >;

    /** Waits for a job of `type`, as `JobQueue.awaitResult`. Fails with a SchemaError if it is one of another type. */
    readonly awaitResult: <U extends T>(
      type: U,
      id: string,
      options?: AwaitResultOptions,
    ) => Effect.Effect<
      U['result']['Type'],
      U['error']['Type'] | AwaitResultError,
      Store | U['result']['DecodingServices'] | U['error']['DecodingServices']
    >;

    /** Dispatches a job of `type` and waits for its result, as `JobQueue.execute`. */
    readonly execute: <U extends T>(
      type: U,
      payload: U['payload']['Type'],
      options?: ExecuteOptions,
    ) => Effect.Effect<
      U['result']['Type'],
      U['error']['Type'] | AwaitResultError | InvalidJobOptionsError,
      Store | U['payload']['EncodingServices'] | U['result']['DecodingServices'] | U['error']['DecodingServices']
    >;

    /** `dispatch` and `dispatchMany` for one job type, for `JobScheduler` or anything else that needs only that type. */
    readonly producer: <U extends T>(type: U) => JobProducer<U['payload'], U['result'], U['error'], Store>;

    /** `JobQueue.updatePayload`. The job is one of `type` from then on. */
    readonly updatePayload: <U extends T>(
      type: U,
      id: string,
      payload: U['payload']['Type'],
    ) => Effect.Effect<
      Exclude<EditResult, 'finished'>,
      QueueBackendError | InvalidJobOptionsError | Schema.SchemaError,
      Store | U['payload']['EncodingServices']
    >;

    readonly getJob: (
      id: string,
    ) => Effect.Effect<
      Option.Option<GroupJob<T>>,
      QueueBackendError | Schema.SchemaError,
      Store | T['payload']['DecodingServices'] | T['result']['DecodingServices'] | T['error']['DecodingServices']
    >;

    readonly getJobs: (
      state: JobState,
      page?: JobPageOptions,
    ) => Effect.Effect<
      JobPage<GroupJob<T>>,
      QueueBackendError,
      Store | T['payload']['DecodingServices'] | T['result']['DecodingServices'] | T['error']['DecodingServices']
    >;

    /** Like `search` of a queue, and with `indexName` also by the name of a job type. */
    readonly search: (
      options: JobSearch<Field, Name>,
    ) => Effect.Effect<
      JobSearchPage<GroupJob<T>>,
      QueueBackendError | InvalidSearchError,
      Store | T['payload']['DecodingServices'] | T['result']['DecodingServices'] | T['error']['DecodingServices']
    >;
  };

/**
 * Defines a queue that holds several job types. Each job is stored with its type's name, inside its payload, so every
 * backend stores a group like any other queue. A group and a plain queue cannot share a queue name.
 *
 * Throws a RangeError for an invalid queue name, defaults, `index` fields or `maxPayloadBytes`, for no job types, or for two
 * with the same name.
 */
export function group<
  const Jobs extends ReadonlyArray<AnyJobType>,
  const Field extends string = never,
  const IsNamed extends boolean = false,
  Store = QueueBackend,
>(config: {
  readonly name: string;
  /** Where its jobs are kept, if not in the default store. See `QueueStore.named`. */
  readonly store?: QueueStore<Store> | undefined;
  readonly jobs: Jobs;
  /** Defaults of every type in the group, below the type's own. */
  readonly defaults?: JobTypeDefaults;
  /** The most bytes any payload may take as it is stored, with the name of its type. A type can set a lower limit. */
  readonly maxPayloadBytes?: number | undefined;
  /**
   * The metadata fields that `search` can find jobs by, of any type that has them. Each one that a job has costs the store
   * an index entry.
   */
  readonly index?: ReadonlyArray<Field>;
  /** Whether `search` can find jobs by the name of their type, for one more index entry per job. */
  readonly indexName?: IsNamed;
}): JobQueueGroup<Jobs[number], Field, IsNamed extends true ? Jobs[number]['name'] : never, Store> {
  type T = Jobs[number];
  type Name = IsNamed extends true ? T['name'] : never;
  const groupDefaults = config.defaults ?? {};
  const types = new Map<string, AnyJobType>(config.jobs.map((type) => [type.name, type]));
  const invalid =
    invalidQueueName(config.name) ??
    (config.jobs.length === 0 ? 'jobs must list at least one job type' : undefined) ??
    (types.size < config.jobs.length ? 'jobs must not list two job types with the same name' : undefined) ??
    (config.indexName === true
      ? [...types.keys()].map(invalidMetadataValue).find((reason) => reason !== undefined)
      : undefined) ??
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
  const made = make<
    GroupQueue<T, Field, Name, Store>['payload'],
    GroupQueue<T, Field, Name, Store>['result'],
    GroupQueue<T, Field, Name, Store>['error'],
    Field,
    Name,
    Store
  >(
    {
      name: config.name,
      store: config.store,
      payload: payload as GroupQueue<T, Field, Name, Store>['payload'],
      result: result as GroupQueue<T, Field, Name, Store>['result'],
      ...(withErrors.length === 0 ? {} : { error: error as GroupQueue<T, Field, Name, Store>['error'] }),
      defaults: queueDefaults,
      index: config.index ?? [],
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
      metadataOf: config.jobs.some((type) => type.metadata !== undefined)
        ? (stored) => types.get(stored.name)?.metadata?.(stored.payload as never) ?? {}
        : undefined,
      laneOf: config.jobs.some((type) => type.lane !== undefined)
        ? (stored) => types.get(stored.name)?.lane?.(stored.payload as never)
        : undefined,
      isNamed: config.indexName === true,
    },
  );
  const queue: GroupQueue<T, Field, Name, Store> = made.queue;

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

  const producer = <U extends T>(type: U): JobProducer<U['payload'], U['result'], U['error'], Store> => {
    const itemOf = (payload: U['payload']['Type'], options: DispatchOptions | undefined) =>
      toItem({ type, payload, options });
    const decodeResult = (data: string) => decodeResultOf(type, data);
    const decodeError = (data: string) =>
      Effect.map(
        queue.decodeError(data),
        Option.flatMap((stored) => (stored.name === type.name ? Option.some(stored.error) : Option.none())),
      );
    return {
      name: queue.name,
      store: queue.store,
      payload: type.payload,
      result: type.result,
      error: type.error,
      dispatch: (payload, options) => {
        const item = itemOf(payload, options);
        return queue.dispatch(item.payload, item.options);
      },
      dispatchMany: (items) => queue.dispatchMany(items.map((item) => itemOf(item.payload, item.options))),
      prepare: (payload, options) => {
        const item = itemOf(payload, options);
        return queue.prepare(item.payload, item.options);
      },
      decodeResult,
      decodeError,
      ...resultMethods<U['payload'], U['result'], U['error'], Store>({
        name: queue.name,
        store: queue.store,
        decodeResult,
        decodeError,
        dispatchAwaited: (payload, options) => {
          const item = itemOf(payload, options);
          return made.dispatchAwaited(item.payload, item.options);
        },
      }),
    };
  };

  const { name, store, getCounts, isPaused, events, subscribe, obliterate } = queue;
  const { getDeduplicationJob, releaseDeduplication } = queue;
  return {
    name,
    store,
    getCounts,
    isPaused,
    getDeduplicationJob,
    releaseDeduplication,
    events,
    subscribe,
    obliterate,
    ...cancelMethods({ name, store }),
    ...historyMethods({ name, store }),
    ...laneMethods({ name, store }),
    ...limitMethods({ name, store }),
    ...countMethods({ name, store }),
    ...overviewMethods({ name, store }),
    ...searchMethods({ name, store }),
    ...controlMethods({ name, store }),
    jobs: config.jobs,
    queue,
    producer,
    dispatch: (type, payload, options) => producer(type).dispatch(payload, options),
    dispatchMany: (items) => queue.dispatchMany(items.map(toItem)),
    updatePayload: (type, id, payload) =>
      queue.updatePayload(id, { name: type.name, payload } as GroupPayload<AnyJobType> as GroupPayload<T>),
    awaitResult: (type, id, options) => producer(type).awaitResult(id, options),
    execute: (type, payload, options) => producer(type).execute(payload, options),
    getJob: (id) => Effect.map(queue.getJob(id), Option.map(toGroupJob)),
    getJobs: (state, page) =>
      Effect.map(queue.getJobs(state, page), ({ jobs, unreadable }) => ({ jobs: jobs.map(toGroupJob), unreadable })),
    search: (options) =>
      Effect.map(queue.search(options), ({ jobs, ...page }) => ({ jobs: jobs.map(toGroupJob), ...page })),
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
  lane: string | undefined,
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
  const atMs = options.at === undefined ? undefined : toEpochMillis(options.at);
  if (options.at !== undefined && (atMs === undefined || options.delay !== undefined)) {
    return invalid(
      atMs === undefined
        ? `at must be a valid date, got ${Formatter.format(options.at)}`
        : 'give delay or at, not both',
    );
  }
  const { order = 'fifo' } = options;
  if (order !== 'fifo' && order !== 'lifo') {
    return invalid(`order must be 'fifo' or 'lifo', got ${Formatter.format(order)}`);
  }
  const invalidId = options.jobId === undefined ? undefined : invalidJobId(options.jobId);
  if (invalidId !== undefined) {
    return invalid(invalidId);
  }
  const common = toStoredOptions(defaults, options);
  const stored = lane === undefined ? common : { ...common, lane };
  const reason = invalidJobOptions(stored);
  if (reason !== undefined) {
    return invalid(reason);
  }
  const placed = { priority, delayMs, atMs, isLifo: order === 'lifo', options: stored };
  const { deduplication } = options;
  if (deduplication === undefined) {
    return Effect.succeed(placed);
  }
  const badDeduplication = invalidDeduplication(deduplication);
  if (badDeduplication !== undefined) {
    return invalid(badDeduplication);
  }
  return Effect.succeed({ ...placed, deduplication: resolveDeduplication(deduplication) });
}

function resolveDeduplication(deduplication: Deduplication): NewDeduplication {
  const { id, mode = 'until-finished' } = deduplication;
  if (deduplication.mode === 'throttle') {
    return { id, mode, ttlMs: toMillis(deduplication.ttl), isExtended: deduplication.extend };
  }
  return deduplication.mode === 'debounce' ? { id, mode, isExtended: deduplication.payload === 'first' } : { id, mode };
}

function safeParse(data: string): unknown {
  try {
    return JSON.parse(data);
  } catch {
    return data;
  }
}
