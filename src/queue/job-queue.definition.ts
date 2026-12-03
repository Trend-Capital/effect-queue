import { Clock, Data, Effect, Option, Schema, Stream } from 'effect';
import { invalidQueueName } from './queue-name.util.ts';
import { QueueBackend } from '../backend/queue-backend.service.ts';
import type { AddResult, NewJob, QueueBackendError, RemoveResult } from '../backend/queue-backend.service.ts';
import { generateJobId, invalidJobId } from '../job/job-id.util.ts';
import { count } from '../job/job-metric.util.ts';
import { invalidJobOptions, toMillis } from '../job/job-options.util.ts';
import { jobsDispatched } from '../job/job.metric.ts';
import type {
  DispatchOptions,
  Job,
  JobCounts,
  JobDefaults,
  JobRecord,
  JobState,
  QueueEvent,
  StoredJobOptions,
} from '../job/job.type.ts';
import { toTraceContext } from '../job/trace-context.util.ts';

export const MAX_PRIORITY = 2 ** 20;

export const DEFAULT_JOB_OPTIONS: StoredJobOptions = {
  attempts: 3,
  backoff: { type: 'exponential', delay: 1_000, maxDelay: 5 * 60_000, jitter: 0.25 },
  removeOnComplete: { count: 1_000 },
  removeOnFail: { count: 5_000 },
};

export class InvalidJobOptionsError extends Data.TaggedError('InvalidJobOptionsError')<{
  readonly message: string;
}> {}

export type DispatchItem<Payload> = {
  readonly payload: Payload;
  readonly options?: DispatchOptions | undefined;
};

/**
 * A typed queue. It holds no state: every method reads or writes through the `QueueBackend` in context, so the same
 * definition serves producers, workers and dashboards in any process.
 */
export type JobQueue<P extends Schema.Constraint, R extends Schema.Constraint> = {
  readonly name: string;
  readonly payload: P;
  readonly result: R;
  readonly defaults: StoredJobOptions;

  /** Adds a job. With a custom `jobId` that already exists, nothing is added and `isDuplicate` is true. */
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

  readonly getJob: (
    id: string,
  ) => Effect.Effect<
    Option.Option<Job<P['Type'], R['Type']>>,
    QueueBackendError | Schema.SchemaError,
    QueueBackend | P['DecodingServices'] | R['DecodingServices']
  >;

  readonly getJobs: (
    state: JobState,
    page?: { readonly offset?: number; readonly limit?: number },
  ) => Effect.Effect<
    ReadonlyArray<Job<P['Type'], R['Type']>>,
    QueueBackendError | Schema.SchemaError,
    QueueBackend | P['DecodingServices'] | R['DecodingServices']
  >;

  readonly getCounts: () => Effect.Effect<JobCounts, QueueBackendError, QueueBackend>;
  readonly pause: () => Effect.Effect<void, QueueBackendError, QueueBackend>;
  readonly resume: () => Effect.Effect<void, QueueBackendError, QueueBackend>;
  readonly isPaused: () => Effect.Effect<boolean, QueueBackendError, QueueBackend>;
  readonly remove: (id: string) => Effect.Effect<RemoveResult, QueueBackendError, QueueBackend>;
  /** Moves a failed job back to waiting with its attempts reset. */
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
};

/**
 * Defines a queue. `name` identifies it in the store, so producers and workers must agree on it; queue names are
 * noun-first by convention (`email-send`).
 *
 * Throws a RangeError for invalid defaults, or for a name that is empty, longer than 255 characters, or contains a
 * control character, `{` or `}`.
 */
export function define<P extends Schema.Constraint, R extends Schema.Constraint = typeof Schema.Void>(config: {
  readonly name: string;
  readonly payload: P;
  readonly result?: R;
  readonly defaults?: JobDefaults;
}): JobQueue<P, R> {
  const name = config.name;
  const invalidName = invalidQueueName(name);
  if (invalidName !== undefined) {
    throw new RangeError(`JobQueue.define: ${invalidName}`);
  }
  const resultSchema = (config.result ?? Schema.Void) as R;
  const defaults: StoredJobOptions = { ...DEFAULT_JOB_OPTIONS, ...config.defaults };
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

  const toNewJob = (item: DispatchItem<P['Type']>, now: number, traceContext: string | undefined) =>
    Effect.gen(function* () {
      const options = item.options ?? {};
      const resolved = yield* resolveOptions(defaults, options);
      const data = yield* encodePayload(item.payload);
      return { ...resolved, id: options.jobId ?? generateJobId(now), data, traceContext } satisfies NewJob;
    });

  const dispatchMany = (items: ReadonlyArray<DispatchItem<P['Type']>>) =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const now = yield* Clock.currentTimeMillis;
      // The dispatch span itself, so workers can link each job back to the code that dispatched it.
      const span = yield* Effect.option(Effect.currentSpan);
      const traceContext = Option.isSome(span) ? toTraceContext(span.value) : undefined;
      const jobs = yield* Effect.forEach(items, (item) => toNewJob(item, now, traceContext));
      const results = yield* backend.add(name, jobs);
      yield* count(jobsDispatched, { queue: name }, results.filter((result) => !result.isDuplicate).length);
      return results;
    }).pipe(
      Effect.withSpan('effect-queue.dispatch', { kind: 'producer', attributes: { queue: name, count: items.length } }),
    );

  const decodeJob = (record: JobRecord) =>
    Effect.gen(function* () {
      const { data, progress, result, ...rest } = record;
      return {
        ...rest,
        payload: yield* decodePayload(data),
        result: result === undefined ? undefined : yield* decodeResult(result),
        progress: progress === undefined ? undefined : safeParse(progress),
      } satisfies Job<P['Type'], R['Type']>;
    });

  const withBackend = <A, E>(f: (backend: QueueBackend['Service']) => Effect.Effect<A, E>) =>
    Effect.flatMap(Effect.service(QueueBackend), f);

  return {
    name,
    payload: config.payload,
    result: resultSchema,
    defaults,
    dispatch: (payload, options) =>
      Effect.map(dispatchMany([{ payload, options }]), ([result]) => result ?? { id: '', isDuplicate: false }),
    dispatchMany,
    getJob: (id) =>
      withBackend((backend) => backend.getJob(name, id)).pipe(
        Effect.flatMap(
          Option.match({
            onNone: () => Effect.succeed(Option.none()),
            onSome: (record) => Effect.map(decodeJob(record), Option.some),
          }),
        ),
      ),
    getJobs: (state, page) =>
      withBackend((backend) =>
        backend.getJobs(name, state, {
          offset: Math.max(0, Math.floor(page?.offset ?? 0)),
          limit: Math.max(0, Math.floor(page?.limit ?? 100)),
        }),
      ).pipe(Effect.flatMap((records) => Effect.forEach(records, decodeJob))),
    getCounts: () => withBackend((backend) => backend.getCounts(name)),
    pause: () => withBackend((backend) => backend.pause(name)),
    resume: () => withBackend((backend) => backend.resume(name)),
    isPaused: () => withBackend((backend) => backend.isPaused(name)),
    remove: (id) => withBackend((backend) => backend.remove(name, id)),
    retryJob: (id) => withBackend((backend) => backend.retryJob(name, id)),
    events: (options) =>
      Stream.unwrap(Effect.map(Effect.service(QueueBackend), (backend) => backend.events(name, options))),
    obliterate: () => withBackend((backend) => backend.obliterate(name)),
    encodePayload,
    decodePayload,
    encodeResult,
    decodeResult,
  };
}

function resolveOptions(
  defaults: StoredJobOptions,
  options: DispatchOptions,
): Effect.Effect<Omit<NewJob, 'id' | 'data'>, InvalidJobOptionsError> {
  const invalid = (message: string) => Effect.fail(new InvalidJobOptionsError({ message }));
  const priority = options.priority ?? 0;
  if (!Number.isInteger(priority) || priority < 0 || priority > MAX_PRIORITY) {
    return invalid(`priority must be an integer in [0, ${MAX_PRIORITY}], got ${priority}`);
  }
  const delayMs = options.delay === undefined ? 0 : toMillis(options.delay);
  if (delayMs === undefined) {
    return invalid(`delay must be a valid, finite, non-negative duration, got ${String(options.delay)}`);
  }
  const invalidId = options.jobId === undefined ? undefined : invalidJobId(options.jobId);
  if (invalidId !== undefined) {
    return invalid(invalidId);
  }
  const stored: StoredJobOptions = {
    attempts: options.attempts ?? defaults.attempts,
    backoff: options.backoff ?? defaults.backoff,
    removeOnComplete: options.removeOnComplete ?? defaults.removeOnComplete,
    removeOnFail: options.removeOnFail ?? defaults.removeOnFail,
  };
  const reason = invalidJobOptions(stored);
  if (reason !== undefined) {
    return invalid(reason);
  }
  return Effect.succeed({ priority, delayMs, options: stored });
}

function safeParse(data: string): unknown {
  try {
    return JSON.parse(data);
  } catch {
    return data;
  }
}
