import { Data, Effect, Equal, Option, Random } from 'effect';
import type { Schema } from 'effect';
import type {
  PutSchedulesResult,
  SchedulePut,
  ScheduleRecord,
  ScheduleTemplate,
} from '../backend/contract/schedule.type.ts';
import { QueueBackendError } from '../backend/queue-backend.service.ts';
import type { AddResult, QueueBackend } from '../backend/queue-backend.service.ts';
import { storeOf } from '../backend/queue-store.definition.ts';
import type { QueueAddress } from '../backend/queue-store.definition.ts';
import { scheduleJobId } from '../backend/schedule.util.ts';
import { generateJobId, invalidJobId } from '../job/job-id.util.ts';
import { indexedValues } from '../job/job-metadata.util.ts';
import { count } from '../job/job-metric.util.ts';
import type { Any as AnyJobType } from '../job/job-type.definition.ts';
import { jobsDispatched } from '../job/job.metric.ts';
import type { DispatchOptions, JobMetadata } from '../job/job.type.ts';
import type { InvalidJobOptionsError } from '../queue/invalid-job-options.error.ts';
import type { GroupPayload, JobProducer, JobQueue, JobQueueGroup, PreparedJob } from '../queue/job-queue.definition.ts';
import { dueAfterPause, dueAfterPut, MAX_TIME, toTiming } from './schedule-timing.util.ts';
import type { ScheduleTimes } from './schedule-timing.util.ts';

/** How often a change starts over because the schedule changed or ran meanwhile, before it gives up. */
const MAX_TRIES = 20;
const MAX_TRY_DELAY_MS = 100;

/** The schedule's id, group, version or times cannot be used. Nothing was stored. */
export class InvalidScheduleError extends Data.TaggedError('InvalidScheduleError')<{
  readonly message: string;
}> {}

/** What the jobs of a schedule are dispatched with. With `deduplication`, a run adds nothing while its key is held. */
export type ScheduleJobOptions = Omit<DispatchOptions, 'jobId' | 'delay' | 'at'>;

export type StoredScheduleOptions<Payload> = ScheduleTimes & {
  /** Names the schedule within its queue. The job of each run has the id `<id>:<due time in epoch ms>`. */
  readonly id: string;
  /** The payload of every run. A handler finds the time that its run was due in `job.schedule`. */
  readonly payload: Payload;
  readonly options?: ScheduleJobOptions | undefined;
  /** Runs once as soon as it is created, before its first due time. Not again when it is declared again. */
  readonly immediately?: boolean | undefined;
};

/** One schedule of a `JobQueueGroup`, with the type of its jobs. */
export type GroupScheduleOptions<T extends AnyJobType> = T extends AnyJobType
  ? StoredScheduleOptions<T['payload']['Type']> & { readonly type: T }
  : never;

/** A stored schedule. Times are epoch milliseconds of the store's clock. */
export type StoredSchedule<Payload> = Omit<ScheduleRecord, 'data' | 'revision' | 'jobName' | 'tags'> & {
  readonly payload: Payload;
  readonly metadata: JobMetadata | undefined;
};

/** A stored schedule of a `JobQueueGroup`, with the name of its jobs' type. */
export type GroupSchedule<T extends AnyJobType> = T extends AnyJobType
  ? StoredSchedule<T['payload']['Type']> & { readonly name: T['name'] }
  : never;

/** A stored schedule whose payload the schema cannot decode. It still runs. */
export type UnreadableSchedule = { readonly record: ScheduleRecord; readonly error: Schema.SchemaError };

export type SchedulePage<Schedule> = {
  readonly schedules: ReadonlyArray<Schedule>;
  readonly unreadable: ReadonlyArray<UnreadableSchedule>;
  /** `after` of the next page, or undefined if this is the last one. */
  readonly next: string | undefined;
};

export type SchedulePageOptions = {
  /** Only the schedules of this group (see `sync`). */
  readonly group?: string | undefined;
  /** Starts after this id: the `next` of the page before. */
  readonly after?: string | undefined;
  /** Defaults to 100. */
  readonly limit?: number | undefined;
};

export type UpsertResult = 'added' | 'updated' | 'unchanged';

/** What `sync` did with each schedule, by id. */
export type SyncResult = {
  readonly added: ReadonlyArray<string>;
  readonly updated: ReadonlyArray<string>;
  readonly unchanged: ReadonlyArray<string>;
  readonly removed: ReadonlyArray<string>;
  /** The group belongs to a higher version, so nothing was done. */
  readonly isOutdated: boolean;
};

type Producer<P extends Schema.Constraint, Store> = Pick<
  JobProducer<P, Schema.Constraint, Schema.Constraint, Store>,
  'name' | 'store' | 'payload' | 'prepare'
>;
type Reader<P extends Schema.Constraint, Store> = Pick<
  JobQueue<P, Schema.Constraint, Schema.Constraint, never, never, Store>,
  'name' | 'store' | 'payload' | 'decodePayload'
>;
type ChangeError = QueueBackendError | Schema.SchemaError | InvalidJobOptionsError | InvalidScheduleError;

/** A schedule that is checked and encoded. */
type Declaration = ScheduleTemplate & Pick<SchedulePut, 'id' | 'timing'> & { readonly isImmediate: boolean };

/**
 * Stores a schedule, which every worker of the queue then runs, or changes the one with this id. Declaring it the same
 * way again changes nothing, so it can be called on every start.
 *
 * A change of the payload or options counts from the next run on. A change of the times counts from now on, but a run
 * that is due already still happens. A schedule that is paused stays paused, one that has ended starts again only if its
 * new `endAt` or `limit` leaves it a run, and one of a group stays in it.
 *
 * To schedule one job type of a group, pass `group.producer(type)` as the queue.
 */
export function upsert<P extends Schema.Constraint, Store = QueueBackend>(
  queue: Producer<P, Store>,
  schedule: StoredScheduleOptions<P['Type']>,
): Effect.Effect<UpsertResult, ChangeError, Store | P['EncodingServices']> {
  return Effect.gen(function* () {
    const backend = yield* Effect.service(storeOf(queue));
    const declaration = yield* declare(schedule, (payload, options) => queue.prepare(payload, options));
    return yield* untilStored(queue.name, (slackMs) =>
      Effect.gen(function* () {
        const { now, schedules } = yield* backend.getSchedules(queue.name, [declaration.id]);
        const [current] = schedules;
        const outcome = compare(current, declaration);
        if (outcome === 'unchanged') {
          return Option.some(outcome);
        }
        const result = yield* backend.putSchedules(queue.name, [toPut(declaration, current, now + slackMs)]);
        return result._tag === 'Stored' ? Option.some(outcome) : Option.none();
      }),
    );
  });
}

/**
 * Makes the stored schedules of a group the ones that are given: it adds and changes them like `upsert`, and removes the
 * others that the group has. In one step, so there is never a moment in which some of them are missing. A schedule
 * that is in another group, or in none, joins this one.
 *
 * Call it on every start with all the schedules that the app declares in code. While two versions of the app run at
 * once, the one that calls it last wins. To let the newer one win whatever the order, give it a higher `version`: the
 * older one then does nothing and gets `isOutdated`.
 */
export function sync<P extends Schema.Constraint, Store = QueueBackend>(
  queue: Producer<P, Store>,
  group: string,
  schedules: ReadonlyArray<StoredScheduleOptions<P['Type']>>,
  options?: { readonly version?: number | undefined },
): Effect.Effect<SyncResult, ChangeError, Store | P['EncodingServices']>;
export function sync<T extends AnyJobType, Store = QueueBackend>(
  queue: JobQueueGroup<T, never, never, Store>,
  group: string,
  schedules: ReadonlyArray<GroupScheduleOptions<T>>,
  options?: { readonly version?: number | undefined },
): Effect.Effect<SyncResult, ChangeError, Store | T['payload']['EncodingServices']>;
export function sync(
  queue: Producer<Schema.Constraint, unknown> | JobQueueGroup<AnyJobType, never, never, unknown>,
  group: string,
  schedules: ReadonlyArray<StoredScheduleOptions<unknown> & { readonly type?: AnyJobType }>,
  { version }: { readonly version?: number | undefined } = {},
): Effect.Effect<SyncResult, ChangeError, unknown> {
  return Effect.gen(function* () {
    const ids = schedules.map(({ id }) => id);
    const twice = ids.find((id, i) => ids.indexOf(id) !== i);
    const invalid =
      invalidGroup(group) ??
      (version !== undefined && (!Number.isSafeInteger(version) || version < 0)
        ? `version must be a non-negative integer, got ${version}`
        : undefined) ??
      (twice === undefined ? undefined : `two schedules have the id ${twice}`);
    if (invalid !== undefined) {
      return yield* new InvalidScheduleError({ message: invalid });
    }
    const backend = yield* Effect.service(storeOf(queue));
    const declarations = yield* Effect.forEach(schedules, (schedule) =>
      declare(schedule, (payload, options) => prepareFor(queue, schedule.type).prepare(payload, options)),
    );
    return yield* untilStored(queue.name, (slackMs) =>
      Effect.gen(function* () {
        const found = yield* backend.getSchedules(queue.name, ids, group);
        const outcomes = declarations.map((declaration, i) => {
          const current = found.schedules[i];
          const outcome = compare(current, declaration);
          return outcome === 'unchanged' && current?.group !== group ? 'updated' : outcome;
        });
        const idsOf = (outcome: UpsertResult) => ids.filter((_, i) => outcomes[i] === outcome);
        const result = {
          added: idsOf('added'),
          updated: idsOf('updated'),
          unchanged: idsOf('unchanged'),
          removed: [],
          isOutdated: false,
        };
        const storedVersion = found.group?.version;
        if (version !== undefined && storedVersion !== undefined && storedVersion > version) {
          return Option.some(NOTHING_SYNCED);
        }
        // So that all the processes that start with one declaration do not get in each other's way.
        if (
          result.unchanged.length === ids.length &&
          found.group?.ids.length === ids.length &&
          (version === undefined || version === storedVersion)
        ) {
          return Option.some(result);
        }
        const puts = declarations.map((declaration, i) => toPut(declaration, found.schedules[i], found.now + slackMs));
        const answer = yield* backend.putSchedules(queue.name, puts, { name: group, version });
        return toSyncResult(answer, result);
      }),
    );
  });
}

const NOTHING_SYNCED: SyncResult = { added: [], updated: [], unchanged: [], removed: [], isOutdated: true };

function toSyncResult(answer: PutSchedulesResult, result: SyncResult): Option.Option<SyncResult> {
  switch (answer._tag) {
    case 'Conflict':
      return Option.none();
    case 'Outdated':
      return Option.some(NOTHING_SYNCED);
    case 'Stored':
      return Option.some({ ...result, removed: answer.removed });
  }
}

/** Reads one schedule. Fails with a SchemaError for one whose payload the schema cannot decode. */
export function get<P extends Schema.Constraint, Store = QueueBackend>(
  queue: Reader<P, Store>,
  id: string,
): Effect.Effect<
  Option.Option<StoredSchedule<P['Type']>>,
  QueueBackendError | Schema.SchemaError,
  Store | P['DecodingServices']
>;
export function get<T extends AnyJobType, Store = QueueBackend>(
  queue: JobQueueGroup<T, never, never, Store>,
  id: string,
): Effect.Effect<
  Option.Option<GroupSchedule<T>>,
  QueueBackendError | Schema.SchemaError,
  Store | T['payload']['DecodingServices']
>;
export function get(
  queue: Reader<Schema.Constraint, unknown> | JobQueueGroup<AnyJobType, never, never, unknown>,
  id: string,
): Effect.Effect<Option.Option<unknown>, QueueBackendError | Schema.SchemaError, unknown> {
  return Effect.flatMap(Effect.service(storeOf(queue)), (backend) => backend.getSchedules(queue.name, [id])).pipe(
    Effect.flatMap(({ schedules: [record] }) =>
      record === undefined ? Effect.succeedNone : Effect.asSome(decode(queue, record)),
    ),
  );
}

/** Reads a page of the schedules of a queue, sorted by id. */
export function list<P extends Schema.Constraint, Store = QueueBackend>(
  queue: Reader<P, Store>,
  page?: SchedulePageOptions,
): Effect.Effect<SchedulePage<StoredSchedule<P['Type']>>, QueueBackendError, Store | P['DecodingServices']>;
export function list<T extends AnyJobType, Store = QueueBackend>(
  queue: JobQueueGroup<T, never, never, Store>,
  page?: SchedulePageOptions,
): Effect.Effect<SchedulePage<GroupSchedule<T>>, QueueBackendError, Store | T['payload']['DecodingServices']>;
export function list(
  queue: Reader<Schema.Constraint, unknown> | JobQueueGroup<AnyJobType, never, never, unknown>,
  { after, group, limit = 100 }: SchedulePageOptions = {},
): Effect.Effect<SchedulePage<unknown>, QueueBackendError, unknown> {
  // The stores take a whole number only, so `limit: Infinity`, for every schedule, becomes a large one.
  const size = Math.min(MAX_PAGE_SIZE, Math.max(1, Math.floor(limit)));
  return Effect.gen(function* () {
    const backend = yield* Effect.service(storeOf(queue));
    const records = yield* backend.listSchedules(queue.name, { after, group, limit: size + 1 });
    const page = records.slice(0, size);
    const [schedules, unreadable] = yield* Effect.partition(page, (record) =>
      Effect.mapError(decode(queue, record), (error) => ({ record, error })),
    );
    return { schedules, unreadable, next: records.length > size ? page.at(-1)?.id : undefined };
  });
}

const MAX_PAGE_SIZE = 1_000_000;

/** Removes a schedule. Jobs that it added stay. Returns false if there is none with this id. */
export function remove<Store = QueueBackend>(
  queue: QueueAddress<Store>,
  id: string,
): Effect.Effect<boolean, QueueBackendError, Store> {
  return Effect.flatMap(Effect.service(storeOf(queue)), (backend) => backend.removeSchedule(queue.name, id));
}

/**
 * Adds a job of the schedule now, also if it is paused or has ended. Its next run stays when it is, and this one does
 * not count for its `limit`. None if there is no such schedule.
 */
export function trigger<Store = QueueBackend>(
  queue: QueueAddress<Store>,
  id: string,
): Effect.Effect<Option.Option<AddResult>, QueueBackendError, Store> {
  return Effect.gen(function* () {
    const backend = yield* Effect.service(storeOf(queue));
    const { now, schedules } = yield* backend.getSchedules(queue.name, [id]);
    const [schedule] = schedules;
    if (schedule === undefined) {
      return Option.none();
    }
    const result = yield* backend.triggerSchedule(queue.name, id, generateJobId(now));
    if (result?.isDuplicate === false) {
      const { jobName } = schedule;
      yield* count(
        jobsDispatched,
        jobName === undefined ? { queue: queue.name } : { queue: queue.name, job: jobName },
        1,
      );
    }
    return Option.fromUndefinedOr(result);
  });
}

/** Stops a schedule from running until it is resumed, whoever declares it meanwhile. Returns false if there is none. */
export function pause<Store = QueueBackend>(
  queue: QueueAddress<Store>,
  id: string,
): Effect.Effect<boolean, QueueBackendError, Store> {
  return Effect.flatMap(Effect.service(storeOf(queue)), (backend) => backend.pauseSchedule(queue.name, id));
}

/** Lets a schedule run again from its next due time on, without the runs it missed. Returns false if there is none. */
export function resume<Store = QueueBackend>(
  queue: QueueAddress<Store>,
  id: string,
): Effect.Effect<boolean, QueueBackendError, Store> {
  return Effect.flatMap(Effect.service(storeOf(queue)), (backend) =>
    untilStored(queue.name, (slackMs) =>
      Effect.gen(function* () {
        const { now, schedules } = yield* backend.getSchedules(queue.name, [id]);
        const [schedule] = schedules;
        if (schedule?.isPaused !== true) {
          return Option.some(schedule !== undefined);
        }
        const dueAt = yield* attemptTiming(() => dueAfterPause(schedule, now + slackMs)).pipe(
          Effect.mapError((cause) => new QueueBackendError({ message: `schedule ${id} cannot be read`, cause })),
        );
        const { group: _group, revision, ...rest } = schedule;
        const put = { ...rest, ifRevision: revision, isPaused: false, dueAt };
        const result = yield* backend.putSchedules(queue.name, [put]);
        return result._tag === 'Stored' ? Option.some(true) : Option.none();
      }),
    ),
  );
}

function prepareFor(
  queue: Producer<Schema.Constraint, unknown> | JobQueueGroup<AnyJobType, never, never, unknown>,
  type: AnyJobType | undefined,
): Pick<Producer<Schema.Constraint, unknown>, 'prepare'> {
  return 'producer' in queue ? queue.producer(type as AnyJobType) : queue;
}

function decode(
  queue: Reader<Schema.Constraint, unknown> | JobQueueGroup<AnyJobType, never, never, unknown>,
  record: ScheduleRecord,
): Effect.Effect<unknown, Schema.SchemaError, unknown> {
  const { data, jobName: _jobName, revision: _revision, tags, ...stored } = record;
  const rest = { ...stored, metadata: tags?.metadata };
  if ('producer' in queue) {
    return Effect.map(queue.queue.decodePayload(data), ({ name, payload }: GroupPayload<AnyJobType>) => ({
      ...rest,
      name,
      payload,
    }));
  }
  return Effect.map(queue.decodePayload(data), (payload) => ({ ...rest, payload }));
}

function declare<E, R>(
  schedule: StoredScheduleOptions<unknown>,
  prepare: (payload: unknown, options: DispatchOptions) => Effect.Effect<PreparedJob, E, R>,
): Effect.Effect<Declaration, E | InvalidScheduleError, R> {
  return Effect.gen(function* () {
    const { id, immediately = false, options, payload, ...times } = schedule;
    // Checked as the longest job id a run can get.
    const invalidId = id === '' ? 'it must not be empty' : invalidJobId(scheduleJobId(id, MAX_TIME));
    if (invalidId !== undefined) {
      return yield* new InvalidScheduleError({ message: `the id of the schedule cannot make a job id: ${invalidId}` });
    }
    const timing = yield* attemptTiming(() => toTiming(times));
    if (immediately && timing.startAt !== undefined) {
      return yield* new InvalidScheduleError({ message: 'a schedule cannot run immediately and have a startAt' });
    }
    // The store gives each run its own id, so an idempotency key of the job type is not asked for one. Untyped callers
    // may still pass a time.
    const { job, jobName } = yield* prepare(payload, { ...options, jobId: id, delay: undefined, at: undefined });
    const { index, metadata, name } = job;
    return {
      id,
      timing,
      isImmediate: immediately,
      data: job.data,
      options: job.options,
      priority: job.priority,
      isLifo: job.isLifo === true ? true : undefined,
      deduplication: job.deduplication,
      tags: metadata === undefined && name === undefined ? undefined : { metadata, index, name },
      jobName,
    };
  });
}

function attemptTiming<A>(f: () => A): Effect.Effect<A, InvalidScheduleError> {
  return Effect.try({
    try: f,
    catch: (error) => new InvalidScheduleError({ message: error instanceof Error ? error.message : String(error) }),
  });
}

function invalidGroup(group: string): string | undefined {
  const reason = invalidJobId(group);
  return reason === undefined ? undefined : `invalid group name: ${reason.replace('jobId', 'it')}`;
}

function compare(current: ScheduleRecord | undefined, declaration: Declaration): UpsertResult {
  if (current === undefined) {
    return 'added';
  }
  return Equal.equals(toComparable(current), toComparable(declaration)) ? 'unchanged' : 'updated';
}

/** What a declaration says, as JSON has it: without the parts that are undefined, which not every store keeps. */
function toComparable(schedule: ScheduleTemplate & Pick<SchedulePut, 'timing'>) {
  const { data, deduplication, isLifo, jobName, options, priority, tags = {}, timing } = schedule;
  const { metadata } = tags;
  const said = {
    data,
    deduplication,
    indexed: indexedValues(tags),
    isLifo,
    jobName,
    metadata,
    options,
    priority,
    timing,
  };
  return JSON.parse(JSON.stringify(said)) as unknown;
}

function toPut(declaration: Declaration, current: ScheduleRecord | undefined, now: number): SchedulePut {
  const { isImmediate, ...rest } = declaration;
  return {
    ...rest,
    ifRevision: current?.revision ?? 0,
    isPaused: current?.isPaused ?? false,
    dueAt: dueAfterPut(current, declaration.timing, now, isImmediate),
  };
}

/**
 * Reads, decides and writes, until nothing came in between. `slackMs` is added to the time that was read once that
 * happens again and again, as a due time only a moment away may have passed before it is stored.
 */
function untilStored<A, E, R>(
  queue: string,
  attempt: (slackMs: number) => Effect.Effect<Option.Option<A>, E, R>,
): Effect.Effect<A, E | QueueBackendError, R> {
  return Effect.gen(function* () {
    for (let i = 0; i < MAX_TRIES; i++) {
      const delayMs = Math.min(MAX_TRY_DELAY_MS, 2 ** i);
      const result = yield* attempt(i < 3 ? 0 : delayMs);
      if (Option.isSome(result)) {
        return result.value;
      }
      yield* Effect.sleep((yield* Random.next) * delayMs);
    }
    return yield* new QueueBackendError({
      message: `the schedules of ${queue} changed on each of ${MAX_TRIES} tries to store a change of them`,
    });
  });
}
