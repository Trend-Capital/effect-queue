import { Clock, Data, Duration, Effect, Formatter, Layer, Option, Queue, Stream } from 'effect';
import type { Scope } from 'effect';
import { SqlClient } from 'effect/sql';
import type { SqlError, Statement } from 'effect/sql';
import { toMillis } from '../job/job-options.util.ts';
import type { JobRecord, QueueEvent, Retention, StoredJobOptions } from '../job/job.type.ts';
import { JobState, QueueEventType } from '../job/job.type.ts';
import { childFailedReason, flattenFlow, REMOVED_REASON, stalledReason } from './backend.util.ts';
import type { FlowEntry } from './backend.util.ts';
import { LockLostError, QueueBackend, QueueBackendError } from './queue-backend.service.ts';
import type {
  AddFlowResult,
  AddResult,
  ChildRecord,
  ClaimResult,
  NewDeduplication,
  NewJob,
  QueueBackendShape,
  RemoveResult,
  StalledResult,
  Waiter,
} from './queue-backend.service.ts';

const MAX_EVENTS = 10_000;
/** Events are trimmed when an inserted event id is a multiple of this, so trimming stays approximate and cheap. */
const TRIM_EVERY = 500;
const EVENT_BATCH = 100;
const EVENT_RETRY_DELAY = Duration.seconds(1);
/** Bounds the rows one transition touches, like the Redis scripts' `LIMIT 0 1000`. */
const BATCH = 1_000;
/** The most finished jobs between two trims of a queue: less than `BATCH`, so that trimming keeps up. */
const MAX_TRIM_INTERVAL = 500;
const DEFAULT_POLL_INTERVAL_MS = 500;
/** Bounds how long a transaction of our own may wait for its next statement before Postgres ends its session. */
const MAX_IDLE_MS = 30_000;
const MIN_IDLE_MS = 1_000;

/** The store clock in epoch milliseconds. `clock_timestamp()`, unlike `now()`, is not frozen at transaction start. */
const NOW_MS = 'floor(extract(epoch from clock_timestamp()) * 1000)::bigint';

const JOB_COLUMNS = [
  'id',
  'state',
  'data',
  'options',
  'priority',
  'attempts_made',
  'attempts_started',
  'stalled_count',
  'created_at',
  'process_at',
  'processed_at',
  'finished_at',
  'result',
  'failed_reason',
  'progress',
  'trace_context',
  'deduplication_id',
  'parent_queue',
  'parent_id',
];

/** Columns the job table gained after its first version, with their types. */
const ADDED_JOB_COLUMNS = {
  deduplication_id: 'text',
  parent_queue: 'text',
  parent_id: 'text',
  child_position: 'integer',
  child_count: 'integer NOT NULL DEFAULT 0',
  pending_children: 'integer NOT NULL DEFAULT 0',
  failed_children: 'integer NOT NULL DEFAULT 0',
  release_delay: 'bigint NOT NULL DEFAULT 0',
} as const;

/** The same for the state table. Groups written before it was added are listed last. */
const ADDED_STATE_COLUMNS = { sequence: 'bigint NOT NULL DEFAULT 0' } as const;

export type PostgresBackendOptions = {
  /** Prepended to every table, index, sequence and notification channel. Defaults to `eq_`. */
  readonly prefix?: string | undefined;
  /**
   * How often an event stream polls for new events, and how often a waiter polls for work when the client cannot
   * `LISTEN`. Defaults to 500 milliseconds.
   */
  readonly pollInterval?: Duration.Input | undefined;
};

/** Postgres returns `int8` as `bigint` and `int4` as `number`. */
type Int = bigint | number | string;

type JobRow = {
  readonly id: string;
  readonly state: string;
  readonly data: string;
  readonly options: string;
  readonly priority: Int;
  readonly attempts_made: Int;
  readonly attempts_started: Int;
  readonly stalled_count: Int;
  readonly created_at: Int;
  readonly process_at: Int | null;
  readonly processed_at: Int | null;
  readonly finished_at: Int | null;
  readonly result: string | null;
  readonly failed_reason: string | null;
  readonly progress: string | null;
  readonly trace_context: string | null;
  readonly deduplication_id: string | null;
  readonly parent_queue: string | null;
  readonly parent_id: string | null;
};

/** What it takes to find a job's record with its parent. */
type LinkedRow = Pick<JobRow, 'id' | 'parent_queue' | 'parent_id'> & { readonly child_position: Int | null };

/** What it takes to fail a job. */
type FailableRow = LinkedRow & Pick<JobRow, 'options' | 'deduplication_id'>;

/**
 * A job with children, whose row stays locked while its children's records change. `pending_children` counts those it
 * waits for, and `failed_children` those whose failure fails it.
 */
type ParentRow = FailableRow &
  Pick<JobRow, 'state'> & {
    readonly pending_children: Int;
    readonly failed_children: Int;
    readonly release_delay: Int;
  };

type ChildRow = {
  readonly queue: string;
  readonly id: string;
  readonly on_failure: string;
  readonly state: string;
  readonly value: string | null;
};

type ChildOutcome = { readonly state: 'completed' | 'failed'; readonly value: string };

/** Rolls back a flow that found ids of its own already there. */
class FlowConflictError extends Data.TaggedError('FlowConflictError')<{ readonly result: AddFlowResult }> {}

/** Rolls back a dispatch that found the job it may have to replace locked. */
class HolderLockedError extends Data.TaggedError('HolderLockedError')<{ readonly jobId: string }> {}

/** A deduplication key. `job_id` is empty in a row that was only added to lock the key. */
type KeyRow = {
  readonly id: string;
  readonly job_id: string;
  readonly mode: string;
  readonly expires_at: Int | null;
  /** The dispatch `keep-last` adds once the job finishes: a `NewJob` as JSON. */
  readonly next: string | null;
};

type EventRow = {
  readonly xid: string;
  readonly id: Int;
  readonly type: string;
  readonly job_id: string | null;
  readonly detail: string | null;
  readonly at: Int;
};

type NewEvent = {
  readonly type: QueueEventType;
  readonly jobId?: string | undefined;
  readonly detail?: string | undefined;
};

/** Position in the event table: events are read in `(xid, id)` order. */
type EventCursor = { readonly xid: string; readonly id: string };

type Listen = (channel: string) => Effect.Effect<Queue.Dequeue<unknown, unknown>, unknown, Scope.Scope>;

type Names = {
  readonly prefix: string;
  readonly sequence: string;
  readonly queue: string;
  readonly job: string;
  readonly event: string;
  readonly state: string;
  readonly key: string;
  readonly child: string;
  readonly indexes: {
    readonly jobWaiting: string;
    readonly jobDelayed: string;
    readonly jobActive: string;
    readonly jobFinished: string;
    readonly eventRead: string;
    readonly eventTrim: string;
    readonly keyExpiry: string;
    readonly jobWaitingChildren: string;
    readonly stateList: string;
  };
};

/**
 * `QueueBackend` on Effect's portable `SqlClient`, for **Postgres only** (it uses `FOR UPDATE SKIP LOCKED`,
 * `pg_notify`, `xid8` and `clock_timestamp()`). Provide `PgClient.layer` from `@effect/sql-pg`. Tables are created
 * at layer build when missing.
 *
 * `add` runs on the `SqlClient` in context, so dispatching inside `sql.withTransaction` writes the job in that
 * transaction: workers never see it, and are never woken for it, unless the transaction commits.
 *
 * Waiters `LISTEN` when the client has a `listen` method (`PgClient` does), holding one pooled connection each.
 * Otherwise they poll every `pollInterval`. Event streams poll every `pollInterval`; an event becomes readable once
 * every transaction that began writing before it has ended, so a long transaction delays events but never loses one.
 */
export function layer(
  options: PostgresBackendOptions = {},
): Layer.Layer<QueueBackend, QueueBackendError, SqlClient.SqlClient> {
  const prefix = options.prefix ?? 'eq_';
  const pollMs = options.pollInterval === undefined ? DEFAULT_POLL_INTERVAL_MS : toMillis(options.pollInterval);
  if (pollMs === undefined || pollMs < 1) {
    throw new RangeError(
      `PostgresBackend: pollInterval must be a finite duration of at least 1ms, got ${Formatter.format(options.pollInterval)}`,
    );
  }
  const names = tableNames(prefix);
  return Layer.effect(
    QueueBackend,
    Effect.gen(function* () {
      const client = yield* SqlClient.SqlClient;
      const sql = client.withoutTransforms();
      yield* run(createSchema(sql, names), 'create its tables');
      return makePostgresBackend(sql, names, listenOf(client), pollMs);
    }),
  );
}

function makePostgresBackend(
  sql: SqlClient.SqlClient,
  names: Names,
  listen: Listen | undefined,
  pollMs: number,
): QueueBackendShape {
  const jobTable = sql(names.job);
  const queueTable = sql(names.queue);
  const eventTable = sql(names.event);
  const stateTable = sql(names.state);
  const keyTable = sql(names.key);
  const childTable = sql(names.child);
  const sequence = quoteIdentifier(names.sequence);
  const now = sql.literal(NOW_MS);
  const columns = (alias: string) => sql.literal(JOB_COLUMNS.map((column) => `${alias}.${column}`).join(', '));

  /** How many more jobs this process finishes before it trims again, by queue, state and limit. */
  const finishesUntilTrim = new Map<string, number>();

  const readNow = Effect.map(sql<{ readonly now: Int }>`SELECT ${now} AS now`, ([row]) => Number(row?.now ?? 0));

  /** `readNow` as the first statement of a transaction. */
  const begin = Effect.flatMap(limitIdle(sql), (idleLimit) =>
    Effect.map(sql<{ readonly now: Int }>`SELECT ${now} AS now, ${idleLimit} AS idle_limit`, ([row]) =>
      Number(row?.now ?? 0),
    ),
  );

  function held(token: string, at: number | Statement.Fragment): Statement.Fragment {
    return sql`state = 'active' AND lock_token = ${token} AND lock_expires_at > ${at}`;
  }

  function emit(queue: string, at: number, events: ReadonlyArray<NewEvent>): Effect.Effect<void, SqlError.SqlError> {
    if (events.length === 0) {
      return Effect.void;
    }
    const input = JSON.stringify(
      events.map((event, ord) => ({
        ord,
        type: event.type,
        job_id: event.jobId ?? null,
        detail: event.detail ?? null,
      })),
    );
    return sql<{ readonly id: Int }>`
      INSERT INTO ${eventTable} (queue, type, job_id, detail, at)
      SELECT ${queue}, e.type, e.job_id, e.detail, ${at}
      FROM json_to_recordset(${input}::json) AS e(ord integer, type text, job_id text, detail text)
      ORDER BY e.ord
      RETURNING id
    `.pipe(Effect.flatMap((rows) => trimEventsAfter(queue, rows)));
  }

  /** Trims a queue's events if one of those just recorded is due to. */
  function trimEventsAfter(
    queue: string,
    recorded: ReadonlyArray<{ readonly id: Int }>,
  ): Effect.Effect<void, SqlError.SqlError> {
    return recorded.some((event) => Number(event.id) % TRIM_EVERY === 0) ? trimEvents(queue) : Effect.void;
  }

  /** Leaves out events that another transaction is trimming: it may trim the events of a second queue, as a flow does. */
  function trimEvents(queue: string): Effect.Effect<void, SqlError.SqlError> {
    return Effect.asVoid(sql`
      DELETE FROM ${eventTable} WHERE ctid = ANY(ARRAY(
        SELECT ctid FROM ${eventTable}
        WHERE queue = ${queue}
        AND id <= (SELECT id FROM ${eventTable} WHERE queue = ${queue} ORDER BY id DESC OFFSET ${MAX_EVENTS} LIMIT 1)
        FOR UPDATE SKIP LOCKED
      ))
    `);
  }

  /** Notifies the queue's waiters, on commit, unless the queue is paused. */
  function wake(queue: string, condition?: Statement.Fragment): Effect.Effect<void, SqlError.SqlError> {
    return Effect.asVoid(sql`
      SELECT count(*) AS woken FROM (
        SELECT pg_notify(${channelOf(names.prefix, queue)}, '')
        WHERE NOT EXISTS (SELECT 1 FROM ${queueTable} WHERE name = ${queue} AND is_paused)
        ${condition === undefined ? sql`` : sql`AND ${condition}`}
      ) AS notified
    `);
  }

  const hasReadyOrDelayed = (queue: string) =>
    sql`EXISTS (SELECT 1 FROM ${jobTable} WHERE queue = ${queue} AND state IN ('waiting', 'delayed'))`;

  function applyRetention(
    queue: string,
    state: JobState.COMPLETED | JobState.FAILED,
    id: string,
    retention: Retention,
    at: number,
  ): Effect.Effect<void, SqlError.SqlError> {
    if (retention === false) {
      return Effect.void;
    }
    if (retention === true) {
      return deleteJobs(queue, sql`queue = ${queue} AND id = ${id}`);
    }
    const byAge =
      retention.age === undefined
        ? Effect.void
        : deleteFinished(
            queue,
            state,
            // Up to the oldest one to keep, so that this reads only what it deletes.
            sql`finish_sequence < (
              SELECT finish_sequence FROM ${jobTable} WHERE queue = ${queue} AND state = ${sql.literal(`'${state}'`)}
              AND finished_at >= ${at - whole(retention.age)}
              ORDER BY finish_sequence
              LIMIT 1
            )`,
          );
    const count = Math.max(0, Math.floor(retention.count ?? 0));
    const byCount =
      retention.count === undefined || !isTrimDue(queue, state, count)
        ? Effect.void
        : deleteFinished(
            queue,
            state,
            sql`finish_sequence <= (
              SELECT finish_sequence FROM ${jobTable} WHERE queue = ${queue} AND state = ${sql.literal(`'${state}'`)}
              ORDER BY finish_sequence DESC
              OFFSET ${count}
              LIMIT 1
            )`,
          );
    return Effect.andThen(byAge, byCount);
  }

  /**
   * Whether this finish is the one that trims its queue to `count`. Finding what is past the limit reads every job
   * within it, so with a large limit only the first finish does, and then one in every tenth of the limit.
   */
  function isTrimDue(queue: string, state: JobState, count: number): boolean {
    const every = Math.min(MAX_TRIM_INTERVAL, Math.floor(count / 10));
    if (every <= 1) {
      return true;
    }
    const key = pairKey(queue, `${state}/${count}`);
    const left = finishesUntilTrim.get(key) ?? 0;
    finishesUntilTrim.set(key, left === 0 ? every - 1 : left - 1);
    return left === 0;
  }

  /**
   * Deletes the oldest finished jobs that match, leaving out any that another settlement is deleting. The state is a
   * literal, so that a plan made for any parameters can use the partial index.
   */
  function deleteFinished(
    queue: string,
    state: JobState.COMPLETED | JobState.FAILED,
    condition: Statement.Fragment,
  ): Effect.Effect<void, SqlError.SqlError> {
    return deleteJobs(
      queue,
      sql`ctid = ANY(ARRAY(
        SELECT ctid FROM ${jobTable}
        WHERE queue = ${queue} AND state = ${sql.literal(`'${state}'`)} AND ${condition}
        ORDER BY finish_sequence
        LIMIT ${BATCH}
        FOR UPDATE SKIP LOCKED
      ))`,
    );
  }

  /** Deletes jobs of a queue, with what they recorded of their children. */
  function deleteJobs(queue: string, condition: Statement.Fragment): Effect.Effect<void, SqlError.SqlError> {
    return sql<{ readonly id: string; readonly child_count: Int }>`
      DELETE FROM ${jobTable} WHERE ${condition} RETURNING id, child_count
    `.pipe(
      Effect.flatMap((rows) => {
        const parents = rows.filter((row) => Number(row.child_count) > 0).map((row) => row.id);
        return parents.length === 0
          ? Effect.void
          : Effect.asVoid(sql`
              DELETE FROM ${childTable} WHERE parent_queue = ${queue}
              AND parent_id IN (SELECT json_array_elements_text(${JSON.stringify(parents)}::json))
            `);
      }),
    );
  }

  /**
   * Adds the jobs of a flow, or fails with what already exists. The rows go in as one statement and by id, as in
   * `insertJobs`.
   */
  function addFlow(entries: ReadonlyArray<FlowEntry>): Effect.Effect<void, SqlError.SqlError | FlowConflictError> {
    return Effect.gen(function* () {
      const at = yield* begin;
      const jobs = JSON.stringify(
        entries.map(({ childCount, job, parent, queue }, ord) => ({
          ord,
          queue,
          id: job.id,
          state: childCount > 0 ? 'waiting-children' : whole(job.delayMs) > 0 ? 'delayed' : 'waiting',
          data: job.data,
          options: JSON.stringify(job.options),
          priority: Math.floor(job.priority),
          process_at: childCount === 0 && whole(job.delayMs) > 0 ? at + whole(job.delayMs) : null,
          trace_context: job.traceContext ?? null,
          parent_queue: parent?.queue ?? null,
          parent_id: parent?.id ?? null,
          child_position: parent?.position ?? null,
          child_count: childCount,
          release_delay: childCount > 0 ? whole(job.delayMs) : 0,
        })),
      );
      const inserted = yield* sql<{ readonly queue: string; readonly id: string }>`
        INSERT INTO ${jobTable} (queue, id, state, data, options, priority, sequence, created_at, process_at,
          trace_context, parent_queue, parent_id, child_position, child_count, pending_children, release_delay)
        SELECT queue, id, state, data, options, priority, sequence, ${at}, process_at,
          trace_context, parent_queue, parent_id, child_position, child_count, child_count, release_delay
        FROM (
          SELECT *, nextval(${sequence}::regclass) AS sequence FROM (
            SELECT * FROM json_to_recordset(${jobs}::json) AS j(ord integer, queue text, id text, state text, data text,
              options text, priority integer, process_at bigint, trace_context text, parent_queue text, parent_id text,
              child_position integer, child_count integer, release_delay bigint)
            ORDER BY ord
          ) AS ordered
        ) AS input
        ORDER BY queue, id
        ON CONFLICT (queue, id) DO NOTHING
        RETURNING queue, id
      `;
      const added = new Set(inserted.map((row) => pairKey(row.queue, row.id)));
      const existing = entries.find((entry) => !added.has(pairKey(entry.queue, entry.job.id)));
      if (existing !== undefined) {
        return yield* new FlowConflictError({
          result:
            existing.parent === undefined
              ? { _tag: 'Duplicate' }
              : { _tag: 'Conflict', queue: existing.queue, id: existing.job.id },
        });
      }
      const children = JSON.stringify(
        entries.flatMap(({ job, parent, queue }) =>
          parent === undefined
            ? []
            : [
                {
                  parent_queue: parent.queue,
                  parent_id: parent.id,
                  position: parent.position,
                  queue,
                  id: job.id,
                  on_failure: parent.onFailure,
                },
              ],
        ),
      );
      yield* sql`
        INSERT INTO ${childTable} (parent_queue, parent_id, position, queue, id, on_failure, state)
        SELECT c.*, 'pending' FROM json_to_recordset(${children}::json)
          AS c(parent_queue text, parent_id text, position integer, queue text, id text, on_failure text)
      `;
      for (const queue of new Set(entries.map((entry) => entry.queue))) {
        const own = entries.filter((entry) => entry.queue === queue);
        yield* emit(
          queue,
          at,
          own.map(({ childCount, job }): NewEvent => {
            if (childCount > 0) {
              return { type: QueueEventType.WAITING_CHILDREN, jobId: job.id };
            }
            const delay = whole(job.delayMs);
            return delay > 0
              ? { type: QueueEventType.DELAYED, jobId: job.id, detail: String(delay) }
              : { type: QueueEventType.ADDED, jobId: job.id };
          }),
        );
        if (own.some((entry) => entry.childCount === 0)) {
          yield* wake(queue);
        }
      }
    });
  }

  /**
   * Locks a job's parent, and moves what it recorded of the job from one state to another. Undefined if the job has no
   * parent, the parent is gone, or its record is not in the state `from`.
   *
   * A flow's rows are always locked from child to parent. Every job has one parent, so transactions that each start
   * from one job cannot wait for each other in a circle.
   */
  function changeRecord(queue: string, job: LinkedRow, from: ChildRow['state'], to: ChildRow['state'], value?: string) {
    return Effect.gen(function* () {
      const { parent_id: parentId, parent_queue: parentQueue } = job;
      if (parentQueue === null || parentId === null) {
        return undefined;
      }
      const [parent] = yield* sql<ParentRow>`
        SELECT id, state, options, deduplication_id, parent_queue, parent_id, child_position, pending_children,
          failed_children, release_delay
        FROM ${jobTable} WHERE queue = ${parentQueue} AND id = ${parentId} FOR UPDATE
      `;
      const [record] = yield* sql<{ readonly on_failure: string }>`
        UPDATE ${childTable} SET state = ${to}, value = ${value ?? null}
        WHERE parent_queue = ${parentQueue} AND parent_id = ${parentId} AND position = ${Number(job.child_position)}
        AND queue = ${queue} AND id = ${job.id} AND state = ${from}
        RETURNING on_failure
      `;
      if (parent === undefined || record === undefined) {
        return undefined;
      }
      const pending = Number(parent.pending_children) + (to === 'pending' ? 1 : -1);
      const failure = record.on_failure === 'fail' ? Number(to === 'failed') - Number(from === 'failed') : 0;
      const failed = Number(parent.failed_children) + failure;
      yield* sql`
        UPDATE ${jobTable} SET pending_children = ${pending}, failed_children = ${failed}
        WHERE queue = ${parentQueue} AND id = ${parentId}
      `;
      return { parent, parentQueue, pending, failed, isFailure: failure !== 0 };
    });
  }

  /** Records how a child ended with its parent, and fails the parent or puts it in line if that decides it. */
  function settleParent(
    queue: string,
    job: LinkedRow,
    { state, value }: ChildOutcome,
    at: number,
  ): Effect.Effect<void, SqlError.SqlError> {
    return Effect.gen(function* () {
      const change = yield* changeRecord(queue, job, 'pending', state, value);
      if (change?.parent.state !== JobState.WAITING_CHILDREN) {
        return;
      }
      const { isFailure, parent, parentQueue, pending } = change;
      if (isFailure) {
        const reason = childFailedReason(queue, job.id, value);
        yield* sql`
          UPDATE ${jobTable} SET state = 'failed', failed_reason = ${reason}, finished_at = ${at},
            finish_sequence = nextval(${sequence}::regclass)
          WHERE queue = ${parentQueue} AND id = ${parent.id}
        `;
        yield* emit(parentQueue, at, [{ type: QueueEventType.FAILED, jobId: parent.id, detail: reason }]);
        yield* settleFailed(parentQueue, parent, reason, at);
      } else if (pending === 0) {
        const delay = Number(parent.release_delay);
        // Set without a delay as well: it is due from now, not from when it was dispatched.
        yield* sql`
          UPDATE ${jobTable} SET state = ${delay > 0 ? 'delayed' : 'waiting'}, process_at = ${at + delay}
          WHERE queue = ${parentQueue} AND id = ${parent.id}
        `;
        yield* emit(parentQueue, at, [
          delay > 0
            ? { type: QueueEventType.DELAYED, jobId: parent.id, detail: String(delay) }
            : { type: QueueEventType.ADDED, jobId: parent.id },
        ]);
        yield* wake(parentQueue);
      }
    });
  }

  /** What follows once a job has failed for good, other than its own attempt: its key, its retention and its parent. */
  function settleFailed(
    queue: string,
    job: FailableRow,
    reason: string,
    at: number,
  ): Effect.Effect<void, SqlError.SqlError> {
    const { removeOnFail } = JSON.parse(job.options) as StoredJobOptions;
    return settleKey(queue, job, at).pipe(
      Effect.andThen(applyRetention(queue, JobState.FAILED, job.id, removeOnFail, at)),
      Effect.andThen(settleParent(queue, job, { state: 'failed', value: reason }, at)),
    );
  }

  /** Takes a failed job that is locked back to waiting, for its turn or for its children, as if it had never run. */
  function reopen(queue: string, job: LinkedRow, pending: number, at: number): Effect.Effect<void, SqlError.SqlError> {
    return Effect.gen(function* () {
      const isParent = pending > 0;
      yield* sql`
        UPDATE ${jobTable}
        SET state = ${isParent ? 'waiting-children' : 'waiting'}, attempts_made = 0, stalled_count = 0,
          finished_at = NULL, finish_sequence = NULL
        WHERE queue = ${queue} AND id = ${job.id}
      `;
      yield* emit(queue, at, [
        { type: isParent ? QueueEventType.WAITING_CHILDREN : QueueEventType.ADDED, jobId: job.id },
      ]);
      if (!isParent) {
        yield* wake(queue);
      }
      const change = yield* changeRecord(queue, job, 'failed', 'pending');
      if (change?.isFailure === true && change.parent.state === JobState.FAILED && change.failed === 0) {
        yield* reopen(change.parentQueue, change.parent, change.pending, at);
      }
    });
  }

  /** Removes a job, or with `isForced` also one that is active. */
  function removeJob(queue: string, id: string, isForced = false): Effect.Effect<RemoveResult, SqlError.SqlError> {
    return Effect.gen(function* (): Effect.fn.Return<RemoveResult, SqlError.SqlError> {
      const at = yield* begin;
      const [job] = yield* sql<FailableRow & Pick<JobRow, 'state'>>`
        SELECT id, state, options, deduplication_id, parent_queue, parent_id, child_position
        FROM ${jobTable} WHERE queue = ${queue} AND id = ${id} FOR UPDATE
      `;
      if (job === undefined) {
        return 'not-found';
      }
      if (job.state === JobState.ACTIVE && !isForced) {
        return 'active';
      }
      yield* settleKey(queue, job, at, true);
      yield* deleteJobs(queue, sql`queue = ${queue} AND id = ${id}`);
      yield* emit(queue, at, [{ type: QueueEventType.REMOVED, jobId: id }]);
      yield* settleParent(queue, job, { state: 'failed', value: REMOVED_REASON }, at);
      return 'removed';
    });
  }

  /** Fails an active job whose lock expired. Returns false if another transaction got to it first. */
  function failStalled(queue: string, id: string, reason: string): Effect.Effect<boolean, SqlError.SqlError> {
    return Effect.gen(function* () {
      const at = yield* begin;
      const [job] = yield* sql<FailableRow>`
        UPDATE ${jobTable}
        SET state = 'failed', stalled_count = stalled_count + 1, attempts_made = attempts_made + 1, lock_token = NULL,
          lock_expires_at = NULL, finished_at = ${at}, failed_reason = ${reason},
          finish_sequence = nextval(${sequence}::regclass)
        WHERE queue = ${queue} AND id = ${id} AND state = 'active' AND lock_expires_at <= ${at}
        RETURNING id, options, deduplication_id, parent_queue, parent_id, child_position
      `;
      if (job === undefined) {
        return false;
      }
      yield* emit(queue, at, [
        { type: QueueEventType.STALLED, jobId: id },
        { type: QueueEventType.FAILED, jobId: id, detail: reason },
      ]);
      yield* settleFailed(queue, job, reason, at);
      return true;
    });
  }

  /** Runs a settlement that returns whether the lock held, failing with `LockLostError` when it did not. */
  function settle(
    id: string,
    action: string,
    transition: Effect.Effect<boolean, SqlError.SqlError>,
  ): Effect.Effect<void, QueueBackendError | LockLostError> {
    return run(sql.withTransaction(transition), action).pipe(
      Effect.flatMap((isHeld) => (isHeld ? Effect.void : Effect.fail(new LockLostError({ jobId: id })))),
    );
  }

  function finishJob(
    queue: string,
    options: {
      readonly id: string;
      readonly token: string;
      readonly state: JobState.COMPLETED | JobState.FAILED;
      readonly result: string | null;
      readonly reason: string | null;
      readonly retention: Retention;
    },
  ): Effect.Effect<boolean, SqlError.SqlError> {
    const { id, reason, result, retention, state, token } = options;
    return Effect.gen(function* () {
      const isCompleted = state === JobState.COMPLETED;
      // One statement, because every job pays for each round trip that settling it takes.
      const [job] = yield* sql<
        LinkedRow & Pick<JobRow, 'deduplication_id'> & { readonly now: Int; readonly event_id: Int }
      >`
        WITH clock AS (SELECT ${now} AS now, ${yield* limitIdle(sql)} AS idle_limit),
        finished AS (
          UPDATE ${jobTable}
          SET state = ${state}, result = COALESCE(${result}, result), failed_reason = COALESCE(${reason}, failed_reason),
            lock_token = NULL, lock_expires_at = NULL, attempts_made = attempts_made + 1, finished_at = clock.now,
            finish_sequence = nextval(${sequence}::regclass)
          FROM clock
          WHERE queue = ${queue} AND id = ${id} AND ${held(token, sql`clock.now`)}
          RETURNING id, deduplication_id, parent_queue, parent_id, child_position, clock.now
        ),
        recorded AS (
          INSERT INTO ${eventTable} (queue, type, job_id, detail, at)
          SELECT ${queue}, ${isCompleted ? QueueEventType.COMPLETED : QueueEventType.FAILED}, id, ${reason}, now
          FROM finished
          RETURNING id
        )
        SELECT finished.*, (SELECT id FROM recorded) AS event_id FROM finished
      `;
      if (job === undefined) {
        return false;
      }
      const at = Number(job.now);
      yield* trimEventsAfter(queue, [{ id: job.event_id }]);
      yield* settleKey(queue, job, at);
      yield* applyRetention(queue, state, id, retention, at);
      yield* settleParent(
        queue,
        job,
        isCompleted ? { state: 'completed', value: result ?? 'null' } : { state: 'failed', value: reason ?? '' },
        at,
      );
      return true;
    });
  }

  function readEvents(queue: string, cursor: EventCursor): Effect.Effect<ReadonlyArray<EventRow>, SqlError.SqlError> {
    // Only events from transactions older than every running one: none older can still appear, so a cursor that
    // moves in (xid, id) order never skips an event that commits late. A bare `ORDER BY xid` would sort by the text
    // that is selected, where 1000 comes before 999.
    return sql<EventRow>`
      SELECT e.xid::text AS xid, e.id, e.type, e.job_id, e.detail, e.at FROM ${eventTable} AS e
      WHERE e.queue = ${queue}
      AND (e.xid, e.id) > (${cursor.xid}::xid8, ${cursor.id}::bigint)
      AND e.xid < pg_snapshot_xmin(pg_current_snapshot())
      ORDER BY e.xid, e.id
      LIMIT ${EVENT_BATCH}
    `;
  }

  function latestCursor(queue: string): Effect.Effect<EventCursor, SqlError.SqlError> {
    return Effect.map(
      sql<{ readonly xid: string; readonly id: Int }>`
        SELECT e.xid::text AS xid, e.id FROM ${eventTable} AS e
        WHERE e.queue = ${queue} AND e.xid < pg_snapshot_xmin(pg_current_snapshot())
        ORDER BY e.xid DESC, e.id DESC
        LIMIT 1
      `,
      ([row]) => (row === undefined ? { xid: '0', id: '0' } : { xid: row.xid, id: String(row.id) }),
    );
  }

  /** Whether the queue may have work for a waiter that just started listening: not paused, and jobs to claim or schedule. */
  function hasWork(queue: string): Effect.Effect<boolean, SqlError.SqlError> {
    return Effect.map(
      sql<{ readonly has_work: boolean }>`
        SELECT ${hasReadyOrDelayed(queue)}
        AND NOT EXISTS (SELECT 1 FROM ${queueTable} WHERE name = ${queue} AND is_paused) AS has_work
      `,
      ([row]) => row?.has_work === true,
    );
  }

  /**
   * Polls every `pollInterval` until the queue has a job to claim, or a delayed job due sooner than any there was
   * when the wait began (so the worker can shorten its wait), or the timeout passes.
   */
  function pollForWork(queue: string, timeoutMs: number): Effect.Effect<void, SqlError.SqlError> {
    const readWork = Effect.map(
      sql<{ readonly is_paused: boolean | null; readonly has_ready: boolean; readonly next_due: Int | null }>`
        WITH clock AS (SELECT ${now} AS now)
        SELECT
          (SELECT is_paused FROM ${queueTable} WHERE name = ${queue}) AS is_paused,
          EXISTS (
            SELECT 1 FROM ${jobTable}, clock
            WHERE queue = ${queue} AND (state = 'waiting' OR (state = 'delayed' AND process_at <= clock.now))
          ) AS has_ready,
          (SELECT min(process_at) FROM ${jobTable} WHERE queue = ${queue} AND state = 'delayed') AS next_due
      `,
      ([row]) => ({
        isPaused: row?.is_paused === true,
        hasReady: row?.has_ready === true,
        nextDue: row?.next_due == null ? undefined : Number(row.next_due),
      }),
    );
    return Effect.gen(function* () {
      const endsAt = (yield* Clock.currentTimeMillis) + Math.max(10, timeoutMs);
      const initial = yield* readWork;
      if (!initial.isPaused && initial.hasReady) {
        return;
      }
      for (;;) {
        const remaining = endsAt - (yield* Clock.currentTimeMillis);
        if (remaining <= 0) {
          return;
        }
        yield* Effect.sleep(Duration.millis(Math.min(pollMs, remaining)));
        const work = yield* readWork;
        const hasSoonerDelayed =
          work.nextDue !== undefined && (initial.nextDue === undefined || work.nextDue < initial.nextDue);
        if (!work.isPaused && (work.hasReady || hasSoonerDelayed)) {
          return;
        }
      }
    });
  }

  function addJobs(
    queue: string,
    jobs: ReadonlyArray<NewJob>,
  ): Effect.Effect<ReadonlyArray<AddResult>, SqlError.SqlError> {
    if (jobs.every((job) => job.deduplication === undefined)) {
      return insertJobs(queue, jobs);
    }
    const attempt = (lockedIds: ReadonlyArray<string>): Effect.Effect<ReadonlyArray<AddResult>, SqlError.SqlError> =>
      sql
        .withTransaction(Effect.andThen(awaitHolders(queue, lockedIds), addDeduplicated(queue, jobs)))
        .pipe(Effect.catchTag('HolderLockedError', ({ jobId }) => attempt([...lockedIds, jobId])));
    return attempt([]);
  }

  /** Waits for jobs that are locked, and keeps those locked that have not started. */
  function awaitHolders(queue: string, ids: ReadonlyArray<string>): Effect.Effect<void, SqlError.SqlError> {
    if (ids.length === 0) {
      return Effect.void;
    }
    return Effect.flatMap(
      limitIdle(sql),
      (idleLimit) => sql`
        SELECT ${idleLimit} AS idle_limit FROM ${jobTable}
        WHERE queue = ${queue} AND attempts_started = 0 AND ${inIds(ids)} ORDER BY id FOR UPDATE
      `,
    ).pipe(
      // A worker that claims meanwhile passes over them, and may go to sleep.
      Effect.flatMap((rows) => (rows.length > 0 ? wake(queue) : Effect.void)),
    );
  }

  /**
   * `addJobs` for jobs with deduplication keys, one at a time. It locks their keys first and all together, in the
   * order of `lockKeys`, so two dispatches cannot wait for each other. A settlement locks its job and then its key, so
   * nothing here waits for a job's row while it holds a key. If it matters whether a locked job is about to start, this
   * fails with `HolderLockedError`, to be tried again once that is known.
   */
  function addDeduplicated(
    queue: string,
    jobs: ReadonlyArray<NewJob>,
  ): Effect.Effect<ReadonlyArray<AddResult>, SqlError.SqlError | HolderLockedError> {
    return Effect.gen(function* () {
      const at = yield* begin;
      const ids = [...new Set(jobs.flatMap((job) => job.deduplication?.id ?? []))];
      const rows = yield* sql<KeyRow>`
        INSERT INTO ${keyTable} AS k (queue, id, job_id, mode)
        SELECT ${queue}, value, '', '' FROM json_array_elements_text(${JSON.stringify(ids)}::json) ORDER BY value
        ON CONFLICT (queue, id) DO UPDATE SET job_id = k.job_id
        RETURNING id, job_id, mode, expires_at, next
      `;
      const isHeld = (row: KeyRow) => row.job_id !== '' && (row.expires_at === null || Number(row.expires_at) > at);
      const keys = new Map(rows.filter(isHeld).map((row) => [row.id, row]));
      const results = yield* Effect.forEach(jobs, (job) =>
        Effect.gen(function* (): Effect.fn.Return<AddResult, SqlError.SqlError | HolderLockedError> {
          const { deduplication } = job;
          // Not left to the insert, which waits for a row with this id that is being settled.
          const [existing] = yield* sql`SELECT 1 FROM ${jobTable} WHERE queue = ${queue} AND id = ${job.id}`;
          if (existing !== undefined) {
            return { id: job.id, isDuplicate: true };
          }
          const holder = deduplication === undefined ? undefined : keys.get(deduplication.id);
          if (deduplication !== undefined && holder !== undefined) {
            const absorbed = yield* absorb(queue, job, deduplication, holder, at);
            if (absorbed !== undefined) {
              keys.set(deduplication.id, absorbed.key);
              return absorbed.result;
            }
          }
          const [result] = yield* insertJobs(queue, [job]);
          if (deduplication !== undefined && result?.isDuplicate === false) {
            keys.set(deduplication.id, yield* takeKey(queue, job.id, deduplication, at));
          }
          return result ?? { id: job.id, isDuplicate: true };
        }),
      );
      // The keys that were only locked, because no job of this call came to hold them.
      yield* sql`DELETE FROM ${keyTable} WHERE queue = ${queue} AND job_id = '' AND ${inIds(ids)}`;
      // Last, because it locks keys out of order: nothing may be waited for while they are held.
      yield* sql`
        DELETE FROM ${keyTable} WHERE ctid IN (
          SELECT ctid FROM ${keyTable} WHERE queue = ${queue} AND expires_at <= ${at} LIMIT 100 FOR UPDATE SKIP LOCKED
        )
      `;
      return results;
    });
  }

  function inIds(ids: ReadonlyArray<string>): Statement.Fragment {
    return sql`id = ANY(ARRAY(SELECT json_array_elements_text(${JSON.stringify(ids)}::json)))`;
  }

  /** Locks the keys of several jobs, in one order for every caller, so that no two wait for each other. */
  function lockKeys(
    queue: string,
    jobs: ReadonlyArray<Pick<JobRow, 'deduplication_id'>>,
  ): Effect.Effect<ReadonlyArray<string>, SqlError.SqlError> {
    const ids = jobs.flatMap((job) => job.deduplication_id ?? []);
    if (ids.length === 0) {
      return Effect.succeed(ids);
    }
    return sql`SELECT 1 FROM ${keyTable} WHERE queue = ${queue} AND ${inIds(ids)} ORDER BY id FOR UPDATE`.pipe(
      Effect.as(ids),
    );
  }

  /** What a dispatch comes to when another job holds its key, or undefined when it may take the key. */
  function absorb(
    queue: string,
    job: NewJob,
    { id, isExtended, mode, ttlMs }: NewDeduplication,
    key: KeyRow,
    at: number,
  ): Effect.Effect<
    { readonly key: KeyRow; readonly result: AddResult } | undefined,
    SqlError.SqlError | HolderLockedError
  > {
    return Effect.gen(function* () {
      const duplicateOf = (jobId: string, next: KeyRow = key) =>
        Effect.as(emit(queue, at, [{ type: QueueEventType.DEDUPLICATED, jobId, detail: id }]), {
          key: next,
          result: { id: jobId, isDuplicate: true },
        });
      if (mode === 'until-finished' || mode === 'throttle') {
        if (isExtended === true && key.expires_at !== null) {
          const expiresAt = at + whole(ttlMs ?? 0);
          yield* sql`UPDATE ${keyTable} SET expires_at = ${expiresAt} WHERE queue = ${queue} AND id = ${id}`;
          return yield* duplicateOf(key.job_id, { ...key, expires_at: expiresAt });
        }
        return yield* duplicateOf(key.job_id);
      }
      const delay = whole(job.delayMs);
      // A throttle key outlives its job, whose id may belong to another job by now: hence `deduplication_id`.
      const replaced = yield* sql`
        UPDATE ${jobTable}
        SET data = ${job.data}, options = ${JSON.stringify(job.options)}, priority = ${Math.floor(job.priority)},
          trace_context = ${job.traceContext ?? null}, state = ${delay > 0 ? 'delayed' : 'waiting'},
          process_at = ${delay > 0 ? at + delay : null}
        WHERE queue = ${queue} AND id = (
          SELECT id FROM ${jobTable}
          WHERE queue = ${queue} AND id = ${key.job_id} AND deduplication_id = ${id} AND attempts_started = 0
          FOR UPDATE SKIP LOCKED
        )
        RETURNING id
      `;
      if (replaced.length > 0) {
        yield* wake(queue);
        return yield* duplicateOf(key.job_id);
      }
      const [holder] = yield* sql<{ readonly attempts_started: Int }>`
        SELECT attempts_started FROM ${jobTable}
        WHERE queue = ${queue} AND id = ${key.job_id} AND deduplication_id = ${id} AND finished_at IS NULL
      `;
      if (holder !== undefined && Number(holder.attempts_started) === 0) {
        // Locked, or it had been replaced. A claim also locks jobs it does not start: those that only came due, and
        // those its rate limit has no room for.
        return yield* new HolderLockedError({ jobId: key.job_id });
      }
      // A dispatch kept for later has not started either, so `debounce` replaces it like `keep-last` does.
      if (holder === undefined || (mode === 'debounce' && key.next === null)) {
        return undefined;
      }
      const kept = key.next === null ? undefined : parseNext(key.next);
      const next = JSON.stringify({ ...job, id: kept?.id ?? job.id } satisfies NewJob);
      yield* sql`
        UPDATE ${keyTable} SET mode = 'keep-last', expires_at = NULL, next = ${next} WHERE queue = ${queue} AND id = ${id}
      `;
      const updated: KeyRow = { ...key, mode: 'keep-last', expires_at: null, next };
      return kept === undefined
        ? { key: updated, result: { id: job.id, isDuplicate: false } }
        : yield* duplicateOf(kept.id, updated);
    });
  }

  function takeKey(
    queue: string,
    jobId: string,
    { id, mode, ttlMs }: NewDeduplication,
    at: number,
  ): Effect.Effect<KeyRow, SqlError.SqlError> {
    const expiresAt = mode === 'throttle' ? at + whole(ttlMs ?? 0) : null;
    return sql`
      INSERT INTO ${keyTable} (queue, id, job_id, mode, expires_at) VALUES (${queue}, ${id}, ${jobId}, ${mode}, ${expiresAt})
      ON CONFLICT (queue, id) DO UPDATE SET job_id = ${jobId}, mode = ${mode}, expires_at = ${expiresAt}, next = NULL
    `.pipe(Effect.as({ id, job_id: jobId, mode, expires_at: expiresAt, next: null }));
  }

  /** Deletes a key and adds the dispatch that `keep-last` set aside, if there is one. It takes the key over if `isKept`. */
  function freeKey(queue: string, key: KeyRow, at: number, isKept: boolean): Effect.Effect<void, SqlError.SqlError> {
    return Effect.gen(function* () {
      yield* sql`DELETE FROM ${keyTable} WHERE queue = ${queue} AND id = ${key.id}`;
      if (key.next === null) {
        return;
      }
      const next = parseNext(key.next);
      const [added] = yield* insertJobs(queue, [next]);
      if (isKept && added?.isDuplicate === false) {
        yield* takeKey(queue, next.id, { id: key.id, mode: 'keep-last' }, at);
      }
    });
  }

  /**
   * Frees the key of a job that finished or was removed, if the job still holds it. A throttle key outlives a job that
   * finished.
   *
   * It does not wait for a key that another job holds. The stalled sweep settles several jobs in one transaction, and
   * a key that was free when it locked theirs may have a new holder, which would be locked out of order.
   */
  function settleKey(
    queue: string,
    job: Pick<JobRow, 'id' | 'deduplication_id'>,
    at: number,
    isRemoved = false,
  ): Effect.Effect<void, SqlError.SqlError> {
    if (job.deduplication_id === null) {
      return Effect.void;
    }
    return sql<KeyRow>`
      SELECT id, job_id, mode, expires_at, next FROM ${keyTable}
      WHERE queue = ${queue} AND id = ${job.deduplication_id} AND job_id = ${job.id}
      FOR UPDATE
    `.pipe(
      Effect.flatMap(([key]) =>
        key === undefined || (key.mode === 'throttle' && !isRemoved) ? Effect.void : freeKey(queue, key, at, true),
      ),
    );
  }

  function insertJobs(
    queue: string,
    jobs: ReadonlyArray<NewJob>,
  ): Effect.Effect<ReadonlyArray<AddResult>, SqlError.SqlError> {
    if (jobs.length === 0) {
      return Effect.succeed([]);
    }
    const input = JSON.stringify(
      jobs.map((job, ord) => ({
        ord,
        id: job.id,
        data: job.data,
        options: JSON.stringify(job.options),
        priority: Math.floor(job.priority),
        delay_ms: whole(job.delayMs),
        trace_context: job.traceContext ?? null,
        deduplication_id: job.deduplication?.id ?? null,
      })),
    );
    // One statement, so `add` is atomic on its own and joins the caller's transaction without a savepoint. It never
    // locks the queue row, so a long caller transaction does not hold up claims. pg_notify is delivered on commit.
    // The sequence follows the order of the jobs, but the rows go in by id: an insert waits for another one of the same
    // id, so two dispatches that share ids in a different order would wait for each other.
    return sql<{ readonly id: string }>`
      WITH clock AS (SELECT ${now} AS now),
      input AS (
        SELECT ordered.*, nextval(${sequence}::regclass) AS sequence
        FROM (
          SELECT i.*, clock.now
          FROM json_to_recordset(${input}::json)
            AS i(ord integer, id text, data text, options text, priority integer, delay_ms bigint, trace_context text,
              deduplication_id text)
          CROSS JOIN clock
          ORDER BY i.ord
        ) AS ordered
      ),
      inserted AS (
        INSERT INTO ${jobTable} (queue, id, state, data, options, priority, sequence, created_at, process_at, trace_context,
          deduplication_id)
        SELECT ${queue}, id, CASE WHEN delay_ms > 0 THEN 'delayed' ELSE 'waiting' END, data, options, priority,
          sequence, now, CASE WHEN delay_ms > 0 THEN now + delay_ms END, trace_context, deduplication_id
        FROM input
        ORDER BY id, ord
        ON CONFLICT (queue, id) DO NOTHING
        RETURNING id, state, sequence, created_at, process_at
      ),
      events AS (
        INSERT INTO ${eventTable} (queue, type, job_id, detail, at)
        SELECT ${queue}, CASE WHEN state = 'delayed' THEN 'delayed' ELSE 'added' END, id,
          CASE WHEN state = 'delayed' THEN (process_at - created_at)::text END, created_at
        FROM (SELECT * FROM inserted ORDER BY sequence) AS ordered
      ),
      woken AS (
        SELECT pg_notify(${channelOf(names.prefix, queue)}, '')
        FROM (SELECT 1 FROM inserted LIMIT 1) AS any_inserted
        WHERE NOT EXISTS (SELECT 1 FROM ${queueTable} WHERE name = ${queue} AND is_paused)
      )
      SELECT id, (SELECT count(*) FROM woken) AS woken FROM inserted
    `.pipe(
      Effect.map((rows) => {
        const inserted = new Set(rows.map((row) => row.id));
        const seen = new Set<string>();
        return jobs.map((job) => {
          const isNew = inserted.has(job.id) && !seen.has(job.id);
          seen.add(job.id);
          return { id: job.id, isDuplicate: !isNew };
        });
      }),
    );
  }

  return {
    time: () => run(readNow, 'read the clock'),

    add: (queue, jobs) => run(addJobs(queue, jobs), 'add jobs'),

    addFlow: (flow) =>
      run(
        sql.withTransaction(addFlow(flattenFlow(flow))).pipe(
          Effect.as<AddFlowResult>({ _tag: 'Added' }),
          Effect.catchTag('FlowConflictError', (error) => Effect.succeed(error.result)),
        ),
        'add a flow',
      ),

    getChildren: (queue, id) =>
      run(
        sql<ChildRow>`
          SELECT queue, id, on_failure, state, value FROM ${childTable}
          WHERE parent_queue = ${queue} AND parent_id = ${id} ORDER BY position
        `,
        'read the children of a job',
      ).pipe(Effect.map((rows) => rows.map(toChildRecord))),

    claim: (queue, { count = 1, limiter, lockMs, token }) =>
      run(
        sql.withTransaction(
          Effect.gen(function* (): Effect.fn.Return<ClaimResult, SqlError.SqlError> {
            // Once the lock it would take has run out, a claim is of no use.
            const idleLimit = yield* limitIdle(sql, lockMs);
            const [meta] = yield* sql<{ readonly now: Int; readonly is_paused: boolean | null }>`
              SELECT ${now} AS now, (SELECT is_paused FROM ${queueTable} WHERE name = ${queue}) AS is_paused,
                ${idleLimit} AS idle_limit
            `;
            const at = Number(meta?.now ?? 0);
            if (meta?.is_paused === true) {
              return { _tag: 'Paused' };
            }
            yield* sql`
              UPDATE ${jobTable} SET state = 'waiting'
              WHERE ctid = ANY(ARRAY(
                SELECT ctid FROM ${jobTable}
                WHERE queue = ${queue} AND state = 'delayed' AND process_at <= ${at}
                ORDER BY process_at
                LIMIT ${BATCH}
                FOR UPDATE SKIP LOCKED
              ))
            `;
            // `row` is where the row is stored, which stays the same while it is locked.
            const ready = yield* sql<{ readonly id: string; readonly row: string }>`
              SELECT id, ctid::text AS row FROM ${jobTable}
              WHERE queue = ${queue} AND state = 'waiting'
              ORDER BY priority, sequence
              LIMIT ${Math.max(1, Math.floor(count))}
              FOR UPDATE SKIP LOCKED
            `;
            if (ready.length === 0) {
              const [delayed] = yield* sql<{ readonly due: Int | null }>`
                SELECT min(process_at) AS due FROM ${jobTable} WHERE queue = ${queue} AND state = 'delayed'
              `;
              return {
                _tag: 'Empty',
                nextDelayedInMs: delayed?.due == null ? undefined : Math.max(0, Number(delayed.due) - at),
              };
            }
            let granted = ready.length;
            if (limiter !== undefined) {
              const max = Math.max(1, Math.floor(limiter.max));
              const windowEndsAt = at + Math.max(1, whole(limiter.durationMs));
              // Upserting locks the queue row, so limited claims on one queue take their slots one at a time.
              const [window] = yield* sql<{ readonly ends_at: Int; readonly count: Int }>`
                INSERT INTO ${queueTable} AS q (name, limiter_window_ends_at, limiter_count)
                VALUES (${queue}, ${windowEndsAt}, 0)
                ON CONFLICT (name) DO UPDATE SET
                  limiter_window_ends_at = CASE WHEN q.limiter_window_ends_at <= ${at} THEN ${windowEndsAt}
                    ELSE q.limiter_window_ends_at END,
                  limiter_count = CASE WHEN q.limiter_window_ends_at <= ${at} THEN 0 ELSE q.limiter_count END
                RETURNING limiter_window_ends_at AS ends_at, limiter_count AS count
              `;
              granted = Math.min(granted, max - Number(window?.count ?? 0));
              if (granted <= 0) {
                return { _tag: 'RateLimited', retryInMs: Math.max(1, Number(window?.ends_at ?? at) - at) };
              }
              yield* sql`UPDATE ${queueTable} SET limiter_count = limiter_count + ${granted} WHERE name = ${queue}`;
            }
            const taken = ready.slice(0, granted);
            const ids = taken.map((job) => job.id);
            const rows = yield* sql<JobRow>`
              UPDATE ${jobTable} AS j
              SET state = 'active', attempts_started = j.attempts_started + 1, processed_at = ${at},
                lock_token = ${token}, lock_expires_at = ${at + Math.max(1, whole(lockMs))}
              WHERE j.ctid = ANY(ARRAY(
                SELECT value::tid FROM json_array_elements_text(${JSON.stringify(taken.map((job) => job.row))}::json)
              ))
              RETURNING ${columns('j')}
            `;
            // RETURNING has no order; hand the jobs back in claim order.
            const byId = new Map(rows.map((row) => [row.id, toRecord(row)]));
            const [first, ...rest] = ids.flatMap((id) => {
              const job = byId.get(id);
              return job === undefined ? [] : [job];
            });
            if (first === undefined) {
              return { _tag: 'Empty', nextDelayedInMs: 0 };
            }
            const deduplicated = rows.flatMap((row) => row.deduplication_id ?? []);
            if (deduplicated.length > 0) {
              // Locked in the order of `lockKeys`, and only the keys to free.
              yield* sql`
                DELETE FROM ${keyTable} WHERE ctid = ANY(ARRAY(
                  SELECT ctid FROM ${keyTable}
                  WHERE queue = ${queue} AND mode = 'debounce' AND ${inIds(deduplicated)}
                  AND job_id = ANY(ARRAY(SELECT json_array_elements_text(${JSON.stringify(ids)}::json)))
                  ORDER BY id
                  FOR UPDATE
                ))
              `;
            }
            yield* emit(
              queue,
              at,
              ids.map((id) => ({ type: QueueEventType.ACTIVE, jobId: id })),
            );
            // In the order of the index of waiting jobs. Without it the planner may expect to find one soon by reading the
            // table from its start, and when none waits read all of it.
            yield* wake(
              queue,
              sql`(
                SELECT 1 FROM ${jobTable} WHERE queue = ${queue} AND state = 'waiting' ORDER BY priority, sequence LIMIT 1
              ) IS NOT NULL`,
            );
            return { _tag: 'Claimed', jobs: [first, ...rest] };
          }),
        ),
        'claim jobs',
      ),

    waiter: (queue) => {
      if (listen === undefined) {
        return Effect.succeed<Waiter>({ await: (timeoutMs) => run(pollForWork(queue, timeoutMs), 'poll for work') });
      }
      return Effect.map(run(listen(channelOf(names.prefix, queue)), 'listen for work'), (notifications): Waiter => {
        // A job added before LISTEN took effect sent its notification to nobody, so the first wait checks the table.
        let hasProbed = false;
        return {
          await: (timeoutMs) =>
            Effect.gen(function* () {
              const buffered = yield* run(Queue.clear(notifications), 'wait for work');
              if (buffered.length > 0) {
                return;
              }
              if (!hasProbed) {
                hasProbed = true;
                if (yield* run(hasWork(queue), 'check for work')) {
                  return;
                }
              }
              yield* run(
                Queue.take(notifications).pipe(Effect.timeoutOption(Duration.millis(Math.max(10, timeoutMs)))),
                'wait for work',
              );
            }),
        };
      });
    },

    complete: (queue, { id, result, retention, token }) =>
      settle(
        id,
        'complete a job',
        finishJob(queue, { id, token, state: JobState.COMPLETED, result, reason: null, retention }),
      ),

    retry: (queue, { delayMs, id, isAttempt, reason: rawReason, token }) =>
      settle(
        id,
        'retry a job',
        Effect.gen(function* () {
          const reason = rawReason === undefined ? undefined : storable(rawReason);
          const at = yield* begin;
          const delay = whole(delayMs);
          const placement = delay > 0 ? sql`state = 'delayed', process_at = ${at + delay}` : sql`state = 'waiting'`;
          const released = yield* sql`
            UPDATE ${jobTable}
            SET ${placement}, lock_token = NULL, lock_expires_at = NULL,
              attempts_made = attempts_made + ${isAttempt ? 1 : 0}, failed_reason = COALESCE(${reason ?? null}, failed_reason)
            WHERE queue = ${queue} AND id = ${id} AND ${held(token, at)}
            RETURNING id
          `;
          if (released.length === 0) {
            return false;
          }
          yield* emit(queue, at, [{ type: QueueEventType.RETRYING, jobId: id, detail: reason }]);
          yield* wake(queue);
          return true;
        }),
      ),

    fail: (queue, { id, reason, retention, token }) =>
      settle(
        id,
        'fail a job',
        finishJob(queue, { id, token, state: JobState.FAILED, result: null, reason: storable(reason), retention }),
      ),

    extendLocks: (queue, locks, lockMs) => {
      if (locks.length === 0) {
        return Effect.succeed([]);
      }
      const input = JSON.stringify(locks.map((lock) => ({ id: lock.id, token: lock.token })));
      return run(
        sql<{ readonly id: string; readonly token: string }>`
          WITH clock AS (SELECT ${now} AS now)
          UPDATE ${jobTable} AS j SET lock_expires_at = clock.now + ${Math.max(1, whole(lockMs))}
          FROM json_to_recordset(${input}::json) AS l(id text, token text), clock
          WHERE j.queue = ${queue} AND j.id = l.id AND j.state = 'active' AND j.lock_token = l.token
          AND j.lock_expires_at > clock.now
          RETURNING j.id, j.lock_token AS token
        `,
        'extend locks',
      ).pipe(
        Effect.map((rows) => {
          const extended = new Set(rows.map((row) => pairKey(row.id, row.token)));
          return locks.filter((lock) => !extended.has(pairKey(lock.id, lock.token))).map((lock) => lock.id);
        }),
      );
    },

    updateProgress: (queue, { id, progress, token }) =>
      settle(
        id,
        'update progress',
        Effect.gen(function* () {
          const at = yield* begin;
          const updated = yield* sql`
            UPDATE ${jobTable} SET progress = ${progress}
            WHERE queue = ${queue} AND id = ${id} AND ${held(token, at)}
            RETURNING id
          `;
          if (updated.length === 0) {
            return false;
          }
          yield* emit(queue, at, [{ type: QueueEventType.PROGRESS, jobId: id, detail: progress }]);
          return true;
        }),
      ),

    recoverStalled: (queue, { intervalMs, maxStalledCount }) => {
      const max = Math.max(0, Math.floor(maxStalledCount));
      const reason = stalledReason(maxStalledCount);
      const recover = sql.withTransaction(
        Effect.gen(function* (): Effect.fn.Return<
          StalledResult & { readonly children: ReadonlyArray<string> },
          SqlError.SqlError
        > {
          const at = yield* begin;
          // Claims the sweep for this interval; another worker's sweep within it leaves no row to return.
          const sweep = yield* sql`
              INSERT INTO ${queueTable} AS q (name, next_stalled_sweep_at)
              VALUES (${queue}, ${at + Math.max(1, whole(intervalMs))})
              ON CONFLICT (name) DO UPDATE SET next_stalled_sweep_at = EXCLUDED.next_stalled_sweep_at
              WHERE q.next_stalled_sweep_at <= ${at}
              RETURNING name
            `;
          if (sweep.length === 0) {
            return { requeued: [], failed: [], children: [] };
          }
          const isOverLimit = sql`j.stalled_count + 1 > ${max}`;
          // Failing a job locks its parents, up to the root. Failing several in one transaction could lock two paths
          // that meet in the order opposite to another transaction's, so each of these gets its own.
          const children = yield* sql<{ readonly id: string }>`
              SELECT id FROM ${jobTable} AS j
              WHERE queue = ${queue} AND state = 'active' AND lock_expires_at <= ${at} AND parent_id IS NOT NULL
              AND ${isOverLimit}
              ORDER BY lock_expires_at
              LIMIT ${BATCH}
            `;
          const stalled = yield* sql<FailableRow & Pick<JobRow, 'state'>>`
              UPDATE ${jobTable} AS j
              SET stalled_count = j.stalled_count + 1, lock_token = NULL, lock_expires_at = NULL,
                state = CASE WHEN ${isOverLimit} THEN 'failed' ELSE 'waiting' END,
                attempts_made = CASE WHEN ${isOverLimit} THEN j.attempts_made + 1 ELSE j.attempts_made END,
                finished_at = CASE WHEN ${isOverLimit} THEN ${at} ELSE j.finished_at END,
                failed_reason = CASE WHEN ${isOverLimit} THEN ${reason} ELSE j.failed_reason END,
                finish_sequence = CASE WHEN ${isOverLimit} THEN nextval(${sequence}::regclass) ELSE j.finish_sequence END
              WHERE j.ctid = ANY(ARRAY(
                SELECT ctid FROM ${jobTable}
                WHERE queue = ${queue} AND state = 'active' AND lock_expires_at <= ${at}
                AND (parent_id IS NULL OR stalled_count < ${max})
                ORDER BY lock_expires_at
                LIMIT ${BATCH}
                FOR UPDATE SKIP LOCKED
              ))
              RETURNING j.id, j.state, j.options, j.deduplication_id, j.parent_queue, j.parent_id, j.child_position
            `;
          const failed = stalled.filter((job) => job.state === JobState.FAILED);
          const requeued = stalled.filter((job) => job.state !== JobState.FAILED).map((job) => job.id);
          yield* emit(
            queue,
            at,
            stalled.flatMap((job): ReadonlyArray<NewEvent> => [
              { type: QueueEventType.STALLED, jobId: job.id },
              ...(job.state === JobState.FAILED
                ? [{ type: QueueEventType.FAILED, jobId: job.id, detail: reason }]
                : []),
            ]),
          );
          yield* lockKeys(queue, failed);
          yield* Effect.forEach(failed, (job) => settleFailed(queue, job, reason, at), { discard: true });
          if (requeued.length > 0) {
            yield* wake(queue);
          }
          return { requeued, failed: failed.map((job) => job.id), children: children.map((job) => job.id) };
        }),
      );
      return run(
        Effect.gen(function* () {
          const { children, failed, requeued } = yield* recover;
          const failedChildren = yield* Effect.filter(children, (id) =>
            sql.withTransaction(failStalled(queue, id, reason)),
          );
          return { requeued, failed: [...failed, ...failedChildren] };
        }),
        'recover stalled jobs',
      );
    },

    getJob: (queue, id) =>
      run(
        sql<JobRow>`SELECT ${columns('j')} FROM ${jobTable} AS j WHERE j.queue = ${queue} AND j.id = ${id}`,
        'read a job',
      ).pipe(Effect.map(([row]) => Option.map(Option.fromUndefinedOr(row), toRecord))),

    getJobs: (queue, state, { limit, offset }) => {
      if (limit <= 0) {
        return Effect.succeed([]);
      }
      const order =
        state === JobState.WAITING || state === JobState.WAITING_CHILDREN
          ? sql.literal('j.priority, j.sequence')
          : state === JobState.DELAYED
            ? sql.literal('j.process_at, j.priority, j.sequence')
            : state === JobState.ACTIVE
              ? sql.literal('j.processed_at, j.priority, j.sequence')
              : sql.literal('j.finish_sequence DESC');
      return run(
        sql<JobRow>`
          SELECT ${columns('j')} FROM ${jobTable} AS j
          WHERE j.queue = ${queue} AND j.state = ${state}
          ORDER BY ${order}
          OFFSET ${Math.max(0, Math.floor(offset))}
          LIMIT ${Math.floor(limit)}
        `,
        'list jobs',
      ).pipe(Effect.map((rows) => rows.map(toRecord)));
    },

    getCounts: (queue) =>
      run(
        sql<{ readonly state: string; readonly count: Int }>`
          SELECT state, count(*) AS count FROM ${jobTable} WHERE queue = ${queue} GROUP BY state
        `,
        'count jobs',
      ).pipe(
        Effect.map((rows) => {
          const count = (state: JobState) => Number(rows.find((row) => row.state === state)?.count ?? 0);
          return {
            [JobState.WAITING]: count(JobState.WAITING),
            [JobState.DELAYED]: count(JobState.DELAYED),
            [JobState.ACTIVE]: count(JobState.ACTIVE),
            [JobState.COMPLETED]: count(JobState.COMPLETED),
            [JobState.FAILED]: count(JobState.FAILED),
            [JobState.WAITING_CHILDREN]: count(JobState.WAITING_CHILDREN),
          };
        }),
      ),

    pause: (queue) =>
      run(
        sql.withTransaction(
          Effect.gen(function* () {
            const at = yield* begin;
            yield* sql`
              INSERT INTO ${queueTable} (name, is_paused) VALUES (${queue}, true)
              ON CONFLICT (name) DO UPDATE SET is_paused = true
            `;
            yield* emit(queue, at, [{ type: QueueEventType.PAUSED }]);
          }),
        ),
        'pause the queue',
      ),

    resume: (queue) =>
      run(
        sql.withTransaction(
          Effect.gen(function* () {
            const at = yield* begin;
            yield* sql`
              INSERT INTO ${queueTable} (name, is_paused) VALUES (${queue}, false)
              ON CONFLICT (name) DO UPDATE SET is_paused = false
            `;
            yield* emit(queue, at, [{ type: QueueEventType.RESUMED }]);
            yield* wake(queue, hasReadyOrDelayed(queue));
          }),
        ),
        'resume the queue',
      ),

    isPaused: (queue) =>
      run(
        sql<{ readonly is_paused: boolean }>`SELECT is_paused FROM ${queueTable} WHERE name = ${queue}`,
        'read the paused flag',
      ).pipe(Effect.map(([row]) => row?.is_paused === true)),

    getDeduplicationJob: (queue, id) =>
      run(
        sql<{ readonly job_id: string }>`
          SELECT job_id FROM ${keyTable}
          WHERE queue = ${queue} AND id = ${id} AND (expires_at IS NULL OR expires_at > ${now})
        `,
        'read a deduplication key',
      ).pipe(Effect.map(([row]) => row?.job_id)),

    releaseDeduplication: (queue, id) =>
      run(
        sql.withTransaction(
          Effect.gen(function* () {
            const at = yield* begin;
            const [key] = yield* sql<KeyRow>`
              SELECT id, job_id, mode, expires_at, next FROM ${keyTable}
              WHERE queue = ${queue} AND id = ${id} AND (expires_at IS NULL OR expires_at > ${at})
              FOR UPDATE
            `;
            if (key === undefined) {
              return false;
            }
            yield* freeKey(queue, key, at, false);
            return true;
          }),
        ),
        'release a deduplication key',
      ),

    remove: (queue, id) => run(sql.withTransaction(removeJob(queue, id)), 'remove a job'),

    retryJob: (queue, id) =>
      run(
        sql.withTransaction(
          Effect.gen(function* () {
            const at = yield* begin;
            const [job] = yield* sql<LinkedRow & { readonly pending_children: Int }>`
              SELECT id, parent_queue, parent_id, child_position, pending_children FROM ${jobTable}
              WHERE queue = ${queue} AND id = ${id} AND state = 'failed' AND failed_children = 0
              FOR UPDATE
            `;
            if (job === undefined) {
              return false;
            }
            yield* reopen(queue, job, Number(job.pending_children), at);
            return true;
          }),
        ),
        'retry a failed job',
      ),

    events: (queue, options) =>
      Stream.unwrap(
        Effect.gen(function* () {
          let cursor =
            options?.after === undefined
              ? yield* run(latestCursor(queue), 'read the last event')
              : yield* parseCursor(options.after);
          // Suspended so each read sends the latest cursor.
          const read = Effect.suspend(() => run(readEvents(queue, cursor), 'read events')).pipe(
            Effect.flatMap((rows) => {
              const last = rows.at(-1);
              if (last === undefined) {
                return Effect.as(Effect.sleep(Duration.millis(pollMs)), []);
              }
              cursor = { xid: last.xid, id: String(last.id) };
              return Effect.succeed(rows.map(toEvent));
            }),
            // A failed read is tried again from the same cursor, so a dropped connection loses no events.
            Effect.catchTag('QueueBackendError', (error) =>
              Effect.logError('Reading events failed; retrying', error).pipe(
                Effect.annotateLogs({ queue }),
                Effect.andThen(Effect.sleep(EVENT_RETRY_DELAY)),
                Effect.as<ReadonlyArray<QueueEvent>>([]),
              ),
            ),
          );
          return Stream.fromEffectRepeat(read).pipe(Stream.flatMap(Stream.fromIterable));
        }),
      ),

    getState: (queue, group, keys) =>
      keys.length === 0
        ? Effect.succeed([])
        : run(
            sql<{ readonly key: string; readonly value: string; readonly version: Int }>`
              SELECT key, value, version FROM ${stateTable}
              WHERE queue = ${queue} AND grp = ${group}
              AND key IN (SELECT json_array_elements_text(${JSON.stringify(keys)}::json))
            `,
            'read state',
          ).pipe(
            Effect.map((rows) => {
              const entries = new Map(rows.map((row) => [row.key, row]));
              return keys.map((key) => {
                const row = entries.get(key);
                return row === undefined ? undefined : { value: row.value, version: Number(row.version) };
              });
            }),
          ),

    getStateGroup: (queue, group) =>
      run(
        sql<{ readonly key: string; readonly value: string; readonly version: Int }>`
          SELECT key, value, version FROM ${stateTable} WHERE queue = ${queue} AND grp = ${group}
        `,
        'read a state group',
      ).pipe(
        Effect.map(
          (rows) => new Map(rows.map(({ key, value, version }) => [key, { value, version: Number(version) }])),
        ),
      ),

    putState: (queue, group, { jobs = [], writes }) =>
      run(
        sql.withTransaction(
          Effect.gen(function* () {
            // One writer per group at a time. The lock is its own statement: the version check below must start
            // after the lock is held to see what the previous holder committed.
            yield* sql`
              SELECT ${yield* limitIdle(sql)} AS idle_limit
              FROM (SELECT pg_advisory_xact_lock(hashtextextended(${`${names.prefix}state/${queue}/${group}`}, 0))) AS lock
            `;
            const conditional = writes.filter((write) => write.ifVersion !== undefined);
            if (conditional.length > 0) {
              const current = yield* sql<{ readonly key: string; readonly version: Int }>`
                SELECT key, version FROM ${stateTable}
                WHERE queue = ${queue} AND grp = ${group}
                AND key IN (SELECT json_array_elements_text(${JSON.stringify(conditional.map((write) => write.key))}::json))
              `;
              const versions = new Map(current.map((row) => [row.key, Number(row.version)]));
              if (conditional.some((write) => (versions.get(write.key) ?? 0) !== write.ifVersion)) {
                return false;
              }
            }
            if (writes.length > 0) {
              const input = JSON.stringify(writes.map((write, ord) => ({ ord, key: write.key, value: write.value })));
              // A key written twice in one call keeps its last value and moves two versions on, as on other backends.
              yield* sql`
                INSERT INTO ${stateTable} (queue, grp, key, value, version, sequence)
                SELECT ${queue}, ${group}, last.key, last.value, last.writes, nextval(${sequence}::regclass)
                FROM (
                  SELECT DISTINCT ON (key) key, value, count(*) OVER (PARTITION BY key) AS writes
                  FROM json_to_recordset(${input}::json) AS w(ord integer, key text, value text)
                  ORDER BY key, ord DESC
                ) AS last
                ON CONFLICT (queue, grp, key)
                DO UPDATE SET value = EXCLUDED.value, version = ${stateTable}.version + EXCLUDED.version
              `;
            }
            yield* addJobs(queue, jobs);
            return true;
          }),
        ),
        'write state',
      ),

    listState: (queue, { after, key, limit, prefix = '' }) =>
      Effect.gen(function* () {
        const [, sequenceText, groupText] = after === undefined ? [] : (/^(\d+)\/(.*)$/s.exec(after) ?? []);
        if (after !== undefined && sequenceText === undefined) {
          return yield* new QueueBackendError({ message: `Postgres backend: invalid state cursor ${after}` });
        }
        const size = Math.max(1, Math.floor(limit));
        const rows = yield* run(
          sql<{ readonly grp: string; readonly value: string; readonly version: Int; readonly sequence: Int }>`
            SELECT grp, value, version, sequence FROM ${stateTable}
            WHERE queue = ${queue} AND key = ${key}
            ${prefix === '' ? sql`` : sql`AND starts_with(grp, ${prefix})`}
            ${sequenceText === undefined ? sql`` : sql`AND (sequence, grp) < (${sequenceText}::bigint, ${groupText ?? ''})`}
            ORDER BY sequence DESC, grp DESC
            LIMIT ${size + 1}
          `,
          'list state',
        );
        const groups = rows.slice(0, size).map((row) => ({
          group: row.grp,
          cursor: `${String(row.sequence)}/${row.grp}`,
          value: row.value,
          version: Number(row.version),
        }));
        return { groups, next: rows.length > size ? groups.at(-1)?.cursor : undefined };
      }),

    removeState: (queue, group) =>
      run(sql`DELETE FROM ${stateTable} WHERE queue = ${queue} AND grp = ${group}`, 'remove state').pipe(Effect.asVoid),

    obliterate: (queue) =>
      run(
        Effect.gen(function* () {
          // Jobs that a parent on another queue waits for go one at a time first, as `failStalled` explains.
          const children = yield* sql<{ readonly id: string }>`
            SELECT id FROM ${jobTable} WHERE queue = ${queue} AND parent_queue <> ${queue} AND finished_at IS NULL
          `;
          yield* Effect.forEach(children, ({ id }) => sql.withTransaction(removeJob(queue, id, true)), {
            discard: true,
          });
          yield* sql.withTransaction(
            Effect.gen(function* () {
              yield* begin;
              // In the order in which a worker that is still settling a job locks them: a child, its parent, and then
              // what belongs to them. A flow's jobs are numbered from the root down.
              yield* sql`
                SELECT count(*) AS locked FROM (
                  SELECT 1 FROM ${jobTable} WHERE queue = ${queue} AND (parent_id IS NOT NULL OR child_count > 0)
                  ORDER BY sequence DESC
                  FOR UPDATE
                ) AS flow
              `;
              yield* sql`DELETE FROM ${jobTable} WHERE queue = ${queue}`;
              yield* sql`DELETE FROM ${childTable} WHERE parent_queue = ${queue}`;
              yield* sql`DELETE FROM ${keyTable} WHERE queue = ${queue}`;
              yield* sql`DELETE FROM ${stateTable} WHERE queue = ${queue}`;
              yield* sql`DELETE FROM ${eventTable} WHERE queue = ${queue}`;
              yield* sql`DELETE FROM ${queueTable} WHERE name = ${queue}`;
            }),
          );
        }),
        'obliterate the queue',
      ),
  };
}

/**
 * An expression for the first statement of a transaction to select. It makes Postgres end the session, and so free its
 * locks, when the next statement does not come in time: this host may be frozen or gone. A timeout that the connection
 * already has stays. In a transaction of the caller's, where ours is a savepoint, it does nothing.
 */
function limitIdle(sql: SqlClient.SqlClient, maxIdleMs = MAX_IDLE_MS): Effect.Effect<Statement.Fragment> {
  const limit = Math.min(MAX_IDLE_MS, Math.max(MIN_IDLE_MS, whole(maxIdleMs)));
  return Effect.map(Effect.serviceOption(sql.transactionService), (transaction) =>
    Option.isSome(transaction) && transaction.value[1] === 0
      ? sql`CASE WHEN current_setting('idle_in_transaction_session_timeout') = '0'
          THEN set_config('idle_in_transaction_session_timeout', ${String(limit)}, true) END`
      : sql`NULL`,
  );
}

/**
 * Creates the tables, columns, sequence and indexes that are missing. It only takes locks when something is missing:
 * `CREATE INDEX IF NOT EXISTS` locks its table against writes even when the index exists, which would stall a
 * running queue behind any long transaction.
 */
function createSchema(sql: SqlClient.SqlClient, names: Names): Effect.Effect<void, SqlError.SqlError> {
  const all = [
    names.sequence,
    names.queue,
    names.job,
    names.event,
    names.state,
    names.key,
    names.child,
    ...Object.values(names.indexes),
  ];
  const job = sql(names.job);
  const event = sql(names.event);
  const index = names.indexes;
  // The first version listed the job states in a check constraint, which would refuse the ones added since.
  const checkConstraints = sql`
    SELECT conname::text AS name FROM pg_constraint
    WHERE conrelid = to_regclass(quote_ident(${names.job})) AND contype = 'c'
  `;
  return Effect.gen(function* () {
    const missing = yield* sql<{ readonly name: string }>`
      SELECT value AS name FROM json_array_elements_text(${JSON.stringify(all)}::json)
      WHERE to_regclass(quote_ident(value)) IS NULL
      UNION ALL
      SELECT value AS name FROM json_array_elements_text(${JSON.stringify(Object.keys(ADDED_JOB_COLUMNS))}::json)
      WHERE NOT EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = to_regclass(quote_ident(${names.job})) AND attname = value AND NOT attisdropped
      )
      UNION ALL
      SELECT value AS name FROM json_array_elements_text(${JSON.stringify(Object.keys(ADDED_STATE_COLUMNS))}::json)
      WHERE NOT EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = to_regclass(quote_ident(${names.state})) AND attname = value AND NOT attisdropped
      )
      UNION ALL
      ${checkConstraints}
    `;
    if (missing.length === 0) {
      return;
    }
    yield* sql.withTransaction(
      Effect.gen(function* () {
        // Serialises concurrent first starts, which would otherwise race on the catalog.
        yield* sql`
          SELECT ${yield* limitIdle(sql)} AS idle_limit
          FROM (SELECT pg_advisory_xact_lock(hashtext('effect-queue'), hashtext(${names.prefix}))) AS lock
        `;
        yield* sql`CREATE SEQUENCE IF NOT EXISTS ${sql(names.sequence)}`.unprepared;
        yield* sql`
          CREATE TABLE IF NOT EXISTS ${sql(names.queue)} (
            name text PRIMARY KEY,
            is_paused boolean NOT NULL DEFAULT false,
            limiter_window_ends_at bigint NOT NULL DEFAULT 0,
            limiter_count integer NOT NULL DEFAULT 0,
            next_stalled_sweep_at bigint NOT NULL DEFAULT 0
          )
        `.unprepared;
        yield* sql`
          CREATE TABLE IF NOT EXISTS ${job} (
            queue text NOT NULL,
            id text NOT NULL,
            state text NOT NULL,
            data text NOT NULL,
            options text NOT NULL,
            priority integer NOT NULL,
            sequence bigint NOT NULL,
            attempts_made integer NOT NULL DEFAULT 0,
            attempts_started integer NOT NULL DEFAULT 0,
            stalled_count integer NOT NULL DEFAULT 0,
            created_at bigint NOT NULL,
            process_at bigint,
            processed_at bigint,
            finished_at bigint,
            finish_sequence bigint,
            result text,
            failed_reason text,
            progress text,
            trace_context text,
            lock_token text,
            lock_expires_at bigint,
            PRIMARY KEY (queue, id)
          )
        `.unprepared;
        yield* sql`
          CREATE TABLE IF NOT EXISTS ${event} (
            id bigserial PRIMARY KEY,
            queue text NOT NULL,
            xid xid8 NOT NULL DEFAULT pg_current_xact_id(),
            type text NOT NULL,
            job_id text,
            detail text,
            at bigint NOT NULL
          )
        `.unprepared;
        yield* sql`
          CREATE TABLE IF NOT EXISTS ${sql(names.state)} (
            queue text NOT NULL,
            grp text NOT NULL,
            key text NOT NULL,
            value text NOT NULL,
            version bigint NOT NULL,
            PRIMARY KEY (queue, grp, key)
          )
        `.unprepared;
        for (const [column, type] of Object.entries(ADDED_JOB_COLUMNS)) {
          yield* sql`ALTER TABLE ${job} ADD COLUMN IF NOT EXISTS ${sql(column)} ${sql.literal(type)}`.unprepared;
        }
        for (const [column, type] of Object.entries(ADDED_STATE_COLUMNS)) {
          yield* sql`
            ALTER TABLE ${sql(names.state)} ADD COLUMN IF NOT EXISTS ${sql(column)} ${sql.literal(type)}
          `.unprepared;
        }
        yield* sql`
          CREATE INDEX IF NOT EXISTS ${sql(index.stateList)} ON ${sql(names.state)} (queue, key, sequence, grp)
        `.unprepared;
        for (const constraint of yield* sql<{ readonly name: string }>`${checkConstraints}`) {
          yield* sql`ALTER TABLE ${job} DROP CONSTRAINT IF EXISTS ${sql(constraint.name)}`.unprepared;
        }
        yield* sql`
          CREATE TABLE IF NOT EXISTS ${sql(names.child)} (
            parent_queue text NOT NULL,
            parent_id text NOT NULL,
            position integer NOT NULL,
            queue text NOT NULL,
            id text NOT NULL,
            on_failure text NOT NULL,
            state text NOT NULL,
            value text,
            PRIMARY KEY (parent_queue, parent_id, position)
          )
        `.unprepared;
        yield* sql`
          CREATE INDEX IF NOT EXISTS ${sql(index.jobWaitingChildren)} ON ${job} (queue, priority, sequence)
          WHERE state = 'waiting-children'
        `.unprepared;
        yield* sql`
          CREATE TABLE IF NOT EXISTS ${sql(names.key)} (
            queue text NOT NULL,
            id text NOT NULL,
            job_id text NOT NULL,
            mode text NOT NULL,
            expires_at bigint,
            next text,
            PRIMARY KEY (queue, id)
          )
        `.unprepared;
        yield* sql`
          CREATE INDEX IF NOT EXISTS ${sql(index.keyExpiry)} ON ${sql(names.key)} (queue, expires_at)
          WHERE expires_at IS NOT NULL
        `.unprepared;
        yield* sql`
          CREATE INDEX IF NOT EXISTS ${sql(index.jobWaiting)} ON ${job} (queue, priority, sequence)
          WHERE state = 'waiting'
        `.unprepared;
        yield* sql`
          CREATE INDEX IF NOT EXISTS ${sql(index.jobDelayed)} ON ${job} (queue, process_at) WHERE state = 'delayed'
        `.unprepared;
        yield* sql`
          CREATE INDEX IF NOT EXISTS ${sql(index.jobActive)} ON ${job} (queue, lock_expires_at) WHERE state = 'active'
        `.unprepared;
        yield* sql`
          CREATE INDEX IF NOT EXISTS ${sql(index.jobFinished)} ON ${job} (queue, state, finish_sequence)
          WHERE state IN ('completed', 'failed')
        `.unprepared;
        yield* sql`CREATE INDEX IF NOT EXISTS ${sql(index.eventRead)} ON ${event} (queue, xid, id)`.unprepared;
        yield* sql`CREATE INDEX IF NOT EXISTS ${sql(index.eventTrim)} ON ${event} (queue, id)`.unprepared;
      }),
    );
  });
}

function tableNames(prefix: string): Names {
  return {
    prefix,
    sequence: `${prefix}sequence`,
    queue: `${prefix}queue`,
    job: `${prefix}job`,
    event: `${prefix}event`,
    state: `${prefix}state`,
    key: `${prefix}deduplication`,
    child: `${prefix}child`,
    indexes: {
      jobWaiting: `${prefix}job_waiting`,
      jobDelayed: `${prefix}job_delayed`,
      jobActive: `${prefix}job_active`,
      jobFinished: `${prefix}job_finished`,
      eventRead: `${prefix}event_read`,
      eventTrim: `${prefix}event_trim`,
      keyExpiry: `${prefix}deduplication_expiry`,
      jobWaitingChildren: `${prefix}job_waiting_children`,
      stateList: `${prefix}state_list`,
    },
  };
}

/** `PgClient` has `listen`; the generic `SqlClient` does not, so it is found by duck typing. */
function listenOf(client: SqlClient.SqlClient): Listen | undefined {
  const listen: unknown = Reflect.get(client, 'listen');
  if (typeof listen !== 'function') {
    return undefined;
  }
  return (channel) =>
    listen.call(client, channel) as Effect.Effect<Queue.Dequeue<unknown, unknown>, unknown, Scope.Scope>;
}

/**
 * The queue's notification channel. Channel names are capped at 63 bytes, so the queue name is hashed; a collision
 * only costs a spurious wake-up.
 */
function channelOf(prefix: string, queue: string): string {
  const safePrefix = prefix.replace(/[^A-Za-z0-9_]/g, '_').slice(0, 32);
  return `${safePrefix}wake_${fnv1a(queue, 0x811c9dc5)}${fnv1a(queue, 0x050c5d1f)}`;
}

/** 32-bit FNV-1a over UTF-16 code units, as 8 hex digits. */
function fnv1a(text: string, seed: number): string {
  let hash = seed;
  for (let i = 0; i < text.length; i++) {
    hash ^= text.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193);
  }
  return (hash >>> 0).toString(16).padStart(8, '0');
}

function quoteIdentifier(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

/** One string for two, neither of which can hold a NUL character. */
function pairKey(first: string, second: string): string {
  return `${first}\u0000${second}`;
}

function run<A, E, R>(effect: Effect.Effect<A, E, R>, action: string): Effect.Effect<A, QueueBackendError, R> {
  return Effect.mapError(
    effect,
    (cause) => new QueueBackendError({ message: `Postgres backend failed to ${action}`, cause }),
  );
}

/** Durations become whole, non-negative milliseconds, rounded up so a delay never ends early. */
function whole(value: number): number {
  return Number.isFinite(value) ? Math.max(0, Math.ceil(value)) : 0;
}

function parseCursor(after: string): Effect.Effect<EventCursor, QueueBackendError> {
  const match = /^(\d+)-(\d+)$/.exec(after);
  if (match?.[1] === undefined || match[2] === undefined) {
    return Effect.fail(new QueueBackendError({ message: `Postgres backend: invalid event id ${after}` }));
  }
  return Effect.succeed({ xid: match[1], id: match[2] });
}

/**
 * Postgres text cannot hold a NUL character, and a failure reason comes from whatever a handler threw. Replacing it
 * keeps a job with such a reason from being impossible to settle.
 */
function storable(text: string): string {
  return text.includes('\u0000') ? text.replaceAll('\u0000', '\ufffd') : text;
}

function parseNext(next: string): NewJob {
  return JSON.parse(next) as NewJob;
}

function optionalNumber(value: Int | null): number | undefined {
  return value === null ? undefined : Number(value);
}

function toRecord(row: JobRow): JobRecord {
  return {
    id: row.id,
    data: row.data,
    state: row.state as JobState,
    priority: Number(row.priority),
    options: JSON.parse(row.options) as StoredJobOptions,
    attemptsMade: Number(row.attempts_made),
    attemptsStarted: Number(row.attempts_started),
    stalledCount: Number(row.stalled_count),
    createdAt: Number(row.created_at),
    processAt: optionalNumber(row.process_at),
    processedAt: optionalNumber(row.processed_at),
    finishedAt: optionalNumber(row.finished_at),
    result: row.result ?? undefined,
    failedReason: row.failed_reason ?? undefined,
    progress: row.progress ?? undefined,
    traceContext: row.trace_context ?? undefined,
    deduplicationId: row.deduplication_id ?? undefined,
    parent:
      row.parent_queue === null || row.parent_id === null ? undefined : { queue: row.parent_queue, id: row.parent_id },
  };
}

function toChildRecord({ id, on_failure, queue, state, value }: ChildRow): ChildRecord {
  return {
    queue,
    id,
    onFailure: on_failure as ChildRecord['onFailure'],
    state: state as ChildRecord['state'],
    result: state === 'completed' ? (value ?? undefined) : undefined,
    failedReason: state === 'failed' ? (value ?? undefined) : undefined,
  };
}

/** Event ids are `<xid>-<id>`: the order they are read in, like a Redis stream's `<ms>-<seq>`. */
function toEvent(row: EventRow): QueueEvent {
  return {
    id: `${row.xid}-${String(row.id)}`,
    type: row.type as QueueEventType,
    jobId: row.job_id ?? undefined,
    detail: row.detail ?? undefined,
    timestamp: Number(row.at),
  };
}
