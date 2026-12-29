import { Clock, Data, Duration, Effect, Formatter, Layer, Option, Queue, Stream } from 'effect';
import type { Scope } from 'effect';
import { SqlClient } from 'effect/sql';
import type { SqlError } from 'effect/sql';
import { AttemptOutcome } from '../job/job-history.type.ts';
import { toMillis } from '../job/job-options.util.ts';
import type { QueueEvent, Retention } from '../job/job.type.ts';
import { JobState, QueueEventType } from '../job/job.type.ts';
import { delayFrom, dueCode, flattenFlow, stalledReason } from './backend.util.ts';
import type { FlowEntry } from './backend.util.ts';
import type { AttemptNote } from './contract/history.type.ts';
import type { ResultOperations } from './contract/results.type.ts';
import { packNote } from './history.util.ts';
import { cancelOperations } from './postgres/cancel.postgres.ts';
import { controlOperations } from './postgres/control.postgres.ts';
import { historyOperations } from './postgres/history.postgres.ts';
import {
  BATCH,
  channelOf,
  limitIdle,
  makePostgresInternals,
  pairKey,
  parseNext,
  run,
  storable,
  tagColumns,
  toRecord,
  whole,
} from './postgres/internal.postgres.ts';
import type {
  AwaitedRow,
  ChildRow,
  FailableRow,
  IndexedRow,
  Int,
  JobRow,
  KeyRow,
  LinkedRow,
  Names,
  PostgresInternals,
  NewEvent,
  NewRow,
} from './postgres/internal.postgres.ts';
import { limitOperations, makeAdmission } from './postgres/limits.postgres.ts';
import type { Admission, LimitRow } from './postgres/limits.postgres.ts';
import { resultOperations } from './postgres/results.postgres.ts';
import type { AddJobs, Listen } from './postgres/results.postgres.ts';
import { scheduleOperations } from './postgres/schedule.postgres.ts';
import { placeColumns, searchOperations } from './postgres/search.postgres.ts';
import { wakeOperations } from './postgres/wake.postgres.ts';
import { LockLostError, QueueBackend, QueueBackendError } from './queue-backend.service.ts';
import type {
  AddFlowResult,
  AddResult,
  ChildRecord,
  ClaimResult,
  Lock,
  NewDeduplication,
  NewJob,
  QueueBackendShape,
  StalledResult,
  Waiter,
} from './queue-backend.service.ts';
import { defaultOrder } from './search.util.ts';

const EVENT_BATCH = 100;
const EVENT_RETRY_DELAY = Duration.seconds(1);
const DEFAULT_POLL_INTERVAL_MS = 500;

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
  cancel_reason: 'text',
  error: 'text',
  metadata: 'text',
  terms: 'text',
  // The runs that were recorded, as `history.util.ts` describes. With the job, so that they go away with it.
  attempts: 'text[]',
  // Where its log is, with how many lines it has had, once it has one.
  log_id: 'bigint',
  log_count: 'bigint',
  is_awaited: 'boolean',
} as const;

/** The same for what a parent records of its children. */
const ADDED_CHILD_COLUMNS = { error: 'text' } as const;

/** The same for the queue table. A null limit is none. */
const ADDED_QUEUE_COLUMNS = {
  concurrency: 'bigint',
  rate_max: 'bigint',
  rate_duration: 'bigint',
  rate_started_at: 'bigint NOT NULL DEFAULT 0',
  rate_count: 'bigint NOT NULL DEFAULT 0',
  stopped_until: 'bigint NOT NULL DEFAULT 0',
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

/** Rolls back a flow that found ids of its own already there. */
class FlowConflictError extends Data.TaggedError('FlowConflictError')<{ readonly result: AddFlowResult }> {}

/** Rolls back a dispatch that found the job it may have to replace locked. */
class HolderLockedError extends Data.TaggedError('HolderLockedError')<{ readonly jobId: string }> {}

type EventRow = {
  readonly xid: string;
  readonly id: Int;
  readonly type: string;
  readonly job_id: string | null;
  readonly detail: string | null;
  readonly at: Int;
};

/** Position in the event table: events are read in `(xid, id)` order. */
type EventCursor = {
  readonly xid: string;
  readonly id: string;
  /** For a reader of new events: a snapshot from when it started. What that can see was there before. */
  readonly startedAt?: string | undefined;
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
      const listen = listenOf(client);
      const internals = makePostgresInternals(sql, names);
      const { addJobs, ...backend } = makePostgresBackend(internals, names, listen, pollMs);
      return { ...backend, ...(yield* resultOperations(internals, addJobs, listen, pollMs)) };
    }),
  );
}

function makePostgresBackend(
  internals: PostgresInternals,
  names: Names,
  listen: Listen | undefined,
  pollMs: number,
): Omit<QueueBackendShape, keyof ResultOperations> & { readonly addJobs: AddJobs } {
  const {
    sql,
    jobTable,
    queueTable,
    eventTable,
    stateTable,
    keyTable,
    childTable,
    indexTable,
    scheduleTable,
    scheduleGroupTable,
    scheduleDue,
    sequence,
    now,
    columns,
    readNow,
    begin,
    held,
    emit,
    trimEventsAfter,
    wake,
    hasFreedWork,
    wakeFreed,
    stopClaims,
    hasReadyOrDelayed,
    applyRetention,
    indexJobs,
    unindexJobs,
    deleteLogs,
    withAttempt,
    settleParent,
    settleEnded,
    placeDue,
    answer,
    answerWhere,
    cancelIfAsked,
    removeJob,
    inIds,
    lockKeys,
    takeKey,
    freeKey,
    settleKey,
    insertJobs,
  } = internals;
  const { admit, isHeldBack, isLimited, limitColumns } = makeAdmission(internals);

  /**
   * Adds the jobs of a flow, or fails with what already exists. The rows go in as one statement and by id, as in
   * `insertJobs`.
   */
  function addFlow(entries: ReadonlyArray<FlowEntry>): Effect.Effect<void, SqlError.SqlError | FlowConflictError> {
    return Effect.gen(function* () {
      const at = yield* begin;
      const delayOf = (job: NewJob) => delayFrom(dueCode(job), at);
      const jobs = JSON.stringify(
        entries.map(({ childCount, job, parent, queue }, ord) => ({
          ord,
          queue,
          id: job.id,
          state: childCount > 0 ? 'waiting-children' : delayOf(job) > 0 ? 'delayed' : 'waiting',
          data: job.data,
          options: JSON.stringify(job.options),
          priority: Math.floor(job.priority),
          direction: job.isLifo === true ? -1 : 1,
          process_at: childCount === 0 && delayOf(job) > 0 ? at + delayOf(job) : null,
          trace_context: job.traceContext ?? null,
          parent_queue: parent?.queue ?? null,
          parent_id: parent?.id ?? null,
          child_position: parent?.position ?? null,
          child_count: childCount,
          release_delay: childCount > 0 ? dueCode(job) : 0,
          ...tagColumns(job),
        })),
      );
      const inserted = yield* sql<IndexedRow & { readonly queue: string }>`
        INSERT INTO ${jobTable} (queue, id, state, data, options, priority, sequence, created_at, process_at,
          trace_context, parent_queue, parent_id, child_position, child_count, pending_children, release_delay, metadata,
          terms)
        SELECT queue, id, state, data, options, priority, sequence, ${at}, process_at,
          trace_context, parent_queue, parent_id, child_position, child_count, child_count, release_delay, metadata, terms
        FROM (
          SELECT *, nextval(${sequence}::regclass) * direction AS sequence FROM (
            SELECT * FROM json_to_recordset(${jobs}::json) AS j(ord integer, queue text, id text, state text, data text,
              options text, priority integer, direction integer, process_at bigint, trace_context text, parent_queue text,
              parent_id text, child_position integer, child_count integer, release_delay bigint, metadata text, terms text)
            ORDER BY ord
          ) AS ordered
        ) AS input
        ORDER BY queue, id
        ON CONFLICT (queue, id) DO NOTHING
        RETURNING queue, id, terms, created_at, sequence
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
        yield* indexJobs(
          queue,
          inserted.filter((row) => row.queue === queue),
        );
        yield* emit(
          queue,
          at,
          own.map(({ childCount, job }): NewEvent => {
            if (childCount > 0) {
              return { type: QueueEventType.WAITING_CHILDREN, jobId: job.id };
            }
            const delay = delayOf(job);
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

  /** Cancels an active job whose lock expired if that was asked for, and else fails it. */
  function endStalled(
    queue: string,
    id: string,
    reason: string,
  ): Effect.Effect<JobState.CANCELLED | JobState.FAILED | undefined, SqlError.SqlError> {
    return Effect.gen(function* () {
      const at = yield* begin;
      const isStalled = sql`state = 'active' AND lock_expires_at <= ${at}`;
      if (yield* cancelIfAsked(queue, id, isStalled, at, { isStalled: true })) {
        yield* wakeFreed(queue, at);
        return JobState.CANCELLED;
      }
      const [job] = yield* sql<FailableRow>`
        UPDATE ${jobTable}
        SET state = 'failed', stalled_count = stalled_count + 1, attempts_made = attempts_made + 1, lock_token = NULL,
          lock_expires_at = NULL, finished_at = ${at}, failed_reason = ${reason},
          attempts = ${withAttempt(AttemptOutcome.STALLED, at)},
          finish_sequence = nextval(${sequence}::regclass)
        WHERE queue = ${queue} AND id = ${id} AND ${isStalled} AND cancel_reason IS NULL
        RETURNING id, options, deduplication_id, parent_queue, parent_id, child_position, is_awaited
      `;
      if (job === undefined) {
        // Another transaction got to it first.
        return undefined;
      }
      yield* emit(queue, at, [
        { type: QueueEventType.STALLED, jobId: id },
        { type: QueueEventType.FAILED, jobId: id, detail: reason },
      ]);
      yield* settleEnded(queue, job, JobState.FAILED, reason, at);
      yield* wakeFreed(queue, at);
      return JobState.FAILED;
    });
  }

  /**
   * Runs a settlement, which returns the job's new state. When it finds no job to settle, because its statement passes
   * over the jobs that are to be cancelled, this cancels the job. When there is no request either, the lock was lost.
   */
  function settle(
    queue: string,
    { id, note, token }: Lock & { readonly note?: AttemptNote | undefined },
    action: string,
    transition: Effect.Effect<JobState | undefined, SqlError.SqlError>,
  ): Effect.Effect<JobState, QueueBackendError | LockLostError> {
    const settled = Effect.gen(function* () {
      const state = yield* transition;
      if (state !== undefined) {
        return state;
      }
      const at = yield* readNow;
      if (!(yield* cancelIfAsked(queue, id, held(token, at), at, { note: packNote(note) }))) {
        return undefined;
      }
      yield* wakeFreed(queue, at);
      return JobState.CANCELLED;
    });
    return run(sql.withTransaction(settled), action).pipe(
      Effect.filterOrFail(
        (state) => state !== undefined,
        () => new LockLostError({ jobId: id }),
      ),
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
      readonly error: string | null;
      readonly retention: Retention;
      readonly note: AttemptNote | undefined;
    },
  ): Effect.Effect<JobState | undefined, SqlError.SqlError> {
    const { error, id, note, reason, result, retention, state, token } = options;
    return Effect.gen(function* () {
      const isCompleted = state === JobState.COMPLETED;
      const outcome = isCompleted ? AttemptOutcome.COMPLETED : AttemptOutcome.FAILED;
      const recorded =
        isCompleted && note === undefined
          ? sql``
          : sql`, attempts = ${withAttempt(outcome, sql`clock.now`, packNote(note))}`;
      // One statement, because every job pays for each round trip that settling it takes.
      const [job] = yield* sql<
        LinkedRow & AwaitedRow & Pick<JobRow, 'deduplication_id'> & { readonly now: Int; readonly event_id: Int }
      >`
        WITH clock AS (SELECT ${now} AS now, ${yield* limitIdle(sql)} AS idle_limit),
        finished AS (
          UPDATE ${jobTable}
          SET state = ${state}, result = COALESCE(${result}, result), failed_reason = COALESCE(${reason}, failed_reason),
            error = ${error}, lock_token = NULL, lock_expires_at = NULL, attempts_made = attempts_made + 1, finished_at = clock.now,
            finish_sequence = nextval(${sequence}::regclass)${recorded}
          FROM clock
          WHERE queue = ${queue} AND id = ${id} AND cancel_reason IS NULL AND ${held(token, sql`clock.now`)}
          RETURNING id, deduplication_id, parent_queue, parent_id, child_position, is_awaited, clock.now
        ),
        recorded AS (
          INSERT INTO ${eventTable} (queue, type, job_id, detail, at)
          SELECT ${queue}, ${isCompleted ? QueueEventType.COMPLETED : QueueEventType.FAILED}, id, ${reason}, now
          FROM finished
          RETURNING id
        )
        SELECT finished.*, (SELECT id FROM recorded) AS event_id, (
          SELECT count(pg_notify(${channelOf(names.prefix, queue)}, '')) FROM ${queueTable} AS q
          WHERE q.name = ${queue} AND NOT q.is_paused AND ${hasFreedWork(queue, sql`finished.now`)}
        ) AS woken
        FROM finished
      `;
      if (job === undefined) {
        return undefined;
      }
      const at = Number(job.now);
      yield* trimEventsAfter(queue, [{ id: job.event_id }]);
      yield* settleKey(queue, job, at);
      yield* answer(
        queue,
        [job],
        isCompleted
          ? { state: 'completed', result: result ?? 'null' }
          : { state: 'failed', reason: reason ?? '', error: error ?? undefined },
      );
      yield* settleParent(
        queue,
        job,
        isCompleted ? { state: 'completed', value: result ?? 'null' } : { state: 'failed', value: reason ?? '', error },
        at,
      );
      // Last, because it locks jobs in no order.
      yield* applyRetention(queue, state, id, retention, at);
      return state;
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
      ${cursor.startedAt === undefined ? sql`` : sql`AND NOT pg_visible_in_snapshot(e.xid, ${cursor.startedAt}::pg_snapshot)`}
      ORDER BY e.xid, e.id
      LIMIT ${EVENT_BATCH}
    `;
  }

  /** Where new events begin. Some that are older come after it, if a transaction from before them is still open. */
  const latestCursor: Effect.Effect<EventCursor, SqlError.SqlError> = Effect.map(
    sql<{ readonly xid: string; readonly started_at: string }>`
      SELECT pg_snapshot_xmin(started_at)::text AS xid, started_at::text AS started_at
      FROM pg_current_snapshot() AS started_at
    `,
    ([row]) => ({ xid: row?.xid ?? '0', id: '0', startedAt: row?.started_at }),
  );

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
          ) AND NOT ${isHeldBack(queue, sql`(SELECT clock.now FROM clock)`)} AS has_ready,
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
    jobs: ReadonlyArray<NewRow>,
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
        WHERE queue = ${queue} AND attempts_started = 0 AND finished_at IS NULL AND ${inIds(ids)}
        ORDER BY abs(sequence) DESC FOR UPDATE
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
    jobs: ReadonlyArray<NewRow>,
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

  /** What a dispatch comes to when another job holds its key, or undefined when it may take the key. */
  function absorb(
    queue: string,
    job: NewRow,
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
      const delay = delayFrom(dueCode(job), at);
      const { metadata = null, terms = null } = tagColumns(job);
      const change =
        isExtended === true
          ? placeDue(at, delay)
          : sql`data = ${job.data}, options = ${JSON.stringify(job.options)}, priority = ${Math.floor(job.priority)},
              trace_context = ${job.traceContext ?? null}, state = ${delay > 0 ? 'delayed' : 'waiting'},
              process_at = ${delay > 0 ? at + delay : null}, metadata = ${metadata}, terms = ${terms}`;
      // A throttle key outlives its job, whose id may belong to another job by now: hence `deduplication_id`.
      const [replaced] = yield* sql<IndexedRow & { readonly old_terms: string | null }>`
        UPDATE ${jobTable} AS j SET ${change}
        FROM (
          SELECT id, terms FROM ${jobTable}
          WHERE queue = ${queue} AND id = ${key.job_id} AND deduplication_id = ${id} AND attempts_started = 0
          AND finished_at IS NULL
          FOR UPDATE SKIP LOCKED
        ) AS old
        WHERE j.queue = ${queue} AND j.id = old.id
        RETURNING j.id, j.terms, j.created_at, j.sequence, old.terms AS old_terms
      `;
      if (replaced !== undefined) {
        if (replaced.terms !== replaced.old_terms) {
          yield* unindexJobs(queue, [{ ...replaced, terms: replaced.old_terms }]);
          yield* indexJobs(queue, [replaced]);
        }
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
      const isReplaced = kept === undefined || isExtended !== true;
      const next = JSON.stringify({
        ...(isReplaced ? { ...job, id: kept?.id ?? job.id } : { ...kept, delayMs: job.delayMs, atMs: job.atMs }),
        isAwaited: job.isAwaited ?? kept?.isAwaited,
      } satisfies NewRow);
      yield* sql`
        UPDATE ${keyTable} SET mode = 'keep-last', expires_at = NULL, next = ${next} WHERE queue = ${queue} AND id = ${id}
      `;
      const updated: KeyRow = { ...key, mode: 'keep-last', expires_at: null, next };
      return kept === undefined
        ? { key: updated, result: { id: job.id, isDuplicate: false } }
        : yield* duplicateOf(kept.id, updated);
    });
  }

  return {
    addJobs,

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
          SELECT queue, id, on_failure, state, value, error FROM ${childTable}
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
            const [meta] = yield* sql<LimitRow & { readonly now: Int; readonly schedule_due: Int | null }>`
              SELECT clock.now, ${limitColumns}, ${scheduleDue(queue)} AS schedule_due, ${idleLimit} AS idle_limit
              FROM (SELECT ${now} AS now) AS clock LEFT JOIN ${queueTable} AS q ON q.name = ${queue}
            `;
            let at = Number(meta?.now ?? 0);
            const nextScheduleInMs =
              meta?.schedule_due == null ? undefined : Math.max(0, Number(meta.schedule_due) - at);
            if (meta?.is_paused === true) {
              return { _tag: 'Paused', nextScheduleInMs };
            }
            let admission: Admission | undefined;
            if (meta !== undefined && isLimited(meta, at)) {
              const admitted = yield* admit(queue, meta, limiter);
              if ('_tag' in admitted) {
                return { ...admitted, nextScheduleInMs };
              }
              admission = admitted;
              at = admitted.at;
            }
            const room = admission?.room ?? Infinity;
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
              LIMIT ${Math.min(Math.max(1, Math.floor(count)), room)}
              FOR UPDATE SKIP LOCKED
            `;
            if (ready.length === 0) {
              const [delayed] = yield* sql<{ readonly due: Int | null }>`
                SELECT min(process_at) AS due FROM ${jobTable} WHERE queue = ${queue} AND state = 'delayed'
              `;
              return {
                _tag: 'Empty',
                nextDelayedInMs: delayed?.due == null ? undefined : Math.max(0, Number(delayed.due) - at),
                nextScheduleInMs,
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
                return {
                  _tag: 'RateLimited',
                  retryInMs: Math.max(1, Number(window?.ends_at ?? at) - at),
                  nextScheduleInMs,
                };
              }
              yield* sql`UPDATE ${queueTable} SET limiter_count = limiter_count + ${granted} WHERE name = ${queue}`;
            }
            yield* admission?.take(granted) ?? Effect.void;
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
              return { _tag: 'Empty', nextDelayedInMs: 0, nextScheduleInMs };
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
            if ((admission?.capacity ?? Infinity) <= granted) {
              // The queue is full. Whatever ends a job wakes the workers.
              return { _tag: 'Claimed', jobs: [first, ...rest], nextScheduleInMs };
            }
            // In the order of the index of waiting jobs. Without it the planner may expect to find one soon by reading the
            // table from its start, and when none waits read all of it.
            yield* wake(
              queue,
              sql`(
                SELECT 1 FROM ${jobTable} WHERE queue = ${queue} AND state = 'waiting' ORDER BY priority, sequence LIMIT 1
              ) IS NOT NULL`,
            );
            return { _tag: 'Claimed', jobs: [first, ...rest], nextScheduleInMs };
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

    complete: (queue, { id, note, result, retention, token }) =>
      settle(
        queue,
        { id, note, token },
        'complete a job',
        finishJob(queue, { id, token, state: JobState.COMPLETED, result, reason: null, error: null, retention, note }),
      ),

    retry: (queue, { delayMs, id, isAttempt, note, rateLimitMs = 0, reason: rawReason, token }) =>
      settle(
        queue,
        { id, note, token },
        'retry a job',
        Effect.gen(function* (): Effect.fn.Return<JobState | undefined, SqlError.SqlError> {
          const reason = rawReason === undefined ? undefined : storable(rawReason);
          const at = yield* begin;
          if (rateLimitMs > 0) {
            // The queue is locked before the job: whoever has its row must not have to wait for one that wants it.
            yield* sql`SELECT 1 FROM ${queueTable} WHERE name = ${queue} FOR UPDATE`;
            // Also for a job that is to be cancelled, which the update below passes over.
            const [job] = yield* sql`
              SELECT 1 FROM ${jobTable} WHERE queue = ${queue} AND id = ${id} AND ${held(token, at)} FOR UPDATE
            `;
            if (job === undefined) {
              return undefined;
            }
            yield* stopClaims(queue, rateLimitMs, at);
          }
          const delay = whole(delayMs);
          const placement = delay > 0 ? sql`state = 'delayed', process_at = ${at + delay}` : sql`state = 'waiting'`;
          const outcome = isAttempt ? AttemptOutcome.RETRIED : AttemptOutcome.RELEASED;
          const released = yield* sql`
            UPDATE ${jobTable}
            SET ${placement}, attempts = ${withAttempt(outcome, at, packNote(note))}, lock_token = NULL, lock_expires_at = NULL,
              attempts_made = attempts_made + ${isAttempt ? 1 : 0}, failed_reason = COALESCE(${reason ?? null}, failed_reason)
            WHERE queue = ${queue} AND id = ${id} AND cancel_reason IS NULL AND ${held(token, at)}
            RETURNING id
          `;
          if (released.length === 0) {
            return undefined;
          }
          yield* emit(queue, at, [{ type: QueueEventType.RETRYING, jobId: id, detail: reason }]);
          yield* wake(queue);
          return delay > 0 ? JobState.DELAYED : JobState.WAITING;
        }),
      ),

    fail: (queue, { error = null, id, note, reason, retention, token }) =>
      settle(
        queue,
        { id, note, token },
        'fail a job',
        finishJob(queue, {
          id,
          token,
          state: JobState.FAILED,
          result: null,
          reason: storable(reason),
          error,
          retention,
          note,
        }),
      ),

    extendLocks: (queue, locks, lockMs) => {
      if (locks.length === 0) {
        return Effect.succeed([]);
      }
      const input = JSON.stringify(locks.map((lock) => ({ id: lock.id, token: lock.token })));
      return run(
        sql<{ readonly id: string; readonly token: string }>`
          WITH clock AS (SELECT ${now} AS now),
          -- Several jobs of a flow may be among them, so they are locked in the order for that.
          held AS (
            SELECT j.id, j.lock_token AS token FROM ${jobTable} AS j
            JOIN json_to_recordset(${input}::json) AS l(id text, token text) ON j.id = l.id AND j.lock_token = l.token
            CROSS JOIN clock
            WHERE j.queue = ${queue} AND j.state = 'active' AND j.lock_expires_at > clock.now
            ORDER BY abs(j.sequence) DESC
            FOR UPDATE OF j
          )
          UPDATE ${jobTable} AS j SET lock_expires_at = clock.now + ${Math.max(1, whole(lockMs))}
          FROM held, clock WHERE j.queue = ${queue} AND j.id = held.id
          RETURNING held.id, held.token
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
      run(
        sql.withTransaction(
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
        'update progress',
      ).pipe(Effect.flatMap((isHeld) => (isHeld ? Effect.void : Effect.fail(new LockLostError({ jobId: id }))))),

    recoverStalled: (queue, { intervalMs, maxStalledCount }) => {
      const max = Math.max(0, Math.floor(maxStalledCount));
      const reason = stalledReason(maxStalledCount);
      const recover = sql.withTransaction(
        Effect.gen(function* (): Effect.fn.Return<
          Omit<StalledResult, 'cancelled'> & { readonly alone: ReadonlyArray<string> },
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
            return { requeued: [], failed: [], alone: [] };
          }
          const isOverLimit = sql`j.stalled_count + 1 > ${max}`;
          // Failing or cancelling a job locks its parents, up to the root. Doing so to several in one transaction could lock
          // two paths that meet in the order opposite to another transaction's, so each of these gets its own.
          const alone = yield* sql<{ readonly id: string }>`
              SELECT id FROM ${jobTable} AS j
              WHERE queue = ${queue} AND state = 'active' AND lock_expires_at <= ${at}
              AND (cancel_reason IS NOT NULL OR (parent_id IS NOT NULL AND ${isOverLimit}))
              ORDER BY lock_expires_at
              LIMIT ${BATCH}
            `;
          const stalled = yield* sql<FailableRow & Pick<JobRow, 'state'>>`
              UPDATE ${jobTable} AS j
              SET stalled_count = j.stalled_count + 1, lock_token = NULL, lock_expires_at = NULL,
                attempts = ${withAttempt(AttemptOutcome.STALLED, at)},
                state = CASE WHEN ${isOverLimit} THEN 'failed' ELSE 'waiting' END,
                attempts_made = CASE WHEN ${isOverLimit} THEN j.attempts_made + 1 ELSE j.attempts_made END,
                finished_at = CASE WHEN ${isOverLimit} THEN ${at} ELSE j.finished_at END,
                failed_reason = CASE WHEN ${isOverLimit} THEN ${reason} ELSE j.failed_reason END,
                finish_sequence = CASE WHEN ${isOverLimit} THEN nextval(${sequence}::regclass) ELSE j.finish_sequence END
              WHERE j.ctid = ANY(ARRAY(
                SELECT ctid FROM ${jobTable}
                WHERE queue = ${queue} AND state = 'active' AND lock_expires_at <= ${at}
                AND cancel_reason IS NULL AND (parent_id IS NULL OR stalled_count < ${max})
                ORDER BY lock_expires_at
                LIMIT ${BATCH}
                FOR UPDATE SKIP LOCKED
              ))
              RETURNING j.id, j.state, j.options, j.deduplication_id, j.parent_queue, j.parent_id, j.child_position, j.is_awaited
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
          yield* Effect.forEach(failed, (job) => settleEnded(queue, job, JobState.FAILED, reason, at), {
            discard: true,
          });
          if (requeued.length > 0) {
            yield* wake(queue);
          } else if (failed.length > 0) {
            yield* wakeFreed(queue, at);
          }
          return { requeued, failed: failed.map((job) => job.id), alone: alone.map((job) => job.id) };
        }),
      );
      return run(
        Effect.gen(function* () {
          const { alone, failed, requeued } = yield* recover;
          const ends = yield* Effect.forEach(alone, (id) =>
            Effect.map(sql.withTransaction(endStalled(queue, id, reason)), (state) => ({ id, state })),
          );
          const endedAs = (state: JobState) => ends.filter((end) => end.state === state).map((end) => end.id);
          return {
            requeued,
            failed: [...failed, ...endedAs(JobState.FAILED)],
            cancelled: endedAs(JobState.CANCELLED),
          };
        }),
        'recover stalled jobs',
      );
    },

    getJob: (queue, id) =>
      run(
        sql<JobRow>`SELECT ${columns('j')} FROM ${jobTable} AS j WHERE j.queue = ${queue} AND j.id = ${id}`,
        'read a job',
      ).pipe(Effect.map(([row]) => Option.map(Option.fromUndefinedOr(row), toRecord))),

    getJobs: (queue, state, { limit, offset, order = defaultOrder(state) }) => {
      if (limit <= 0) {
        return Effect.succeed([]);
      }
      const direction = sql.literal(order === 'asc' ? 'ASC' : 'DESC');
      const places = placeColumns(state).map((column) => sql`${sql.literal(`j.${column}`)} ${direction}`);
      return run(
        sql<JobRow>`
          SELECT ${columns('j')} FROM ${jobTable} AS j
          WHERE j.queue = ${queue} AND j.state = ${state}
          ORDER BY ${sql.csv(places)}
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
            [JobState.CANCELLED]: count(JobState.CANCELLED),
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

    events: (queue, options) =>
      Stream.unwrap(
        Effect.gen(function* () {
          let cursor =
            options?.after === undefined
              ? yield* run(latestCursor, 'read where new events begin')
              : yield* parseCursor(options.after);
          // Suspended so each read sends the latest cursor.
          const read = Effect.suspend(() => run(readEvents(queue, cursor), 'read events')).pipe(
            Effect.flatMap((rows) => {
              const last = rows.at(-1);
              if (last === undefined) {
                return Effect.as(Effect.sleep(Duration.millis(pollMs)), []);
              }
              cursor = { ...cursor, xid: last.xid, id: String(last.id) };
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

    ...cancelOperations(internals),
    ...searchOperations(internals),
    ...limitOperations(internals),
    ...controlOperations(internals),
    ...wakeOperations(),
    ...scheduleOperations(internals, addJobs),

    ...historyOperations(internals),

    obliterate: (queue) =>
      run(
        Effect.gen(function* () {
          // Jobs that a parent on another queue waits for go one at a time first, as `endStalled` explains.
          const children = yield* sql<{ readonly id: string }>`
            SELECT id FROM ${jobTable} WHERE queue = ${queue} AND parent_queue <> ${queue} AND finished_at IS NULL
          `;
          yield* Effect.forEach(children, ({ id }) => removeJob(queue, id, true), {
            discard: true,
          });
          yield* sql.withTransaction(
            Effect.gen(function* () {
              yield* begin;
              // First, as firing a schedule locks it before it adds the job.
              yield* sql`DELETE FROM ${scheduleGroupTable} WHERE queue = ${queue}`;
              yield* sql`DELETE FROM ${scheduleTable} WHERE queue = ${queue}`;
              // In the order in which a worker that is still settling a job locks them: a child, its parent, and then
              // what belongs to them. A flow's jobs are numbered from the root down.
              yield* sql`
                SELECT count(*) AS locked FROM (
                  SELECT 1 FROM ${jobTable} WHERE queue = ${queue} AND (parent_id IS NOT NULL OR child_count > 0)
                  ORDER BY abs(sequence) DESC
                  FOR UPDATE
                ) AS flow
              `;
              const logged = yield* sql<{ readonly log_id: Int }>`
                WITH deleted AS (DELETE FROM ${jobTable} WHERE queue = ${queue} RETURNING log_id)
                SELECT log_id FROM deleted WHERE log_id IS NOT NULL
              `;
              yield* deleteLogs(logged);
              yield* sql`DELETE FROM ${indexTable} WHERE queue = ${queue}`;
              yield* sql`DELETE FROM ${childTable} WHERE parent_queue = ${queue}`;
              yield* sql`DELETE FROM ${keyTable} WHERE queue = ${queue}`;
              yield* sql`DELETE FROM ${stateTable} WHERE queue = ${queue}`;
              yield* sql`DELETE FROM ${eventTable} WHERE queue = ${queue}`;
              yield* sql`DELETE FROM ${queueTable} WHERE name = ${queue}`;
              yield* answerWhere(sql`queue = ${queue}`, { state: 'removed' });
            }),
          );
        }),
        'obliterate the queue',
      ),
  };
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
    names.index,
    names.log,
    names.schedule,
    names.scheduleGroup,
    names.wait,
    names.mailbox,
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
      SELECT value AS name FROM json_array_elements_text(${JSON.stringify(Object.keys(ADDED_CHILD_COLUMNS))}::json)
      WHERE NOT EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = to_regclass(quote_ident(${names.child})) AND attname = value AND NOT attisdropped
      )
      UNION ALL
      SELECT value AS name FROM json_array_elements_text(${JSON.stringify(Object.keys(ADDED_QUEUE_COLUMNS))}::json)
      WHERE NOT EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = to_regclass(quote_ident(${names.queue})) AND attname = value AND NOT attisdropped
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
        for (const [column, type] of Object.entries(ADDED_QUEUE_COLUMNS)) {
          yield* sql`
            ALTER TABLE ${sql(names.queue)} ADD COLUMN IF NOT EXISTS ${sql(column)} ${sql.literal(type)}
          `.unprepared;
        }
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
        for (const [column, type] of Object.entries(ADDED_CHILD_COLUMNS)) {
          yield* sql`
            ALTER TABLE ${sql(names.child)} ADD COLUMN IF NOT EXISTS ${sql(column)} ${sql.literal(type)}
          `.unprepared;
        }
        yield* sql`
          CREATE TABLE IF NOT EXISTS ${sql(names.index)} (
            queue text NOT NULL,
            field text NOT NULL,
            value text NOT NULL,
            created_at bigint NOT NULL,
            sequence bigint NOT NULL,
            id text NOT NULL,
            PRIMARY KEY (queue, field, value, created_at, sequence)
          )
        `.unprepared;
        yield* sql`
          CREATE TABLE IF NOT EXISTS ${sql(names.log)} (
            log_id bigint NOT NULL,
            position bigint NOT NULL,
            at bigint NOT NULL,
            attempt integer NOT NULL,
            line text NOT NULL,
            PRIMARY KEY (log_id, position)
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
          CREATE INDEX IF NOT EXISTS ${sql(index.keyNext)} ON ${sql(names.key)} (queue) WHERE next IS NOT NULL
        `.unprepared;
        // A process that waits for jobs has a mailbox, and a row per wait, which gets its answer when the job ends.
        yield* sql`
          CREATE TABLE IF NOT EXISTS ${sql(names.mailbox)} (id text PRIMARY KEY, expires_at bigint NOT NULL)
        `.unprepared;
        yield* sql`
          CREATE TABLE IF NOT EXISTS ${sql(names.wait)} (
            mailbox text NOT NULL,
            nonce bigint NOT NULL,
            queue text NOT NULL,
            job_id text NOT NULL,
            state text,
            value text,
            error text,
            PRIMARY KEY (mailbox, nonce)
          )
        `.unprepared;
        yield* sql`
          CREATE INDEX IF NOT EXISTS ${sql(index.waitJob)} ON ${sql(names.wait)} (queue, job_id) WHERE state IS NULL
        `.unprepared;
        yield* sql`
          CREATE INDEX IF NOT EXISTS ${sql(index.waitAnswered)} ON ${sql(names.wait)} (mailbox, nonce)
          WHERE state IS NOT NULL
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
        // Ids are compared by code point, as on the other backends, so that pages of schedules are the same on all.
        yield* sql`
          CREATE TABLE IF NOT EXISTS ${sql(names.schedule)} (
            queue text NOT NULL,
            id text COLLATE "C" NOT NULL,
            revision bigint NOT NULL,
            timing text NOT NULL,
            data text NOT NULL,
            options text NOT NULL,
            priority integer NOT NULL,
            is_lifo boolean NOT NULL,
            deduplication text,
            tags text,
            job_name text,
            grp text,
            is_paused boolean NOT NULL,
            due_at bigint,
            runs bigint NOT NULL DEFAULT 0,
            last_due_at bigint,
            created_at bigint NOT NULL,
            PRIMARY KEY (queue, id)
          )
        `.unprepared;
        yield* sql`
          CREATE INDEX IF NOT EXISTS ${sql(index.scheduleDue)} ON ${sql(names.schedule)} (queue, due_at)
          WHERE due_at IS NOT NULL
        `.unprepared;
        yield* sql`
          CREATE INDEX IF NOT EXISTS ${sql(index.scheduleList)} ON ${sql(names.schedule)} (queue, grp, id)
          WHERE grp IS NOT NULL
        `.unprepared;
        yield* sql`
          CREATE TABLE IF NOT EXISTS ${sql(names.scheduleGroup)} (
            queue text NOT NULL,
            name text NOT NULL,
            version bigint,
            PRIMARY KEY (queue, name)
          )
        `.unprepared;
        // An index of its own, because the one of the other finished jobs exists in databases from before.
        yield* sql`
          CREATE INDEX IF NOT EXISTS ${sql(index.jobCancelled)} ON ${job} (queue, finish_sequence)
          WHERE state = 'cancelled'
        `.unprepared;
        yield* sql`
          CREATE INDEX IF NOT EXISTS ${sql(index.jobCancelRequested)} ON ${job} (queue) WHERE cancel_reason IS NOT NULL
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
    index: `${prefix}index`,
    log: `${prefix}log`,
    schedule: `${prefix}schedule`,
    scheduleGroup: `${prefix}schedule_group`,
    wait: `${prefix}wait`,
    mailbox: `${prefix}mailbox`,
    indexes: {
      jobWaiting: `${prefix}job_waiting`,
      jobDelayed: `${prefix}job_delayed`,
      jobActive: `${prefix}job_active`,
      jobFinished: `${prefix}job_finished`,
      jobCancelled: `${prefix}job_cancelled`,
      jobCancelRequested: `${prefix}job_cancel_requested`,
      eventRead: `${prefix}event_read`,
      eventTrim: `${prefix}event_trim`,
      keyExpiry: `${prefix}deduplication_expiry`,
      jobWaitingChildren: `${prefix}job_waiting_children`,
      stateList: `${prefix}state_list`,
      scheduleDue: `${prefix}schedule_due`,
      scheduleList: `${prefix}schedule_list`,
      keyNext: `${prefix}deduplication_next`,
      waitJob: `${prefix}wait_job`,
      waitAnswered: `${prefix}wait_answered`,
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

function parseCursor(after: string): Effect.Effect<EventCursor, QueueBackendError> {
  const match = /^(\d+)-(\d+)$/.exec(after);
  if (match?.[1] === undefined || match[2] === undefined) {
    return Effect.fail(new QueueBackendError({ message: `Postgres backend: invalid event id ${after}` }));
  }
  return Effect.succeed({ xid: match[1], id: match[2] });
}

function toChildRecord({ error, id, on_failure, queue, state, value }: ChildRow): ChildRecord {
  return {
    queue,
    id,
    onFailure: on_failure as ChildRecord['onFailure'],
    state: state as ChildRecord['state'],
    result: state === 'completed' ? (value ?? undefined) : undefined,
    failedReason: state === 'failed' ? (value ?? undefined) : undefined,
    error: error ?? undefined,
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
