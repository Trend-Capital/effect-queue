import { Clock, Data, Duration, Effect, Formatter, Layer, Option, Queue, Stream } from 'effect';
import { SqlClient } from 'effect/sql';
import type { SqlError } from 'effect/sql';
import { AttemptOutcome } from '../job/job-history.type.ts';
import { toMillis } from '../job/job-options.util.ts';
import type { JobRecord, QueueEvent, Retention } from '../job/job.type.ts';
import { JobState, QueueEventType } from '../job/job.type.ts';
import { storeCaller } from '../outage.util.ts';
import { delayFrom, dueCode, stalledReason, whole } from './backend.util.ts';
import type { AttemptNote } from './contract/history.type.ts';
import type { ResultOperations } from './contract/results.type.ts';
import { MINUTE_MS, NO_ENDED } from './counts.util.ts';
import { packNote } from './history.util.ts';
import { gatherAdds } from './postgres/add.postgres.ts';
import { batchOperations } from './postgres/batch.postgres.ts';
import { cancelOperations } from './postgres/cancel.postgres.ts';
import { makeLaneClaim } from './postgres/claim-lanes.postgres.ts';
import type { ClaimSteps } from './postgres/claim-lanes.postgres.ts';
import { controlOperations } from './postgres/control.postgres.ts';
import { copyOperations } from './postgres/copy.postgres.ts';
import { countOperations } from './postgres/counts.postgres.ts';
import { flowOperations } from './postgres/flow.postgres.ts';
import { historyOperations } from './postgres/history.postgres.ts';
import {
  BATCH,
  channelOf,
  inStoredState,
  LANED,
  limitIdle,
  makePostgresInternals,
  pairKey,
  parseNext,
  retryDeadlock,
  retryGrown,
  run,
  stateOf,
  tagColumns,
  toRecord,
  TreeGrownError,
} from './postgres/internal.postgres.ts';
import type {
  AwaitedRow,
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
import { laneOperations, makeLanes, stopLane } from './postgres/lanes.postgres.ts';
import type { LaneQueueRow } from './postgres/lanes.postgres.ts';
import { limitOperations, makeAdmission } from './postgres/limits.postgres.ts';
import type { Admission, LimitRow } from './postgres/limits.postgres.ts';
import { linkOperations } from './postgres/link.postgres.ts';
import { makeListen } from './postgres/listen.postgres.ts';
import type { Listen } from './postgres/listen.postgres.ts';
import { findSchemaProblem, migrateSchema, schemaScript } from './postgres/migration.postgres.ts';
import type { PostgresSchema } from './postgres/migration.postgres.ts';
import { overviewOperations } from './postgres/overview.postgres.ts';
import { resultOperations } from './postgres/results.postgres.ts';
import type { AddJobs } from './postgres/results.postgres.ts';
import { scheduleOperations } from './postgres/schedule.postgres.ts';
import { queueSchema, SCHEMA_VERSION } from './postgres/schema.postgres.ts';
import { placeColumns, searchOperations } from './postgres/search.postgres.ts';
import { storable } from './postgres/sql-text.util.ts';
import { withStorableIds } from './postgres/storable-id.util.ts';
import { wakeOperations } from './postgres/wake.postgres.ts';
import { workerOperations } from './postgres/workers.postgres.ts';
import { LockLostError, QueueBackend, QueueBackendError } from './queue-backend.service.ts';
import type {
  AddResult,
  ClaimResult,
  Lock,
  NewDeduplication,
  QueueBackendShape,
  StalledResult,
  StateCheck,
  Waiter,
} from './queue-backend.service.ts';
import { defaultOrder } from './search.util.ts';

const DEFAULT_PREFIX = 'eq_';
const EVENT_BATCH = 100;
const EVENT_RETRY_DELAY = Duration.seconds(1);
const DEFAULT_POLL_INTERVAL_MS = 500;

export type PostgresBackendOptions = {
  /** Prepended to every table, index, sequence and notification channel. Defaults to `eq_`. */
  readonly prefix?: string | undefined;
  /**
   * How often an event stream polls for new events, and how often a waiter polls for work when the client cannot
   * `LISTEN`. Defaults to 500 milliseconds.
   */
  readonly pollInterval?: Duration.Input | undefined;
  /**
   * Whether to create the tables, and to bring them up to date, when the layer is built. Defaults to true. With false, the
   * layer never changes the schema, and fails to build if that is missing or too old. Run `schemaSql()` as a migration.
   */
  readonly migrate?: boolean | undefined;
};

/**
 * The version of the tables that this release needs. It goes up with every release that changes them, which then needs
 * another migration by whoever runs `schemaSql()`.
 */
export const schemaVersion: number = SCHEMA_VERSION;

/**
 * The tables as SQL, for whoever runs migrations with a tool of their own. The same script creates them and brings those of
 * any earlier version up to date, also in one transaction and while jobs run. Use it with `migrate: false`.
 */
export function schemaSql(options: Pick<PostgresBackendOptions, 'prefix'> = {}): string {
  return schemaScript(queueSchema(tableNames(options.prefix ?? DEFAULT_PREFIX)));
}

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
 * Waiters `LISTEN` when the client has a `listen` method (`PgClient` does), all on one pooled connection. Otherwise
 * they poll every `pollInterval`. Event streams always poll every `pollInterval`. An event becomes readable once every
 * transaction that began writing before it has ended, so a long transaction delays events but never loses one.
 */
export function layer(
  options: PostgresBackendOptions = {},
): Layer.Layer<QueueBackend, QueueBackendError, SqlClient.SqlClient> {
  const prefix = options.prefix ?? DEFAULT_PREFIX;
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
      yield* requireReadCommitted(sql);
      yield* options.migrate === false
        ? requireSchema(sql, queueSchema(names))
        : run(migrateSchema(sql, queueSchema(names)), 'create its tables');
      const listen = yield* makeListen(client);
      const internals = makePostgresInternals(sql, names);
      const { addJobs, ...backend } = makePostgresBackend(internals, names, listen, pollMs);
      const addTogether = gatherAdds(internals, addJobs);
      return withStorableIds({
        ...backend,
        add: (queue, jobs) => run(addTogether(queue, jobs), 'add jobs'),
        ...(yield* resultOperations(internals, addTogether, listen, pollMs)),
      });
    }),
  );
}

/**
 * Every transaction here goes by what others have committed by the time it has a lock. With a snapshot from its start instead
 * it fails whenever two workers meet, so a database that is set up like that is refused before anything runs.
 */
function requireReadCommitted(sql: SqlClient.SqlClient): Effect.Effect<void, QueueBackendError> {
  return run(
    sql<{ readonly level: string }>`SELECT current_setting('default_transaction_isolation') AS level`,
    'read the isolation level',
  ).pipe(
    Effect.flatMap(([{ level } = { level: '' }]) =>
      level === 'read committed' || level === 'read uncommitted'
        ? Effect.void
        : Effect.fail(
            new QueueBackendError({
              message: `Postgres backend: transactions here are ${level} by default, and it needs them to be read committed. Give the role it connects as \`ALTER ROLE ... SET default_transaction_isolation = 'read committed'\`.`,
            }),
          ),
    ),
  );
}

function requireSchema(sql: SqlClient.SqlClient, schema: PostgresSchema): Effect.Effect<void, QueueBackendError> {
  return Effect.flatMap(run(findSchemaProblem(sql, schema), 'read its schema'), (problem) =>
    problem === undefined
      ? Effect.void
      : Effect.fail(
          new QueueBackendError({
            message: `Postgres backend: ${problem}. Run the SQL of PostgresBackend.schemaSql() as a migration, or do without migrate: false.`,
          }),
        ),
  );
}

function makePostgresBackend(
  internals: PostgresInternals,
  names: Names,
  listen: Listen,
  pollMs: number,
): Omit<QueueBackendShape, 'add' | keyof ResultOperations> & { readonly addJobs: AddJobs } {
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
    countTable,
    workerTable,
    laneTable,
    laneChangeTable,
    counting,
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
    indexJobs,
    unindexJobs,
    deleteLogs,
    withAttempt,
    settleParentAndTrim,
    settleEnded,
    placeDue,
    inLine,
    hasLaneWork,
    useLanes,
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
  const { admit, isHeldBack, isLimited, limitColumns, promoteDue } = makeAdmission(internals);
  const claimLanes = makeLaneClaim(internals);
  const { changeLane } = makeLanes(internals);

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

  /**
   * The queues that count the jobs that end, by the last settlement here. It only spares the others the parts of the
   * statement that count: what the queue's row says decides, and each settlement returns it.
   */
  const countedQueues = new Set<string>();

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
      const isCounted = countedQueues.has(queue);
      // One statement, because every job pays for each round trip that settling it takes.
      const [job] = yield* sql<
        LinkedRow &
          AwaitedRow &
          Pick<JobRow, 'deduplication_id'> & {
            readonly now: Int;
            readonly event_id: Int;
            readonly counts_keep_ms: Int | null;
            readonly opened_id: Int | null;
          }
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
        ${
          isCounted
            ? sql`, ${counting.counted(
                queue,
                sql`(SELECT now / ${sql.literal(String(MINUTE_MS))} FROM clock)`,
                sql`
                  FROM (
                    SELECT ${isCompleted ? 1 : 0}::bigint AS completed, ${isCompleted ? 0 : 1}::bigint AS failed,
                      0 AS cancelled
                    FROM finished
                  ) AS one
                  WHERE ${counting.keepMs(queue)} IS NOT NULL
                `,
              )}`
            : sql``
        }
        SELECT finished.*, (SELECT id FROM recorded) AS event_id, ${counting.keepMs(queue)} AS counts_keep_ms,
        ${isCounted ? sql`(SELECT id FROM opened)` : sql`NULL::bigint`} AS opened_id, (
          SELECT count(pg_notify(${channelOf(names.prefix, queue)}, '')) FROM ${queueTable} AS q
          WHERE q.name = ${queue} AND NOT q.is_paused AND ${hasFreedWork(queue, sql`finished.now`)}
        ) AS woken
        FROM finished
      `;
      if (job === undefined) {
        return undefined;
      }
      const at = Number(job.now);
      if (job.counts_keep_ms === null) {
        countedQueues.delete(queue);
      } else if (!isCounted) {
        countedQueues.add(queue);
        yield* counting.countEnded(queue, at, { ...NO_ENDED, [state]: 1 });
      } else if (job.opened_id !== null) {
        yield* counting.tidy(queue, at);
      }
      yield* trimEventsAfter(queue, [{ id: job.event_id }]);
      yield* settleKey(queue, job, at);
      yield* answer(
        queue,
        [job],
        isCompleted
          ? { state: 'completed', result: result ?? 'null' }
          : { state: 'failed', reason: reason ?? '', error: error ?? undefined },
      );
      yield* settleParentAndTrim(
        queue,
        job,
        isCompleted ? { state: 'completed', value: result ?? 'null' } : { state: 'failed', value: reason ?? '', error },
        { state, retention },
        at,
      );
      return state;
    });
  }

  /**
   * Makes the writers of a state group take turns, for the rest of the transaction. A statement of its own: what reads
   * the group must start after the lock is held to see what the previous holder committed.
   */
  function lockState(queue: string, group: string): Effect.Effect<void, SqlError.SqlError> {
    return Effect.gen(function* () {
      yield* sql`
        SELECT ${yield* limitIdle(sql)} AS idle_limit
        FROM (SELECT pg_advisory_xact_lock(hashtextextended(${`${names.prefix}state/${queue}/${group}`}, 0))) AS lock
      `;
    });
  }

  /** Whether the keys of a state group hold what `checks` say. */
  function holds(
    queue: string,
    group: string,
    checks: ReadonlyArray<StateCheck>,
  ): Effect.Effect<boolean, SqlError.SqlError> {
    if (checks.length === 0) {
      return Effect.succeed(true);
    }
    return Effect.map(
      sql<{ readonly key: string; readonly value: string }>`
        SELECT key, value FROM ${stateTable}
        WHERE queue = ${queue} AND grp = ${group}
        AND key IN (SELECT json_array_elements_text(${JSON.stringify(checks.map(({ key }) => key))}::json))
      `,
      (rows) => {
        const values = new Map(rows.map(({ key, value }) => [key, value]));
        return checks.every(({ key, value }) => values.get(key) === value);
      },
    );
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
      ${cursor.startedAt === undefined ? sql`` : sql`AND NOT pg_visible_in_snapshot(COALESCE(e.writer, e.xid), ${cursor.startedAt}::pg_snapshot)`}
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
          (EXISTS (
            SELECT 1 FROM ${jobTable}, clock
            WHERE queue = ${queue} AND (state = 'waiting' OR (state = 'delayed' AND process_at <= clock.now))
          ) OR ${hasLaneWork(queue, sql`(SELECT clock.now FROM clock)`)}) AND NOT ${isHeldBack(queue, sql`(SELECT clock.now FROM clock)`)} AS has_ready,
          LEAST(
            (SELECT min(process_at) FROM ${jobTable} WHERE queue = ${queue} AND state = 'delayed'),
            (SELECT min(held_until) FROM ${laneTable} WHERE queue = ${queue})
          ) AS next_due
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
      return retryDeadlock(sql, insertJobs(queue, jobs));
    }
    const attempt = (lockedIds: ReadonlyArray<string>): Effect.Effect<ReadonlyArray<AddResult>, SqlError.SqlError> =>
      sql
        .withTransaction(Effect.andThen(awaitHolders(queue, lockedIds), addDeduplicated(queue, jobs)))
        .pipe(Effect.catchTag('HolderLockedError', ({ jobId }) => attempt([...lockedIds, jobId])));
    return retryDeadlock(sql, attempt([]));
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
      if (jobs.some((job) => job.options.lane !== undefined)) {
        yield* useLanes([queue]);
      }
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
      const { lane } = job.options;
      const change =
        isExtended === true
          ? placeDue(at, delay)
          : sql`data = ${job.data}, options = ${JSON.stringify(job.options)}, priority = ${Math.floor(job.priority)},
              trace_context = ${job.traceContext ?? null}, lane = ${lane ?? null},
              state = ${delay > 0 ? 'delayed' : lane === undefined ? 'waiting' : LANED}, process_at = ${delay > 0 ? at + delay : null}, metadata = ${metadata}, terms = ${terms}`;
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

  /** Opens a new window of a worker's limiter if the last one is over, and returns how many claims are left in it. */
  const openWindow: ClaimSteps['openWindow'] = (queue, limiter, at) => {
    const windowEndsAt = at + Math.max(1, whole(limiter.durationMs));
    // Upserting locks the queue row, so limited claims on one queue take their slots one at a time.
    return Effect.map(
      sql<{ readonly ends_at: Int; readonly count: Int }>`
        INSERT INTO ${queueTable} AS q (name, limiter_window_ends_at, limiter_count)
        VALUES (${queue}, ${windowEndsAt}, 0)
        ON CONFLICT (name) DO UPDATE SET
          limiter_window_ends_at = CASE WHEN q.limiter_window_ends_at <= ${at} THEN ${windowEndsAt}
            ELSE q.limiter_window_ends_at END,
          limiter_count = CASE WHEN q.limiter_window_ends_at <= ${at} THEN 0 ELSE q.limiter_count END
        RETURNING limiter_window_ends_at AS ends_at, limiter_count AS count
      `,
      ([window]) => ({
        left: Math.max(1, Math.floor(limiter.max)) - Number(window?.count ?? 0),
        endsAt: Number(window?.ends_at ?? at),
      }),
    );
  };

  const countInWindow: ClaimSteps['countInWindow'] = (queue, granted) =>
    sql`UPDATE ${queueTable} SET limiter_count = limiter_count + ${granted} WHERE name = ${queue}`;

  /** Makes jobs active that are locked, and returns them in the same order. */
  function start(
    queue: string,
    jobs: ReadonlyArray<{ readonly id: string; readonly row: string }>,
    { at, lockMs, token }: { readonly token: string; readonly lockMs: number; readonly at: number },
  ): Effect.Effect<ReadonlyArray<JobRecord>, SqlError.SqlError> {
    if (jobs.length === 0) {
      return Effect.succeed([]);
    }
    const ids = jobs.map((job) => job.id);
    return Effect.gen(function* () {
      const rows = yield* sql<JobRow>`
        UPDATE ${jobTable} AS j
        SET state = 'active', attempts_started = j.attempts_started + 1, processed_at = ${at},
          lock_token = ${token}, lock_expires_at = ${at + Math.max(1, whole(lockMs))}
        WHERE j.ctid = ANY(ARRAY(
          SELECT value::tid FROM json_array_elements_text(${JSON.stringify(jobs.map((job) => job.row))}::json)
        ))
        RETURNING ${columns('j')}
      `;
      // RETURNING has no order; hand the jobs back in claim order.
      const byId = new Map(rows.map((row) => [row.id, toRecord(row)]));
      const deduplicated = rows.flatMap((row) => row.deduplication_id ?? []);
      if (deduplicated.length > 0) {
        // Locked in the order of `lockKeys`, and only the keys to free. Not found by their place, which another version of
        // a row has once this has waited for a dispatch with the key.
        yield* sql`
          DELETE FROM ${keyTable} WHERE queue = ${queue} AND id = ANY(ARRAY(
            SELECT id FROM ${keyTable}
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
      return ids.flatMap((id) => byId.get(id) ?? []);
    });
  }

  const core: Omit<QueueBackendShape, 'add' | keyof ResultOperations> & { readonly addJobs: AddJobs } = {
    addJobs,

    time: () => run(readNow, 'read the clock'),

    claim: (queue, { count = 1, limiter, lockMs, token }) =>
      run(
        sql.withTransaction(
          Effect.gen(function* (): Effect.fn.Return<ClaimResult, SqlError.SqlError> {
            // Once the lock it would take has run out, a claim is of no use.
            const idleLimit = yield* limitIdle(sql, lockMs);
            const [meta] = yield* sql<
              LimitRow & Pick<LaneQueueRow, 'lane_channel'> & { readonly now: Int; readonly schedule_due: Int | null }
            >`
              SELECT clock.now, ${limitColumns}, q.lane_channel, ${scheduleDue(queue)} AS schedule_due, ${idleLimit} AS idle_limit
              FROM (SELECT ${now} AS now) AS clock LEFT JOIN ${queueTable} AS q ON q.name = ${queue}
            `;
            let at = Number(meta?.now ?? 0);
            const nextScheduleInMs =
              meta?.schedule_due == null ? undefined : Math.max(0, Number(meta.schedule_due) - at);
            if (meta?.is_paused === true) {
              return { _tag: 'Paused', nextScheduleInMs };
            }
            const steps: ClaimSteps = {
              openWindow,
              countInWindow,
              start: (jobs, startsAt) => start(queue, jobs, { token, lockMs, at: startsAt }),
            };
            if (meta !== undefined && meta.lane_channel !== null) {
              const claimed = yield* claimLanes(queue, { count: Math.max(1, Math.floor(count)), limiter }, steps);
              return { ...claimed, nextScheduleInMs };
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
            yield* promoteDue(queue, at);
            // `row` is where the row is stored, which stays the same while it is locked.
            const ready = yield* sql<{ readonly id: string; readonly row: string }>`
              SELECT id, ctid::text AS row FROM ${jobTable}
              WHERE queue = ${queue} AND state = 'waiting'
              ORDER BY priority, sequence
              LIMIT ${Math.min(Math.max(1, Math.floor(count)), room)}
              FOR UPDATE SKIP LOCKED
            `;
            if (ready.length === 0) {
              const [left] = yield* sql<{ readonly due: Int | null; readonly has_lanes: boolean }>`
                SELECT min(process_at) AS due, EXISTS (
                  SELECT 1 FROM ${jobTable} WHERE queue = ${queue} AND state = ${LANED}
                ) AS has_lanes
                FROM ${jobTable} WHERE queue = ${queue} AND state = 'delayed'
              `;
              if (left?.has_lanes === true) {
                // The queue was obliterated while a job with a lane was added, and does not know that it has one.
                yield* useLanes([queue]);
                return { _tag: 'Empty', nextDelayedInMs: 0, nextScheduleInMs };
              }
              return {
                _tag: 'Empty',
                nextDelayedInMs: left?.due == null ? undefined : Math.max(0, Number(left.due) - at),
                nextScheduleInMs,
              };
            }
            let granted = ready.length;
            if (limiter !== undefined) {
              const window = yield* openWindow(queue, limiter, at);
              granted = Math.min(granted, window.left);
              if (granted <= 0) {
                return { _tag: 'RateLimited', retryInMs: Math.max(1, window.endsAt - at), nextScheduleInMs };
              }
              yield* countInWindow(queue, granted);
            }
            yield* admission?.take(granted) ?? Effect.void;
            const [first, ...rest] = yield* start(queue, ready.slice(0, granted), { token, lockMs, at });
            if (first === undefined) {
              return { _tag: 'Empty', nextDelayedInMs: 0, nextScheduleInMs };
            }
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
      const notified = listen(channelOf(names.prefix, queue));
      return Effect.map(run(notified, 'listen for work'), (notifications): Waiter => {
        if (notifications === undefined) {
          return { await: (timeoutMs) => run(pollForWork(queue, timeoutMs), 'poll for work') };
        }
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

    retry: (queue, { delayMs, id, isAttempt, laneLimitMs = 0, note, rateLimitMs = 0, reason: rawReason, token }) =>
      settle(
        queue,
        { id, note, token },
        'retry a job',
        Effect.gen(function* (): Effect.fn.Return<JobState | undefined, SqlError.SqlError> {
          const reason = rawReason === undefined ? undefined : storable(rawReason);
          const at = yield* begin;
          if (rateLimitMs > 0 || laneLimitMs > 0) {
            // The queue is locked before the job: whoever has its row must not have to wait for one that wants it.
            yield* sql`SELECT 1 FROM ${queueTable} WHERE name = ${queue} FOR UPDATE`;
            // Also for a job that is to be cancelled, which the update below passes over.
            const [job] = yield* sql<{ readonly lane: string | null }>`
              SELECT lane FROM ${jobTable} WHERE queue = ${queue} AND id = ${id} AND ${held(token, at)} FOR UPDATE
            `;
            if (job === undefined) {
              return undefined;
            }
            if (rateLimitMs > 0) {
              yield* stopClaims(queue, rateLimitMs, at);
            }
            if (laneLimitMs > 0 && job.lane !== null) {
              yield* changeLane(queue, job.lane, at, (lane) => {
                stopLane(lane, laneLimitMs, at);
              });
            }
          }
          const delay = whole(delayMs);
          const placement = delay > 0 ? sql`state = 'delayed', process_at = ${at + delay}` : sql`state = ${inLine}`;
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
      const recover = (isFirst: boolean) =>
        sql.withTransaction(
          Effect.gen(function* (): Effect.fn.Return<
            Omit<StalledResult, 'cancelled'> & { readonly alone: ReadonlyArray<string> },
            SqlError.SqlError
          > {
            const at = yield* begin;
            // Claims the sweep for this interval; another worker's sweep within it leaves no row to return.
            const sweep = !isFirst
              ? [true]
              : yield* sql`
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
                state = CASE WHEN ${isOverLimit} THEN 'failed' ELSE ${inLine} END,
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
          const ends: Array<{ readonly id: string; readonly state: JobState | undefined }> = [];
          const failed: Array<string> = [];
          const requeued: Array<string> = [];
          for (let isFirst = true; ; isFirst = false) {
            const found = yield* recover(isFirst);
            failed.push(...found.failed);
            requeued.push(...found.requeued);
            for (const id of found.alone) {
              ends.push({ id, state: yield* sql.withTransaction(endStalled(queue, id, reason)) });
            }
            // A worker that dies can leave more than one batch, and the next sweep is an interval away.
            if (Math.max(found.alone.length, found.failed.length + found.requeued.length) < BATCH) {
              break;
            }
          }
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
      const from = Math.max(0, Math.floor(offset));
      const size = Math.floor(limit);
      const list = (isStored: string, skipped: number, count: number) => sql<JobRow>`
        SELECT ${columns('j')} FROM ${jobTable} AS j
        WHERE j.queue = ${queue} AND ${sql.literal(isStored)}
        ORDER BY ${sql.csv(places)}
        OFFSET ${skipped}
        LIMIT ${count}
      `;
      if (state !== JobState.WAITING) {
        return run(list(`state = '${state}'`, from, size), 'list jobs').pipe(Effect.map((rows) => rows.map(toRecord)));
      }
      // First those without a lane, or last if the order is the other way around.
      const parts = order === 'asc' ? inStoredState(state) : inStoredState(state).toReversed();
      return run(
        Effect.gen(function* () {
          const [first = '', second = ''] = parts;
          const head = yield* list(first, from, size);
          if (head.length >= size) {
            return head;
          }
          const [skipped] =
            head.length > 0 || from === 0
              ? []
              : yield* sql<{ readonly count: Int }>`
                  SELECT count(*) AS count FROM ${jobTable} WHERE queue = ${queue} AND ${sql.literal(first)}
                `;
          const tail = yield* list(second, Math.max(0, from - Number(skipped?.count ?? from)), size - head.length);
          return [...head, ...tail];
        }),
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
          const count = (state: JobState) =>
            rows.reduce((sum, row) => (stateOf(row.state) === state ? sum + Number(row.count) : sum), 0);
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

    subscribe: (queue, options) =>
      Effect.gen(function* () {
        let cursor =
          options?.after === undefined
            ? yield* run(latestCursor, 'read where new events begin')
            : yield* parseCursor(options.after);
        const caller = storeCaller(sql, { isSteady: true });
        yield* Effect.addFinalizer(() => Effect.sync(caller.forget));
        // Suspended so each read sends the latest cursor.
        const read = Effect.suspend(() => run(readEvents(queue, cursor), 'read events')).pipe(
          Effect.tap(Effect.annotateLogs(caller.worked, { queue })),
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
            caller
              .failed('Reading events failed; retrying', error)
              .pipe(
                Effect.annotateLogs({ queue }),
                Effect.andThen(Effect.sleep(EVENT_RETRY_DELAY)),
                Effect.as<ReadonlyArray<QueueEvent>>([]),
              ),
          ),
        );
        return Stream.fromEffectRepeat(read).pipe(Stream.flatMap(Stream.fromIterable));
      }),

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

    putState: (queue, group, { checks = [], jobs = [], writes }) =>
      run(
        sql.withTransaction(
          Effect.gen(function* () {
            yield* lockState(queue, group);
            if (!(yield* holds(queue, group, checks))) {
              return false;
            }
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

    removeState: (queue, group, check) =>
      run(
        sql.withTransaction(
          Effect.gen(function* () {
            yield* lockState(queue, group);
            if (check === undefined || (yield* holds(queue, group, [check]))) {
              yield* sql`DELETE FROM ${stateTable} WHERE queue = ${queue} AND grp = ${group}`;
            }
          }),
        ),
        'remove state',
      ),

    ...cancelOperations(internals),
    ...searchOperations(internals),
    ...limitOperations(internals),
    ...laneOperations(internals),
    ...copyOperations(internals, addJobs),
    ...linkOperations(internals, start),
    ...countOperations(internals),
    ...workerOperations(internals),
    ...overviewOperations(internals),
    ...controlOperations(internals),
    ...flowOperations(internals),
    ...wakeOperations(),
    ...scheduleOperations(internals, addJobs),

    ...historyOperations(internals),

    obliterate: (queue) =>
      run(
        Effect.gen(function* () {
          // Jobs that a parent on another queue waits for go one at a time first, as `endStalled` explains.
          const isAwaitedElsewhere = sql`queue = ${queue} AND parent_queue <> ${queue} AND finished_at IS NULL`;
          const children = yield* sql<{ readonly id: string }>`SELECT id FROM ${jobTable} WHERE ${isAwaitedElsewhere}`;
          yield* Effect.forEach(children, ({ id }) => removeJob(queue, id, true), {
            discard: true,
          });
          yield* sql.withTransaction(
            Effect.gen(function* () {
              yield* begin;
              // First, as firing a schedule locks it before it adds the job, and what writes state with a job does too.
              yield* sql`DELETE FROM ${scheduleGroupTable} WHERE queue = ${queue}`;
              yield* sql`DELETE FROM ${scheduleTable} WHERE queue = ${queue}`;
              yield* sql`DELETE FROM ${stateTable} WHERE queue = ${queue}`;
              // Then the rest in the order that everything else has, because workers may still use the queue.
              yield* sql`
                SELECT count(*) AS locked FROM (
                  SELECT 1 FROM ${jobTable} WHERE queue = ${queue} ORDER BY abs(sequence) DESC FOR UPDATE
                ) AS every
              `;
              // One was added or retried meanwhile.
              if ((yield* sql`SELECT 1 FROM ${jobTable} WHERE ${isAwaitedElsewhere} LIMIT 1`).length > 0) {
                return yield* new TreeGrownError();
              }
              yield* sql`
                SELECT count(*) AS locked FROM (
                  SELECT 1 FROM ${keyTable} WHERE queue = ${queue} ORDER BY id FOR UPDATE
                ) AS every
              `;
              yield* sql`DELETE FROM ${keyTable} WHERE queue = ${queue}`;
              yield* sql`DELETE FROM ${childTable} WHERE parent_queue = ${queue}`;
              yield* sql`DELETE FROM ${indexTable} WHERE queue = ${queue}`;
              yield* answerWhere(sql`queue = ${queue}`, { state: 'removed' });
              yield* sql`DELETE FROM ${workerTable} WHERE queue = ${queue}`;
              // Last, so that a job that is added meanwhile goes as well, or stays with all that is its own.
              const logged = yield* sql<{ readonly log_id: Int }>`
                WITH deleted AS (DELETE FROM ${jobTable} WHERE queue = ${queue} RETURNING log_id)
                SELECT log_id FROM deleted WHERE log_id IS NOT NULL
              `;
              yield* deleteLogs(logged);
            }),
          );
          // Each by itself: a claim or a settlement can hold some of these while it waits for a job, or the other way round.
          yield* sql.withTransaction(
            Effect.gen(function* () {
              yield* sql`DELETE FROM ${queueTable} WHERE name = ${queue}`;
              // Not what a job needs to be found by that another transaction has added meanwhile.
              for (const [table, name] of [
                [laneTable, sql.literal('name')],
                [laneChangeTable, sql.literal('lane')],
              ] as const) {
                yield* sql`
                  DELETE FROM ${table} AS l WHERE l.queue = ${queue} AND NOT EXISTS (
                    SELECT 1 FROM ${jobTable} WHERE queue = ${queue} AND state = ${LANED} AND lane = l.${name}
                  )
                `;
              }
            }),
          );
          yield* sql`DELETE FROM ${countTable} WHERE queue = ${queue}`;
          yield* sql`DELETE FROM ${eventTable} WHERE queue = ${queue}`;
        }).pipe(
          retryGrown,
          // A job that is added meanwhile is in no order. Everything here can be done again.
          (obliterating) => retryDeadlock(sql, obliterating),
        ),
        'obliterate the queue',
      ),
  };
  return { ...core, ...batchOperations(internals, core) };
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
    count: `${prefix}count`,
    worker: `${prefix}worker`,
    lane: `${prefix}lane`,
    laneChange: `${prefix}lane_change`,
    noteLane: `${prefix}note_lane`,
    indexes: {
      jobWaiting: `${prefix}job_waiting`,
      jobLaned: `${prefix}job_laned`,
      jobLanedOrder: `${prefix}job_laned_order`,
      jobLaneActive: `${prefix}job_lane_active`,
      laneTurn: `${prefix}lane_turn`,
      laneHeld: `${prefix}lane_held`,
      laneEnd: `${prefix}lane_end`,
      jobDelayed: `${prefix}job_delayed`,
      jobActive: `${prefix}job_active`,
      jobFinished: `${prefix}job_finished`,
      jobCancelled: `${prefix}job_cancelled`,
      jobCancelRequested: `${prefix}job_cancel_requested`,
      eventRead: `${prefix}event_read`,
      keyExpiry: `${prefix}deduplication_expiry`,
      jobWaitingChildren: `${prefix}job_waiting_children`,
      stateList: `${prefix}state_list`,
      scheduleDue: `${prefix}schedule_due`,
      scheduleList: `${prefix}schedule_list`,
      keyNext: `${prefix}deduplication_next`,
      waitJob: `${prefix}wait_job`,
      waitAnswered: `${prefix}wait_answered`,
      countOpen: `${prefix}count_open`,
      countMinute: `${prefix}count_minute`,
    },
  };
}

function parseCursor(after: string): Effect.Effect<EventCursor, QueueBackendError> {
  const match = /^(\d+)-(\d+)$/.exec(after);
  if (match?.[1] === undefined || match[2] === undefined) {
    return Effect.fail(new QueueBackendError({ message: `Postgres backend: invalid event id ${after}` }));
  }
  return Effect.succeed({ xid: match[1], id: match[2] });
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
