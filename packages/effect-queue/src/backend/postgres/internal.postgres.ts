import { Clock, Data, Deferred, Effect, Option } from 'effect';
import { SqlError } from 'effect/sql';
import type { SqlClient, Statement } from 'effect/sql';
import { AttemptOutcome, MAX_ATTEMPTS_KEPT } from '../../job/job-history.type.ts';
import { indexedValues } from '../../job/job-metadata.util.ts';
import type { JobTags } from '../../job/job-metadata.util.ts';
import type { ChildWait, JobMetadata, JobRecord, Retention, StoredJobOptions } from '../../job/job.type.ts';
import { JobState, QueueEventType } from '../../job/job.type.ts';
import { cancelledReason, childFailedReason, delayFrom, dueCode, REMOVED_REASON, whole } from '../backend.util.ts';
import type { FinishedState, RemoveResult } from '../contract/control.type.ts';
import type { JobEnd } from '../contract/results.type.ts';
import { isEnd } from '../counts.util.ts';
import { isStandInQueue } from '../link.util.ts';
import { QueueBackendError } from '../queue-backend.service.ts';
import type { AddResult, NewDeduplication, NewJob } from '../queue-backend.service.ts';
import { makeCounting } from './counts.postgres.ts';
import { makePlans } from './plan.util.ts';
import { makeStarts, MAX_KEYS } from './scan-start.util.ts';
import { quoteIdentifier } from './sql-text.util.ts';

export const MAX_EVENTS = 10_000;
/** Events are trimmed when an inserted event id is a multiple of this, so trimming stays approximate and cheap. */
export const TRIM_EVERY = 500;
/** Bounds the rows one transition touches, like the Redis scripts' `LIMIT 0 1000`. */
export const BATCH = 1_000;
/** The most finished jobs between two trims of a queue: less than `BATCH`, so that a trim in a transaction keeps up. */
const MAX_TRIM_INTERVAL = 500;
/** The same for trims on their own, which go on until all is gone. */
const MAX_LONE_TRIM_INTERVAL = 5_000;
/** The most milliseconds between two looks for jobs that are past an age. */
const MAX_AGE_INTERVAL_MS = 1_000;
/** Bounds how long a transaction of our own may wait for its next statement before Postgres ends its session. */
const MAX_IDLE_MS = 30_000;
const MIN_IDLE_MS = 1_000;

/** The store clock in epoch milliseconds. `clock_timestamp()`, unlike `now()`, is not frozen at transaction start. */
export const NOW_MS = 'floor(extract(epoch from clock_timestamp()) * 1000)::bigint';

/**
 * The state that a waiting job with a lane is stored with. So claims of a queue without lanes read an index that has none
 * of them, and a worker of an earlier release, which knows no lanes, passes over them.
 */
export const LANED = 'laned';

/** The states that a job is stored with while it is in a state, as SQL literals. */
export function storedStates(state: JobState): ReadonlyArray<string> {
  return state === JobState.WAITING ? [`'${state}'`, `'${LANED}'`] : [`'${state}'`];
}

/** A condition for each of them, with which Postgres can read the jobs in the order that lists have. */
export function inStoredState(state: JobState): ReadonlyArray<string> {
  // As the index has it that `jobLanedOrder` names.
  return storedStates(state).map((stored) => `state = ${stored}${stored === `'${LANED}'` ? ' AND sequence <> 0' : ''}`);
}

/** The state of a job from the one that it is stored with. */
export function stateOf(stored: string): JobState {
  return stored === LANED ? JobState.WAITING : (stored as JobState);
}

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
  'error',
  'progress',
  'trace_context',
  'deduplication_id',
  'metadata',
  'parent_queue',
  'parent_id',
  'waits',
];

/** Postgres returns `int8` as `bigint` and `int4` as `number`. */
export type Int = bigint | number | string;

export type JobRow = {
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
  readonly error: string | null;
  readonly progress: string | null;
  readonly trace_context: string | null;
  readonly deduplication_id: string | null;
  readonly metadata: string | null;
  readonly parent_queue: string | null;
  readonly parent_id: string | null;
  readonly waits: string | null;
};

/** What it takes to find a job's rows in the index: `terms` has a value for each field it is indexed by, as JSON. */
export type IndexedRow = {
  readonly id: string;
  readonly terms: string | null;
  readonly created_at: Int;
  readonly sequence: Int;
};

/** What it takes to find a job's record with its parent. */
export type LinkedRow = Pick<JobRow, 'id' | 'parent_queue' | 'parent_id'> & { readonly child_position: Int | null };

/** Whether anyone may wait for the end of a job. The waits themselves are in a table of their own. */
export type AwaitedRow = { readonly is_awaited: boolean | null };

/** What says how a job ended. */
export type EndRow = AwaitedRow & Pick<JobRow, 'id' | 'state' | 'result' | 'failed_reason' | 'error' | 'finished_at'>;

/** What it takes to fail a job. */
export type FailableRow = LinkedRow & AwaitedRow & Pick<JobRow, 'options' | 'deduplication_id'>;

/**
 * A job with children, whose row stays locked while its children's records change. `pending_children` counts those it
 * waits for, and `failed_children` those whose failure fails it.
 */
export type ParentRow = FailableRow &
  Pick<JobRow, 'state' | 'waits'> & {
    readonly pending_children: Int;
    readonly failed_children: Int;
    /** A `dueCode`. */
    readonly release_delay: Int;
  };

/** A job in a flow. `sequence` tells it from another job that got its id since. */
export type TreeJob = { readonly queue: string; readonly id: string; readonly sequence: Int };

/** A job that is locked. */
export type LockedJob = ParentRow & Pick<JobRow, 'finished_at'> & { readonly queue: string };

export type ChildRow = {
  readonly position: Int;
  readonly queue: string;
  readonly id: string;
  readonly on_failure: string;
  readonly state: string;
  readonly value: string | null;
  readonly error: string | null;
};

/** A parent whose record of a child was just changed, with the child's policy and what the record said before. */
export type ChangedParent = ParentRow &
  Pick<ChildRow, 'queue' | 'on_failure'> & { readonly child_state: ChildRow['state'] };

export type ChildOutcome = {
  readonly state: 'completed' | 'failed';
  readonly value: string;
  readonly error?: string | null;
};

/** A deduplication key. `job_id` is empty in a row that was only added to lock the key. */
export type KeyRow = {
  readonly id: string;
  readonly job_id: string;
  readonly mode: string;
  readonly expires_at: Int | null;
  /** The dispatch `keep-last` adds once the job finishes: a `NewRow` as JSON. */
  readonly next: string | null;
};

/** A job to insert, and whether someone waits for its end already. */
export type NewRow = NewJob & { readonly isAwaited?: boolean | undefined };

export type NewEvent = {
  readonly type: QueueEventType;
  readonly jobId?: string | undefined;
  readonly detail?: string | undefined;
};

export type Names = {
  readonly prefix: string;
  readonly sequence: string;
  readonly queue: string;
  readonly job: string;
  readonly event: string;
  readonly state: string;
  readonly key: string;
  readonly child: string;
  readonly index: string;
  readonly log: string;
  readonly schedule: string;
  readonly scheduleGroup: string;
  readonly wait: string;
  readonly mailbox: string;
  readonly count: string;
  readonly worker: string;
  readonly lane: string;
  readonly laneChange: string;
  /** The function that the triggers of the job table run. */
  readonly noteLane: string;
  readonly indexes: {
    readonly jobWaiting: string;
    readonly jobLaned: string;
    readonly jobLanedOrder: string;
    readonly jobLaneActive: string;
    readonly laneTurn: string;
    readonly laneHeld: string;
    readonly laneEnd: string;
    readonly jobDelayed: string;
    readonly jobActive: string;
    readonly jobFinished: string;
    readonly jobCancelled: string;
    readonly jobCancelRequested: string;
    readonly eventRead: string;
    readonly keyExpiry: string;
    readonly jobWaitingChildren: string;
    readonly stateList: string;
    readonly scheduleDue: string;
    readonly scheduleList: string;
    readonly keyNext: string;
    readonly waitJob: string;
    readonly waitAnswered: string;
    readonly countOpen: string;
    readonly countMinute: string;
  };
};

/** The finished jobs of a queue to delete: those that ended before a time, or all but the last `count`. */
type Trim = {
  readonly queue: string;
  readonly state: FinishedState;
  readonly before?: number;
  readonly count?: number;
  /** The `finish_sequence` of the job whose retention this is. Those that finished after it do not count. */
  readonly finish?: string | Statement.Fragment | undefined;
  /** The `finish_sequence` of the last one to delete, once that is known. */
  readonly until?: string;
};

/** Rolls back a transaction that found more jobs in a flow than it has locked. */
export class TreeGrownError extends Data.TaggedError('TreeGrownError') {}

/** Runs a transaction again until the flow it is about stays as it was. A handler adds children a few times at most. */
export function retryGrown<A, E, R>(
  transaction: Effect.Effect<A, E | TreeGrownError, R>,
): Effect.Effect<A, Exclude<E, TreeGrownError>, R> {
  return Effect.retry(transaction, { while: (error) => error instanceof TreeGrownError }) as Effect.Effect<
    A,
    Exclude<E, TreeGrownError>,
    R
  >;
}

/**
 * Runs again what Postgres has rolled back to end a deadlock. For what adds jobs: dispatches that share ids come to them in
 * the order of their keys, their queues or their ids, which cannot be one. In a transaction of the caller's all of that is to
 * be done again, so there it fails.
 */
export function retryDeadlock<A, E, R>(
  sql: SqlClient.SqlClient,
  operation: Effect.Effect<A, E | SqlError.SqlError, R>,
): Effect.Effect<A, E | SqlError.SqlError, R> {
  return Effect.flatMap(Effect.serviceOption(sql.transactionService), (transaction) =>
    Option.isSome(transaction)
      ? operation
      : Effect.retry(operation, {
          times: 5,
          while: (error) => SqlError.isSqlError(error) && error.reason._tag === 'DeadlockError',
        }),
  );
}

/**
 * Whether a job that is looked up by its id is active. Written like this, Postgres cannot use the index of active jobs for
 * it, which it takes for the smaller one. While a transaction stays open, that one fills up with jobs that were active.
 */
export function isActive(state: string): string {
  return `COALESCE(${state}, '') = 'active'`;
}

export type PostgresInternals = ReturnType<typeof makePostgresInternals>;

/** What the backend and its slices build their transitions from: the tables, the clock and the steps they share. */
export function makePostgresInternals(sql: SqlClient.SqlClient, names: Names) {
  const plans = makePlans();
  const jobTable = plans.fresh(sql, names.job);
  const queueTable = sql(names.queue);
  const eventTable = sql(names.event);
  const stateTable = sql(names.state);
  const keyTable = sql(names.key);
  const childTable = sql(names.child);
  const indexTable = sql(names.index);
  const logTable = sql(names.log);
  const scheduleTable = sql(names.schedule);
  const scheduleGroupTable = sql(names.scheduleGroup);
  const waitTable = sql(names.wait);
  const countTable = sql(names.count);
  const workerTable = sql(names.worker);
  const laneTable = sql(names.lane);
  const laneChangeTable = sql(names.laneChange);
  const counting = makeCounting(sql, { countTable, queueTable });
  const sequence = quoteIdentifier(names.sequence);
  const now = sql.literal(NOW_MS);
  const columns = (alias: string) => sql.literal(JOB_COLUMNS.map((column) => `${alias}.${column}`).join(', '));

  /** The state for a job that is put in line. */
  const inLine = sql.literal(`CASE WHEN lane IS NULL THEN 'waiting' ELSE '${LANED}' END`);

  /** How many more jobs this process finishes before it trims again, by queue, state and limit. */
  const finishesUntilTrim = new Map<string, number>();
  /** When this process looks again for jobs that are past an age, by queue, state and age. */
  const ageTrimmedAgainAt = new Map<string, number>();
  const trimStarts = makeStarts<string>();
  const eventStarts = makeStarts<{ readonly xid: string; readonly id: string }>();

  const readNow = Effect.map(sql<{ readonly now: Int }>`SELECT ${now} AS now`, ([row]) => Number(row?.now ?? 0));

  /**
   * `readNow` as the first statement of a transaction. It also locks the table of jobs, against `schemaScript` only, which locks
   * that one first. A transaction that came to it from another table would wait for the script while that waits for it.
   */
  const begin = Effect.flatMap(limitIdle(sql), (idleLimit) =>
    Effect.map(
      sql<{ readonly now: Int }>`
        SELECT ${now} AS now, ${idleLimit} AS idle_limit, (SELECT true FROM ${jobTable} LIMIT 0) AS nothing
      `,
      ([row]) => Number(row?.now ?? 0),
    ),
  );

  function held(token: string, at: number | Statement.Fragment): Statement.Fragment {
    return sql`${sql.literal(isActive('state'))} AND lock_token = ${token} AND lock_expires_at > ${at}`;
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
    const isCounted = events.some(({ type }) => isEnd(type));
    return sql<{ readonly id: Int; readonly counts_keep_ms?: Int | null }>`
      INSERT INTO ${eventTable} (queue, type, job_id, detail, at)
      SELECT ${queue}, e.type, e.job_id, e.detail, ${at}
      FROM json_to_recordset(${input}::json) AS e(ord integer, type text, job_id text, detail text)
      ORDER BY e.ord
      RETURNING id${isCounted ? sql`, ${counting.keepMs(queue)} AS counts_keep_ms` : sql``}
    `.pipe(
      Effect.flatMap((rows) =>
        Effect.andThen(counting.countEvents(queue, at, events, rows[0]), trimEventsAfter(queue, rows)),
      ),
    );
  }

  /** What to set on a job that waits or is delayed to make it due after `delay`, which may be none. */
  function placeDue(at: number, delay: number): Statement.Fragment {
    return delay > 0
      ? sql`state = 'delayed', process_at = ${at + delay}`
      : // One that never had a delay is due since it was dispatched.
        sql`state = ${inLine}, process_at = CASE WHEN process_at IS NOT NULL THEN ${at}::bigint END`;
  }

  /** Trims a queue's events if one of those just recorded is due to. */
  function trimEventsAfter(
    queue: string,
    recorded: ReadonlyArray<{ readonly id: Int }>,
  ): Effect.Effect<void, SqlError.SqlError> {
    return recorded.some((event) => Number(event.id) % TRIM_EVERY === 0)
      ? Effect.asVoid(trimEvents(queue, MAX_EVENTS))
      : Effect.void;
  }

  /**
   * Deletes a queue's events but the last `count`, and returns how many. Leaves out events that another transaction is
   * trimming: it may trim the events of a second queue, as a flow does. Where it starts is as in `trimFinished`.
   */
  function trimEvents(queue: string, count: number): Effect.Effect<number, SqlError.SqlError> {
    return Effect.gen(function* () {
      const start = eventStarts.next(queue, yield* Clock.currentTimeMillis);
      const [trimmed] = yield* sql<{
        readonly count: Int;
        readonly xid: string | null;
        readonly id: Int | null;
        readonly took: number;
      }>`
        WITH clock AS MATERIALIZED (SELECT clock_timestamp() AS began),
        last AS MATERIALIZED (
          SELECT e.xid, e.id FROM clock, ${eventTable} AS e WHERE e.queue = ${queue}
          ORDER BY e.xid DESC, e.id DESC OFFSET ${count} LIMIT 1
        ),
        gone AS (
          DELETE FROM ${eventTable} WHERE ctid = ANY(ARRAY(
            SELECT ctid FROM ${eventTable}
            WHERE queue = ${queue} AND (xid, id) >= (${start?.xid ?? '0'}::xid8, ${start?.id ?? '0'}::bigint)
            AND (xid, id) <= (SELECT xid, id FROM last)
            FOR UPDATE SKIP LOCKED
          ))
          RETURNING 1
        )
        SELECT (SELECT count(*) FROM gone) AS count, last.xid::text AS xid, last.id,
          (extract(epoch from clock_timestamp() - clock.began) * 1000)::float8 AS took
        FROM clock LEFT JOIN last ON true
      `;
      const isFound = trimmed !== undefined && trimmed.xid !== null && trimmed.id !== null;
      eventStarts.note(queue, {
        at: yield* Clock.currentTimeMillis,
        tookMs: trimmed?.took ?? 0,
        next: isFound ? { xid: String(trimmed.xid), id: String(trimmed.id) } : undefined,
      });
      return Number(trimmed?.count ?? 0);
    });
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

  /** When the first schedule of a queue is due, or null. */
  const scheduleDue = (queue: string) => sql`(
    SELECT due_at FROM ${scheduleTable} WHERE queue = ${queue} AND due_at IS NOT NULL ORDER BY due_at LIMIT 1
  )`;

  const hasReadyOrDelayed = (queue: string) =>
    sql`(
      EXISTS (SELECT 1 FROM ${jobTable} WHERE queue = ${queue} AND state IN ('waiting', 'delayed'))
      OR ${hasLaneWork(queue, sql`${Number.MAX_SAFE_INTEGER}::bigint`)}
    )`;

  /** Whether a claim at a time may find a job in a lane, which it does not if all lanes are held back until then. */
  function hasLaneWork(queue: string, at: number | Statement.Fragment): Statement.Fragment {
    return sql`(
      EXISTS (SELECT 1 FROM ${laneTable} WHERE queue = ${queue} AND turn IS NOT NULL)
      OR EXISTS (SELECT 1 FROM ${laneTable} WHERE queue = ${queue} AND held_until <= ${at})
      OR EXISTS (SELECT 1 FROM ${laneChangeTable} WHERE queue = ${queue})
    )`;
  }

  /**
   * Lets the claims of these queues serve lanes from now on. In the transaction that adds jobs with a lane, before it locks
   * any job or key.
   */
  function useLanes(queues: ReadonlyArray<string>): Statement.Statement<unknown> {
    const input = JSON.stringify(
      [...new Set(queues)].sort().map((queue) => ({ queue, channel: channelOf(names.prefix, queue) })),
    );
    return sql`
      INSERT INTO ${queueTable} (name, lane_channel)
      SELECT i.queue, i.channel FROM json_to_recordset(${input}::json) AS i(queue text, channel text)
      WHERE NOT EXISTS (SELECT 1 FROM ${queueTable} AS q WHERE q.name = i.queue AND q.lane_channel IS NOT NULL)
      ORDER BY i.queue
      ON CONFLICT (name) DO UPDATE SET lane_channel = EXCLUDED.lane_channel
    `;
  }

  /**
   * Whether a job that is no longer active leaves room for work that waited for it: the queue has a `concurrency`, and a
   * job to claim. A condition on the queue's row `q`.
   */
  function hasFreedWork(queue: string, at: number | Statement.Fragment): Statement.Fragment {
    return sql`q.concurrency IS NOT NULL AND (
      (
        SELECT 1 FROM ${jobTable} WHERE queue = ${queue} AND state = 'waiting' ORDER BY priority, sequence LIMIT 1
      ) IS NOT NULL
      OR (SELECT min(process_at) FROM ${jobTable} WHERE queue = ${queue} AND state = 'delayed') <= ${at}
      OR (q.lane_channel IS NOT NULL AND ${hasLaneWork(queue, at)})
    )`;
  }

  /**
   * Wakes the workers once a job is no longer active, if the queue's `concurrency` may have held them back. Whatever takes
   * a job out of `active` has to do this, because nothing else wakes a worker for it.
   */
  function wakeFreed(queue: string, at: number): Effect.Effect<void, SqlError.SqlError> {
    return wake(
      queue,
      sql`EXISTS (SELECT 1 FROM ${queueTable} AS q WHERE q.name = ${queue} AND ${hasFreedWork(queue, at)})`,
    );
  }

  /** Stops all claims for a time, unless they are stopped for longer. It locks the queue's row. */
  function stopClaims(queue: string, durationMs: number, at: number): Effect.Effect<void, SqlError.SqlError> {
    return Effect.asVoid(sql`
      INSERT INTO ${queueTable} AS q (name, stopped_until) VALUES (${queue}, ${at + whole(durationMs)})
      ON CONFLICT (name) DO UPDATE SET stopped_until = GREATEST(q.stopped_until, EXCLUDED.stopped_until)
    `);
  }

  function applyRetention(
    queue: string,
    state: FinishedState,
    id: string,
    retention: Retention,
    at: number,
  ): Effect.Effect<void, SqlError.SqlError> {
    if (retention === true) {
      return deleteJobs(queue, sql`queue = ${queue} AND id = ${id}`);
    }
    // Counted from this job. Its parent may have ended after it, in the same step.
    const finish = sql`(SELECT finish_sequence FROM ${jobTable} WHERE queue = ${queue} AND id = ${id})`;
    return Effect.forEach(dueTrims(queue, state, retention, { at, finish }), trimFinished, { discard: true });
  }

  /**
   * What a finish has to trim, if it is its turn. Finding what is past a count reads every job within it, so with a large
   * count only the first finish does, and then one in every tenth of it. An age is only looked at now and then as well.
   */
  function dueTrims(
    queue: string,
    state: FinishedState,
    retention: Retention,
    asOf: {
      readonly at: number;
      readonly finish?: string | Statement.Fragment | undefined;
      readonly isAlone?: boolean;
    },
  ): ReadonlyArray<Trim> {
    if (typeof retention === 'boolean') {
      return [];
    }
    const { age } = retention;
    const count = retention.count === undefined ? undefined : Math.max(0, Math.floor(retention.count));
    const maxInterval = asOf.isAlone === true ? MAX_LONE_TRIM_INTERVAL : MAX_TRIM_INTERVAL;
    return [
      ...(age === undefined || !isAgeDue(queue, state, whole(age), asOf.at)
        ? []
        : [{ queue, state, before: asOf.at - whole(age) }]),
      ...(count === undefined || !isTrimDue(queue, state, count, maxInterval)
        ? []
        : [{ queue, state, count, finish: asOf.finish }]),
    ];
  }

  function isAgeDue(queue: string, state: JobState, age: number, at: number): boolean {
    const key = pairKey(queue, `${state}/${age}`);
    if (at < (ageTrimmedAgainAt.get(key) ?? 0)) {
      return false;
    }
    if (ageTrimmedAgainAt.size >= MAX_KEYS) {
      ageTrimmedAgainAt.clear();
    }
    ageTrimmedAgainAt.set(key, at + Math.min(MAX_AGE_INTERVAL_MS, age / 10));
    return true;
  }

  function isTrimDue(queue: string, state: JobState, count: number, max: number): boolean {
    const every = Math.min(max, Math.floor(count / 10));
    if (every <= 1) {
      return true;
    }
    const key = pairKey(queue, `${state}/${count}`);
    const left = finishesUntilTrim.get(key) ?? 0;
    finishesUntilTrim.set(key, left === 0 ? every - 1 : left - 1);
    return left === 0;
  }

  /**
   * Deletes the oldest finished jobs that are past a limit, with all that belongs to them, and leaves out any that another
   * transaction has locked. The state is a literal, so that a plan made for any parameters can use the partial index.
   *
   * A transaction that stays open keeps the entries of deleted jobs in that index, and a trim reads them all again to get to
   * the oldest one left. Once that is slow, it starts where the last one ended, and only now and then from the beginning.
   */
  function trimFinished(trim: Trim): Effect.Effect<void, SqlError.SqlError> {
    const { before, count, finish, queue, state, until } = trim;
    return Effect.gen(function* () {
      const isState = sql.literal(`state = '${state}'`);
      const last =
        until !== undefined
          ? sql`${until}::bigint`
          : before === undefined
            ? sql`(
              SELECT finish_sequence FROM ${jobTable} WHERE queue = ${queue} AND ${isState}
              ${finish === undefined ? sql`` : sql`AND finish_sequence <= ${finish}::bigint`}
              ORDER BY finish_sequence DESC OFFSET ${count ?? 0} LIMIT 1
            )`
            : // Up to the oldest one to keep, so that this reads only what it deletes.
              sql`(
              SELECT finish_sequence - 1 FROM ${jobTable} WHERE queue = ${queue} AND ${isState}
              AND finish_sequence > (SELECT value FROM start) AND finished_at >= ${before}
              ORDER BY finish_sequence LIMIT 1
            )`;
      const key = pairKey(queue, `${state}/${before === undefined ? 'count' : 'age'}`);
      const start = trimStarts.next(key, yield* Clock.currentTimeMillis);
      const isAlone = Option.isNone(yield* Effect.serviceOption(sql.transactionService));
      const [trimmed] = yield* sql<{
        readonly last: Int | null;
        readonly count: Int;
        readonly until: Int | null;
        readonly took: number;
      }>`
        WITH clock AS MATERIALIZED (
          -- Losing this in a crash of the server only means to trim again, so it does not wait for the disk.
          SELECT clock_timestamp() AS began ${isAlone ? sql`, set_config('synchronous_commit', 'off', true)` : sql``}
        ),
        start AS MATERIALIZED (SELECT ${start ?? '-1'}::bigint AS value FROM clock),
        last AS MATERIALIZED (SELECT ${last} AS value FROM start),
        gone AS (
          DELETE FROM ${jobTable} WHERE ctid = ANY(ARRAY(
            SELECT ctid FROM ${jobTable}
            WHERE queue = ${queue} AND ${isState} AND finish_sequence > (SELECT value FROM start) AND finish_sequence <= (SELECT value FROM last)
            ORDER BY finish_sequence LIMIT ${BATCH} FOR UPDATE SKIP LOCKED
          ))
          RETURNING id, child_count, log_id, terms, created_at, sequence, finish_sequence
        ),
        children AS (
          DELETE FROM ${childTable} WHERE parent_queue = ${queue}
          AND parent_id = ANY(ARRAY(SELECT id FROM gone WHERE child_count > 0))
        ),
        logs AS (DELETE FROM ${logTable} WHERE log_id = ANY(ARRAY(SELECT log_id FROM gone WHERE log_id IS NOT NULL))),
        terms AS (
          DELETE FROM ${indexTable} WHERE ctid = ANY(ARRAY(
            SELECT found.place FROM gone CROSS JOIN LATERAL json_each_text(gone.terms::json) AS term
            CROSS JOIN LATERAL (
              SELECT t.ctid AS place FROM ${indexTable} AS t
              WHERE t.queue = ${queue} AND t.field = term.key AND t.value = term.value AND t.created_at = gone.created_at
              AND t.sequence = gone.sequence OFFSET 0
            ) AS found
            WHERE gone.terms IS NOT NULL
          ))
        )
        SELECT max(finish_sequence) AS last, count(*) AS count, (SELECT value FROM last) AS until, (
          SELECT extract(epoch from clock_timestamp() - began) * 1000 FROM clock
        )::float8 AS took FROM gone
      `;
      trimStarts.note(key, {
        at: yield* Clock.currentTimeMillis,
        tookMs: trimmed?.took ?? 0,
        next: trimmed?.last == null ? undefined : String(trimmed.last),
      });
      if (trimmed?.until != null && Number(trimmed.count) === BATCH) {
        if (isAlone) {
          yield* trimFinished({ ...trim, until: String(trimmed.until) });
        } else {
          // There is more, which is for the next one to finish.
          ageTrimmedAgainAt.clear();
        }
      }
    });
  }

  /** Deletes jobs of a queue, with what they recorded of their children, and their logs. */
  function deleteJobs(queue: string, condition: Statement.Fragment): Effect.Effect<void, SqlError.SqlError> {
    return Effect.gen(function* () {
      const rows = yield* sql<IndexedRow & { readonly child_count: Int; readonly log_id: Int | null }>`
        DELETE FROM ${jobTable} WHERE ${condition} RETURNING id, child_count, log_id, terms, created_at, sequence
      `;
      yield* unindexJobs(queue, rows);
      const parents = rows.filter((row) => Number(row.child_count) > 0).map((row) => row.id);
      if (parents.length > 0) {
        yield* sql`
          DELETE FROM ${childTable} WHERE parent_queue = ${queue}
          AND parent_id IN (SELECT json_array_elements_text(${JSON.stringify(parents)}::json))
        `;
      }
      yield* deleteLogs(rows);
    });
  }

  /**
   * Deletes the logs of jobs that were deleted just before. In a statement of its own: one that waited for a job would
   * not see the lines that were written meanwhile.
   */
  function deleteLogs(jobs: ReadonlyArray<{ readonly log_id: Int | null }>): Effect.Effect<unknown, SqlError.SqlError> {
    const logs = jobs.flatMap((job) => job.log_id ?? []).map(String);
    return logs.length === 0
      ? Effect.void
      : sql`
          DELETE FROM ${logTable}
          WHERE log_id = ANY(ARRAY(SELECT value::bigint FROM json_array_elements_text(${JSON.stringify(logs)}::json)))
        `;
  }

  /**
   * What the column `attempts` becomes in the update that ends a run: with an entry for that run, as `history.util.ts`
   * describes it, unless the job wants none recorded. A run that was released takes the place of one before it that was.
   */
  function withAttempt(outcome: AttemptOutcome, at: number | Statement.Fragment, note = ''): Statement.Fragment {
    const isReleased = outcome === AttemptOutcome.RELEASED;
    const isRepeated = sql`attempts[cardinality(attempts)] ~ '^[0-9]+;released;'`;
    const count = isReleased
      ? sql`CASE WHEN ${isRepeated} THEN split_part(attempts[cardinality(attempts)], ';', 5)::integer + 1 ELSE 1 END`
      : sql`1`;
    const earlier = isReleased
      ? sql`CASE WHEN ${isRepeated} THEN attempts[:cardinality(attempts) - 1] ELSE COALESCE(attempts, '{}') END`
      : sql`COALESCE(attempts, '{}')`;
    const others = MAX_ATTEMPTS_KEPT - 1;
    // The options are stored as JSON, and none of them is a text that a user chose.
    return sql`CASE WHEN options LIKE '%"recordAttempts":"none"%' THEN attempts ELSE (
      (${earlier})[GREATEST(1, cardinality(${earlier}) - ${sql.literal(String(others - 1))}):]
      || concat_ws(';', attempts_started, ${outcome}::text, COALESCE(processed_at, 0), ${at}::bigint, ${count}, ${note}::text)
    ) END`;
  }

  /** Adds the rows of jobs that were just added or replaced to the index. The jobs are locked. */
  function indexJobs(queue: string, jobs: ReadonlyArray<IndexedRow>): Effect.Effect<void, SqlError.SqlError> {
    const input = indexInput(jobs);
    return input === undefined
      ? Effect.void
      : Effect.asVoid(sql`
          INSERT INTO ${indexTable} (queue, field, value, created_at, sequence, id)
          SELECT ${queue}, i.field, i.value, i.created_at, i.sequence, i.id FROM ${input}
        `);
  }

  /** Drops the rows of jobs that were just deleted, or that are to be replaced, from the index. The jobs are locked. */
  function unindexJobs(queue: string, jobs: ReadonlyArray<IndexedRow>): Effect.Effect<void, SqlError.SqlError> {
    const input = indexInput(jobs);
    return input === undefined
      ? Effect.void
      : Effect.asVoid(sql`
          DELETE FROM ${indexTable} WHERE ctid = ANY(ARRAY(
            SELECT found.row FROM ${input}
            CROSS JOIN LATERAL (
              SELECT t.ctid AS row FROM ${indexTable} AS t
              WHERE t.queue = ${queue} AND t.field = i.field AND t.value = i.value AND t.created_at = i.created_at
              AND t.sequence = i.sequence
              OFFSET 0
            ) AS found
          ))
        `);
  }

  /** The rows that jobs have in the index, as the table expression `i`. Undefined if there are none. */
  function indexInput(jobs: ReadonlyArray<IndexedRow>): Statement.Fragment | undefined {
    const rows = jobs.flatMap(({ created_at: createdAt, id, sequence: place, terms }) =>
      terms === null
        ? []
        : Object.entries(JSON.parse(terms) as JobMetadata).map(([field, value]) => ({
            field,
            value,
            created_at: Number(createdAt),
            sequence: String(place),
            id,
          })),
    );
    return rows.length === 0
      ? undefined
      : sql`json_to_recordset(${JSON.stringify(rows)}::json)
          AS i(field text, value text, created_at bigint, sequence bigint, id text)`;
  }

  /** The record that a job's parent has of it, if there is one. Undefined if the job has no parent. */
  function recordOf(queue: string, job: LinkedRow): Statement.Fragment | undefined {
    return job.parent_queue === null || job.parent_id === null
      ? undefined
      : sql`
          parent_queue = ${job.parent_queue} AND parent_id = ${job.parent_id} AND position = ${Number(job.child_position)}
          AND queue = ${queue} AND id = ${job.id}
        `;
  }

  /**
   * Changes how many children a job's parent, `p`, waits for, and what it recorded of the job, which is locked. `r` is that
   * record before `changes`. Undefined if the job has no parent, or the parent has no record of it for which `condition`
   * holds. Then nothing is locked either: the parent's id may belong to another job by now,
   * which was dispatched after this one and is locked before it by others.
   *
   * A flow's rows are always locked from child to parent. Every job has one parent, so transactions that each start from
   * one job cannot wait for each other in a circle.
   *
   * It is one statement, because the siblings that end meanwhile wait from here on until the transaction ends. The record
   * can be read before the parent is locked, as nobody changes it without the lock of the job.
   */
  function changeRecord(
    queue: string,
    job: LinkedRow,
    {
      changes,
      condition,
      failed,
      pending,
    }: {
      readonly condition: Statement.Fragment;
      readonly pending: Statement.Fragment;
      readonly failed: Statement.Fragment;
      readonly changes: (isRecord: Statement.Fragment) => ReadonlyArray<Statement.Fragment>;
    },
  ): Effect.Effect<ChangedParent | undefined, SqlError.SqlError> {
    const isRecord = recordOf(queue, job);
    if (isRecord === undefined) {
      return Effect.undefined;
    }
    const steps = changes(sql`${isRecord} AND EXISTS (SELECT 1 FROM parent)`);
    return Effect.map(
      sql<ChangedParent>`
            WITH parent AS (
              UPDATE ${jobTable} AS p
              SET pending_children = p.pending_children + ${pending}, failed_children = p.failed_children + ${failed}
              FROM (SELECT on_failure, state FROM ${childTable} WHERE ${isRecord}) AS r
              WHERE p.queue = ${job.parent_queue} AND p.id = ${job.parent_id} AND ${condition}
              RETURNING p.queue, p.id, p.state, p.options, p.deduplication_id, p.parent_queue, p.parent_id, p.child_position,
                p.is_awaited, p.pending_children, p.failed_children, p.release_delay, p.waits, r.on_failure,
                r.state AS child_state
            ),
            ${sql.join(', ', false)(steps.map((step, i) => sql`${sql.literal(`step_${i}`)} AS (${step})`))}
            SELECT * FROM parent
          `,
      ([parent]) => parent,
    );
  }

  /** Records how a child ended with its parent, and fails the parent or puts it in line if that decides it. */
  function settleParent(
    queue: string,
    job: LinkedRow,
    outcome: ChildOutcome,
    at: number,
  ): Effect.Effect<void, SqlError.SqlError> {
    return Effect.gen(function* () {
      const isFailed = outcome.state === 'failed';
      const parent = yield* changeRecord(queue, job, {
        condition: sql`r.state = 'pending'`,
        pending: sql`-1`,
        failed: isFailed ? sql`CASE WHEN r.on_failure = 'fail' THEN 1 ELSE 0 END` : sql`0`,
        changes: (isRecord) => {
          const update = sql`
            UPDATE ${childTable} SET state = ${outcome.state}, value = ${outcome.value}, error = ${outcome.error ?? null}
            WHERE ${isRecord}
          `;
          return isFailed
            ? [
                sql`${update} AND on_failure <> 'remove'`,
                sql`DELETE FROM ${childTable} WHERE ${isRecord} AND on_failure = 'remove'`,
              ]
            : [update];
        },
      });
      if (parent === undefined) {
        return;
      }
      const policy = isFailed ? parent.on_failure : undefined;
      if (policy === 'remove') {
        yield* dropLink(queue, job.id);
      }
      if (parent.state !== JobState.WAITING_CHILDREN) {
        return;
      }
      if (policy === 'fail') {
        yield* failByChild(parent, { queue, id: job.id, value: outcome.value }, at);
      } else if (Number(parent.pending_children) === 0 || policy === 'continue') {
        yield* stopWaiting(parent, at);
      }
    });
  }

  /** Makes a job that is locked one without a parent. */
  function dropLink(queue: string, id: string): Effect.Effect<void, SqlError.SqlError> {
    return Effect.asVoid(sql`
      UPDATE ${jobTable} SET parent_queue = NULL, parent_id = NULL, child_position = NULL
      WHERE queue = ${queue} AND id = ${id}
    `);
  }

  /** Fails a job that is locked, because of one of its children. */
  function failByChild(
    job: FailableRow & { readonly queue: string },
    child: Pick<ChildRow, 'queue' | 'id' | 'value'>,
    at: number,
  ): Effect.Effect<void, SqlError.SqlError> {
    const reason = childFailedReason(child.queue, child.id, child.value ?? '');
    return Effect.gen(function* () {
      yield* sql`
        UPDATE ${jobTable} SET state = 'failed', failed_reason = ${reason}, finished_at = ${at}, lock_token = NULL,
          lock_expires_at = NULL, finish_sequence = nextval(${sequence}::regclass)
        WHERE queue = ${job.queue} AND id = ${job.id}
      `;
      yield* emit(job.queue, at, [{ type: QueueEventType.FAILED, jobId: job.id, detail: reason }]);
      yield* settleEnded(job.queue, job, JobState.FAILED, reason, at);
    });
  }

  /** Puts a job that is locked in line, now that it has no child to wait for. */
  function stopWaiting(
    { id, queue, release_delay: due }: Pick<ParentRow, 'id' | 'release_delay'> & { readonly queue: string },
    at: number,
  ): Effect.Effect<void, SqlError.SqlError> {
    const delay = delayFrom(Number(due), at);
    return Effect.gen(function* () {
      // Set without a delay as well: it is due from now, not from when it was dispatched.
      yield* sql`
        UPDATE ${jobTable} SET state = ${delay > 0 ? sql`'delayed'` : inLine}, process_at = ${at + delay}, lock_token = NULL,
          lock_expires_at = NULL
        WHERE queue = ${queue} AND id = ${id}
      `;
      yield* emit(queue, at, [
        delay > 0
          ? { type: QueueEventType.DELAYED, jobId: id, detail: String(delay) }
          : { type: QueueEventType.ADDED, jobId: id },
      ]);
      yield* wake(queue);
    });
  }

  /**
   * The last two steps for a job that ended: its parent and its retention. Retention that deletes other jobs comes last,
   * because it locks them in no order. It waits for none, and nothing may be waited for once it has them. The job itself
   * goes first, so that the parent, which its siblings wait for, is locked for as short a time as can be.
   */
  function settleParentAndTrim(
    queue: string,
    job: LinkedRow,
    outcome: ChildOutcome,
    { retention, state }: { readonly state: FinishedState; readonly retention: Retention },
    at: number,
  ): Effect.Effect<void, SqlError.SqlError> {
    const trim = applyRetention(queue, state, job.id, retention, at);
    const settle = settleParent(queue, job, outcome, at);
    return retention === true ? Effect.andThen(trim, settle) : Effect.andThen(settle, trim);
  }

  /**
   * What follows once a job has failed for good or was cancelled: its key, its parent and its retention.
   */
  function settleEnded(
    queue: string,
    job: FailableRow,
    state: JobState.FAILED | JobState.CANCELLED,
    reason: string | undefined,
    at: number,
  ): Effect.Effect<void, SqlError.SqlError> {
    const { removeOnCancel, removeOnFail } = JSON.parse(job.options) as StoredJobOptions;
    const isFailed = state === JobState.FAILED;
    const retention = isFailed ? removeOnFail : (removeOnCancel ?? removeOnFail);
    const value = isFailed ? (reason ?? '') : cancelledReason(reason);
    const answered = answer(
      queue,
      [job],
      isFailed ? { state: 'failed', reason: reason ?? '', error: undefined } : { state: 'cancelled', reason },
    );
    return settleKey(queue, job, at).pipe(
      Effect.andThen(answered),
      Effect.andThen(settleParentAndTrim(queue, job, { state: 'failed', value }, { state, retention }, at)),
    );
  }

  /**
   * Tells whoever waits for these jobs how they ended. In a statement after the one that locked the jobs, and in its
   * transaction: so it sees every wait, because registering one locks the job too.
   */
  function answer(
    queue: string,
    jobs: ReadonlyArray<Pick<JobRow, 'id'> & AwaitedRow>,
    end: JobEnd,
  ): Effect.Effect<void, SqlError.SqlError> {
    const awaited = jobs.filter((job) => job.is_awaited === true);
    if (awaited.length === 0) {
      return Effect.void;
    }
    const ids = JSON.stringify(awaited.map((job) => job.id));
    return answerWhere(
      sql`queue = ${queue} AND job_id = ANY(ARRAY(SELECT json_array_elements_text(${ids}::json)))`,
      end,
    );
  }

  function answerWhere(condition: Statement.Fragment, end: JobEnd): Effect.Effect<void, SqlError.SqlError> {
    const value = end.state === 'completed' ? end.result : 'reason' in end ? end.reason : undefined;
    const error = end.state === 'failed' ? end.error : undefined;
    return Effect.asVoid(sql`
      WITH answered AS (
        UPDATE ${waitTable} SET state = ${end.state}, value = ${value ?? null}, error = ${error ?? null}
        WHERE ${condition} AND state IS NULL
        RETURNING mailbox
      )
      SELECT count(*) AS notified FROM (
        SELECT pg_notify(${mailboxChannel(names.prefix, '')} || mailbox, '')
        FROM (SELECT DISTINCT mailbox FROM answered) AS mailboxes
      ) AS sent
    `);
  }

  /**
   * Cancels a job that has a request for it and matches `condition`. Returns whether there was one. The note is about the
   * run that this ends, if the job is active.
   */
  function cancelIfAsked(
    queue: string,
    id: string,
    condition: Statement.Fragment,
    at: number,
    { isStalled = false, note }: { readonly isStalled?: boolean; readonly note?: string } = {},
  ): Effect.Effect<boolean, SqlError.SqlError> {
    return Effect.gen(function* () {
      const [job] = yield* sql<FailableRow & Pick<JobRow, 'failed_reason'>>`
        UPDATE ${jobTable}
        SET state = 'cancelled', failed_reason = NULLIF(cancel_reason, ''), cancel_reason = NULL, lock_token = NULL,
          lock_expires_at = NULL, stalled_count = stalled_count + ${isStalled ? 1 : 0}, finished_at = ${at},
          finish_sequence = nextval(${sequence}::regclass),
          attempts = CASE WHEN state = 'active' THEN ${withAttempt(AttemptOutcome.CANCELLED, at, note)} ELSE attempts END
        WHERE queue = ${queue} AND id = ${id} AND cancel_reason IS NOT NULL AND ${condition}
        RETURNING id, options, deduplication_id, parent_queue, parent_id, child_position, is_awaited, failed_reason
      `;
      if (job === undefined) {
        return false;
      }
      const reason = job.failed_reason ?? undefined;
      yield* emit(queue, at, [
        ...(isStalled ? [{ type: QueueEventType.STALLED, jobId: id }] : []),
        { type: QueueEventType.CANCELLED, jobId: id, detail: reason },
      ]);
      yield* settleEnded(queue, job, JobState.CANCELLED, reason, at);
      return true;
    });
  }

  /**
   * A job and the ones below it in its flow, from the top. Nothing is locked yet. The subqueries keep Postgres from
   * reading the whole table for a few jobs, which it does for a join when it has no statistics of a new queue.
   */
  function treeOf(queue: string, id: string): Effect.Effect<ReadonlyArray<TreeJob>, SqlError.SqlError> {
    return sql<TreeJob>`
      WITH RECURSIVE tree AS (
        SELECT queue, id, sequence FROM ${jobTable} WHERE queue = ${queue} AND id = ${id}
        UNION ALL
        SELECT child.* FROM tree
        CROSS JOIN LATERAL (
          SELECT queue, id FROM ${childTable} WHERE parent_queue = tree.queue AND parent_id = tree.id OFFSET 0
        ) AS record
        CROSS JOIN LATERAL (
          SELECT queue, id, sequence FROM ${jobTable}
          WHERE queue = record.queue AND id = record.id
          -- The child may be gone, and its id in use again.
          AND parent_queue = tree.queue AND parent_id = tree.id OFFSET 0
        ) AS child
      )
      SELECT queue, id, sequence FROM tree ORDER BY abs(sequence)
    `;
  }

  /** Locks a job. Undefined if it is gone, or its id now belongs to another job than the one with `sequence`. */
  function lockJob({
    id,
    queue,
    sequence: known,
  }: Pick<TreeJob, 'queue' | 'id'> & Partial<TreeJob>): Effect.Effect<LockedJob | undefined, SqlError.SqlError> {
    return Effect.map(
      sql<LockedJob>`
        SELECT queue, id, state, options, deduplication_id, parent_queue, parent_id, child_position, is_awaited,
          pending_children, failed_children, release_delay, waits, finished_at
        FROM ${jobTable}
        WHERE queue = ${queue} AND id = ${id} ${known === undefined ? sql`` : sql`AND sequence = ${known}`}
        FOR UPDATE
      `,
      ([row]) => row,
    );
  }

  /**
   * Locks a job and the ones below it in its flow, and returns them from the top: those that are still below it once all
   * are locked. It fails if there are more by then: an active job may have added children meanwhile. These are to be locked before the ones above them, so the
   * transaction has to begin again: `retryGrown` does.
   */
  function lockTree(
    queue: string,
    id: string,
  ): Effect.Effect<ReadonlyArray<LockedJob>, SqlError.SqlError | TreeGrownError> {
    return Effect.gen(function* () {
      const tree = yield* treeOf(queue, id);
      const locked = yield* lockAll(tree);
      if (locked.length === 0) {
        return locked;
      }
      const isLocked = new Set(locked.map((job) => pairKey(job.queue, job.id)));
      const names = (yield* treeOf(queue, id)).map((job) => pairKey(job.queue, job.id));
      if (names.some((name) => !isLocked.has(name))) {
        return yield* new TreeGrownError();
      }
      const isBelow = new Set(names);
      return locked.filter((job) => isBelow.has(pairKey(job.queue, job.id)));
    });
  }

  /** Locks jobs in the order for that, and returns those that are still there from the top. */
  function lockAll(jobs: ReadonlyArray<TreeJob>): Effect.Effect<ReadonlyArray<LockedJob>, SqlError.SqlError> {
    const input = JSON.stringify(jobs.map((job) => ({ ...job, sequence: String(job.sequence) })));
    return Effect.map(
      sql<LockedJob>`
        SELECT locked.* FROM (
          SELECT * FROM json_to_recordset(${input}::json) AS i(queue text, id text, sequence bigint)
          ORDER BY abs(sequence) DESC
        ) AS i
        CROSS JOIN LATERAL (
          SELECT queue, id, state, options, deduplication_id, parent_queue, parent_id, child_position, is_awaited, pending_children,
            failed_children, release_delay, waits, finished_at
          FROM ${jobTable} WHERE queue = i.queue AND id = i.id AND sequence = i.sequence
          FOR UPDATE
          OFFSET 0
        ) AS locked
      `,
      (locked) => locked.toReversed(),
    );
  }

  /** Which of these jobs are stand-ins whose child may be in the other store by now, as `pairKey`s. They are locked. */
  function findCarriedOver(
    jobs: ReadonlyArray<Pick<TreeJob, 'queue' | 'id'>>,
  ): Effect.Effect<ReadonlySet<string>, SqlError.SqlError> {
    const standIns = jobs.filter((job) => isStandInQueue(job.queue)).map(({ id, queue }) => ({ queue, id }));
    return standIns.length === 0
      ? Effect.succeed(new Set())
      : Effect.map(
          sql<{ readonly queue: string; readonly id: string }>`
            SELECT j.queue, j.id FROM json_to_recordset(${JSON.stringify(standIns)}::json) AS i(queue text, id text)
            JOIN ${jobTable} AS j ON j.queue = i.queue AND j.id = i.id
            WHERE j.attempts_started > 0 AND j.finished_at IS NULL
          `,
          (rows) => new Set(rows.map((row) => pairKey(row.queue, row.id))),
        );
  }

  /** Removes a job that is locked. */
  function removeLocked(job: LockedJob, at: number): Effect.Effect<void, SqlError.SqlError> {
    const { id, queue } = job;
    return Effect.gen(function* () {
      yield* settleKey(queue, job, at, true);
      yield* deleteJobs(queue, sql`queue = ${queue} AND id = ${id}`);
      yield* emit(queue, at, [{ type: QueueEventType.REMOVED, jobId: id }]);
      yield* answer(queue, [job], { state: 'removed' });
      yield* settleParent(queue, job, { state: 'failed', value: REMOVED_REASON }, at);
    });
  }

  /**
   * Removes jobs that are locked, given from the top of their flows. The parent of a job is either one of them, or the
   * caller sees to it.
   */
  function removeAllLocked(jobs: ReadonlyArray<LockedJob>, at: number): Effect.Effect<void, SqlError.SqlError> {
    return Effect.gen(function* () {
      for (const queue of new Set(jobs.map((job) => job.queue))) {
        const own = jobs.filter((job) => job.queue === queue);
        yield* Effect.forEach(own, (job) => settleKey(queue, job, at, true), { discard: true });
        yield* deleteJobs(queue, sql`queue = ${queue} AND ${inIds(own.map((job) => job.id))}`);
        yield* emit(
          queue,
          at,
          own.map((job) => ({ type: QueueEventType.REMOVED, jobId: job.id })),
        );
        yield* answer(queue, own, { state: 'removed' });
      }
    });
  }

  /** Removes a job, or with `isForced` also one that is active. A transaction of its own. */
  function removeJob(queue: string, id: string, isForced = false): Effect.Effect<RemoveResult, SqlError.SqlError> {
    return sql.withTransaction(
      Effect.gen(function* (): Effect.fn.Return<RemoveResult, SqlError.SqlError> {
        const at = yield* begin;
        const job = yield* lockJob({ queue, id });
        if (job === undefined) {
          return 'not-found';
        }
        if (job.state === JobState.ACTIVE && !isForced) {
          return 'active';
        }
        yield* removeLocked(job, at);
        return 'removed';
      }),
    );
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
      if (next.isAwaited === true && added?.isDuplicate === true) {
        yield* awaitTaken(queue, next.id);
      }
    });
  }

  /** Tells those who wait for the job of a kept dispatch that there will be none, unless there is one with its id. */
  function dropKept(queue: string, { id, isAwaited }: NewRow): Effect.Effect<void, SqlError.SqlError> {
    return isAwaited === true
      ? Effect.flatMap(sql`SELECT 1 FROM ${jobTable} WHERE queue = ${queue} AND id = ${id}`, (taken) =>
          taken.length > 0 ? awaitTaken(queue, id) : answer(queue, [{ id, is_awaited: true }], { state: 'removed' }),
        )
      : Effect.void;
  }

  /**
   * Passes the waits for a kept dispatch on to the job that took its id meanwhile. The keys are locked already, so it does
   * not wait for one that is locked: its waits are registered again before long.
   */
  function awaitTaken(queue: string, id: string): Effect.Effect<void, SqlError.SqlError> {
    return Effect.gen(function* () {
      const [job] = yield* sql<EndRow>`
        SELECT id, state, result, failed_reason, error, finished_at, is_awaited FROM ${jobTable}
        WHERE queue = ${queue} AND id = ${id} FOR UPDATE SKIP LOCKED
      `;
      if (job === undefined) {
        return;
      }
      const end = endOf(job);
      if (end === undefined) {
        yield* sql`UPDATE ${jobTable} SET is_awaited = true WHERE queue = ${queue} AND id = ${id}`;
      } else {
        yield* answer(queue, [{ id, is_awaited: true }], end);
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
    jobs: ReadonlyArray<NewRow>,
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
        direction: job.isLifo === true ? -1 : 1,
        due: dueCode(job),
        lane: job.options.lane,
        trace_context: job.traceContext ?? null,
        deduplication_id: job.deduplication?.id ?? null,
        ...tagColumns(job),
        is_awaited: job.isAwaited,
      })),
    );
    const isLaned = jobs.some((job) => job.options.lane !== undefined);
    const isIndexed = jobs.some((job) => job.name !== undefined || (job.index ?? []).length > 0);
    // One statement, so `add` is atomic on its own and joins the caller's transaction without a savepoint. It never
    // locks the queue row, so a long caller transaction does not hold up claims. pg_notify is delivered on commit.
    // The sequence follows the order of the jobs, but the rows go in by id: an insert waits for another one of the same
    // id, so two dispatches that share ids in a different order would wait for each other.
    return sql<{ readonly id: string }>`
      WITH clock AS (SELECT ${now} AS now),
      ${isLaned ? sql`lanes AS (${useLanes([queue])} RETURNING 1),` : sql``}
      input AS (
        SELECT ordered.*, nextval(${sequence}::regclass) * direction AS sequence
        FROM (
          SELECT i.*, clock.now, CASE WHEN i.due < 0 THEN greatest(0, -i.due - clock.now) ELSE i.due END AS delay_ms
          FROM json_to_recordset(${input}::json)
            AS i(ord integer, id text, data text, options text, priority integer, direction integer, due bigint,
              trace_context text, deduplication_id text, metadata text, terms text, is_awaited boolean, lane text)
          CROSS JOIN clock
          ORDER BY i.ord
        ) AS ordered
      ),
      inserted AS (
        INSERT INTO ${jobTable} (queue, id, state, data, options, priority, sequence, created_at, process_at, trace_context,
          deduplication_id, metadata, terms, is_awaited, lane)
        SELECT ${queue}, id, CASE WHEN delay_ms > 0 THEN 'delayed' ELSE ${inLine} END, data, options, priority,
          sequence, now, CASE WHEN delay_ms > 0 THEN now + delay_ms END, trace_context, deduplication_id, metadata, terms,
          is_awaited, lane
        FROM input ${
          // Read first, so that the row of the queue is locked before any job, as everywhere else.
          isLaned ? sql`WHERE (SELECT count(*) FROM lanes) >= 0` : sql``
        }
        ORDER BY id, ord
        ON CONFLICT (queue, id) DO NOTHING
        RETURNING id, state, sequence, created_at, process_at, terms
      ),
      ${
        isIndexed
          ? sql`indexed AS (
              INSERT INTO ${indexTable} (queue, field, value, created_at, sequence, id)
              SELECT ${queue}, term.key, term.value, created_at, sequence, id
              FROM inserted CROSS JOIN LATERAL json_each_text(terms::json) AS term
            ),`
          : sql``
      }
      events AS (
        INSERT INTO ${eventTable} (queue, type, job_id, detail, at)
        SELECT ${queue}, CASE WHEN state = 'delayed' THEN 'delayed' ELSE 'added' END, id,
          CASE WHEN state = 'delayed' THEN (process_at - created_at)::text END, created_at
        FROM (SELECT * FROM inserted ORDER BY abs(sequence)) AS ordered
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

  /** Channels to notify in the next statement for that, and the one that is under way. */
  let mailboxesToNotify = new Set<string>();
  let notifying: Deferred.Deferred<void> | undefined;

  /**
   * Notifies mailboxes in a transaction of its own, with whatever else there is to notify by then. Returns once that is
   * done. It never fails, because whoever waits also looks for itself now and then.
   */
  function notifyLater(mailboxes: ReadonlyArray<string>): Effect.Effect<void> {
    return Effect.suspend(() => {
      if (mailboxes.length === 0) {
        return Effect.void;
      }
      mailboxes.forEach((mailbox) => mailboxesToNotify.add(mailbox));
      return sendNotifications();
    });
  }

  function sendNotifications(): Effect.Effect<void> {
    return Effect.suspend(() => {
      if (notifying !== undefined) {
        // What is under way may have left without these.
        return Effect.andThen(Deferred.await(notifying), Effect.suspend(sendNotifications));
      }
      if (mailboxesToNotify.size === 0) {
        return Effect.void;
      }
      const channels = JSON.stringify([...mailboxesToNotify].map((mailbox) => mailboxChannel(names.prefix, mailbox)));
      const done = Deferred.makeUnsafe<void>();
      mailboxesToNotify = new Set();
      notifying = done;
      return sql`SELECT count(pg_notify(value, '')) FROM json_array_elements_text(${channels}::json)`.pipe(
        Effect.catchCause((cause) => Effect.logWarning('Postgres backend failed to notify who waits for jobs', cause)),
        Effect.andThen(
          Effect.suspend(() => {
            notifying = undefined;
            return Deferred.succeed(done, undefined);
          }),
        ),
        Effect.uninterruptible,
        Effect.asVoid,
      );
    });
  }

  return {
    sql,
    names,
    plans,
    notifyLater,
    jobTable,
    queueTable,
    eventTable,
    stateTable,
    keyTable,
    childTable,
    indexTable,
    logTable,
    scheduleTable,
    scheduleGroupTable,
    waitTable,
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
    trimEvents,
    placeDue,
    inLine,
    hasLaneWork,
    useLanes,
    wake,
    hasFreedWork,
    wakeFreed,
    stopClaims,
    scheduleDue,
    hasReadyOrDelayed,
    dueTrims,
    trimFinished,
    deleteJobs,
    indexJobs,
    unindexJobs,
    deleteLogs,
    withAttempt,
    changeRecord,
    settleParentAndTrim,
    dropLink,
    failByChild,
    stopWaiting,
    settleEnded,
    answer,
    answerWhere,
    dropKept,
    cancelIfAsked,
    treeOf,
    lockTree,
    lockAll,
    lockJob,
    findCarriedOver,
    removeLocked,
    removeAllLocked,
    removeJob,
    inIds,
    lockKeys,
    takeKey,
    freeKey,
    settleKey,
    insertJobs,
  };
}

/**
 * An expression for the first statement of a transaction to select. It makes Postgres end the session, and so free its
 * locks, when the next statement does not come in time: this host may be frozen or gone. A timeout that the connection
 * already has stays. In a transaction of the caller's, where ours is a savepoint, it does nothing.
 */
export function limitIdle(sql: SqlClient.SqlClient, maxIdleMs = MAX_IDLE_MS): Effect.Effect<Statement.Fragment> {
  const limit = Math.min(MAX_IDLE_MS, Math.max(MIN_IDLE_MS, whole(maxIdleMs)));
  return Effect.map(Effect.serviceOption(sql.transactionService), (transaction) =>
    Option.isSome(transaction) && transaction.value[1] === 0
      ? sql`CASE WHEN current_setting('idle_in_transaction_session_timeout') = '0'
          THEN set_config('idle_in_transaction_session_timeout', ${String(limit)}, true) END`
      : sql`NULL`,
  );
}

/**
 * The queue's notification channel. Channel names are capped at 63 bytes, so the queue name is hashed; a collision
 * only costs a spurious wake-up.
 */
export function channelOf(prefix: string, queue: string): string {
  return `${channelPrefix(prefix)}wake_${fnv1a(queue, 0x811c9dc5)}${fnv1a(queue, 0x050c5d1f)}`;
}

/** The channel that says that there is something in a mailbox. */
export function mailboxChannel(prefix: string, mailbox: string): string {
  return `${channelPrefix(prefix)}mail_${mailbox}`;
}

function channelPrefix(prefix: string): string {
  return prefix.replace(/[^A-Za-z0-9_]/g, '_').slice(0, 32);
}

/** 32-bit FNV-1a over UTF-16 code units, as 8 hex digits. */
export function fnv1a(text: string, seed: number): string {
  let hash = seed;
  for (let i = 0; i < text.length; i++) {
    hash ^= text.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193);
  }
  return (hash >>> 0).toString(16).padStart(8, '0');
}

/** One string for two, neither of which can hold a NUL character. */
export function pairKey(first: string, second: string): string {
  return `${first}\u0000${second}`;
}

export function run<A, E, R>(effect: Effect.Effect<A, E, R>, action: string): Effect.Effect<A, QueueBackendError, R> {
  return Effect.mapError(
    effect,
    (cause) => new QueueBackendError({ message: `Postgres backend failed to ${action}`, cause }),
  );
}

/** What a job is found by and shown with, as its row has it: undefined, which JSON leaves out, for what it does not have. */
export function tagColumns(job: JobTags): { readonly metadata?: string; readonly terms?: string } {
  const terms = indexedValues(job);
  return {
    ...(job.metadata === undefined ? {} : { metadata: JSON.stringify(job.metadata) }),
    ...(Object.keys(terms).length === 0 ? {} : { terms: JSON.stringify(terms) }),
  };
}

export function parseNext(next: string): NewRow {
  return JSON.parse(next) as NewRow;
}

/** How a job ended, or undefined if it has not. */
export function endOf(row: EndRow): JobEnd | undefined {
  return row.finished_at === null
    ? undefined
    : toEnd(row.state, row.state === JobState.COMPLETED ? row.result : row.failed_reason, row.error);
}

/** How a job ended, from what a wait or a job says of it. */
export function toEnd(state: string, value: string | null, error: string | null): JobEnd {
  switch (state) {
    case 'completed':
      return { state, result: value ?? 'null' };
    case 'failed':
      return { state, reason: value ?? '', error: error ?? undefined };
    case 'cancelled':
      return { state, reason: value ?? undefined };
    default:
      return { state: 'removed' };
  }
}

export function optionalNumber(value: Int | null): number | undefined {
  return value === null ? undefined : Number(value);
}

export function parseWaits(waits: string | null): ReadonlyArray<ChildWait> | undefined {
  return waits === null ? undefined : (JSON.parse(waits) as ReadonlyArray<ChildWait>);
}

export function toRecord(row: JobRow): JobRecord {
  return {
    id: row.id,
    data: row.data,
    state: stateOf(row.state),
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
    error: row.error ?? undefined,
    progress: row.progress ?? undefined,
    traceContext: row.trace_context ?? undefined,
    deduplicationId: row.deduplication_id ?? undefined,
    metadata: row.metadata === null ? undefined : (JSON.parse(row.metadata) as JobMetadata),
    parent:
      row.parent_queue === null || row.parent_id === null ? undefined : { queue: row.parent_queue, id: row.parent_id },
    waits: parseWaits(row.waits),
  };
}
