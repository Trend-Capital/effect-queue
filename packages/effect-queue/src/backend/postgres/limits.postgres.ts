import { Effect } from 'effect';
import type { SqlError, Statement } from 'effect/sql';
import { whole } from '../backend.util.ts';
import type { LimitOperations, StoredLimits } from '../contract/limits.type.ts';
import { rateLimitDelay, roomFor, windowAt } from '../limits.util.ts';
import type { RateState } from '../limits.util.ts';
import type { ClaimOutcome, Limiter } from '../queue-backend.service.ts';
import { BATCH, optionalNumber, run } from './internal.postgres.ts';
import type { Int, PostgresInternals } from './internal.postgres.ts';
import { makeLanes, parseLimits } from './lanes.postgres.ts';
import type { LaneQueueRow } from './lanes.postgres.ts';

/** What a queue's row says of its limits. All null when it has no row. */
export type LimitRow = {
  readonly is_paused: boolean | null;
  readonly concurrency: Int | null;
  readonly rate_max: Int | null;
  readonly rate_duration: Int | null;
  readonly rate_started_at: Int | null;
  readonly rate_count: Int | null;
  readonly stopped_until: Int | null;
  readonly limiter_window_ends_at: Int | null;
  readonly limiter_count: Int | null;
};

type Work = {
  readonly at: number;
  readonly active: number;
  readonly hasReady: boolean;
  /** Whether there are delayed jobs that came due. */
  readonly hasDue: boolean;
  /** When the next delayed job comes due. */
  readonly nextDue: number | undefined;
};

/** What a claim may take. The queue's row stays locked until it is done, so that no other claim takes the same. */
export type Admission = {
  /** The time once the lock was taken. */
  readonly at: number;
  readonly room: number;
  /** How many more jobs may be active. */
  readonly capacity: number;
  /** Counts the jobs that were claimed. */
  readonly take: (granted: number) => Effect.Effect<void, SqlError.SqlError>;
};

/** How a claim keeps to the limits of its queue. */
export function makeAdmission({ inLine, jobTable, now, queueTable, sql }: PostgresInternals) {
  const limitColumns = sql.literal(
    `q.is_paused, q.concurrency, q.rate_max, q.rate_duration, q.rate_started_at, q.rate_count, q.stopped_until,
      q.limiter_window_ends_at, q.limiter_count`,
  );

  /** Whether the queue has limits: false for most, whose claims do nothing more for them. */
  function isLimited(row: LimitRow, at: number): boolean {
    return row.concurrency !== null || row.rate_max !== null || Number(row.stopped_until ?? 0) > at;
  }

  function readWork(queue: string, { concurrency }: StoredLimits): Effect.Effect<Work, SqlError.SqlError> {
    return Effect.map(
      sql<{
        readonly now: Int;
        readonly active: Int;
        readonly has_ready: boolean;
        readonly has_due: boolean | null;
        readonly next_due: Int | null;
      }>`
        WITH clock AS (SELECT ${now} AS now)
        SELECT clock.now,
          ${
            concurrency === undefined
              ? sql`0`
              : sql`(SELECT count(*) FROM ${jobTable} WHERE queue = ${queue} AND state = 'active')`
          } AS active,
          (
            SELECT 1 FROM ${jobTable} WHERE queue = ${queue} AND state = 'waiting' ORDER BY priority, sequence LIMIT 1
          ) IS NOT NULL AS has_ready,
          (
            SELECT min(process_at) FROM ${jobTable} WHERE queue = ${queue} AND state = 'delayed'
          ) <= clock.now AS has_due,
          (
            SELECT min(process_at) FROM ${jobTable} WHERE queue = ${queue} AND state = 'delayed' AND process_at > clock.now
          ) AS next_due
        FROM clock
      `,
      ([row]) => ({
        at: Number(row?.now ?? 0),
        active: Number(row?.active ?? 0),
        hasReady: row?.has_ready === true,
        hasDue: row?.has_due === true,
        nextDue: optionalNumber(row?.next_due ?? null),
      }),
    );
  }

  /** The answer to a claim that gets no job, or undefined if it may get some. */
  function refusal(row: LimitRow, limiter: Limiter | undefined, work: Work): ClaimOutcome | undefined {
    const { active, at, hasDue, hasReady, nextDue } = work;
    const limits = limitsOf(row);
    const nextDelayedInMs = nextDue === undefined ? undefined : nextDue - at;
    if (!hasReady && !hasDue) {
      return { _tag: 'Empty', nextDelayedInMs };
    }
    const limiterEndsAt = Number(row.limiter_window_ends_at);
    if (limiter !== undefined && limiterEndsAt > at && Number(row.limiter_count) >= limiter.max) {
      return { _tag: 'RateLimited', retryInMs: limiterEndsAt - at };
    }
    const retryInMs = rateLimitDelay(limits, rateStateOf(row), at);
    if (retryInMs > 0) {
      return { _tag: 'RateLimited', retryInMs, isQueueWide: true };
    }
    return roomFor(limits, rateStateOf(row), active, at) > 0 ? undefined : { _tag: 'AtCapacity', nextDelayedInMs };
  }

  /** Puts delayed jobs that came due by `at` in line. */
  function promoteDue(queue: string, at: number): Effect.Effect<unknown, SqlError.SqlError> {
    return sql`
      UPDATE ${jobTable} SET state = ${inLine}
      WHERE ctid = ANY(ARRAY(
        SELECT ctid FROM ${jobTable}
        WHERE queue = ${queue} AND state = 'delayed' AND process_at <= ${at}
        ORDER BY process_at
        LIMIT ${BATCH}
        FOR UPDATE SKIP LOCKED
      ))
    `;
  }

  /**
   * Finds how much a claim may take, or its answer if that is nothing. Claims of a queue with limits go one at a time: this
   * locks the queue's row. That comes after a look without the lock, so that idle workers don't line up for a full queue.
   * A claim that is refused still puts the jobs that came due in line.
   */
  function admit(
    queue: string,
    row: LimitRow,
    limiter: Limiter | undefined,
  ): Effect.Effect<Admission | ClaimOutcome, SqlError.SqlError> {
    return Effect.gen(function* () {
      const before = yield* readWork(queue, limitsOf(row));
      const early = refusal(row, limiter, before);
      if (early !== undefined) {
        if (before.hasDue) {
          yield* promoteDue(queue, before.at);
        }
        return early;
      }
      const [locked] = yield* sql<LimitRow>`
        SELECT ${limitColumns} FROM ${queueTable} AS q WHERE q.name = ${queue} FOR UPDATE
      `;
      if (locked?.is_paused === true) {
        return { _tag: 'Paused' as const };
      }
      const limits = locked === undefined ? {} : limitsOf(locked);
      // Its own statement: it has to see the claims that the lock was waited for.
      const work = yield* readWork(queue, limits);
      if (locked === undefined) {
        // The queue was obliterated meanwhile.
        return { at: work.at, room: Infinity, capacity: Infinity, take: () => Effect.void };
      }
      const late = refusal(locked, limiter, work);
      if (late !== undefined) {
        if (work.hasDue) {
          yield* promoteDue(queue, work.at);
        }
        return late;
      }
      return admissionOf(queue, locked, work);
    });
  }

  /** What a claim that holds the lock of the queue's row, and is not refused, may take. */
  function admissionOf(queue: string, row: LimitRow, { active, at }: Pick<Work, 'active' | 'at'>): Admission {
    const limits = limitsOf(row);
    const state = rateStateOf(row);
    const window = windowAt(limits.rate, state, at);
    return {
      at,
      room: roomFor(limits, state, active, at),
      capacity: (limits.concurrency ?? Infinity) - active,
      take: (granted: number) =>
        limits.rate === undefined
          ? Effect.void
          : Effect.asVoid(sql`
              UPDATE ${queueTable} SET rate_started_at = ${window.startedAt}, rate_count = ${window.count + granted}
              WHERE name = ${queue}
            `),
    };
  }

  /** Whether limits of the queue refuse every claim at the time `at`, as a condition. */
  function isHeldBack(queue: string, at: Statement.Fragment): Statement.Fragment {
    return sql`EXISTS (
      SELECT 1 FROM ${queueTable} AS q WHERE q.name = ${queue} AND (
        q.stopped_until > ${at}
        OR (q.rate_count >= q.rate_max AND q.rate_started_at + q.rate_duration > ${at})
        OR (
          q.concurrency IS NOT NULL
          AND q.concurrency <= (SELECT count(*) FROM ${jobTable} WHERE queue = ${queue} AND state = 'active')
        )
      )
    )`;
  }

  return { limitColumns, isLimited, readWork, refusal, admissionOf, admit, promoteDue, isHeldBack };
}

export function limitOperations(internals: PostgresInternals): LimitOperations {
  const { begin, hasReadyOrDelayed, queueTable, readNow, sql, stopClaims, wake } = internals;
  const { setLimits: setLaneLimits } = makeLanes(internals);

  const readRow = (queue: string) =>
    Effect.map(
      sql<LimitRow & LaneQueueRow>`SELECT * FROM ${queueTable} WHERE name = ${queue}`,
      ([row]): Partial<LimitRow & LaneQueueRow> => row ?? {},
    );

  return {
    setLimits: (queue, { concurrency, perLane = {}, rate }) =>
      run(
        sql.withTransaction(
          Effect.gen(function* () {
            const at = yield* begin;
            yield* setLaneLimits(queue, perLane, at);
            const max = rate === undefined ? null : Math.floor(rate.max);
            const duration = rate === undefined ? null : Math.max(1, whole(rate.durationMs));
            yield* sql`
              INSERT INTO ${queueTable} AS q (name, concurrency, rate_max, rate_duration)
              VALUES (${queue}, ${concurrency === undefined ? null : Math.floor(concurrency)}, ${max}, ${duration})
              ON CONFLICT (name) DO UPDATE SET concurrency = EXCLUDED.concurrency, rate_max = EXCLUDED.rate_max,
                rate_duration = EXCLUDED.rate_duration,
                rate_count = CASE WHEN EXCLUDED.rate_max IS NULL THEN 0 ELSE q.rate_count END
            `;
            yield* wake(queue, hasReadyOrDelayed(queue));
          }),
        ),
        'set the limits',
      ),

    getLimits: (queue) => run(Effect.map(readRow(queue), allLimitsOf), 'read the limits'),

    rateLimit: (queue, durationMs) =>
      run(sql.withTransaction(Effect.flatMap(begin, (at) => stopClaims(queue, durationMs, at))), 'stop the queue'),

    getRateLimitDelay: (queue) =>
      run(
        Effect.zipWith(readRow(queue), readNow, (row, at) => rateLimitDelay(limitsOf(row), rateStateOf(row), at)),
        'read the rate limit',
      ),

    clearRateLimit: (queue) =>
      run(
        sql.withTransaction(
          Effect.gen(function* () {
            yield* begin;
            yield* sql`UPDATE ${queueTable} SET stopped_until = 0, rate_count = 0, rate_started_at = 0 WHERE name = ${queue}`;
            yield* wake(queue, hasReadyOrDelayed(queue));
          }),
        ),
        'clear the rate limit',
      ),
  };
}

/** The limits of a queue, with those that each of its lanes has. */
export function allLimitsOf(row: Partial<LimitRow & LaneQueueRow>): StoredLimits {
  const perLane = parseLimits(row.lane_limits);
  return { ...limitsOf(row), ...(perLane === undefined ? {} : { perLane }) };
}

export function limitsOf(row: Partial<LimitRow>): StoredLimits {
  const { concurrency = null, rate_duration: duration = null, rate_max: max = null } = row;
  return {
    ...(concurrency === null ? {} : { concurrency: Number(concurrency) }),
    ...(max === null ? {} : { rate: { max: Number(max), durationMs: Number(duration) } }),
  };
}

function rateStateOf(row: Partial<LimitRow>): RateState {
  return {
    stoppedUntil: Number(row.stopped_until ?? 0),
    startedAt: Number(row.rate_started_at ?? 0),
    count: Number(row.rate_count ?? 0),
  };
}
