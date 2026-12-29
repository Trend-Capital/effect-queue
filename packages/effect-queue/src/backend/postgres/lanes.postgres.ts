import { Effect, Option } from 'effect';
import type { SqlError, Statement } from 'effect/sql';
import { whole } from '../backend.util.ts';
import type { LaneOperations, StoredLane, StoredLaneLimits } from '../contract/lanes.type.ts';
import { countClaim, rateLimitDelay, restEndsAt, roomFor } from '../limits.util.ts';
import type { RateState } from '../limits.util.ts';
import { compareCodePoints } from '../schedule.util.ts';
import { BATCH, isActive, LANED, optionalNumber, run } from './internal.postgres.ts';
import type { Int, PostgresInternals } from './internal.postgres.ts';

/** The changes that one look at them takes: some ten milliseconds of the server's time. */
const CHANGES = 5_000;
/** How often a claim looks at more of them before it goes by what it knows. */
const MAX_LOOKS = 20;
/** The lanes that one statement places again once the limits of all lanes changed. */
const PLACED = 5_000;
const NO_RATE: RateState = { stoppedUntil: 0, startedAt: 0, count: 0 };

/** What a queue's row says of its lanes. All null when it has no row. */
export type LaneQueueRow = {
  /** Set once a job of the queue has had a lane: then claims serve its lanes, and go one at a time. */
  readonly lane_channel: string | null;
  /** The limits of the lanes that have none of their own, as JSON. */
  readonly lane_limits: string | null;
  /** The last turn that was given out. */
  readonly lane_turn: Int | null;
  /** The turn of the jobs without a lane. */
  readonly lane_free_turn: Int | null;
  /** No lane has a turn below this one. So a claim does not read what the index still has of those that had one. */
  readonly lane_first_turn: Int | null;
};

/** All but `name` are null when the lane has no row. */
type StoredLaneRow = {
  readonly name: string;
  readonly turn: Int | null;
  readonly held_until: Int | null;
  readonly rate_started_at: Int | null;
  readonly rate_count: Int | null;
  readonly rate_ends_at: Int | null;
  readonly stopped_until: Int | null;
  readonly is_paused: boolean | null;
  readonly limits: string | null;
};

type LoadedLaneRow = StoredLaneRow & {
  readonly is_next: boolean;
  /** Its waiting jobs, counted up to one more than there are changes. */
  readonly waiting: Int;
  /** Its active jobs, if it has a `concurrency`. */
  readonly active: Int | null;
  /** `Change`s as JSON. */
  readonly changes: string | null;
};

type LoadOptions = {
  readonly withChanges: boolean;
  readonly names?: ReadonlyArray<string> | undefined;
  /** Whether it is for a claim, which gives the lanes their place that time held back until now. */
  readonly isClaim: boolean;
};

/** What happened to a lane: see `laneTriggers`. */
type Change = readonly [
  id: number,
  waiting: number,
  active: number,
  at: number,
  statement: number,
  rank: number,
  priority: number,
  place: number,
];

/** A job that is locked. `row` is where it is stored, which stays the same while it is. */
type WaitingJob = readonly [id: string, row: string, priority: number, sequence: string];

/** A lane, or the jobs without one, while a transaction has the lock of the queue. */
type Lane = {
  readonly name: string | undefined;
  /** Its own. */
  limits: StoredLaneLimits | undefined;
  isPaused: boolean;
  rate: RateState;
  active: number;
  isWaiting: boolean;
  /** Its place among the lanes that a job can be claimed from. Undefined while it is not one of them. */
  turn: number | undefined;
  /** When time lets it go on, while only that holds back its waiting jobs. */
  heldUntil: number | undefined;
  isChanged: boolean;
  /** The next ones to claim, as far as they are locked, and how many were claimed. */
  jobs: ReadonlyArray<WaitingJob>;
  taken: number;
  /** How many wait, with those that were claimed, counted a little further than they are locked. */
  waiting: number;
  last: WaitingJob | undefined;
  /** Whether there was none to lock: others have locked them all. */
  isPassed: boolean;
};

/** The lanes of a queue whose row is locked, as far as they were read. */
export type OpenLanes = {
  readonly queue: string;
  readonly at: number;
  readonly byName: Map<string, Lane>;
  readonly free: Lane;
  /** The limits of the lanes that have none of their own. */
  limits: StoredLaneLimits;
  turn: number;
  firstTurn: number;
  /** Every lane with a turn up to this one was read. */
  knownTurn: number;
  /** Whether there may be changes that were not looked at. */
  hasChanges: boolean;
};

/**
 * Lanes on Postgres. `LaneOperations` says how they are served.
 *
 * The jobs are the truth: a waiting job that has a lane is stored with the state `LANED`, and how many jobs of a lane wait
 * or are active is counted from an index when it matters. The table of lanes has what the jobs don't tell: the turn, the
 * pause, the limits and the rate of a lane. It has a row for each lane that has waiting jobs or any of these.
 *
 * Only whoever has locked the queue's row changes that table: a claim, or a call that changes a lane. Whatever adds,
 * settles or removes jobs must not wait for claims, nor one for another. So the database notes what they do to a lane in a
 * table of changes. The next one with the lock goes through those in their order, as if it had been there each time.
 */
export function makeLanes(internals: PostgresInternals) {
  const { jobTable, laneChangeTable, laneTable, queueTable, sql } = internals;
  const isLaned = sql.literal(`state = '${LANED}'`);
  const isActiveJob = sql.literal(isActive('state'));

  /**
   * An expression that a statement selects before the others of its transaction. These read a few entries of an index in its
   * order. Without statistics of a table, Postgres expects to find as few anywhere, and may read all of a queue and sort it.
   * In a transaction of the caller's it does nothing.
   */
  const preferIndexes = Effect.map(Effect.serviceOption(sql.transactionService), (transaction) =>
    Option.isSome(transaction) && transaction.value[1] === 0
      ? sql.literal(
          // Without compiling either, for which what is left looks expensive enough.
          ['jit', 'enable_seqscan', 'enable_bitmapscan', 'enable_sort']
            .map((setting) => `set_config('${setting}', 'off', true)`)
            .join(' || '),
        )
      : sql`NULL`,
  );

  /** The lanes of a queue whose row was locked at the time `at`. None is read yet. */
  function openLanes(queue: string, row: Partial<LaneQueueRow>, at: number): OpenLanes {
    const free = makeLane(undefined);
    free.turn = Number(row.lane_free_turn ?? 0);
    free.isWaiting = true;
    return {
      queue,
      at,
      byName: new Map(),
      free,
      limits: parseLimits(row.lane_limits) ?? {},
      turn: Number(row.lane_turn ?? 0),
      firstTurn: Number(row.lane_first_turn ?? 0),
      knownTurn: 0,
      hasChanges: true,
    };
  }

  /**
   * Reads lanes: those that changed, if `withChanges`, those with a name in `names`, and for a claim the next `count` in
   * turn and those that time held back until now. It is one statement, so that it counts the jobs as they are after the last change it takes.
   */
  function load(
    open: OpenLanes,
    count: number,
    { isClaim, names = [], withChanges }: LoadOptions,
  ): Effect.Effect<void, SqlError.SqlError> {
    const { at, queue } = open;
    // None are left once it knows them all, while there may still be changes to look at.
    const isAllKnown = open.knownTurn === Infinity;
    const fromTurn = isAllKnown ? 0 : Math.max(open.firstTurn, open.knownTurn + 1);
    return Effect.gen(function* () {
      const rows = yield* sql<LoadedLaneRow>`
        WITH taken AS (
          DELETE FROM ${laneChangeTable} WHERE ctid = ANY(ARRAY(
            SELECT ctid FROM ${laneChangeTable} WHERE queue = ${queue} ORDER BY id LIMIT ${withChanges ? CHANGES : 0}
          ))
          RETURNING id, lane, waiting, active, at, statement, rank, priority, place
        ),
        changed AS MATERIALIZED (
          SELECT lane AS name, count(*) AS size,
            json_agg(json_build_array(id, waiting, active, at, statement, rank, priority, place))::text AS changes
          FROM taken GROUP BY lane
        ),
        next AS MATERIALIZED (
          SELECT name FROM ${laneTable}
          WHERE queue = ${queue} AND turn IS NOT NULL AND turn >= ${fromTurn}::bigint
          ORDER BY turn LIMIT ${isAllKnown ? 0 : count}
        ),
        due AS MATERIALIZED (
          SELECT name FROM ${laneTable} WHERE queue = ${queue} AND held_until <= ${at} ORDER BY held_until, name LIMIT ${isClaim ? BATCH : 0}
        ),
        found AS MATERIALIZED (
          SELECT name FROM changed UNION SELECT name FROM next UNION SELECT name FROM due
          UNION SELECT value COLLATE "C" FROM json_array_elements_text(${JSON.stringify(names)}::json)
        )
        SELECT found.name, l.turn, l.held_until, l.rate_started_at, l.rate_count, l.rate_ends_at, l.stopped_until, l.is_paused, l.limits,
          EXISTS (SELECT 1 FROM next WHERE next.name = found.name) AS is_next, changed.changes, (
            SELECT count(*) FROM (
              SELECT 1 FROM ${jobTable} WHERE queue = ${queue} AND ${isLaned} AND lane = found.name
              ORDER BY lane, priority, sequence LIMIT COALESCE(changed.size, 0) + 1
            ) AS counted
          ) AS waiting,
          CASE WHEN COALESCE(l.limits, ${JSON.stringify(open.limits)})::json ->> 'concurrency' IS NOT NULL THEN (
            SELECT count(*) FROM ${jobTable} WHERE queue = ${queue} AND ${isActiveJob} AND lane = found.name
          ) END AS active
        FROM found
        -- One by one: for a join, Postgres reads all lanes of the queue.
        LEFT JOIN LATERAL (
          SELECT * FROM ${laneTable} WHERE queue = ${queue} AND name = found.name OFFSET 0
        ) AS l ON true
        LEFT JOIN changed ON changed.name = found.name
      `;
      if (count > 0 && !isAllKnown) {
        const turns = rows.flatMap((row) => (row.is_next ? [Number(row.turn)] : []));
        open.knownTurn = turns.length < count ? Infinity : Math.max(...turns);
      }
      const changes = new Map<Lane, ReadonlyArray<Change>>();
      for (const row of rows) {
        const known = open.byName.get(row.name);
        const lane = known ?? readLane(row);
        open.byName.set(row.name, lane);
        if (known === undefined || row.changes !== null) {
          lane.waiting = Number(row.waiting);
          lane.isWaiting = lane.waiting > 0;
          lane.active = Number(row.active ?? 0);
        }
        if (row.changes !== null) {
          lane.isChanged = true;
          changes.set(lane, JSON.parse(row.changes) as ReadonlyArray<Change>);
        }
      }
      const seen = [...changes.values()].reduce((sum, list) => sum + list.length, 0);
      open.hasChanges = withChanges ? seen >= CHANGES : open.hasChanges;
      replay(open, changes);
      if (isClaim) {
        release(open);
      }
    });
  }

  /** Brings the lanes up to date, and reads the next `count` in turn. Returns whether one has a job to claim. */
  function look(
    open: OpenLanes,
    count: number,
    names?: ReadonlyArray<string>,
  ): Effect.Effect<boolean, SqlError.SqlError> {
    const isClaim = count > 0;
    return Effect.gen(function* () {
      yield* load(open, count, { isClaim, withChanges: true, names });
      // All of them, or a lane that is behind many changes of another would lose turns to it.
      for (let looks = 1; isClaim && open.hasChanges && looks < MAX_LOOKS; looks++) {
        yield* load(open, 0, { isClaim: false, withChanges: true });
      }
      while (isClaim ? line(open).length === 0 && isMore(open) : open.hasChanges) {
        yield* load(open, count, { isClaim, withChanges: open.hasChanges });
      }
      return line(open).length > 0;
    });
  }

  /** Takes up to `count` jobs from the lanes in turn, and from the jobs without a lane. They are locked, no more. */
  function take(open: OpenLanes, count: number): Effect.Effect<ReadonlyArray<WaitingJob>, SqlError.SqlError> {
    return Effect.gen(function* () {
      const taken: Array<WaitingJob> = [];
      while (taken.length < count) {
        const lanes = [open.free, ...line(open)].filter((lane) => !lane.isPassed).sort(byTurn);
        const [first] = lanes;
        if ((first?.turn ?? Infinity) > open.knownTurn) {
          yield* load(open, count, { isClaim: true, withChanges: false });
        } else if (first === undefined) {
          break;
        } else if (first.jobs.length === 0) {
          yield* lockJobs(open, lanes.slice(0, count - taken.length), count - taken.length);
        } else {
          serve(open, lanes, count, taken);
        }
      }
      return taken;
    });
  }

  /** Locks the next jobs of the lanes that have none locked: about as many of each as it takes to get `count` from all. */
  function lockJobs(
    open: OpenLanes,
    lanes: ReadonlyArray<Lane>,
    count: number,
  ): Effect.Effect<void, SqlError.SqlError> {
    const { at, queue } = open;
    const asked = lanes.filter((lane) => lane.jobs.length === 0);
    const quotaOf = (lane: Lane) =>
      // A job that is claimed by its id can bring a lane over its limit.
      Math.max(0, Math.min(Math.ceil(count / lanes.length), roomFor(limitsOf(open, lane), lane.rate, lane.active, at)));
    const placeOf = (lane: Lane | undefined) => ({ priority: lane?.last?.[2] ?? -1, sequence: lane?.last?.[3] ?? '0' });
    const input = asked.flatMap((lane, ord) =>
      lane.name === undefined
        ? []
        : [{ ord, name: lane.name, quota: quotaOf(lane), taken: lane.taken, ...placeOf(lane) }],
    );
    const isFreeAsked = asked.includes(open.free);
    const from = placeOf(open.free);
    return Effect.gen(function* () {
      const rows = yield* sql<{ readonly ord: Int | null; readonly jobs: string | null; readonly waiting: Int }>`
        WITH asked AS MATERIALIZED (
          SELECT * FROM json_to_recordset(${JSON.stringify(input)}::json)
            AS i(ord integer, name text COLLATE "C", quota integer, taken integer, priority integer, sequence bigint)
        ),
        laned AS MATERIALIZED (
          SELECT asked.ord, j.* FROM asked CROSS JOIN LATERAL (
            SELECT id, ctid::text AS row, priority, sequence FROM ${jobTable}
            WHERE queue = ${queue} AND ${isLaned} AND lane = asked.name
            AND (priority, sequence) > (asked.priority, asked.sequence)
            ORDER BY lane, priority, sequence LIMIT asked.quota FOR UPDATE SKIP LOCKED
          ) AS j
        ),
        free AS MATERIALIZED (
          SELECT id, ctid::text AS row, priority, sequence FROM ${jobTable}
          WHERE queue = ${queue} AND state = 'waiting'
          AND (priority, sequence) > (${from.priority}::integer, ${from.sequence}::bigint)
          ORDER BY priority, sequence LIMIT ${isFreeAsked ? quotaOf(open.free) : 0} FOR UPDATE SKIP LOCKED
        )
        SELECT asked.ord, (
          SELECT json_agg(json_build_array(id, row, priority, sequence::text) ORDER BY priority, sequence)::text
          FROM laned WHERE laned.ord = asked.ord
        ) AS jobs, (
          SELECT count(*) FROM (
            SELECT 1 FROM ${jobTable} WHERE queue = ${queue} AND ${isLaned} AND lane = asked.name
            ORDER BY lane, priority, sequence LIMIT asked.taken + asked.quota + 1
          ) AS counted
        ) AS waiting
        FROM asked
        UNION ALL
        SELECT NULL, json_agg(json_build_array(id, row, priority, sequence::text) ORDER BY priority, sequence)::text, 0
        FROM free
      `;
      for (const row of rows) {
        const lane = row.ord === null ? (isFreeAsked ? open.free : undefined) : asked[Number(row.ord)];
        if (lane !== undefined) {
          lane.jobs = JSON.parse(row.jobs ?? '[]') as ReadonlyArray<WaitingJob>;
          lane.last = lane.jobs.at(-1) ?? lane.last;
          lane.waiting = Number(row.waiting);
          lane.isPassed = lane.jobs.length === 0;
        }
      }
    });
  }

  /** Stores what became of the lanes. */
  function close(open: OpenLanes): Effect.Effect<void, SqlError.SqlError> {
    const { at, byName, queue } = open;
    const changed = [...byName.values()].filter((lane) => lane.isChanged);
    const input = changed.map((lane) => {
      const endsAt = restEndsAt(lane.rate);
      const isKept = lane.isWaiting || lane.isPaused || lane.limits !== undefined;
      return {
        name: lane.name,
        is_gone: !isKept && endsAt <= at,
        is_waiting: lane.isWaiting,
        turn: lane.turn,
        held_until: lane.heldUntil,
        ends_at: isKept ? undefined : endsAt,
        rate_started_at: lane.rate.startedAt,
        rate_count: lane.rate.count,
        rate_ends_at: lane.rate.endsAt ?? 0,
        stopped_until: lane.rate.stoppedUntil,
        is_paused: lane.isPaused,
        limits: lane.limits === undefined ? undefined : JSON.stringify(lane.limits),
      };
    });
    changed.forEach((lane) => {
      lane.isChanged = false;
    });
    const firstTurn =
      open.knownTurn === 0
        ? open.firstTurn
        : Math.min(open.knownTurn + 1, open.turn + 1, ...[...byName.values()].flatMap(({ turn }) => turn ?? []));
    return Effect.asVoid(sql`
      WITH input AS MATERIALIZED (
        SELECT * FROM json_to_recordset(${JSON.stringify(input)}::json) AS i(name text COLLATE "C", is_gone boolean,
          is_waiting boolean, turn bigint, held_until bigint, ends_at bigint, rate_started_at bigint, rate_count bigint,
          rate_ends_at bigint, stopped_until bigint, is_paused boolean, limits text)
      ),
      -- With those of which nothing is left since their rate or stop is over.
      gone AS (
        DELETE FROM ${laneTable} WHERE ctid = ANY(ARRAY(
          SELECT l.ctid FROM input AS i CROSS JOIN LATERAL (
            SELECT ctid FROM ${laneTable} WHERE queue = ${queue} AND name = i.name OFFSET 0
          ) AS l WHERE i.is_gone
          UNION ALL (
            SELECT l.ctid FROM ${laneTable} AS l WHERE l.queue = ${queue} AND l.ends_at <= ${at}
            AND NOT EXISTS (SELECT 1 FROM input AS i WHERE i.name = l.name)
            ORDER BY l.ends_at LIMIT ${BATCH}
          )
        ))
      ),
      kept AS (
        INSERT INTO ${laneTable} (queue, name, is_waiting, turn, held_until, ends_at, rate_started_at, rate_count,
          rate_ends_at, stopped_until, is_paused, limits)
        SELECT ${queue}, name, is_waiting, turn, held_until, ends_at, rate_started_at, rate_count, rate_ends_at,
          stopped_until, is_paused, limits
        FROM input WHERE NOT is_gone
        ON CONFLICT (queue, name) DO UPDATE SET is_waiting = EXCLUDED.is_waiting, turn = EXCLUDED.turn,
          held_until = EXCLUDED.held_until, ends_at = EXCLUDED.ends_at, rate_started_at = EXCLUDED.rate_started_at,
          rate_count = EXCLUDED.rate_count, rate_ends_at = EXCLUDED.rate_ends_at, stopped_until = EXCLUDED.stopped_until, is_paused = EXCLUDED.is_paused,
          limits = EXCLUDED.limits
      )
      UPDATE ${queueTable} SET lane_turn = ${open.turn}, lane_free_turn = ${open.free.turn ?? 0},
        lane_first_turn = ${firstTurn}
      WHERE name = ${queue}
    `);
  }

  /** When time lets the first of the lanes go on that it holds back. Undefined if there is none. */
  function nextHeld(queue: string): Effect.Effect<number | undefined, SqlError.SqlError> {
    return Effect.map(
      sql<{ readonly held_until: Int }>`
        SELECT held_until FROM ${laneTable} WHERE queue = ${queue} AND held_until IS NOT NULL ORDER BY held_until LIMIT 1
      `,
      ([row]) => optionalNumber(row?.held_until ?? null),
    );
  }

  /** The names of the lanes with waiting jobs. Goes from one to the next in the index, and not through all jobs. */
  function waitingLanes(queue: string, after: string, limit: number): Statement.Fragment {
    const next = (from: Statement.Fragment) => sql`
      SELECT lane FROM ${jobTable} WHERE queue = ${queue} AND ${isLaned} AND lane > ${from} ORDER BY lane LIMIT 1
    `;
    return sql`
      WITH RECURSIVE names AS (
        SELECT (${next(sql`${after}`)}) AS name, 1 AS n
        UNION ALL
        SELECT (${next(sql`names.name`)}), n + 1 FROM names WHERE names.name IS NOT NULL AND n < ${limit}
      )
      SELECT name FROM names WHERE name IS NOT NULL LIMIT ${limit}
    `;
  }

  /** Locks the row of a queue, which is made if there is none, and brings its lanes up to date. */
  function lockLanes(
    queue: string,
    at: number,
    names: ReadonlyArray<string> = [],
  ): Effect.Effect<OpenLanes, SqlError.SqlError> {
    return Effect.gen(function* () {
      yield* sql`INSERT INTO ${queueTable} (name) VALUES (${queue}) ON CONFLICT (name) DO NOTHING`;
      const [row] = yield* sql<LaneQueueRow>`
        SELECT lane_channel, lane_limits, lane_turn, lane_free_turn, lane_first_turn, ${yield* preferIndexes} AS settings
        FROM ${queueTable} WHERE name = ${queue} FOR UPDATE
      `;
      const open = openLanes(queue, row ?? {}, at);
      yield* look(open, 0, names);
      return open;
    });
  }

  /** Changes what a lane has of its own. Returns whether that lets it go on, now or later. */
  function changeLane(
    queue: string,
    name: string,
    at: number,
    f: (lane: Lane) => void,
  ): Effect.Effect<boolean, SqlError.SqlError> {
    return Effect.gen(function* () {
      const open = yield* lockLanes(queue, at, [name]);
      const lane = open.byName.get(name);
      if (lane === undefined) {
        return false;
      }
      f(lane);
      lane.isChanged = true;
      placeLane(open, lane, at);
      yield* close(open);
      return lane.turn !== undefined || lane.heldUntil !== undefined;
    });
  }

  /** Gives all lanes that have none of their own other limits, and each its place by them. */
  function setLimits(queue: string, limits: StoredLaneLimits, at: number): Effect.Effect<void, SqlError.SqlError> {
    return Effect.gen(function* () {
      const open = yield* lockLanes(queue, at);
      yield* close(open);
      const text = storedLimits(limits);
      if ((storedLimits(open.limits) ?? '{}') === (text ?? '{}')) {
        return;
      }
      yield* sql`UPDATE ${queueTable} SET lane_limits = ${text ?? null} WHERE name = ${queue}`;
      open.limits = limits;
      let after = '';
      let isLast = false;
      while (!isLast) {
        const rows: ReadonlyArray<{ readonly name: string }> = yield* sql<{ readonly name: string }>`
          ${waitingLanes(queue, after, PLACED)}
        `;
        open.byName.clear();
        yield* load(open, 0, { isClaim: false, withChanges: false, names: rows.map(({ name }) => name) });
        for (const { name } of rows) {
          const lane = open.byName.get(name);
          if (lane !== undefined) {
            lane.isChanged = true;
            placeLane(open, lane, at);
          }
        }
        yield* close(open);
        after = rows.at(-1)?.name ?? after;
        isLast = rows.length < PLACED;
      }
    });
  }

  return { openLanes, look, take, close, nextHeld, changeLane, setLimits, waitingLanes, preferIndexes };
}

export function laneOperations(internals: PostgresInternals): LaneOperations {
  const { begin, jobTable, laneTable, now, queueTable, sql, wake } = internals;
  const { changeLane, waitingLanes } = makeLanes(internals);
  const isLaned = sql.literal(`state = '${LANED}'`);
  const isActiveJob = sql.literal(isActive('state'));

  /** Changes what a lane has of its own, and wakes a worker if that lets it go on, now or later. */
  const change = (queue: string, name: string, action: string, f: (lane: Lane, at: number) => void) =>
    run(
      sql.withTransaction(
        Effect.gen(function* () {
          const at = yield* begin;
          if (yield* changeLane(queue, name, at, (lane) => f(lane, at))) {
            yield* wake(queue);
          }
        }),
      ),
      action,
    );

  /** Reads what there is of the lanes that a query finds the names of. */
  const describe = (queue: string, names: Statement.Fragment) =>
    run(
      sql<
        StoredLaneRow & {
          readonly at: Int;
          readonly lane_limits: string | null;
          readonly waiting: Int;
          readonly active: Int;
        }
      >`
        WITH found AS MATERIALIZED (${names})
        SELECT ${now} AS at, (SELECT lane_limits FROM ${queueTable} WHERE name = ${queue}) AS lane_limits, found.name,
          l.turn, l.held_until, l.rate_started_at, l.rate_count, l.rate_ends_at, l.stopped_until, l.is_paused, l.limits,
          (SELECT count(*) FROM ${jobTable} WHERE queue = ${queue} AND ${isLaned} AND lane = found.name) AS waiting,
          (SELECT count(*) FROM ${jobTable} WHERE queue = ${queue} AND ${isActiveJob} AND lane = found.name) AS active
        FROM found LEFT JOIN LATERAL (
          SELECT * FROM ${laneTable} WHERE queue = ${queue} AND name = found.name OFFSET 0
        ) AS l ON true
        ORDER BY found.name
      `,
      'read lanes',
    ).pipe(
      Effect.map((rows) =>
        rows.map((row): StoredLane => {
          const { isPaused, limits, rate } = readLane(row);
          return {
            lane: row.name,
            waiting: Number(row.waiting),
            active: Number(row.active),
            isPaused,
            limits,
            rateLimitDelay: rateLimitDelay(limits ?? parseLimits(row.lane_limits) ?? {}, rate, Number(row.at)),
          };
        }),
      ),
    );

  return {
    setLaneLimits: (queue, name, limits) =>
      change(queue, name, 'set the limits of a lane', (lane) => {
        lane.limits = limits === undefined ? undefined : wholeLimits(limits);
      }),
    pauseLane: (queue, name) =>
      change(queue, name, 'pause a lane', (lane) => {
        lane.isPaused = true;
      }),
    resumeLane: (queue, name) =>
      change(queue, name, 'resume a lane', (lane) => {
        lane.isPaused = false;
      }),
    rateLimitLane: (queue, name, durationMs) =>
      change(queue, name, 'stop a lane', (lane, at) => {
        stopLane(lane, durationMs, at);
      }),
    clearLaneRateLimit: (queue, name) =>
      change(queue, name, 'clear the rate limit of a lane', (lane) => {
        lane.rate = NO_RATE;
      }),
    getLane: (queue, name) =>
      Effect.map(
        describe(queue, sql`SELECT ${name}::text COLLATE "C" AS name`),
        ([lane]) =>
          lane ?? { lane: name, waiting: 0, active: 0, isPaused: false, limits: undefined, rateLimitDelay: 0 },
      ),
    listLanes: (queue, { after = '', limit }) => describe(queue, waitingLanes(queue, after, limit)),
  };
}

/** Stops a lane for a time, unless it is stopped for longer. */
export function stopLane(lane: Pick<Lane, 'rate'>, durationMs: number, at: number): void {
  lane.rate = { ...lane.rate, stoppedUntil: Math.max(lane.rate.stoppedUntil, at + whole(durationMs)) };
}

/** Limits as they are stored, in whole numbers. */
export function wholeLimits({ concurrency, rate }: StoredLaneLimits): StoredLaneLimits {
  return {
    ...(concurrency === undefined ? {} : { concurrency: Math.floor(concurrency) }),
    ...(rate === undefined
      ? {}
      : { rate: { max: Math.floor(rate.max), durationMs: Math.max(1, whole(rate.durationMs)) } }),
  };
}

export function parseLimits(text: string | null | undefined): StoredLaneLimits | undefined {
  return text === null || text === undefined ? undefined : (JSON.parse(text) as StoredLaneLimits);
}

/** The text for limits, or undefined for none at all. */
function storedLimits(limits: StoredLaneLimits): string | undefined {
  const text = JSON.stringify(wholeLimits(limits));
  return text === '{}' ? undefined : text;
}

function makeLane(name: string | undefined): Lane {
  return {
    name,
    limits: undefined,
    isPaused: false,
    rate: NO_RATE,
    active: 0,
    isWaiting: false,
    turn: undefined,
    heldUntil: undefined,
    isChanged: false,
    jobs: [],
    taken: 0,
    waiting: 0,
    last: undefined,
    isPassed: false,
  };
}

function readLane(row: StoredLaneRow): Lane {
  return {
    ...makeLane(row.name),
    limits: parseLimits(row.limits),
    isPaused: row.is_paused === true,
    rate: {
      stoppedUntil: Number(row.stopped_until ?? 0),
      startedAt: Number(row.rate_started_at ?? 0),
      count: Number(row.rate_count ?? 0),
      endsAt: Number(row.rate_ends_at ?? 0),
    },
    turn: optionalNumber(row.turn),
    heldUntil: optionalNumber(row.held_until),
  };
}

function limitsOf(open: OpenLanes, lane: Lane): StoredLaneLimits {
  return lane.name === undefined ? {} : (lane.limits ?? open.limits);
}

/**
 * Goes through the changes to the lanes that were read, whose jobs are counted as they are after the last one. A lane gets
 * its place at the change that made a job of it one that may run, unless it lost it again after that.
 */
function replay(open: OpenLanes, changes: ReadonlyMap<Lane, ReadonlyArray<Change>>): void {
  const all = [...changes].flatMap(([lane, list]) => list.map((change) => ({ lane, change })));
  const firstOf = new Map<number, number>();
  for (const { change } of all) {
    const [id, , , , statement] = change;
    firstOf.set(statement, Math.min(id, firstOf.get(statement) ?? Infinity));
  }
  const order = ([id, , , , statement, ...place]: Change) => [firstOf.get(statement) ?? id, ...place, id];
  all.sort((a, b) => {
    const other = order(b.change);
    return order(a.change).reduce((found, part, i) => found || part - (other[i] ?? 0), 0);
  });
  // Counted back from the last one.
  const counts = new Map<Lane, Pick<Lane, 'waiting' | 'active'>>();
  const steps = all.toReversed().map(({ change: [, waitingBy, activeBy, changedAt], lane }) => {
    const { active, waiting } = counts.get(lane) ?? lane;
    counts.set(lane, { waiting: waiting - waitingBy, active: active - activeBy });
    return { lane, changedAt, waiting, active };
  });
  const joined = new Set<Lane>();
  for (const { active, changedAt, lane, waiting } of steps.toReversed()) {
    // Not before the last claim, which such a change may have come after.
    const at = Math.max(changedAt, lane.rate.startedAt);
    const { canGoOn, heldUntil } = standingOf(open, lane, at, { isWaiting: waiting > 0, active });
    lane.heldUntil = heldUntil;
    if (!canGoOn) {
      lane.turn = undefined;
      joined.delete(lane);
    } else if (lane.turn === undefined) {
      joined.add(lane);
    }
  }
  joined.forEach((lane) => {
    lane.turn = ++open.turn;
  });
}

/** Gives the lanes their place that time held back until now, those that it let go on first before the others. */
function release(open: OpenLanes): void {
  [...open.byName.values()]
    .flatMap((lane) =>
      lane.heldUntil === undefined || lane.heldUntil > open.at ? [] : [[lane.heldUntil, lane] as const],
    )
    .sort(([a, lane], [b, other]) => a - b || compareCodePoints(lane.name ?? '', other.name ?? ''))
    .forEach(([, lane]) => {
      placeLane(open, lane, open.at);
    });
}

/** Puts a lane where it belongs: behind the others if a job of it can be claimed and it has no turn yet, or nowhere. */
function placeLane(open: OpenLanes, lane: Lane, at: number): void {
  const { canGoOn, heldUntil } = standingOf(open, lane, at, lane);
  lane.heldUntil = heldUntil;
  lane.turn = canGoOn ? (lane.turn ?? ++open.turn) : undefined;
  lane.isChanged = true;
}

/** Whether a job of a lane can be claimed, and until when time holds it back. */
function standingOf(
  open: OpenLanes,
  lane: Lane,
  at: number,
  { active, isWaiting }: Pick<Lane, 'active' | 'isWaiting'>,
): { readonly canGoOn: boolean; readonly heldUntil: number | undefined } {
  const limits = limitsOf(open, lane);
  const delay = rateLimitDelay(limits, lane.rate, at);
  if (!isWaiting || lane.isPaused || delay > 0) {
    return { canGoOn: false, heldUntil: isWaiting && !lane.isPaused ? at + delay : undefined };
  }
  return { canGoOn: roomFor(limits, lane.rate, active, at) > 0, heldUntil: undefined };
}

/** The lanes that were read and that a claim can take from, in the order of their turns. */
function line({ byName }: OpenLanes): ReadonlyArray<Lane> {
  return [...byName.values()].filter((lane) => lane.turn !== undefined).sort(byTurn);
}

function byTurn(a: Lane, b: Lane): number {
  return (a.turn ?? 0) - (b.turn ?? 0);
}

/** Whether there may be other lanes with a turn. */
function isMore({ hasChanges, knownTurn }: OpenLanes): boolean {
  return hasChanges || (knownTurn > 0 && knownTurn < Infinity);
}

/** Whether a claim leaves lanes that another one can take from. */
export function hasLeft(open: OpenLanes): boolean {
  return isMore(open) || line(open).length > 0;
}

/** Takes jobs that are locked from the lanes in turn, up to `count` in all, or to the first lane that has none locked. */
function serve(open: OpenLanes, lanes: ReadonlyArray<Lane>, count: number, taken: Array<WaitingJob>): void {
  const next = [...lanes];
  for (const lane of next) {
    const [job, ...jobs] = lane.jobs;
    if (job === undefined || taken.length >= count || (lane.turn ?? Infinity) > open.knownTurn) {
      return;
    }
    taken.push(job);
    lane.jobs = jobs;
    lane.taken += 1;
    lane.active += 1;
    lane.isChanged = true;
    lane.isWaiting = lane.name === undefined || lane.waiting > lane.taken;
    const { rate } = limitsOf(open, lane);
    if (rate !== undefined) {
      lane.rate = countClaim(rate, lane.rate, open.at);
    }
    lane.turn = undefined;
    placeLane(open, lane, open.at);
    if (lane.turn !== undefined) {
      next.push(lane);
    }
  }
}
