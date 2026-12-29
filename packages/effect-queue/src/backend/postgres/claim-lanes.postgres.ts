import { Effect } from 'effect';
import type { SqlError } from 'effect/sql';
import type { JobRecord } from '../../job/job.type.ts';
import type { ClaimOutcome, Limiter } from '../queue-backend.service.ts';
import type { PostgresInternals } from './internal.postgres.ts';
import { hasLeft, makeLanes } from './lanes.postgres.ts';
import type { LaneQueueRow } from './lanes.postgres.ts';
import { limitsOf, makeAdmission } from './limits.postgres.ts';
import type { LimitRow } from './limits.postgres.ts';

/** The steps that claims share. */
export type ClaimSteps = {
  /** Opens a new window of a worker's limiter if the last one is over, and returns how many claims are left in it. */
  readonly openWindow: (
    queue: string,
    limiter: Limiter,
    at: number,
  ) => Effect.Effect<{ readonly left: number; readonly endsAt: number }, SqlError.SqlError>;
  readonly countInWindow: (queue: string, granted: number) => Effect.Effect<unknown, SqlError.SqlError>;
  /** Makes jobs active that are locked, and returns them in the same order. */
  readonly start: (
    jobs: ReadonlyArray<{ readonly id: string; readonly row: string }>,
    at: number,
  ) => Effect.Effect<ReadonlyArray<JobRecord>, SqlError.SqlError>;
};

/**
 * The claims of a queue whose jobs have lanes. They go one at a time: each locks the queue's row, so that it has the lanes
 * and all limits for itself.
 */
export function makeLaneClaim(internals: PostgresInternals) {
  const { jobTable, queueTable, sql, wake } = internals;
  const { admissionOf, limitColumns, promoteDue, readWork, refusal } = makeAdmission(internals);
  const lanes = makeLanes(internals);

  return (
    queue: string,
    { count, limiter }: { readonly count: number; readonly limiter: Limiter | undefined },
    { countInWindow, openWindow, start }: ClaimSteps,
  ): Effect.Effect<ClaimOutcome, SqlError.SqlError> =>
    Effect.gen(function* (): Effect.fn.Return<ClaimOutcome, SqlError.SqlError> {
      const [row] = yield* sql<LimitRow & LaneQueueRow>`
        SELECT ${limitColumns}, q.lane_channel, q.lane_limits, q.lane_turn, q.lane_free_turn, q.lane_first_turn,
          ${yield* lanes.preferIndexes} AS settings
        FROM ${queueTable} AS q WHERE q.name = ${queue} FOR UPDATE
      `;
      if (row === undefined) {
        // The queue was obliterated meanwhile.
        return { _tag: 'Empty', nextDelayedInMs: 0 };
      }
      if (row.is_paused === true) {
        return { _tag: 'Paused' };
      }
      // A statement of its own: its time is one after the lock was taken.
      let work = yield* readWork(queue, limitsOf(row));
      const { at } = work;
      if (work.hasDue) {
        yield* promoteDue(queue, at);
        work = { ...(yield* readWork(queue, limitsOf(row))), at };
      }
      const open = lanes.openLanes(queue, row, at);
      const isLaneReady = yield* lanes.look(open, count);

      /** How long until something is due that this claim could not take. */
      const nextInMs = Effect.map(lanes.nextHeld(queue), (heldUntil) => {
        const next = Math.min(work.hasDue ? at : (work.nextDue ?? Infinity), heldUntil ?? Infinity);
        return next === Infinity ? undefined : Math.max(0, next - at);
      });

      const refused = refusal(row, limiter, { ...work, hasReady: work.hasReady || isLaneReady });
      if (refused !== undefined) {
        yield* lanes.close(open);
        return refused._tag === 'Empty' || refused._tag === 'AtCapacity'
          ? { ...refused, nextDelayedInMs: yield* nextInMs }
          : refused;
      }
      const admission = admissionOf(queue, row, work);
      const window = limiter === undefined ? undefined : yield* openWindow(queue, limiter, at);
      if (window !== undefined && window.left <= 0) {
        yield* lanes.close(open);
        return { _tag: 'RateLimited', retryInMs: Math.max(1, window.endsAt - at) };
      }
      const taken = yield* lanes.take(open, Math.min(count, admission.room, window?.left ?? Infinity));
      yield* lanes.close(open);
      if (window !== undefined) {
        yield* countInWindow(queue, taken.length);
      }
      yield* admission.take(taken.length);
      const [first, ...rest] = yield* start(
        taken.map(([id, place]) => ({ id, row: place })),
        at,
      );
      if (first === undefined) {
        return { _tag: 'Empty', nextDelayedInMs: yield* nextInMs };
      }
      if (admission.capacity > taken.length) {
        yield* wake(
          queue,
          hasLeft(open)
            ? undefined
            : sql`(
                SELECT 1 FROM ${jobTable} WHERE queue = ${queue} AND state = 'waiting' ORDER BY priority, sequence LIMIT 1
              ) IS NOT NULL`,
        );
      }
      return { _tag: 'Claimed', jobs: [first, ...rest] };
    });
}
