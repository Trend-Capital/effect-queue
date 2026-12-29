import { Effect } from 'effect';
import type { SqlError, Statement } from 'effect/sql';
import { JobState, QueueEventType } from '../../job/job.type.ts';
import { sumBatches, whole } from '../backend.util.ts';
import type {
  ControlOperations,
  EditResult,
  PromoteResult,
  RemoveResult,
  RetryResult,
} from '../contract/control.type.ts';
import { isReporterQueue, STAND_IN_PREFIX } from '../link.util.ts';
import type { QueueBackendError } from '../queue-backend.service.ts';
import { inStoredState, parseNext, retryGrown, run, stateOf, storedStates, tagColumns } from './internal.postgres.ts';
import type {
  IndexedRow,
  Int,
  KeyRow,
  LockedJob,
  ParentRow,
  PostgresInternals,
  TreeGrownError,
  TreeJob,
} from './internal.postgres.ts';

/** Jobs changed by one transaction. */
const CHUNK = 500;
/** Jobs looked for at a time. Their ids are kept here until their turn comes. */
const SCAN = 20_000;

/** The order in which a state's jobs are gone through: that of its index. */
const ORDER: Record<Exclude<JobState, JobState.ACTIVE>, string> = {
  [JobState.WAITING]: 'priority, sequence',
  [JobState.WAITING_CHILDREN]: 'priority, sequence',
  [JobState.DELAYED]: 'process_at',
  [JobState.COMPLETED]: 'finish_sequence',
  [JobState.FAILED]: 'finish_sequence',
  [JobState.CANCELLED]: 'finish_sequence',
};

type FoundJob = Pick<TreeJob, 'id'> & {
  /** Its parent has to be told, so it needs a transaction of its own: see the lock order in `docs/design.md`. */
  readonly is_alone: boolean;
};

/** Which jobs a call for many of them is about. */
type Selection = {
  readonly queue: string;
  readonly states: ReadonlyArray<keyof typeof ORDER>;
  /** Holds for no job that is there only because of the call, or it might never end. */
  readonly condition: Statement.Fragment;
  /** Tells which jobs need a transaction of their own. */
  readonly isAlone: Statement.Fragment;
  readonly limit?: number | undefined;
};

export function controlOperations(internals: PostgresInternals): ControlOperations {
  const {
    answer,
    begin,
    changeRecord,
    childTable,
    deleteJobs,
    dropKept,
    emit,
    findCarriedOver,
    indexJobs,
    inIds,
    inLine,
    jobTable,
    keyTable,
    lockJob,
    lockKeys,
    lockTree,
    names,
    now,
    placeDue,
    removeAllLocked,
    removeJob,
    removeLocked,
    settleKey,
    sql,
    trimEvents,
    unindexJobs,
    wake,
  } = internals;

  /** Wakes a worker for a job that was locked: it may be due sooner now, and a claim meanwhile has passed over it. */
  function wakeAfter({ queue, state }: LockedJob): Effect.Effect<void, SqlError.SqlError> {
    return stateOf(state) === JobState.WAITING || state === JobState.DELAYED ? wake(queue) : Effect.void;
  }

  /** Changes a job that is not active. */
  function edit<A extends EditResult>(
    queue: string,
    id: string,
    action: string,
    f: (job: LockedJob, at: number) => Effect.Effect<A, SqlError.SqlError>,
  ): Effect.Effect<A | 'active' | 'not-found', QueueBackendError> {
    return run(
      sql.withTransaction(
        Effect.gen(function* (): Effect.fn.Return<A | 'active' | 'not-found', SqlError.SqlError> {
          const at = yield* begin;
          const job = yield* lockJob({ queue, id });
          if (job === undefined) {
            return 'not-found';
          }
          if (job.state === JobState.ACTIVE) {
            return 'active';
          }
          const result = yield* f(job, at);
          yield* wakeAfter(job);
          return result;
        }),
      ),
      action,
    );
  }

  function setOn({ id, queue }: LockedJob, values: Statement.Fragment): Effect.Effect<'changed', SqlError.SqlError> {
    return Effect.as(sql`UPDATE ${jobTable} SET ${values} WHERE queue = ${queue} AND id = ${id}`, 'changed');
  }

  /** What to set on a job to make it as if it had never run, and to take it from its holder if it has one. */
  const reset = sql`state = CASE WHEN pending_children > 0 THEN 'waiting-children' ELSE ${inLine} END, attempts_made = 0,
    stalled_count = 0, finished_at = NULL, finish_sequence = NULL, cancel_reason = NULL, result = NULL, error = NULL,
    is_awaited = NULL, lock_token = NULL, lock_expires_at = NULL,
    options = CASE WHEN attempts_started = 0 THEN options ELSE (options::jsonb || jsonb_build_object(
      'startsBefore', attempts_started - COALESCE(json_array_length(waits::json), 0)))::text END,
    failed_reason = CASE WHEN state = 'cancelled' THEN NULL ELSE failed_reason END`;

  const reopened = (id: string, pending: Int) => ({
    type: Number(pending) > 0 ? QueueEventType.WAITING_CHILDREN : QueueEventType.ADDED,
    jobId: id,
  });

  /** Puts a job that is locked back in line, or to wait for its children again, and makes its parent wait for it. */
  function reopen(queue: string, job: ParentRow, at: number): Effect.Effect<void, SqlError.SqlError> {
    return Effect.gen(function* () {
      yield* sql`UPDATE ${jobTable} SET ${reset} WHERE queue = ${queue} AND id = ${job.id}`;
      yield* emit(queue, at, [reopened(job.id, job.pending_children)]);
      if (Number(job.pending_children) === 0) {
        yield* wake(queue);
      }
      const isCause = sql`(r.state = 'failed' AND r.on_failure = 'fail')`;
      const parent = yield* changeRecord(queue, job, {
        // Not if the parent has the outcome of the job, and may be reading it, or has used it: then it waits for children
        // that its handler added after that.
        condition: sql`r.state <> 'pending' AND (${isCause} OR NOT (
          (r.state = 'completed' AND p.state IN ('waiting', 'laned', 'delayed', 'active'))
          OR ${Number(job.child_position)} < COALESCE((p.waits::json -> -1 ->> 'from')::integer, 0)
        ))`,
        pending: sql`1`,
        failed: sql`CASE WHEN ${isCause} THEN -1 ELSE 0 END`,
        changes: (isRecord) => [
          sql`UPDATE ${childTable} SET state = 'pending', value = NULL, error = NULL WHERE ${isRecord}`,
        ],
      });
      const isReopened = isReporterQueue(parent?.queue ?? '')
        ? parent?.state !== JobState.WAITING_CHILDREN
        : parent?.child_state === 'failed' &&
          parent.on_failure === 'fail' &&
          parent.state === JobState.FAILED &&
          Number(parent.failed_children) === 0;
      if (parent !== undefined && isReopened) {
        yield* reopen(parent.queue, parent, at);
      }
    });
  }

  /**
   * Lets a job that is locked run although children have failed it, if none of those is there any more to be retried.
   * Returns false if one is. It finds their failures among the outcomes then, as if they had been added with `ignore`.
   */
  function excuseGoneChildren({ id, queue }: LockedJob): Effect.Effect<boolean, SqlError.SqlError> {
    const isCause = sql`c.parent_queue = ${queue} AND c.parent_id = ${id} AND c.state = 'failed' AND c.on_failure = 'fail'`;
    return Effect.gen(function* () {
      const excused = yield* sql`
        UPDATE ${childTable} AS c SET on_failure = 'ignore'
        WHERE ${isCause} AND NOT EXISTS (
          SELECT 1 FROM ${childTable} AS c LEFT JOIN ${jobTable} AS j
            ON j.queue = c.queue AND j.id = c.id AND j.parent_queue = c.parent_queue AND j.parent_id = c.parent_id
          WHERE ${isCause} AND (j.id IS NOT NULL OR starts_with(c.queue, ${STAND_IN_PREFIX}))
        )
        RETURNING c.position
      `;
      if (excused.length > 0) {
        yield* sql`UPDATE ${jobTable} SET failed_children = 0 WHERE queue = ${queue} AND id = ${id}`;
      }
      return excused.length > 0;
    });
  }

  function retryJob(queue: string, id: string): Effect.Effect<RetryResult, SqlError.SqlError> {
    return sql.withTransaction(
      Effect.gen(function* (): Effect.fn.Return<RetryResult, SqlError.SqlError> {
        const at = yield* begin;
        const job = yield* lockJob({ queue, id });
        if (job === undefined) {
          return 'not-found';
        }
        if (job.finished_at === null) {
          yield* wakeAfter(job);
          return 'unfinished';
        }
        if (Number(job.failed_children) > 0 && !(yield* excuseGoneChildren(job))) {
          return 'failed-by-child';
        }
        yield* reopen(queue, job, at);
        return 'retried';
      }),
    );
  }

  /** The moment a call for many jobs begins, and the last sequence number given out by then. */
  const startOfCall = Effect.map(
    sql<{ readonly now: Int; readonly last: Int }>`
      SELECT ${now} AS now, last_value AS last FROM ${sql(names.sequence)}
    `,
    ([row]) => ({ startedAt: Number(row?.now ?? 0), last: String(row?.last ?? 0) }),
  );

  function find(
    { condition, isAlone, queue, states }: Selection,
    limit: number,
  ): Effect.Effect<ReadonlyArray<FoundJob>, SqlError.SqlError> {
    // One statement for all states, or a job could move from one that is still to be read to one that was.
    return sql`${sql.join(
      ' UNION ALL ',
      false,
    )(
      states.flatMap((state) =>
        inStoredState(state).map(
          (isStored) => sql`(
            SELECT id, ${isAlone} AS is_alone FROM ${jobTable}
            WHERE queue = ${queue} AND ${sql.literal(isStored)} AND ${condition}
            ORDER BY ${sql.literal(ORDER[state])}
            LIMIT ${Math.min(SCAN, limit)}
          )`,
        ),
      ),
    )}` as Effect.Effect<ReadonlyArray<FoundJob>, SqlError.SqlError>;
  }

  /**
   * The jobs of a selection among these that still match it, locked in the order for that. It says whether they are those
   * that need a transaction of their own. One of them may be gone, and its id in use again, or have been here before.
   */
  function lockThose({ condition, isAlone, queue, states }: Selection, ids: ReadonlyArray<string>, areAlone = false) {
    return sql<LockedJob>`
      SELECT queue, id, state, options, deduplication_id, parent_queue, parent_id, child_position, is_awaited,
        pending_children, failed_children, release_delay, waits, finished_at
      FROM ${jobTable}
      WHERE queue = ${queue} AND ${inIds(ids)} AND state IN (${sql.literal(states.flatMap(storedStates).join(', '))})
      AND ${condition} AND (${isAlone}) = ${areAlone}
      ORDER BY abs(sequence) DESC
      FOR UPDATE
    `;
  }

  /**
   * Deals with every job of a selection, until none is left. `together` takes many in one transaction, and `alone` those
   * that need one each. Those come first: a child has to be retried before a parent that ended after it. `together` checks
   * again whether a job is one of the selection, and returns how many were.
   */
  function forEachJob<E>(
    selection: Selection,
    {
      alone,
      together,
    }: {
      readonly together: (ids: ReadonlyArray<string>) => Effect.Effect<number, E>;
      /** Gets a job that is locked, and still one of the selection. */
      readonly alone: (job: LockedJob, at: number) => Effect.Effect<void, E>;
    },
  ): Effect.Effect<number, E | SqlError.SqlError> {
    const limit = Math.floor(selection.limit ?? Infinity);
    let found: ReadonlyArray<FoundJob> = [];
    return limit <= 0
      ? Effect.succeed(0)
      : sumBatches((done) =>
          Effect.gen(function* () {
            if (found.length === 0) {
              // Each stored state has a limit of its own there.
              found = (yield* find(selection, limit - done)).slice(0, limit - done);
            }
            const chunk = found.slice(0, CHUNK);
            found = found.slice(CHUNK);
            if (chunk.length === 0) {
              return { count: 0, isLast: true };
            }
            let count = 0;
            for (const { id } of chunk.filter((job) => job.is_alone)) {
              count += yield* sql.withTransaction(
                Effect.gen(function* () {
                  const at = yield* begin;
                  const [job] = yield* lockThose(selection, [id], true);
                  return job === undefined ? 0 : yield* Effect.as(alone(job, at), 1);
                }),
              );
            }
            const ids = chunk.filter((job) => !job.is_alone).map((job) => job.id);
            count += ids.length === 0 ? 0 : yield* together(ids);
            return { count, isLast: done + count >= limit };
          }),
        );
  }

  /** Removes the jobs of a selection. `key` says what becomes of a deduplication key: `stays`, or its next dispatch is `added` or `dropped`. */
  function removeAll(
    selection: Selection,
    key: 'stays' | 'added' | 'dropped',
  ): Effect.Effect<number, SqlError.SqlError> {
    return forEachJob(selection, {
      together: (ids) => Effect.map(removeThose(selection, ids, key), (removed) => removed.length),
      alone: removeLocked,
    });
  }

  function removeThose(
    selection: Selection,
    ids: ReadonlyArray<string>,
    key: 'stays' | 'added' | 'dropped',
  ): Effect.Effect<ReadonlyArray<string>, SqlError.SqlError> {
    const { queue } = selection;
    return sql.withTransaction(
      Effect.gen(function* () {
        const at = yield* begin;
        const jobs = yield* lockThose(selection, ids);
        if (jobs.length === 0) {
          return [];
        }
        const removed = new Set(jobs.map((job) => job.id));
        if (key !== 'stays') {
          const keys = yield* lockKeys(queue, jobs);
          if (key === 'dropped' && keys.length > 0) {
            // Only those that the job still holds: a key can be released before its job is gone.
            const held = jobs.flatMap((job) =>
              job.deduplication_id === null ? [] : [{ id: job.deduplication_id, job_id: job.id }],
            );
            const dropped = yield* sql<Pick<KeyRow, 'next'>>`
              DELETE FROM ${keyTable} AS k USING json_to_recordset(${JSON.stringify(held)}::json) AS h(id text, job_id text)
              WHERE k.queue = ${queue} AND k.id = h.id AND k.job_id = h.job_id
              RETURNING k.next
            `;
            for (const { next } of dropped) {
              yield* next === null ? Effect.void : dropKept(queue, parseNext(next));
            }
          } else {
            yield* Effect.forEach(jobs, (job) => settleKey(queue, job, at, true), { discard: true });
          }
        }
        yield* deleteJobs(queue, sql`queue = ${queue} AND ${inIds([...removed])}`);
        // In the order they were found in, which is that of their index.
        const inOrder = ids.filter((id) => removed.has(id));
        if (key !== 'stays') {
          yield* answer(queue, jobs, { state: 'removed' });
          yield* emit(
            queue,
            at,
            inOrder.map((jobId) => ({ type: QueueEventType.REMOVED, jobId })),
          );
        }
        return inOrder;
      }),
    );
  }

  const hasWaitingParent = sql`(parent_id IS NOT NULL AND finished_at IS NULL)`;
  const none = sql`false`;

  return {
    promote: (queue, id) =>
      run(
        sql.withTransaction(
          Effect.gen(function* (): Effect.fn.Return<PromoteResult, SqlError.SqlError> {
            const at = yield* begin;
            const job = yield* lockJob({ queue, id });
            if (job === undefined) {
              return 'not-found';
            }
            yield* wakeAfter(job);
            if (job.state !== JobState.DELAYED) {
              return 'not-delayed';
            }
            yield* setOn(job, placeDue(at, 0));
            yield* emit(queue, at, [{ type: QueueEventType.ADDED, jobId: id }]);
            return 'promoted';
          }),
        ),
        'promote a job',
      ),

    changeDelay: (queue, id, delayMs) =>
      edit(queue, id, 'change the delay of a job', (job, at) =>
        Effect.gen(function* () {
          if (job.finished_at !== null) {
            return 'finished';
          }
          const delay = whole(delayMs);
          if (job.state === JobState.WAITING_CHILDREN) {
            return yield* setOn(job, sql`release_delay = ${delay}`);
          }
          yield* setOn(job, placeDue(at, delay));
          if (delay > 0) {
            yield* emit(queue, at, [{ type: QueueEventType.DELAYED, jobId: id, detail: String(delay) }]);
          } else if (job.state === JobState.DELAYED) {
            yield* emit(queue, at, [{ type: QueueEventType.ADDED, jobId: id }]);
          }
          return 'changed';
        }),
      ),

    changePriority: (queue, id, priority) =>
      edit(queue, id, 'change the priority of a job', (job) =>
        job.finished_at === null ? setOn(job, sql`priority = ${Math.floor(priority)}`) : Effect.succeed('finished'),
      ),

    updatePayload: (queue, id, data, tags) =>
      edit(queue, id, 'update the payload of a job', (job) =>
        tags === undefined
          ? setOn(job, sql`data = ${data}`)
          : Effect.gen(function* () {
              const { metadata = null, terms = null } = tagColumns(tags);
              const [old] = yield* sql<IndexedRow>`
                SELECT id, terms, created_at, sequence FROM ${jobTable} WHERE queue = ${queue} AND id = ${id}
              `;
              if (old !== undefined && old.terms !== terms) {
                yield* unindexJobs(queue, [old]);
                yield* indexJobs(queue, [{ ...old, terms }]);
              }
              return yield* setOn(job, sql`data = ${data}, metadata = ${metadata}, terms = ${terms}`);
            }),
      ),

    remove: (queue, id, { children = false } = {}) =>
      run(
        children
          ? sql
              .withTransaction(
                Effect.gen(function* (): Effect.fn.Return<RemoveResult, SqlError.SqlError | TreeGrownError> {
                  const at = yield* begin;
                  const jobs = yield* lockTree(queue, id);
                  const [root, ...below] = jobs;
                  if (root === undefined) {
                    return 'not-found';
                  }
                  if (jobs.some((job) => job.state === JobState.ACTIVE) || (yield* findCarriedOver(jobs)).size > 0) {
                    yield* Effect.forEach(jobs, wakeAfter, { discard: true });
                    return 'active';
                  }
                  yield* removeLocked(root, at);
                  yield* removeAllLocked(below, at);
                  return 'removed';
                }),
              )
              .pipe(retryGrown)
          : removeJob(queue, id),
        'remove a job',
      ),

    removeMany: (queue, ids) => {
      const chunks = Array.from({ length: Math.ceil(ids.length / CHUNK) }, (_, i) =>
        ids.slice(i * CHUNK, (i + 1) * CHUNK),
      );
      const states = Object.keys(ORDER) as Array<keyof typeof ORDER>;
      const selection: Selection = { queue, states, condition: sql`true`, isAlone: hasWaitingParent };
      return run(
        Effect.forEach(chunks, (chunk) =>
          Effect.gen(function* () {
            const found = yield* sql<{ readonly id: string; readonly is_alone: boolean }>`
              SELECT id, ${hasWaitingParent} OR state = 'active' AS is_alone FROM ${jobTable}
              WHERE queue = ${queue} AND ${inIds(chunk)}
            `;
            const isAlone = new Map(found.map((job) => [job.id, job.is_alone]));
            const results: Array<RemoveResult> = [];
            let hasRemoved = false;
            // In order, because removing a job can end others: as many as possible together, up to one that goes alone.
            for (let at = 0; at < chunk.length;) {
              const next = chunk.findIndex((id, i) => i >= at && isAlone.get(id) === true);
              const ids = chunk.slice(at, next === -1 ? undefined : next);
              const removed = new Set(
                ids.length === 0 ? [] : yield* removeThose(selection, [...new Set(ids)], 'added'),
              );
              // The removal of a job may have added one that waited for its key.
              const missing = removed.size > 0 || hasRemoved ? ids.filter((id) => !isAlone.has(id)) : [];
              const added =
                missing.length === 0
                  ? []
                  : yield* sql<{ readonly id: string }>`
                      SELECT id FROM ${jobTable} WHERE queue = ${queue} AND ${inIds(missing)}
                    `;
              const addedIds = new Set(added.map((job) => job.id));
              for (const id of ids) {
                if (removed.delete(id)) {
                  hasRemoved = true;
                  results.push('removed');
                } else {
                  // One that was found and is still there has changed since.
                  const isThere = isAlone.has(id) || (hasRemoved && addedIds.has(id));
                  results.push(isThere ? yield* removeJob(queue, id) : 'not-found');
                }
              }
              const alone = next === -1 ? undefined : chunk[next];
              if (alone !== undefined) {
                results.push(yield* removeJob(queue, alone));
                hasRemoved = true;
              }
              at += ids.length + 1;
            }
            return results;
          }),
        ),
        'remove jobs',
      ).pipe(Effect.map((results) => results.flat()));
    },

    retryJob: (queue, id) => run(retryJob(queue, id), 'retry a job'),

    retryJobs: (queue, { limit, state }) =>
      run(
        Effect.gen(function* () {
          const { last } = yield* startOfCall;
          const selection: Selection = {
            queue,
            states: [state],
            // One that fails again meanwhile gets a higher number, so it is not retried twice.
            condition: sql`failed_children = 0 AND finish_sequence <= ${last}::bigint`,
            isAlone: sql`(parent_id IS NOT NULL)`,
            limit,
          };
          return yield* forEachJob(selection, {
            together: (ids) =>
              sql.withTransaction(
                Effect.gen(function* () {
                  const at = yield* begin;
                  const jobs = new Map((yield* lockThose(selection, ids)).map((job) => [job.id, job]));
                  if (jobs.size > 0) {
                    yield* sql`UPDATE ${jobTable} SET ${reset} WHERE queue = ${queue} AND ${inIds([...jobs.keys()])}`;
                    yield* emit(
                      queue,
                      at,
                      ids.flatMap((id) => {
                        const job = jobs.get(id);
                        return job === undefined ? [] : [reopened(id, job.pending_children)];
                      }),
                    );
                    yield* wake(queue);
                  }
                  return jobs.size;
                }),
              ),
            alone: (job, at) => reopen(queue, job, at),
          });
        }),
        'retry jobs',
      ),

    promoteAll: (queue) =>
      run(
        Effect.gen(function* () {
          const { last, startedAt } = yield* startOfCall;
          const selection: Selection = {
            queue,
            states: [JobState.DELAYED],
            // One that has run since was put back for later by its worker.
            condition: sql`abs(sequence) <= ${last}::bigint AND (processed_at IS NULL OR processed_at <= ${startedAt})`,
            isAlone: none,
          };
          return yield* forEachJob(selection, {
            together: (ids) =>
              sql.withTransaction(
                Effect.gen(function* () {
                  const at = yield* begin;
                  const promoted = new Set((yield* lockThose(selection, ids)).map((job) => job.id));
                  if (promoted.size > 0) {
                    yield* sql`UPDATE ${jobTable} SET ${placeDue(at, 0)} WHERE queue = ${queue} AND ${inIds([...promoted])}`;
                    yield* emit(
                      queue,
                      at,
                      ids.filter((id) => promoted.has(id)).map((jobId) => ({ type: QueueEventType.ADDED, jobId })),
                    );
                    yield* wake(queue);
                  }
                  return promoted.size;
                }),
              ),
            alone: () => Effect.void,
          });
        }),
        'promote jobs',
      ),

    drain: (queue, { delayed = false }) =>
      run(
        Effect.gen(function* () {
          const { last } = yield* startOfCall;
          return yield* removeAll(
            {
              queue,
              states: delayed ? [JobState.WAITING, JobState.DELAYED] : [JobState.WAITING],
              condition: sql`abs(sequence) <= ${last}::bigint`,
              isAlone: hasWaitingParent,
            },
            'dropped',
          );
        }),
        'drain the queue',
      ),

    clean: (queue, { limit, olderThanMs, state }) =>
      run(
        Effect.gen(function* () {
          const { last, startedAt } = yield* startOfCall;
          const before = startedAt - whole(olderThanMs);
          const isFinished = state === JobState.COMPLETED || state === JobState.FAILED || state === JobState.CANCELLED;
          return yield* removeAll(
            {
              queue,
              states: [state],
              condition: isFinished
                ? sql`finished_at <= ${before}`
                : sql`created_at <= ${before} AND abs(sequence) <= ${last}::bigint`,
              isAlone: isFinished ? none : hasWaitingParent,
              limit,
            },
            isFinished ? 'stays' : 'added',
          );
        }),
        'clean jobs',
      ),

    trimEvents: (queue, count) => run(trimEvents(queue, whole(count)), 'trim events'),
  };
}
