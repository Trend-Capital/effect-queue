import { Data, Effect } from 'effect';
import type { SqlError } from 'effect/sql';
import { AttemptOutcome } from '../../job/job-history.type.ts';
import { JobState, QueueEventType } from '../../job/job.type.ts';
import { delayFrom, dueCode, flattenChildren, flattenFlow, LATE_REASON, sumBatches } from '../backend.util.ts';
import type { FlowEntry } from '../backend.util.ts';
import type { AddFlowsResult, ChildPage, DetachResult, FlowOperations, SuspendResult } from '../contract/flow.type.ts';
import { packNote } from '../history.util.ts';
import { LockLostError, QueueBackendError } from '../queue-backend.service.ts';
import type { AddFlowResult, ChildRecord, NewFlow, NewJob, QueueBackendShape } from '../queue-backend.service.ts';
import {
  LANED,
  pairKey,
  parseWaits,
  retryDeadlock,
  retryGrown,
  run,
  tagColumns,
  toRecord,
  TreeGrownError,
} from './internal.postgres.ts';
import type {
  ChildRow,
  FailableRow,
  IndexedRow,
  Int,
  JobRow,
  LockedJob,
  NewEvent,
  ParentRow,
  PostgresInternals,
} from './internal.postgres.ts';

/** Children removed by one transaction. */
const REMOVE_BATCH = 100;

const late = new QueueBackendError({ message: LATE_REASON });

/** Rolls back flows of which a job's id exists. */
class FlowConflictError extends Data.TaggedError('FlowConflictError')<{ readonly entry: FlowEntry }> {}

export function flowOperations(
  internals: PostgresInternals,
): FlowOperations & Pick<QueueBackendShape, 'addFlow' | 'getChildren'> {
  const {
    begin,
    cancelIfAsked,
    changeRecord,
    childTable,
    columns,
    dropLink,
    emit,
    failByChild,
    findCarriedOver,
    held,
    indexJobs,
    jobTable,
    lockAll,
    lockJob,
    readNow,
    removeAllLocked,
    sequence,
    sql,
    stopWaiting,
    treeOf,
    useLanes,
    wake,
    wakeFreed,
    withAttempt,
  } = internals;

  /**
   * Adds jobs of flows, or fails with one whose id exists. The rows go in as one statement and by id, as in `insertJobs`.
   */
  function insertEntries(
    entries: ReadonlyArray<FlowEntry>,
    at: number,
  ): Effect.Effect<void, SqlError.SqlError | FlowConflictError> {
    return Effect.gen(function* () {
      const delayOf = (job: NewJob) => delayFrom(dueCode(job), at);
      const jobs = JSON.stringify(
        entries.map(({ childCount, job, parent, queue }, ord) => ({
          ord,
          queue,
          id: job.id,
          state:
            childCount > 0
              ? 'waiting-children'
              : delayOf(job) > 0
                ? 'delayed'
                : job.options.lane === undefined
                  ? 'waiting'
                  : LANED,
          lane: job.options.lane ?? null,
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
      const laned = entries.filter(({ job }) => job.options.lane !== undefined);
      if (laned.length > 0) {
        yield* useLanes(laned.map(({ queue }) => queue));
      }
      const inserted = yield* sql<IndexedRow & { readonly queue: string }>`
        INSERT INTO ${jobTable} (queue, id, state, data, options, priority, sequence, created_at, process_at,
          trace_context, parent_queue, parent_id, child_position, child_count, pending_children, release_delay, metadata,
          terms, lane)
        SELECT queue, id, state, data, options, priority, sequence, ${at}, process_at,
          trace_context, parent_queue, parent_id, child_position, child_count, child_count, release_delay, metadata, terms, lane
        FROM (
          SELECT *, nextval(${sequence}::regclass) * direction AS sequence FROM (
            SELECT * FROM json_to_recordset(${jobs}::json) AS j(ord integer, queue text, id text, state text, data text,
              options text, priority integer, direction integer, process_at bigint, trace_context text, parent_queue text,
              parent_id text, child_position integer, child_count integer, release_delay bigint, metadata text, terms text, lane text)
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
        return yield* new FlowConflictError({ entry: existing });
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

  /** The roots that exist. Their flows are left out, unless one was added only after this looked. */
  function findRoots(flows: ReadonlyArray<NewFlow>): Effect.Effect<ReadonlySet<string>, SqlError.SqlError> {
    const roots = JSON.stringify(flows.map(({ job, queue }) => ({ queue, id: job.id })));
    return Effect.map(
      sql<{ readonly queue: string; readonly id: string }>`
        SELECT i.queue, i.id FROM json_to_recordset(${roots}::json) AS i(queue text, id text)
        WHERE (SELECT 1 FROM ${jobTable} AS j WHERE j.queue = i.queue AND j.id = i.id) IS NOT NULL
      `,
      (rows) => new Set(rows.map((row) => pairKey(row.queue, row.id))),
    );
  }

  const addFlows = (
    flows: ReadonlyArray<NewFlow>,
    notAfter = Infinity,
  ): Effect.Effect<AddFlowsResult, SqlError.SqlError | QueueBackendError> => {
    const isIn = (roots: ReadonlySet<string>) => (flow: NewFlow) => roots.has(pairKey(flow.queue, flow.job.id));
    const add = Effect.gen(function* () {
      // With one flow, which is the usual case, the insert finds out.
      const existing = flows.length === 1 ? new Set<string>() : yield* findRoots(flows);
      const isDuplicate = flows.map(isIn(existing));
      const added = flows.filter((_, i) => isDuplicate[i] === false);
      if (added.length > 0) {
        yield* sql.withTransaction(
          Effect.gen(function* () {
            const at = yield* begin;
            if (at > notAfter) {
              return yield* late;
            }
            yield* insertEntries(added.flatMap(flattenFlow), at);
            // It may have waited for a transaction that had one of these ids.
            if (notAfter !== Infinity && (yield* readNow) > notAfter) {
              return yield* late;
            }
          }),
        );
      }
      return { _tag: 'Added', isDuplicate } as const;
    });
    const attempt: Effect.Effect<AddFlowsResult, SqlError.SqlError | QueueBackendError> = Effect.catchTag(
      add,
      'FlowConflictError',
      ({ entry }) => {
        if (entry.parent !== undefined) {
          return Effect.succeed({ _tag: 'Conflict', queue: entry.queue, id: entry.job.id } as const);
        }
        // Somebody added that root just now.
        return flows.length === 1 ? Effect.succeed({ _tag: 'Added', isDuplicate: [true] } as const) : attempt;
      },
    );
    return retryDeadlock(sql, attempt);
  };

  type SuspendedRow = ParentRow & { readonly queue: string; readonly child_count: Int };

  /** Ends the claim of a job that is not to be cancelled. Undefined if the token does not hold such a job. */
  function suspend(
    queue: string,
    { children, id, key, note, token }: Parameters<FlowOperations['suspend']>[1],
    at: number,
  ): Effect.Effect<JobState | undefined, SqlError.SqlError | FlowConflictError> {
    return Effect.gen(function* () {
      const [row] = yield* sql<SuspendedRow>`
        SELECT queue, id, state, options, deduplication_id, parent_queue, parent_id, child_position, is_awaited, child_count,
          pending_children, failed_children, release_delay, waits
        FROM ${jobTable} WHERE queue = ${queue} AND id = ${id} AND cancel_reason IS NULL AND ${held(token, at)}
        FOR UPDATE
      `;
      if (row === undefined) {
        return undefined;
      }
      const job = { ...row, release_delay: 0 };
      if (note !== undefined) {
        yield* sql`
          UPDATE ${jobTable} SET attempts = ${withAttempt(AttemptOutcome.SUSPENDED, at, packNote(note))}
          WHERE queue = ${queue} AND id = ${id}
        `;
      }
      if (Number(job.failed_children) > 0) {
        const [child] = yield* sql<ChildRow>`
          SELECT queue, id, value FROM ${childTable}
          WHERE parent_queue = ${queue} AND parent_id = ${id} AND state = 'failed' AND on_failure = 'fail'
          ORDER BY position LIMIT 1
        `;
        if (child !== undefined) {
          yield* failByChild(job, child, at);
          return JobState.FAILED;
        }
      }
      const waits = parseWaits(job.waits) ?? [];
      const isNew = !waits.some((wait) => wait.key === key);
      const from = Number(job.child_count);
      const added = isNew ? children : [];
      if (added.length > 0) {
        yield* insertEntries(flattenChildren({ queue, id }, added, from), at);
      }
      const kept = isNew ? JSON.stringify([...waits, { key, from, count: added.length }]) : job.waits;
      const isWaiting = Number(job.pending_children) + added.length > 0;
      yield* sql`
        UPDATE ${jobTable} SET waits = ${kept}, release_delay = 0, child_count = child_count + ${added.length},
          pending_children = pending_children + ${added.length}
          ${isWaiting ? sql`, state = 'waiting-children', lock_token = NULL, lock_expires_at = NULL` : sql``}
        WHERE queue = ${queue} AND id = ${id}
      `;
      if (!isWaiting) {
        yield* stopWaiting(job, at);
        return JobState.WAITING;
      }
      yield* emit(queue, at, [{ type: QueueEventType.WAITING_CHILDREN, jobId: id }]);
      return JobState.WAITING_CHILDREN;
    });
  }

  /** Makes the parent of a job that is locked forget it, and puts the parent in line if it waited for nothing else. */
  function forgetChild(
    queue: string,
    job: FailableRow | LockedJob,
    at: number,
  ): Effect.Effect<void, SqlError.SqlError> {
    return Effect.gen(function* () {
      const parent = yield* changeRecord(queue, job, {
        condition: sql`true`,
        pending: sql`CASE WHEN r.state = 'pending' THEN -1 ELSE 0 END`,
        failed: sql`CASE WHEN r.state = 'failed' AND r.on_failure = 'fail' THEN -1 ELSE 0 END`,
        changes: (isRecord) => [sql`DELETE FROM ${childTable} WHERE ${isRecord}`],
      });
      if (parent?.state === JobState.WAITING_CHILDREN && Number(parent.pending_children) === 0) {
        yield* stopWaiting(parent, at);
      }
    });
  }

  /**
   * Removes the pending children of a job at `REMOVE_BATCH` places after `after`, with what is below them. Returns how many,
   * and the last of the places, or undefined if there are no more.
   */
  function removePending(queue: string, id: string, after: number) {
    return Effect.gen(function* () {
      const at = yield* begin;
      const page = yield* sql<Pick<ChildRow, 'position' | 'queue' | 'id'>>`
        SELECT position, queue, id FROM ${childTable}
        WHERE parent_queue = ${queue} AND parent_id = ${id} AND state = 'pending' AND position > ${after}
        ORDER BY position LIMIT ${REMOVE_BATCH}
      `;
      const readTrees = Effect.forEach(page, (child) =>
        Effect.map(treeOf(child.queue, child.id), (jobs) =>
          jobs.map((job) => ({ job, child: pairKey(child.queue, child.id) })),
        ),
      ).pipe(Effect.map((trees) => trees.flat()));
      const before = yield* readTrees;
      const locked = new Map(
        (yield* lockAll(before.map(({ job }) => job))).map((job) => [pairKey(job.queue, job.id), job]),
      );
      const isCarriedOver = yield* findCarriedOver([...locked.values()]);
      // A job may have been detached meanwhile, so what counts is what is below the children now.
      const isKept = new Set<string>();
      const below = new Map<string, Array<LockedJob>>();
      for (const { child, job } of yield* readTrees) {
        const found = locked.get(pairKey(job.queue, job.id));
        if (found === undefined) {
          return yield* new TreeGrownError();
        }
        if (found.state === JobState.ACTIVE || isCarriedOver.has(pairKey(job.queue, job.id))) {
          isKept.add(child);
        }
        below.set(child, [...(below.get(child) ?? []), found]);
      }
      let count = 0;
      const removed: Array<LockedJob> = [];
      for (const child of page) {
        const name = pairKey(child.queue, child.id);
        const job = locked.get(name);
        const isChild = job?.parent_queue === queue && job.parent_id === id && job.finished_at === null;
        if (job !== undefined && isChild && !isKept.has(name)) {
          count += 1;
          removed.push(...(below.get(name) ?? []));
        }
      }
      // Before the parent is locked, which others wait for.
      yield* removeAllLocked(removed, at);
      const names = new Set(page.map((child) => pairKey(child.queue, child.id)));
      for (const job of removed) {
        if (names.has(pairKey(job.queue, job.id)) && job.parent_queue === queue && job.parent_id === id) {
          yield* forgetChild(job.queue, job, at);
        }
      }
      return { count, last: page.length < REMOVE_BATCH ? undefined : Number(page.at(-1)?.position) };
    });
  }

  return {
    addFlows: (flows, options) => run(addFlows(flows, options?.notAfter), 'add flows'),

    addFlow: (flow) =>
      run(addFlows([flow]), 'add a flow').pipe(
        Effect.map((result): AddFlowResult =>
          result._tag === 'Conflict' ? result : { _tag: result.isDuplicate[0] === true ? 'Duplicate' : 'Added' },
        ),
      ),

    getChildren: (queue, id) =>
      run(
        sql<ChildRow>`
          SELECT position, queue, id, on_failure, state, value, error FROM ${childTable}
          WHERE parent_queue = ${queue} AND parent_id = ${id} ORDER BY position
        `,
        'read the children of a job',
      ).pipe(Effect.map((rows) => rows.map(toChildRecord))),

    getChildPage: (queue, id, { from, limit, withJobs = false }) =>
      run(
        Effect.gen(function* () {
          const isOwn = sql`parent_queue = ${queue} AND parent_id = ${id}`;
          // One statement, so that the counts fit the children.
          const rows = yield* sql<
            { readonly states: string | null; readonly last: Int | null } & (
              | { readonly position: null }
              | (ChildRow & { readonly job: string | null })
            )
          >`
            WITH counted AS (
              SELECT json_object_agg(state, count)::text AS states, max(last) AS last FROM (
                SELECT state, count(*) AS count, max(position) AS last FROM ${childTable} WHERE ${isOwn} GROUP BY state
              ) AS groups
            )
            SELECT counted.*, c.* FROM counted LEFT JOIN LATERAL (
              SELECT r.position, r.queue, r.id, r.on_failure, r.state, r.value, r.error, ${
                withJobs
                  ? sql`(
                      SELECT row_to_json(j)::text FROM (
                        SELECT ${columns('t')} FROM ${jobTable} AS t WHERE t.queue = r.queue AND t.id = r.id
                      ) AS j
                    )`
                  : sql`NULL::text`
              } AS job
              FROM ${childTable} AS r
              WHERE ${isOwn} AND position >= ${from} AND position < ${from + limit}
            ) AS c ON true
            ORDER BY c.position
          `;
          const [first] = rows;
          const states = JSON.parse(first?.states ?? '{}') as Partial<Record<ChildRecord['state'], number>>;
          return {
            children: rows.flatMap((row) =>
              row.position === null
                ? []
                : [
                    {
                      position: Number(row.position),
                      record: toChildRecord(row),
                      job: row.job === null ? undefined : toRecord(JSON.parse(row.job) as JobRow),
                    },
                  ],
            ),
            next: Number(first?.last ?? -1) >= from + limit ? from + limit : undefined,
            counts: { pending: states.pending ?? 0, completed: states.completed ?? 0, failed: states.failed ?? 0 },
          } satisfies ChildPage;
        }),
        'read the children of a job',
      ),

    suspend: (queue, options) =>
      run(
        sql
          .withTransaction(
            Effect.gen(function* () {
              const at = yield* begin;
              const state = yield* suspend(queue, options, at);
              if (state !== undefined) {
                yield* wakeFreed(queue, at);
                return state;
              }
              const note = packNote(options.note);
              if (!(yield* cancelIfAsked(queue, options.id, held(options.token, at), at, { note }))) {
                return undefined;
              }
              yield* wakeFreed(queue, at);
              return JobState.CANCELLED;
            }),
          )
          .pipe(
            Effect.map((state): SuspendResult | undefined => state && { _tag: 'Settled', state }),
            Effect.catchTag('FlowConflictError', ({ entry }) =>
              Effect.succeed<SuspendResult>({ _tag: 'Conflict', queue: entry.queue, id: entry.job.id }),
            ),
          ),
        'suspend a job',
      ).pipe(
        Effect.filterOrFail(
          (result) => result !== undefined,
          () => new LockLostError({ jobId: options.id }),
        ),
      ),

    detachChild: (queue, id) =>
      run(
        sql.withTransaction(
          Effect.gen(function* (): Effect.fn.Return<DetachResult, SqlError.SqlError> {
            const at = yield* begin;
            const job = yield* lockJob({ queue, id });
            if (job === undefined) {
              return 'not-found';
            }
            if (job.parent_id === null) {
              return 'no-parent';
            }
            yield* dropLink(queue, id);
            yield* forgetChild(queue, job, at);
            return 'detached';
          }),
        ),
        'detach a child',
      ),

    removePendingChildren: (queue, id) =>
      run(
        Effect.suspend(() => {
          let after = -1;
          return sumBatches(() =>
            Effect.map(retryGrown(sql.withTransaction(removePending(queue, id, after))), ({ count, last }) => {
              after = last ?? after;
              return { count, isLast: last === undefined };
            }),
          );
        }),
        'remove the children of a job',
      ),
  };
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
