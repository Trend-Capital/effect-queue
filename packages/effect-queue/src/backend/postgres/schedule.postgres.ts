import { Data, Effect } from 'effect';
import type { SqlError } from 'effect/sql';
import type { JobTags } from '../../job/job-metadata.util.ts';
import type { StoredJobOptions } from '../../job/job.type.ts';
import type {
  Firing,
  FiringOutcome,
  PutSchedulesResult,
  ScheduleGroupVersion,
  ScheduleOperations,
  SchedulePut,
  ScheduleRecord,
  ScheduleTiming,
} from '../contract/schedule.type.ts';
import type { AddResult, NewDeduplication, NewJob } from '../queue-backend.service.ts';
import { pageStart, scheduleJobId } from '../schedule.util.ts';
import { channelOf, optionalNumber, run } from './internal.postgres.ts';
import type { Int, PostgresInternals } from './internal.postgres.ts';

type TemplateRow = {
  readonly id: string;
  readonly revision: Int;
  readonly timing: string;
  readonly data: string;
  readonly options: string;
  readonly priority: Int;
  readonly is_lifo: boolean;
  readonly deduplication: string | null;
  readonly tags: string | null;
  readonly job_name: string | null;
  readonly due_at: Int | null;
  readonly runs: Int;
};

type ScheduleRow = TemplateRow & {
  readonly grp: string | null;
  readonly is_paused: boolean;
  readonly last_due_at: Int | null;
  readonly created_at: Int;
};

/** Rolls back a write that found something changed. */
class ScheduleConflictError extends Data.TaggedError('ScheduleConflictError')<{
  readonly result: PutSchedulesResult;
}> {}

type AddJobs = (
  queue: string,
  jobs: ReadonlyArray<NewJob>,
) => Effect.Effect<ReadonlyArray<AddResult>, SqlError.SqlError>;

export function scheduleOperations(internals: PostgresInternals, addJobs: AddJobs): ScheduleOperations {
  const { begin, inIds, names, now, readNow, scheduleGroupTable, scheduleTable, sequence, sql } = internals;

  const columns = sql.literal(
    'id, revision, timing, data, options, priority, is_lifo, deduplication, tags, job_name, grp, is_paused, due_at, runs, last_due_at, created_at',
  );

  /** Wakes a worker to hear of a schedule. Also while the queue is paused, which stops claims and not schedules. */
  const wakeForSchedule = (queue: string) => sql`SELECT pg_notify(${channelOf(names.prefix, queue)}, '')`;

  const readNextIn = (queue: string, at: number) =>
    Effect.map(sql<{ readonly due_at: Int | null }>`SELECT ${internals.scheduleDue(queue)} AS due_at`, ([row]) =>
      row?.due_at == null ? undefined : Math.max(0, Number(row.due_at) - at),
    );

  function put(
    queue: string,
    puts: ReadonlyArray<SchedulePut>,
    group: ScheduleGroupVersion | undefined,
  ): Effect.Effect<PutSchedulesResult, SqlError.SqlError | ScheduleConflictError> {
    return Effect.gen(function* () {
      yield* begin;
      if (group !== undefined) {
        // One writer of a group at a time: the row stays locked until the end.
        const [stored] = yield* sql<{ readonly version: Int | null }>`
          INSERT INTO ${scheduleGroupTable} AS g (queue, name, version) VALUES (${queue}, ${group.name}, ${group.version ?? null})
          ON CONFLICT (queue, name) DO UPDATE SET version = GREATEST(g.version, EXCLUDED.version)
          RETURNING version
        `;
        if (group.version !== undefined && Number(stored?.version) > group.version) {
          return yield* new ScheduleConflictError({ result: { _tag: 'Outdated' } });
        }
      }
      const ids = puts.map(({ id }) => id);
      const rows = yield* sql<Pick<ScheduleRow, 'id' | 'revision' | 'due_at' | 'grp'>>`
        SELECT id, revision, due_at, grp FROM ${scheduleTable}
        WHERE queue = ${queue} AND (${inIds(ids)} ${group === undefined ? sql`` : sql`OR grp = ${group.name}`})
        ORDER BY id FOR UPDATE
      `;
      // Read once the locks are held: nothing was fired since, so a due time after this is after every earlier one.
      const at = yield* readNow;
      const stored = new Map(rows.map((row) => [row.id, row]));
      const isCurrent = puts.every(({ dueAt, id, ifRevision }) => {
        const current = stored.get(id);
        const isPossible = typeof dueAt !== 'number' || dueAt > at || dueAt === optionalNumber(current?.due_at ?? null);
        return Number(current?.revision ?? 0) === ifRevision && isPossible;
      });
      if (!isCurrent) {
        return yield* new ScheduleConflictError({ result: { _tag: 'Conflict' } });
      }
      const named = new Set(ids);
      const removed = rows.map(({ id }) => id).filter((id) => !named.has(id));
      if (removed.length > 0) {
        yield* sql`DELETE FROM ${scheduleTable} WHERE queue = ${queue} AND ${inIds(removed)}`;
      }
      if (group !== undefined && group.version === undefined && puts.length === 0) {
        yield* sql`DELETE FROM ${scheduleGroupTable} WHERE queue = ${queue} AND name = ${group.name} AND version IS NULL`;
      }
      if (puts.length === 0) {
        return { _tag: 'Stored', removed };
      }
      const input = JSON.stringify(
        puts.map((schedule) => ({
          id: schedule.id,
          timing: JSON.stringify(schedule.timing),
          data: schedule.data,
          options: JSON.stringify(schedule.options),
          priority: Math.floor(schedule.priority),
          is_lifo: schedule.isLifo === true,
          deduplication: schedule.deduplication === undefined ? null : JSON.stringify(schedule.deduplication),
          tags: schedule.tags === undefined ? null : JSON.stringify(schedule.tags),
          job_name: schedule.jobName ?? null,
          is_paused: schedule.isPaused,
          due_at: schedule.dueAt === 'now' ? at : (schedule.dueAt ?? null),
        })),
      );
      const written = yield* sql`
        INSERT INTO ${scheduleTable} AS s (queue, id, revision, timing, data, options, priority, is_lifo, deduplication, tags,
          job_name, is_paused, due_at, grp, created_at)
        SELECT ${queue}, i.id, nextval(${sequence}::regclass), i.timing, i.data, i.options, i.priority, i.is_lifo, i.deduplication,
          i.tags, i.job_name, i.is_paused, i.due_at, ${group?.name ?? null}, ${at}
        FROM json_to_recordset(${input}::json) AS i(id text, timing text, data text, options text, priority integer, is_lifo boolean,
          deduplication text, tags text, job_name text, is_paused boolean, due_at bigint)
        ORDER BY i.id COLLATE "C"
        ON CONFLICT (queue, id) DO UPDATE SET revision = EXCLUDED.revision, timing = EXCLUDED.timing,
          data = EXCLUDED.data, options = EXCLUDED.options, priority = EXCLUDED.priority, is_lifo = EXCLUDED.is_lifo,
          deduplication = EXCLUDED.deduplication, tags = EXCLUDED.tags, job_name = EXCLUDED.job_name, is_paused = EXCLUDED.is_paused,
          due_at = EXCLUDED.due_at, grp = COALESCE(EXCLUDED.grp, s.grp)
        -- One that was not there to be locked above was created since.
        WHERE s.id = ANY(ARRAY(SELECT json_array_elements_text(${JSON.stringify([...stored.keys()])}::json)))
        RETURNING id
      `;
      if (written.length < puts.length) {
        return yield* new ScheduleConflictError({ result: { _tag: 'Conflict' } });
      }
      yield* wakeForSchedule(queue);
      return { _tag: 'Stored', removed };
    });
  }

  function fire(
    queue: string,
    firings: ReadonlyArray<Firing>,
  ): Effect.Effect<
    { readonly outcomes: ReadonlyArray<FiringOutcome>; readonly nextInMs: number | undefined },
    SqlError.SqlError
  > {
    return Effect.gen(function* () {
      const at = yield* begin;
      // A schedule that is locked is being fired by another worker, or changed.
      const rows = yield* sql<TemplateRow>`
        SELECT ${columns} FROM ${scheduleTable}
        WHERE queue = ${queue} AND ${inIds(firings.map(({ id }) => id))}
        FOR UPDATE SKIP LOCKED
      `;
      const stored = new Map(rows.map((row) => [row.id, row]));
      const held = firings.flatMap((firing) => {
        const row = stored.get(firing.id);
        const isHeld = Number(row?.revision) === firing.revision && Number(row?.due_at) === firing.dueAt;
        return row === undefined || !isHeld ? [] : [{ firing, row }];
      });
      const input = JSON.stringify(
        held.map(({ firing }) => ({
          id: firing.id,
          due_at: firing.dueAt,
          next_at: firing.nextAt ?? null,
          is_skipped: firing.isSkipped,
        })),
      );
      if (held.length > 0) {
        yield* sql`
          UPDATE ${scheduleTable} AS s
          SET due_at = f.next_at, revision = nextval(${sequence}::regclass),
            runs = CASE WHEN f.is_skipped THEN s.runs ELSE s.runs + 1 END,
            last_due_at = CASE WHEN f.is_skipped THEN s.last_due_at ELSE f.due_at END
          FROM json_to_recordset(${input}::json) AS f(id text, due_at bigint, next_at bigint, is_skipped boolean)
          WHERE s.queue = ${queue} AND s.id = f.id AND s.id = ANY(ARRAY(
            SELECT json_array_elements_text(${JSON.stringify(held.map(({ row }) => row.id))}::json)
          ))
        `;
      }
      const due = held.filter(({ firing }) => !firing.isSkipped);
      const added = yield* addJobs(
        queue,
        due.map(({ firing: { dueAt, id }, row }) => toJob(row, scheduleJobId(id, dueAt), dueAt)),
      );
      const outcomes = new Map<Firing, FiringOutcome>(held.map(({ firing }) => [firing, 'skipped']));
      due.forEach(({ firing }, i) => outcomes.set(firing, added[i]?.isDuplicate === false ? 'added' : 'absorbed'));
      return {
        outcomes: firings.map((firing) => outcomes.get(firing) ?? 'refused'),
        nextInMs: yield* readNextIn(queue, at),
      };
    });
  }

  return {
    getSchedules: (queue, ids, group) =>
      run(
        Effect.gen(function* () {
          // The version first: the schedules may then be those of a later one, but never of an earlier one.
          const [state] = yield* sql<{ readonly now: Int; readonly version: Int | null }>`
            SELECT ${now} AS now, (
              SELECT version FROM ${scheduleGroupTable} WHERE queue = ${queue} AND name = ${group ?? ''}
            ) AS version
          `;
          const rows = yield* sql<ScheduleRow>`
            SELECT ${columns} FROM ${scheduleTable} WHERE queue = ${queue} AND (${inIds(ids)} OR grp = ${group ?? null})
          `;
          const found = new Map(rows.map((row) => [row.id, toSchedule(row)]));
          return {
            now: Number(state?.now ?? 0),
            schedules: ids.map((id) => found.get(id)),
            group:
              group === undefined
                ? undefined
                : {
                    version: optionalNumber(state?.version ?? null),
                    ids: rows.filter((row) => row.grp === group).map(({ id }) => id),
                  },
          };
        }),
        'read schedules',
      ),

    listSchedules: (queue, { after, group, limit }) =>
      run(
        sql<ScheduleRow>`
          SELECT ${columns} FROM ${scheduleTable}
          WHERE queue = ${queue}
          ${group === undefined ? sql`` : sql`AND grp = ${group}`}
          ${after === undefined ? sql`` : sql`AND id > ${after}`}
          ORDER BY id LIMIT ${limit}
        `,
        'list schedules',
      ).pipe(Effect.map((rows) => rows.map(toSchedule))),

    putSchedules: (queue, puts, group) =>
      run(
        sql
          .withTransaction(put(queue, puts, group))
          .pipe(Effect.catchTag('ScheduleConflictError', ({ result }) => Effect.succeed(result))),
        'write schedules',
      ),

    removeSchedule: (queue, id) =>
      run(
        sql`DELETE FROM ${scheduleTable} WHERE queue = ${queue} AND id = ${id} RETURNING id`,
        'remove a schedule',
      ).pipe(Effect.map((rows) => rows.length > 0)),

    pauseSchedule: (queue, id) =>
      run(
        sql`
          UPDATE ${scheduleTable} SET is_paused = true, due_at = NULL, revision = nextval(${sequence}::regclass)
          WHERE queue = ${queue} AND id = ${id} RETURNING id
        `,
        'pause a schedule',
      ).pipe(Effect.map((rows) => rows.length > 0)),

    triggerSchedule: (queue, id, jobId) =>
      run(
        Effect.gen(function* () {
          const [row] = yield* sql<TemplateRow & { readonly now: Int }>`
            SELECT ${columns}, ${now} AS now FROM ${scheduleTable} WHERE queue = ${queue} AND id = ${id}
          `;
          return row === undefined ? undefined : (yield* addJobs(queue, [toJob(row, jobId, Number(row.now))]))[0];
        }),
        'trigger a schedule',
      ),

    getDueSchedules: (queue, { limit, spread }) =>
      run(
        Effect.gen(function* () {
          const [state] = yield* sql<{ readonly now: Int; readonly due_at: Int | null }>`
            SELECT ${now} AS now, ${internals.scheduleDue(queue)} AS due_at
          `;
          const at = Number(state?.now ?? 0);
          const nextInMs = state?.due_at == null ? undefined : Math.max(0, Number(state.due_at) - at);
          if (nextInMs !== 0) {
            return { now: at, schedules: [], nextInMs };
          }
          const isDue = sql`queue = ${queue} AND due_at IS NOT NULL AND due_at <= ${at}`;
          const [total] =
            spread === 0
              ? []
              : yield* sql<{ readonly count: Int }>`SELECT count(*) AS count FROM ${scheduleTable} WHERE ${isDue}`;
          const rows = yield* sql<Pick<TemplateRow, 'id' | 'revision' | 'timing' | 'job_name' | 'due_at' | 'runs'>>`
            SELECT id, revision, timing, job_name, due_at, runs FROM ${scheduleTable} WHERE ${isDue}
            ORDER BY due_at, id OFFSET ${pageStart(Number(total?.count ?? 0), limit, spread)} LIMIT ${limit}
          `;
          return {
            now: at,
            nextInMs,
            schedules: rows.map((row) => ({
              id: row.id,
              revision: Number(row.revision),
              dueAt: Number(row.due_at),
              runs: Number(row.runs),
              timing: JSON.parse(row.timing) as ScheduleTiming,
              jobName: row.job_name ?? undefined,
            })),
          };
        }),
        'read the due schedules',
      ),

    fireSchedules: (queue, firings) => run(sql.withTransaction(fire(queue, firings)), 'fire schedules'),
  };
}

function toTemplate({ data, deduplication, is_lifo, job_name, options, priority, tags }: TemplateRow) {
  return {
    data,
    options: JSON.parse(options) as StoredJobOptions,
    priority: Number(priority),
    isLifo: is_lifo ? true : undefined,
    deduplication: deduplication === null ? undefined : (JSON.parse(deduplication) as NewDeduplication),
    tags: tags === null ? undefined : (JSON.parse(tags) as JobTags),
    jobName: job_name ?? undefined,
  };
}

function toJob(row: TemplateRow, jobId: string, dueAt: number): NewJob {
  const { jobName: _, options, tags, ...template } = toTemplate(row);
  return { ...tags, ...template, id: jobId, options: { ...options, schedule: { id: row.id, dueAt } }, delayMs: 0 };
}

function toSchedule(row: ScheduleRow): ScheduleRecord {
  return {
    ...toTemplate(row),
    id: row.id,
    revision: Number(row.revision),
    timing: JSON.parse(row.timing) as ScheduleTiming,
    group: row.grp ?? undefined,
    isPaused: row.is_paused,
    dueAt: optionalNumber(row.due_at),
    runs: Number(row.runs),
    lastDueAt: optionalNumber(row.last_due_at),
    createdAt: Number(row.created_at),
  };
}
