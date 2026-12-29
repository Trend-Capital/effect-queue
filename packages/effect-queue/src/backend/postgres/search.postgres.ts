import { Effect } from 'effect';
import type { SqlError, Statement } from 'effect/sql';
import { searchedValues } from '../../job/job-metadata.util.ts';
import { JobState } from '../../job/job.type.ts';
import type { SearchOperations } from '../contract/search.type.ts';
import { decodeCursor, encodeCursor, orderOf, SEARCH_SCAN } from '../search.util.ts';
import type { SearchOrder } from '../search.util.ts';
import { inStoredState, run, storedStates, toRecord } from './internal.postgres.ts';
import type { Int, JobRow, PostgresInternals } from './internal.postgres.ts';

/** The place of a job: up to three numbers, in the columns `p0`, `p1` and `p2`. */
type PlaceRow = { readonly p0: Int; readonly p1: Int; readonly p2: Int };

/** One job of a page, if it has any, next to what the search came to. */
type FoundRow = (JobRow | { readonly [K in keyof JobRow]: null }) &
  PlaceRow & {
    readonly scanned: Int;
    readonly last_p0: Int | null;
    readonly last_p1: Int | null;
    readonly last_p2: Int | null;
  };

/** What a search reads: the jobs, or their entries in the index, for which one of the conditions holds. */
type Source = { readonly isState: boolean; readonly conditions: ReadonlyArray<Statement.Fragment> };

/** The columns that order the jobs of a search. An index has each of these orders, except for active jobs. */
export function placeColumns(by: SearchOrder): ReadonlyArray<string> {
  switch (by) {
    case 'created':
      return ['created_at', 'sequence'];
    case JobState.WAITING:
    case JobState.WAITING_CHILDREN:
      return ['priority', 'sequence'];
    case JobState.DELAYED:
      return ['process_at', 'priority', 'sequence'];
    case JobState.ACTIVE:
      return ['processed_at', 'priority', 'sequence'];
    default:
      return ['finish_sequence'];
  }
}

export function searchOperations(internals: PostgresInternals): SearchOperations {
  const { columns, indexTable, jobTable, sql } = internals;

  // The state is a literal, so that a plan made for any parameters can use the partial index.
  const inState = (queue: string, state: JobState) =>
    inStoredState(state).map((isStored) => sql`queue = ${queue} AND ${sql.literal(isStored)}`);

  /** The rows of some queries together. */
  const allOf = (queries: ReadonlyArray<Statement.Fragment>) =>
    sql.join(' UNION ALL ', false)(queries.map((query) => sql`(${query})`));

  const inIndex = (queue: string, [field, value]: readonly [string, string]) =>
    sql`queue = ${queue} AND field = ${field} AND value = ${value}`;

  /**
   * What to read the jobs from: the index of the value that the fewest have, or, if fewer are in the state and one
   * search can look at all of them, that. Counting stops at what one search can look at. It goes in the order of an index,
   * because Postgres may otherwise expect to find as many sooner by reading the table from its start.
   */
  function sourceOf(
    queue: string,
    values: ReadonlyArray<readonly [string, string]>,
    state: JobState | undefined,
  ): Effect.Effect<Source, SqlError.SqlError> {
    const sources = values.map((value) => ({
      isState: false,
      conditions: [inIndex(queue, value)],
      order: 'created_at',
    }));
    if (state !== undefined) {
      const order = state === JobState.ACTIVE ? 'lock_expires_at' : (placeColumns(state)[0] ?? '');
      sources.push({ isState: true, conditions: inState(queue, state), order });
    }
    const [only] = sources;
    if (only !== undefined && sources.length === 1) {
      return Effect.succeed(only);
    }
    const counts = sources.map(
      ({ conditions, isState, order }, i) => sql`
        SELECT ${i}::integer AS source, (
          SELECT count(*) FROM (${allOf(
            conditions.map(
              (condition) => sql`
                SELECT 1 FROM ${isState ? jobTable : indexTable} WHERE ${condition}
                ORDER BY ${sql(order)} LIMIT ${SEARCH_SCAN + 1}
              `,
            ),
          )}) AS counted
        ) AS size
      `,
    );
    return Effect.map(
      sql<{ readonly source: Int; readonly size: Int }>`${sql.join(' UNION ALL ', false)(counts)}`,
      (rows) => {
        const sizes = new Map(rows.map(({ size, source }) => [Number(source), Number(size)]));
        const sizeOf = (i: number) => sizes.get(i) ?? 0;
        const smallest = sources.reduce(
          (best, { isState }, i) => (sizeOf(i) < sizeOf(best) && (!isState || sizeOf(i) <= SEARCH_SCAN) ? i : best),
          0,
        );
        return sources[smallest] ?? { isState: false, conditions: [sql`false`] };
      },
    );
  }

  return {
    search: (queue, options) =>
      Effect.gen(function* () {
        const { createdAfter, createdBefore, limit, order, state } = options;
        const by = yield* orderOf(options);
        const places = placeColumns(by);
        const cursor = yield* decodeCursor(options.cursor, by, places.length);
        const values = Object.entries(searchedValues(options));
        const direction = sql.literal(order === 'asc' ? 'ASC' : 'DESC');
        const reverse = sql.literal(order === 'asc' ? 'DESC' : 'ASC');
        const orderBy = (prefix: string, to: Statement.Fragment) =>
          sql.csv([0, 1, 2].slice(0, places.length).map((i) => sql`${sql.literal(`${prefix}p${i}`)} ${to}`));

        const source =
          by === 'created'
            ? yield* run(sourceOf(queue, values, state), 'search for jobs')
            : { isState: true, conditions: inState(queue, by) };
        const created = sql.and([
          sql`true`,
          ...(createdAfter === undefined ? [] : [sql`created_at >= ${createdAfter}`]),
          ...(createdBefore === undefined ? [] : [sql`created_at < ${createdBefore}`]),
        ]);
        const hasRange = createdAfter !== undefined || createdBefore !== undefined;
        const isAfterCursor =
          cursor === undefined
            ? sql`true`
            : sql`(${sql.literal(places.join(', '))}) ${sql.literal(order === 'asc' ? '>' : '<')}
                (${sql.csv(cursor.map((part) => sql`${part}::bigint`))})`;
        // When every job it reads matches, it need not read more than the page.
        const isExact = by === 'created' ? !source.isState && state === undefined && values.length === 1 : !hasRange;
        const scan = isExact ? limit + 1 : SEARCH_SCAN;
        const matches = sql.and([
          created,
          ...(state === undefined ? [] : [sql`state IN (${sql.literal(storedStates(state).join(', '))})`]),
          ...(values.length === 0 ? [] : [sql`terms::jsonb @> ${JSON.stringify(Object.fromEntries(values))}::jsonb`]),
        ]);

        // One statement, so that the page and where the next one starts are of the same moment.
        const rows = yield* run(
          sql<FoundRow>`
            WITH candidates AS MATERIALIZED (
              SELECT * FROM (${allOf(
                source.conditions.map(
                  (condition) => sql`
                    SELECT id, sequence, ${sql.literal([0, 1, 2].map((i) => `${places[i] ?? '0'} AS p${i}`).join(', '))}
                    FROM ${source.isState ? jobTable : indexTable}
                    WHERE ${condition} AND ${isAfterCursor} AND ${by === 'created' ? created : sql`true`}
                    ORDER BY ${orderBy('', direction)}
                    LIMIT ${scan}
                  `,
                ),
              )}) AS found
              ORDER BY ${orderBy('', direction)}
              LIMIT ${scan}
            ),
            page AS (
              SELECT c.p0, c.p1, c.p2, j.*
              FROM (SELECT * FROM candidates ORDER BY ${orderBy('', direction)} OFFSET 0) AS c
              -- Its conditions stay outside: with the state inside, Postgres may read all jobs in that state for each one.
              CROSS JOIN LATERAL (
                SELECT ${columns('j')}, j.terms FROM ${jobTable} AS j
                WHERE j.queue = ${queue} AND j.id = c.id AND j.sequence = c.sequence
                OFFSET 0
              ) AS j
              WHERE ${matches}
              ORDER BY ${orderBy('c.', direction)}
              LIMIT ${limit + 1}
            )
            SELECT page.*, total.scanned, last.p0 AS last_p0, last.p1 AS last_p1, last.p2 AS last_p2
            FROM (SELECT count(*) AS scanned FROM candidates) AS total
            LEFT JOIN (SELECT p0, p1, p2 FROM candidates ORDER BY ${orderBy('', reverse)} LIMIT 1) AS last ON true
            LEFT JOIN page ON true
            ORDER BY ${orderBy('page.', direction)}
          `,
          'search for jobs',
        );
        const found = rows.filter((row): row is JobRow & FoundRow => row.id !== null);
        const page = found.slice(0, limit);
        const at = page.at(-1);
        const [first] = rows;
        const placeOf = (parts: ReadonlyArray<Int | null>) =>
          encodeCursor(by, parts.slice(0, places.length).map(String));
        return {
          jobs: page.map(toRecord),
          next:
            found.length > limit && at !== undefined
              ? placeOf([at.p0, at.p1, at.p2])
              : first !== undefined && Number(first.scanned) === scan
                ? placeOf([first.last_p0, first.last_p1, first.last_p2])
                : undefined,
        };
      }),

    getCountsByPriority: (queue) =>
      run(
        sql<{ readonly priority: Int; readonly count: Int }>`
          SELECT priority, count(*) AS count FROM (${allOf(
            inState(queue, JobState.WAITING).map(
              (condition) => sql`SELECT priority FROM ${jobTable} WHERE ${condition}`,
            ),
          )}) AS waiting
          GROUP BY priority ORDER BY priority
        `,
        'count jobs by priority',
      ).pipe(Effect.map((rows) => rows.map((row) => ({ priority: Number(row.priority), count: Number(row.count) })))),
  };
}
