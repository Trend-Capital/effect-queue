import { Clock, Effect, Option, Semaphore } from 'effect';
import type { Scope } from 'effect';
import type { SqlError } from 'effect/sql';
import { JobState } from '../../job/job.type.ts';
import type { ResultOperations } from '../contract/results.type.ts';
import { QueueBackendError } from '../queue-backend.service.ts';
import type { AddResult, NewJob } from '../queue-backend.service.ts';
import { MAILBOX_TTL_MS, makeResultOperations, RESULT_BATCH } from '../results-hub.util.ts';
import type { Mailbox, RegisteredWait, Registration } from '../results-hub.util.ts';
import { makeGather } from './gather.util.ts';
import { endOf, mailboxChannel, parseNext, run, stateOf, toEnd } from './internal.postgres.ts';
import type { EndRow, Int, KeyRow, NewRow, PostgresInternals } from './internal.postgres.ts';
import type { Listen } from './listen.postgres.ts';
import { isRefused } from './refusal.util.ts';

/** How often a process says that its mailbox is still in use. */
const RENEW_INTERVAL_MS = 60_000;
/** How often a dispatch is made again whose job was already there, and was deleted before the wait for it was. */
const MAX_DISPATCHES = 3;

export type AddJobs = (
  queue: string,
  jobs: ReadonlyArray<NewRow>,
) => Effect.Effect<ReadonlyArray<AddResult>, SqlError.SqlError>;

type AnswerRow = {
  readonly nonce: Int;
  readonly queue: string;
  readonly job_id: string;
  readonly state: string;
  readonly value: string | null;
  readonly error: string | null;
};

export function resultOperations(
  internals: PostgresInternals,
  addJobs: AddJobs,
  listen: Listen,
  pollMs: number,
): Effect.Effect<ResultOperations, never, Scope.Scope> {
  const { begin, inIds, jobTable, keyTable, names, now, sql, waitTable, wake } = internals;
  const mailboxTable = sql(names.mailbox);

  const openMailbox = (mailbox: string): Mailbox => {
    let renewedAt = Number.NEGATIVE_INFINITY;
    /** The rows that can go: their answers are here, or nobody waits for them any more. */
    let done: ReadonlyArray<number> = [];

    const isRenewed = Effect.map(Clock.currentTimeMillis, (at) => Math.abs(at - renewedAt) < RENEW_INTERVAL_MS);
    const renewal = Semaphore.makeUnsafe(1);

    /**
     * Keeps the mailbox from being cleaned up, and cleans up after processes that are gone. Once for all that come at the
     * same time: thousands of dispatches may be the first to wait.
     */
    const renew = Effect.flatMap(isRenewed, (isDone) =>
      isDone
        ? Effect.void
        : renewal.withPermit(Effect.flatMap(isRenewed, (isDoneNow) => (isDoneNow ? Effect.void : renewNow))),
    );

    const renewNow = Effect.gen(function* () {
      const at = yield* Clock.currentTimeMillis;
      yield* sql`
        INSERT INTO ${mailboxTable} (id, expires_at) VALUES (${mailbox}, ${now} + ${MAILBOX_TTL_MS})
        ON CONFLICT (id) DO UPDATE SET expires_at = EXCLUDED.expires_at
      `;
      yield* sql`
        DELETE FROM ${mailboxTable} WHERE id = ANY(ARRAY(
          SELECT id FROM ${mailboxTable} WHERE expires_at < ${now} FOR UPDATE SKIP LOCKED
        ))
      `;
      // Not by the mailboxes that were just deleted: whoever deletes one skips the waits that are being answered.
      yield* sql`
        DELETE FROM ${waitTable} WHERE ctid = ANY(ARRAY(
          SELECT ctid FROM ${waitTable} AS w
          WHERE NOT EXISTS (SELECT 1 FROM ${mailboxTable} AS m WHERE m.id = w.mailbox)
          FOR UPDATE OF w SKIP LOCKED
        ))
      `;
      renewedAt = at;
    });

    /** Stores waits. One that is stored already gets another job's id, unless it has its answer. */
    const insertWaits = (queue: string, waits: ReadonlyArray<RegisteredWait>) =>
      waits.length === 0
        ? Effect.void
        : sql`
            INSERT INTO ${waitTable} AS w (mailbox, nonce, queue, job_id)
            SELECT ${mailbox}, nonce, ${queue}, id
            FROM json_to_recordset(${JSON.stringify(waits)}::json) AS i(id text, nonce bigint)
            ORDER BY nonce
            ON CONFLICT (mailbox, nonce) DO UPDATE SET job_id = EXCLUDED.job_id
            WHERE w.state IS NULL AND w.job_id <> EXCLUDED.job_id
          `;

    /** For the dispatches that wait for their job. Its nonce is new, so no other statement holds it up. */
    const insertWait = makeGather<RegisteredWait, true, SqlError.SqlError>({
      send: (queue, waits) => Effect.map(insertWaits(queue, waits), () => waits.map(() => true as const)),
      isRefused,
      sizeOf: (wait) => wait.id.length,
    });

    /**
     * Registers waits in one transaction, which returns nothing for those without a job. It locks the jobs first: whatever
     * ends one of them has either done so before, or finds its waits after.
     */
    const lockAndRegister = (queue: string, waits: ReadonlyArray<RegisteredWait>) =>
      sql.withTransaction(
        Effect.gen(function* () {
          yield* begin;
          const rows = yield* sql<EndRow>`
            SELECT id, state, result, failed_reason, error, finished_at, is_awaited FROM ${jobTable}
            WHERE queue = ${queue} AND ${inIds(waits.map((wait) => wait.id))}
            ORDER BY abs(sequence) DESC FOR UPDATE
          `;
          const found = new Map<string, Registration>(rows.map((row) => [row.id, endOf(row) ?? 'pending']));
          const unmarked = rows.filter((row) => row.finished_at === null && row.is_awaited !== true);
          if (unmarked.length > 0) {
            yield* sql`
              UPDATE ${jobTable} SET is_awaited = true
              WHERE queue = ${queue} AND ${inIds(unmarked.map((row) => row.id))}
            `;
          }
          const missing = waits.filter((wait) => !found.has(wait.id));
          if (missing.length > 0) {
            for (const id of yield* awaitKept(queue, missing)) {
              found.set(id, 'pending');
            }
          }
          yield* insertWaits(
            queue,
            waits.filter((wait) => found.get(wait.id) === 'pending'),
          );
          if (rows.some((row) => stateOf(row.state) === JobState.WAITING || row.state === JobState.DELAYED)) {
            // A worker that claims meanwhile passes over them, and may go to sleep.
            yield* wake(queue);
          }
          return found;
        }),
      );

    /** Marks the dispatches that `keep-last` keeps for later under these ids. Returns the ids there are. */
    const awaitKept = (queue: string, waits: ReadonlyArray<RegisteredWait>) =>
      Effect.gen(function* () {
        const wanted = new Set(waits.map((wait) => wait.id));
        const keys = yield* sql<Pick<KeyRow, 'id' | 'next'>>`
          SELECT id, next FROM ${keyTable} WHERE queue = ${queue} AND next IS NOT NULL
          AND next::json->>'id' = ANY(ARRAY(SELECT json_array_elements_text(${JSON.stringify([...wanted])}::json)))
          ORDER BY id FOR UPDATE
        `;
        return yield* Effect.forEach(
          keys.flatMap(({ id, next }) => (next === null ? [] : [{ id, next: parseNext(next) }])),
          ({ id, next }) =>
            sql`
              UPDATE ${keyTable} SET next = ${JSON.stringify({ ...next, isAwaited: true } satisfies NewRow)}
              WHERE queue = ${queue} AND id = ${id}
            `.pipe(Effect.as(next.id)),
        );
      });

    const registerNew = (queue: string, waits: ReadonlyArray<RegisteredWait>) =>
      Effect.gen(function* () {
        const found = yield* lockAndRegister(queue, waits);
        const missing = waits.filter((wait) => !found.has(wait.id));
        // A dispatch that was kept for later may have become a job between the two looks.
        const later = missing.length === 0 ? undefined : yield* lockAndRegister(queue, missing);
        return waits.map(({ id }): Registration => found.get(id) ?? later?.get(id) ?? { state: 'not-found' });
      });

    /** Finds the waits that need no more than a look: their job has ended, or will answer them. */
    const readRegistered = (queue: string, waits: ReadonlyArray<RegisteredWait>) =>
      Effect.map(
        sql<EndRow & { readonly is_registered: boolean }>`
          SELECT job.*, EXISTS (
            SELECT 1 FROM ${waitTable} AS w WHERE w.mailbox = ${mailbox} AND w.nonce = i.nonce
          ) AS is_registered
          FROM json_to_recordset(${JSON.stringify(waits)}::json) AS i(id text, nonce bigint)
          CROSS JOIN LATERAL (
            SELECT id, state, result, failed_reason, error, finished_at, is_awaited FROM ${jobTable}
            WHERE queue = ${queue} AND id = i.id OFFSET 0
          ) AS job
        `,
        (rows) =>
          new Map<string, Registration>(
            rows
              .filter((row) => row.finished_at !== null || (row.is_awaited === true && row.is_registered))
              .map((row) => [row.id, endOf(row) ?? 'pending']),
          ),
      );

    /** Whether the dispatch's key still stands for a job, as that of `throttle` does for one that is gone. */
    const isHeldFor = (queue: string, { deduplication }: NewJob, id: string) =>
      deduplication === undefined
        ? Effect.succeed(false)
        : Effect.map(
            sql`SELECT 1 FROM ${keyTable} WHERE queue = ${queue} AND id = ${deduplication.id} AND job_id = ${id}`,
            (rows) => rows.length > 0,
          );

    return {
      register: (queue, waits, isAgain) =>
        run(
          Effect.gen(function* () {
            yield* renew;
            const known = isAgain ? yield* readRegistered(queue, waits) : new Map<string, Registration>();
            const rest = waits.filter((wait) => !known.has(wait.id));
            const registered = rest.length === 0 ? [] : yield* registerNew(queue, rest);
            rest.forEach((wait, i) => known.set(wait.id, registered[i] ?? 'pending'));
            return waits.map((wait) => known.get(wait.id) ?? 'pending');
          }),
          'wait for jobs',
        ),

      add: (queue, job, nonce) =>
        run(
          Effect.gen(function* () {
            yield* renew;
            // Stored first, and the job says that there may be one. So its end finds it, however soon that is.
            yield* insertWait(queue, { id: job.id, nonce });
            for (let left = MAX_DISPATCHES; ; left--) {
              const [added = { id: job.id, isDuplicate: true }] = yield* addJobs(queue, [{ ...job, isAwaited: true }]);
              if (!added.isDuplicate) {
                return { added, registration: 'pending' as const };
              }
              const [registration = 'pending'] = yield* registerNew(queue, [{ id: added.id, nonce }]);
              const isGone = registration !== 'pending' && registration.state === 'not-found';
              if (!isGone || left === 1 || (yield* isHeldFor(queue, job, added.id))) {
                return { added, registration };
              }
              // It ended and was deleted between the two. The next dispatch finds nothing in its way.
            }
          }),
          'add a job and wait for it',
        ),

      collect: (_queues, deliver) =>
        run(
          Effect.gen(function* () {
            yield* renew;
            const gone = done;
            const goneNonces = sql`ARRAY(SELECT json_array_elements_text(${JSON.stringify(gone)}::json)::bigint)`;
            const rows = yield* sql<AnswerRow>`
              WITH gone AS (
                DELETE FROM ${waitTable} WHERE ctid = ANY(ARRAY(
                  SELECT ctid FROM ${waitTable} WHERE mailbox = ${mailbox} AND nonce = ANY(${goneNonces})
                  FOR UPDATE SKIP LOCKED
                ))
              )
              SELECT nonce, queue, job_id, state, value, error FROM ${waitTable}
              WHERE mailbox = ${mailbox} AND state IS NOT NULL AND nonce <> ALL(${goneNonces})
              ORDER BY nonce
              LIMIT ${RESULT_BATCH}
            `;
            deliver(
              rows.map((row) => ({
                queue: row.queue,
                id: row.job_id,
                nonce: Number(row.nonce),
                end: toEnd(row.state, row.value, row.error),
              })),
            );
            done = [...done.slice(gone.length), ...rows.map((row) => Number(row.nonce))];
            return rows.length;
          }),
          'collect results',
        ),

      signals: listen(mailboxChannel(names.prefix, mailbox)),

      forget: (waits) => {
        done = [...done, ...waits.map((wait) => wait.nonce)];
      },

      close: () =>
        run(
          sql`
            WITH closed AS (DELETE FROM ${mailboxTable} WHERE id = ${mailbox})
            DELETE FROM ${waitTable} WHERE ctid = ANY(ARRAY(
              SELECT ctid FROM ${waitTable} WHERE mailbox = ${mailbox} FOR UPDATE SKIP LOCKED
            ))
          `,
          'delete a mailbox',
        ).pipe(Effect.asVoid),
    };
  };

  /** A wait inside a transaction would never end: its job is only there for others once that has been committed. */
  const outsideTransaction = Effect.flatMap(Effect.serviceOption(sql.transactionService), (transaction) =>
    Option.isSome(transaction)
      ? Effect.fail(
          new QueueBackendError({
            message:
              'cannot wait for a job inside a transaction: dispatch it there, and wait for it once that is committed',
          }),
        )
      : Effect.void,
  );

  return Effect.map(makeResultOperations(openMailbox, 'Postgres', pollMs), ({ addAwaited, awaitResult }) => ({
    awaitResult: (queue, id) => Effect.andThen(outsideTransaction, awaitResult(queue, id)),
    addAwaited: (queue, job) => Effect.andThen(outsideTransaction, addAwaited(queue, job)),
  }));
}
