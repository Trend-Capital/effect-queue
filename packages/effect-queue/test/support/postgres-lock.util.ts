import { Context, Data, Deferred, Effect, Fiber, Layer } from 'effect';
import { SqlClient } from 'effect/sql';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { eventually } from './job-test.util.ts';
import { POSTGRES_CLIENT } from './postgres.util.ts';

/** The backend with its client, so that a test can hold a transaction of its operations open. */
export const TRANSACTIONAL = PostgresBackend.layer().pipe(Layer.provideMerge(POSTGRES_CLIENT));

class RollbackError extends Data.TaggedError('RollbackError') {}

/** Runs an operation on a connection of its own, though the caller is in a transaction. */
export function outside<A, E, R>(sql: SqlClient.SqlClient, operation: Effect.Effect<A, E, R>) {
  return Effect.updateContext(
    operation,
    (context: Context.Context<R>) =>
      Context.omit(sql.transactionService)(context as Context.Context<unknown>) as Context.Context<R>,
  );
}

/** Waits until something waits for a lock of the session `pid`. */
export function awaitBlocked(sql: SqlClient.SqlClient, pid: number) {
  return eventually(
    // Not pg_stat_activity, which a transaction reads only once.
    sql`SELECT pid FROM pg_locks WHERE NOT granted AND ${pid} = ANY(pg_blocking_pids(pid))`,
    (blocked) => blocked.length > 0,
  );
}

/** Runs `first` in a transaction that is only ended once `second` waits for one of its locks. Returns both results. */
export function overlap<A, B, E1, E2>(
  first: Effect.Effect<A, E1, QueueBackend>,
  second: Effect.Effect<B, E2, QueueBackend>,
  end: 'commit' | 'rollback' = 'commit',
) {
  return Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const isDone = yield* Deferred.make<{ readonly pid: number; readonly result: A }>();
    const mayEnd = yield* Deferred.make<void>();
    const holder = yield* sql
      .withTransaction(
        Effect.gen(function* () {
          const result = yield* first;
          const [session] = yield* sql<{ readonly pid: number }>`SELECT pg_backend_pid() AS pid`;
          yield* Deferred.succeed(isDone, { pid: session?.pid ?? 0, result });
          yield* Deferred.await(mayEnd);
          return end === 'commit' ? undefined : yield* new RollbackError();
        }),
      )
      .pipe(
        Effect.catchTag('RollbackError', () => Effect.void),
        Effect.tapCause((cause) => Deferred.failCause(isDone, cause as never)),
        Effect.forkScoped,
      );
    const { pid, result } = yield* Deferred.await(isDone);
    const waiting = yield* Effect.forkScoped(second);
    yield* eventually(
      sql`SELECT pid FROM pg_stat_activity WHERE ${pid} = ANY(pg_blocking_pids(pid))`,
      (blocked) => blocked.length > 0,
    );
    yield* Deferred.succeed(mayEnd, undefined);
    yield* Fiber.join(holder);
    return [result, yield* Fiber.join(waiting)] as const;
  });
}

/** The jobs that `operation` has locked by the time it gets to `id`, which another transaction holds. */
export function lockedBefore<A, E>(queue: string, id: string, operation: Effect.Effect<A, E, QueueBackend>) {
  return Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const { locked, running } = yield* sql.withTransaction(
      Effect.gen(function* () {
        const [session] = yield* sql<{ readonly pid: number }>`
          SELECT pg_backend_pid() AS pid FROM eq_job WHERE queue = ${queue} AND id = ${id} FOR UPDATE
        `;
        const fiber = yield* Effect.forkScoped(outside(sql, operation));
        yield* awaitBlocked(sql, session?.pid ?? 0);
        const jobs = yield* sql<{ readonly id: string }>`SELECT id FROM eq_job WHERE queue = ${queue}`;
        const free = yield* sql<{ readonly id: string }>`
          SELECT id FROM eq_job WHERE queue = ${queue} FOR UPDATE SKIP LOCKED
        `;
        const isFree = new Set(free.map((job) => job.id));
        return { running: fiber, locked: jobs.map((job) => job.id).filter((other) => !isFree.has(other)) };
      }),
    );
    yield* Fiber.join(running);
    return locked;
  });
}
