# effect 4.1.5 vs 4.2.0: changes relevant to effect-queue

Written 2026-12-02, when the project moved from `effect@4.1.5` to `4.2.0` (with `@effect/platform-bun`,
`@effect/platform-node` and `@effect/sql-pg` at 4.2.0).

Source: the `## 4.2.0` sections of `packages/{effect,platform/bun,platform/node,platform/node-shared,sql/pg}/CHANGELOG.md`
in `~/reference-repos/Effect-TS/effect-4.2.0`, plus `diff -r` against `~/reference-repos/Effect-TS/effect-4.1.5` for
the modules the library imports (`workers`, `rpc`, `persistence`, `sql`, `BunWorker`, `NodeWorker`, `BunRedis`,
`NodeRedis`, `PgClient`). Read from source, not run, except where it says "measured".

**Summary: no API the library uses changed shape, and no code change was needed for 4.2.0.** The changes below are
fixes the library benefits from, or new knobs it might expose later.

## The type error that was not 4.2's

`Effect.andThen(byAge, byCount)` in `src/backend/postgres.backend.ts` (`applyRetention`) fails with TS2769 under
TypeScript 7 (`bun check`) but passes under TypeScript 6 (`tsc`, this repo's `typecheck`).
Measured on the same source: TS 7.0.2 fails with effect 4.1.5 and with 4.2.0; `tsc` 6.0.3 passes with both.
`andThen`'s overloads (`Effect.ts:2283`) and `Statement` (`sql/Statement.ts:112`) are unchanged between the versions.

Each operand was the union `Effect<void> | Statement<Row>`. Inferring `A` from it gives two candidates, `void` and
`readonly Row[]`, neither a subtype of the other, so the checker keeps the first in union order. TypeScript 6 put
`Effect<void>` first (and `Statement<Row>` is assignable to `Effect<void>`); TypeScript 7 orders unions differently,
picks `readonly Row[]` and rejects `Effect.void`. The fix declares both operands as `Effect.Effect<unknown, SqlError>`,
so there is no union to infer from.

## Fixes that affect the library

| Commit | Change | Where it matters here |
| --- | --- | --- |
| `bfbc048` (#10988) | `Pool.get` no longer sometimes hangs after a failed acquisition; it fails with the error. | `Redis.reserve` is a `Pool` (`persistence/Redis.ts:194`), used by every idle Redis worker and event stream. The sandbox's `RpcClient.layerProtocolWorker` pools threads with `Pool` (`rpc/RpcClient.ts:1632`). A failed connect or spawn could previously hang the caller instead of surfacing as a backend error the worker retries. |
| `3727adf` | `Pool` no longer starts another acquisition after a failed checkout when no borrower is waiting. | Same pools: fewer wasted reconnects or respawns after a failure. |
| `9318e5b` (#10819) | A forked fiber interrupted before it starts no longer sometimes runs its effect. | `JobWorker` runs each job in a `FiberSet` fiber and interrupts them on shutdown or a lost lock. A job interrupted before its fiber started could still run its handler after being put back. |
| `ed6a8fa` (#11208) | A `PgConnection` whose cancellation was not confirmed rejects queued and later queries with `ConnectionError` instead of sending them. | An interrupted Postgres statement (shutdown, a lost lock) can no longer have a late cancel hit another statement on the same pooled connection. Those queries now fail fast and reach the worker as `QueueBackendError`, which it already logs and retries. |
| `296c209` (#10855) | A retired `PgPool` session keeps its `maxConnections` slot until its socket closes. | Pool sizing for workers that each hold a `LISTEN` connection stays honest after `pg_terminate_backend`. |
| `35f29b6` | `Cron.next` / `Cron.prev` follow host DST transitions when the cron has no time zone. | Only a prebuilt `Cron.Cron` without a time zone passed to `JobScheduler`. A cron string is parsed with `timeZone ?? 'UTC'` (`job-schedule.util.ts`), so it is unaffected. |

## New knobs, not used yet

- `Worker.CloseTimeout` (`eba809b`, `workers/Worker.ts:166`): how long `BunWorker` / `NodeWorker` wait for a closing
  thread or process before terminating it. **Default 5 s, the value 4.1.5 hard-coded**, so sandbox shutdown is
  unchanged. `Sandbox.layer` could take it as an option.
- `BunWorker` still listens only for `error` while a thread runs (`BunWorker.ts:87`), so `Sandbox`'s re-emitting of
  `close` as `error` is still needed.
- `SqlClient.batch` (`a154d06`): several statements in one atomic round trip on Postgres. Possibly useful for multi-
  statement transitions, which currently run as a transaction of separate statements.
- `Statement.SpanNameGenerator` (`5031d70`) and `PgClient` `connectRetrySchedule` (`7b42d45`): app-level settings.

## Checked and not relevant

- `cdba62c`: Postgres now infers the type of plain string-array parameters, so `unnest(${ids})` needs a cast. The
  backend passes lists as JSON text (`json_array_elements_text(${JSON.stringify(ids)}::json)`), never as arrays.
- `BunRedis`, `NodeRedis` and `effect/persistence/Redis` are unchanged.
- `rpc` changes are HTTP batch spans, `onInvalidRequest`, and middleware that throws synchronously; none touch the
  worker protocol's behaviour.
- `Stream.merge` now starts both sides at once (`0d2bb4a`); the library does not use it.
