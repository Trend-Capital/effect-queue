# Postgres

```ts
import { PgClient } from '@effect/sql-pg';
import { PostgresBackend } from '@trendcapital/effect-queue/postgres';

const Backend = PostgresBackend.layer().pipe(Layer.provide(PgClient.layer({ url: Redacted.make(DATABASE_URL) })));
```

It makes its tables when it is built. That it can use a transaction of yours is the main reason to have a queue in Postgres.

## Dispatch in your own transaction

`dispatch` runs on the `SqlClient` in context, so inside
`sql.withTransaction` the job is written in your transaction. If the transaction rolls back, the job never existed,
and workers are only woken on commit. This is the transactional outbox, with no outbox table.

```ts
yield* sql.withTransaction(
  Effect.gen(function* () {
    yield* sql`INSERT INTO users ${sql.insert(user)}`;
    yield* EmailQueue.dispatch({ to: user.email, subject: 'Welcome' }); // only if the insert commits
  }),
);
```

- Use the same `SqlClient` the backend was built from.
- A failing `dispatch` aborts your transaction, as any failing statement does in Postgres. Wrap it in a nested
  `withTransaction` (a savepoint) if you want to recover from that.
- The backend needs transactions to be `READ COMMITTED` unless they say otherwise, which is how Postgres comes. Where a role or
  database has another `default_transaction_isolation` the layer fails to build. Your own transactions can be `REPEATABLE READ` or
  `SERIALIZABLE`. A dispatch with a deduplication key, or a `putState`, then fails when another one was there first, and you
  run the transaction again, as you do for your own statements.
- `awaitResult` and `execute` fail inside a transaction: nobody else sees the job before the commit, so its result could
  not come. Dispatch in the transaction and wait after it.
- A dispatch with a deduplication key locks the key to the end of your transaction. Until then, other dispatches with
  the key wait, and so does settling the job that holds it. Keep such a transaction short.
- `putState` joins your transaction like `dispatch` does. Writers of one state group take turns (an advisory lock
  held to the end of the transaction), so keep a transaction that writes state short.

## The server and the client

- Use `@effect/sql-pg` 4.2.2 or later. In earlier versions a claim or settlement that is interrupted at the wrong moment,
  for example by a shutdown, can leave its pooled connection unusable for good
  ([Effect #12160](https://github.com/Effect-TS/effect/pull/12160)).
- Postgres 13 or later. It was tried on 13 to 18.
- The tables (`eq_job`, `eq_queue`, `eq_event` and others; change the prefix with `PostgresBackend.layer({ prefix })`) are
  created when the layer is built, and a database of an earlier version is brought up to date. That works while older
  processes run. If you run migrations yourself, see [below](#migrations).
- Idle workers `LISTEN` for wake-ups when the client supports it (`PgClient` does). All workers, waits for results and relay
  subscriptions on one client share one pooled connection for that, however many there are, so give the client at least two
  (`maxConnections`, 10 by default). With one, and with other `SqlClient`s, they poll every `pollInterval` (500 ms).
- PgBouncer in transaction mode does not pass notifications on. The backend finds out as it starts to listen, logs a warning
  and polls, so jobs start up to 500 ms late. To avoid that, connect to the server directly or use session mode. If
  PgBouncer has `max_prepared_statements = 0`, also set `prepare: false` on `PgClient`.
- If a host freezes or vanishes in the middle of a claim or settlement, Postgres ends its session after 30 s, which
  frees the jobs. The backend sets `idle_in_transaction_session_timeout` for this in the transactions it opens, unless the
  connection already has one. It leaves your transactions alone, so set your own for those.
- A transaction elsewhere on the server that stays open for minutes does not slow the queue down, but Postgres cannot reuse the
  space of deleted jobs until it ends.

## What to expect

- Dispatches that a process makes at about the same time go to the server in one statement, so they share a commit. Nothing
  waits for others to come: a dispatch is only held back while two statements for its queue are under way, and never for more
  than 20 ms. With a commit of 1 ms, ten fibers that dispatched one job after another stored 4,000 to 6,700 jobs/s, where each
  job in a statement of its own gave 1,100. Dispatches in your transaction, and those with a `jobId`, an `idempotencyKey` or a
  deduplication key, take a statement each. `dispatchMany` is still the cheapest way to add many jobs.
- Waiting for jobs costs little more than running them: 5,000 calls of `execute` at once took 0.8 s, and as many that
  nobody waited for 0.5 s.
- Workers complete jobs that finish at the same time in one statement, which also claims the next ones. A job with a
  deduplication key or a parent, one with `recordAttempts: 'all'`, and one that fails or is retried takes a transaction of its own.
- The claims of a queue with limits take turns: each locks the queue's row until it commits, and counts the active jobs. So
  the disk sets the pace. With a `concurrency` of 10, jobs of 5 ms and four processes, a queue ran 650 to 1,100 jobs/s where
  a commit took 1 ms; Redis ran 1,500. Other queues are not affected. `setLimits` and
  `rateLimit` inside your own transaction hold those claims up until it ends.
- The claims of a queue with [lanes](limits-and-lanes.md#lanes-fair-shares-for-tenants) take turns in the same way, and one takes about ten round trips, so
  let workers have a `concurrency` that claims many jobs at once. A claim of 50 jobs took as long as one of a single job: 9 to 14 ms on a busy
  laptop, with 10 lanes as with 100,000. A queue that has had lanes claims in this way until it is obliterated.
- A retention `count` of 20 or more is approximate. A process trims a queue on the first job it finishes there and then
  on one in every tenth of `count` (at most 5,000), so the queue can hold that many more for each process that works on
  it, also once it is idle. For an `age` it looks after a tenth of that, and at least once a second.
- `events()` polls every `pollInterval`. To never skip an event that commits late, a stream only reads events from
  transactions older than every running one. A transaction on the server that has written something and stays
  open delays events for every queue until it ends; one that has only read does not. Job processing is not affected.
- The history of events is in an `UNLOGGED` table, which costs no write to the log. A crash of the server empties it, and a
  standby starts without it. Jobs are not affected.

## The relay

- It makes tables of its own (`eq_relay_message`, `eq_relay_counter`, `eq_relay_node`, `eq_relay_retained`,
  `eq_relay_lease`). The first three are `UNLOGGED`: they cost no write to the log, and a crash of the server empties them,
  which subscribers see as a `Gap`. Retained values and leases survive it. Use `PostgresRelay.layer({ prefix })` for others.
- A process with relay subscriptions hears every message of its namespace, not only those it wants. Give topics with much
  traffic that few processes need a `namespace` of their own.
- What the relay does is never part of your transaction. To tell others about a change, publish after the commit. Inside a
  transaction it needs a second connection of the pool.

## Migrations

By default the library creates and upgrades its tables. To do that with your own tool, for example because the app's role may
not change tables, take the schema as SQL and tell the layer to leave it alone:

```ts
import { writeFileSync } from 'node:fs';
import { PostgresBackend } from '@trendcapital/effect-queue/postgres';

const file = `migrations/0042_effect_queue_v${PostgresBackend.schemaVersion}.sql`;
writeFileSync(file, PostgresBackend.schemaSql()); // schemaSql({ prefix }) for another prefix

const Backend = PostgresBackend.layer({ migrate: false });
```

- The file is plain SQL for Prisma, Drizzle, Flyway, `psql` or anything else that runs files. It may run as a whole, in one
  transaction or not. For tools that send one statement at a time, split it at `--> statement-breakpoint`, as Drizzle does.
- With `migrate: false` the layer never changes a table. It fails to build, and says what is missing, if the tables are
  not there or older than the library needs.
- `schemaVersion` goes up with a release that changes the tables; the changelog says so. Then add a new migration with the new
  `schemaSql()`. The script is always the whole schema: it creates what is missing and can run again. Run it before
  the new version starts. Processes of the version before go on working.
- It is safe while jobs run. It first locks all tables together, for which it waits for transactions that use them. In
  one transaction, jobs then stand still until the script is done, which takes as long as building the new indexes does.
- `PostgresRelay` has the same: `migrate`, `schemaSql` and `schemaVersion`.
