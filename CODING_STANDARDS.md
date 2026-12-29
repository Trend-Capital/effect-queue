# Coding standards

Conventions that lint and the type checker do not enforce.

## Files and naming

- **File names are kebab-case with a `.role` suffix**: `job.worker.ts`, `queue-backend.service.ts`, `redis.lua.ts`,
  `backoff.util.ts`. Roles in use: `service` (an Effect service tag and its contract), `backend` (a `QueueBackend`
  implementation), `definition`, `worker`, `scheduler`, `sandbox`, `engine`, `workflow` (a workflow definition, in
  examples), `lua`, `redis` / `postgres` / `memory` (one feature on one store), `queue` (a feature's `JobQueue` methods),
  `relay` (a part of `Relay`), `flow`, `link` (a part of a flow over two stores), `module` / `decorator` (NestJS), `api` (what
  the dashboard's server answers), `view` (a page of the dashboard), `asset` (made by a script, not by hand), `prelude` (what
  the examples in the docs may use), `type`, `error`, `metric`, `util`, and `spec` / `conformance` / `fixture` / `entry` in
  tests.
- **Types sit beside their module** in `x.type.ts`. An error class is defined in the file that throws it; errors that
  user code throws (`UnrecoverableError`, `RetryLaterError`, `RateLimitedError`) live in `job/job.error.ts`.
- **Data shapes are `type`s.** An `interface` is a contract with an `I` prefix and only lives in an `x.interface.ts`
  file. Effect service shapes are `type`s passed to `Context.Service`.
- **Pure helpers go in a co-located `<name>.util.ts`**, with a co-located `<name>.util.spec.ts`.
- **Names are singular** throughout: files, folders, enums.
- **Queue names are noun-first**: `email-send`.
- **Enums are string-valued TS `enum`s** with a singular name and UPPER_CASE members (`JobState.WAITING`).
- **Module-level literal constants are UPPER_SNAKE.**
- **Booleans read as questions**: `isPaused`, `hasReady`, `canRetry`. This applies to variables and to fields we define.
- **A `Schema` is PascalCase and shares its type's name**: `const Email = Schema.Struct(...)`,
  `type Email = typeof Email.Type`.

## Syntax and libraries

- **Declare top-level functions with `function`**, not `const x = () =>`.
- **`Effect.gen` for doing, `pipe` for building.**
- **The library (`packages/effect-queue`) imports only `effect`.** An adapter for a framework is a package of its own
  that imports the library through its public entry points. Platform packages (`@effect/platform-bun`,
  `@effect/platform-node`) are for tests and examples. Anything platform-specific reaches the library as a layer:
  `Redis.Redis`, `Worker.WorkerPlatform`, `WorkerRunner.WorkerRunnerPlatform`.
- **Bound every fan-out**: `Effect.forEach` with `concurrency` wherever a list has unknown length.
- **Read the source of Effect for the installed version** before relying on an API.

## Backends

- **Every state transition is one atomic operation**: one Lua script in Redis, one synchronous block in memory.
- **Time comes from the store** (`TIME` in Lua, `Clock` in memory), never from the caller.
- **Settlements check the lock token** and fail with `LockLostError` when it no longer holds the job.
- **Payloads are opaque strings in the store.** Never parse them in Lua.
- **Numbers written from Lua go through `int()`**: Lua's default number format drops digits.
- **A feature of the store is a slice**, as `cancel` is: see "Code layout" in `docs/design.md`.
- **A new backend passes the conformance suite in `packages/effect-queue/src/testing/conformance` unchanged.** What every
  backend has to do is tested there, never in a spec of its own: the package exports it. It is source code, so the rules
  for `src` hold, and it takes `expect` from `suite.util.ts`.
- **A new operation is added to the random steps** of `packages/effect-queue/test/support/differential-step.util.ts`.
- **State writes are all or nothing.** `putState` checks every `ifVersion`, then writes and adds its jobs, in one
  atomic step. Code on top of it (the workflow engine) reads, decides in TypeScript and writes conditionally, starting
  over when the write is refused; it never assumes two calls happen together.

## Errors and logging

- **The worker never dies from a backend error.** It logs, backs off and carries on; the stalled sweep recovers
  anything it could not settle.
- **Log with `Effect.log*` and annotations** (`queue`, `workerId`, `jobId`), never `console`.

## Tests

- **Test against real infrastructure.** Backend and worker tests run on memory and on Redis through both BunRedis and
  NodeRedis; sandbox tests run on BunWorker, Node worker_threads and Node child processes. Keep co-located `*.spec.ts`
  unit tests for pure logic.
- **Each test uses its own queue name** (`uniqueQueueName`), so tests can share a Redis.
- **Test names are present tense**: `it('retries a failing handler, then completes', ...)`.
- **A test is an Effect.** Tests are Vitest through `@effect/vitest`: `it.live(title, () => runTest(layer, body))` for
  real time and real stores, `it.effect` when the test drives `TestClock`. `runTest` builds the layer for that test
  and closes the body's scope before the layer's. Plain `it` is for tests with no Effect in them.
- **Wait on state, not on time.** Poll with `eventually` or `awaitState` instead of sleeping, and leave real margin
  (hundreds of milliseconds) wherever a test does measure an interval. Workflow test files run in parallel, so a
  test there must also hold when two things happen in either order. The other files run one at a time because some
  of their tests still measure short intervals.
- **Effect's own tests are not ours to edit.** `packages/effect-queue/test/upstream/effect` is a verbatim copy;
  what differs here is listed, with reasons, in `packages/effect-queue/test/upstream/upstream-suite.util.ts`.
