# Effect workers (effect 4.0.5, @effect/platform-bun 4.0.5)

Source: `~/reference-repos/Effect-TS/effect-4.0.5` (tag `effect@4.0.5`, commit `7f524e25c`). All paths below are relative to that root unless absolute. "Observed" = measured in a scratch Bun 1.4.4 project (see §9). "Inference" = read from code, not run.

## 0. TL;DR

- Two layers. **Low level**: `effect/workers/Worker` (parent) + `effect/workers/WorkerRunner` (child): untyped `send`/`run` over `postMessage`, one worker per `spawn(id)`, no pooling, no request/response correlation.
- **Typed layer** (what replaced v3 `SerializedWorker`, which no longer exists anywhere in the tree): **RPC over the worker protocol**. `RpcClient.layerProtocolWorker({ size | minSize/maxSize, concurrency, ... })` on the parent and `RpcServer.layerProtocolWorkerRunner` in the worker. That gives a pool, schema-typed req/res, typed errors, streams, interruption propagation, transferables.
- Bun: `BunWorker.layer((id) => new globalThis.Worker(url))` on the parent, `BunWorkerRunner.layer` in the worker. Ran end to end; see §9.
- Main sandbox weakness on Bun: if a worker **exits** (`process.exit`, OOM-kill style death without an `error` event), the parent is never told. In-flight calls hang and the worker is never respawned (observed). An uncaught throw (`error` event) is detected and respawned after ~1 s (observed).

## 1. Import paths

- `effect/package.json:32-62`: `"./workers": "./src/workers/index.ts"`, `"./rpc": "./src/rpc/index.ts"`, plus wildcard `"./*": "./src/*.ts"`. So `effect/workers/Worker`, `effect/workers/WorkerRunner`, `effect/workers/WorkerError`, `effect/workers/Transferable`, `effect/rpc/RpcClient`, `effect/rpc/RpcServer`, `effect/rpc/RpcWorker` all resolve. Published builds map these to `dist/*.js` (`effect/package.json:76-99`).
- Barrel: `packages/effect/src/workers/index.ts:12-30` (`Transferable`, `Worker`, `WorkerError`, `WorkerRunner`). RPC barrel exports `RpcWorker` at `packages/effect/src/rpc/index.ts:72`.
- `@effect/platform-bun`: `packages/platform/bun/package.json` `"./*": "./src/*.ts"`, so `@effect/platform-bun/BunWorker`, `@effect/platform-bun/BunWorkerRunner`. Peer-depends on `effect`, depends on `@effect/platform-node-shared`.
- Path history: these modules were `effect/unstable/workers/*` and `effect/unstable/rpc/*` through the rc line (exists at tag `effect@4.0.0-rc.115`). They were moved to top-level paths in `1b4461ec3` ("Move unstable Effect modules to top-level paths", 2026-09-22). Every module is still annotated `@stability unstable` (e.g. `packages/effect/src/workers/Worker.ts:11`). Older snippets that import `effect/unstable/...` do not apply to 4.0.5.

## 2. Low-level API: `effect/workers/Worker` (parent side)

File: `packages/effect/src/workers/Worker.ts` (256 lines).

| Export | Signature / meaning | Cite |
| --- | --- | --- |
| `WorkerPlatform` (service) | `{ spawn<O, I>(id: number): Effect<Worker<O, I>, WorkerError, Spawner> }` | `:31-35` |
| `Worker<O, I>` (interface) | `send(message: I, transfers?: ReadonlyArray<unknown>): Effect<void, WorkerError>`; `run<A,E,R>(handler: (message: O) => Effect<A,E,R>, options?: { onSpawn?: Effect<void> }): Effect<never, E \| WorkerError, R>` | `:46-59` |
| `makeUnsafe` | Wraps raw `send`/`run` (which see `PlatformMessage`) into a `Worker`; `[0]` triggers `onSpawn`, `[1, x]` goes to handler | `:70-87` |
| `PlatformMessage` | worker→parent wire: `readonly [ready: 0] \| readonly [data: 1, unknown]` | `:97` |
| `Spawner` / `SpawnerFn<W>` | service holding `(id: number) => W` (platform-specific worker object) | `:107-133` |
| `layerSpawner(spawner)` | `Layer<Spawner>` | `:142-144` |
| `makePlatform<W>()({ setup, listen })` | builds a `WorkerPlatform` from platform hooks: `setup({ worker, scope }) => Effect<P, WorkerError>` where `P` has `postMessage(msg, transfers?)`, and `listen({ port, emit, deferred, scope }) => Effect<void>` | `:155-171` |

Semantics of `makePlatform(...).spawn(id)` (`:173-254`):
- `spawn(id)` does **not** create the OS worker. It only returns a handle. The `SpawnerFn` is called inside `run` (`:197-200`). So nothing starts until `run` is running. Each `run` call (and each retry) calls `spawn(id)` again and gets a **new** native worker.
- `run` sets up a scope, a `FiberSet` for handler fibers (`:207-211`), then waits for the `[0]` ready message (`:231`). It races `ready.await` against `FiberSet.join`, so a worker that dies before the handshake fails `run` instead of hanging (fix `0c95c04b4`, 2026-09-02; tests `packages/effect/test/workers/Worker.test.ts:30-90`).
- Each incoming data message is forked as its own fiber: `run(handler(data[1]))` (`:225`). Handlers run **concurrently and unordered**, and a handler failure fails the FiberSet and so fails `run` (inference from `FiberSet.join` at `:239`).
- `send` before ready is **buffered** in memory (`:244-251`) and flushed after the handshake (`:232-238`). After `run`'s scope closes, `currentPort` is reset (`:201-206`), so later sends buffer again (inference: they buffer until the next `run`, and are dropped if there is none).
- `send` wraps the payload as `[0, message]` (`:180`) and maps a throwing `postMessage` (e.g. a DataCloneError) to `WorkerError(WorkerSendError)` (`:179-188`, fix `6310a8c68`; test `packages/effect/test/workers/WorkerError.test.ts:92-130`).
- `run` returns `Effect<never, ...>`. It never succeeds. It ends only by failure (worker error or handler error) or interruption. It is `uninterruptibleMask` with `restore` around the waits (`:194`, `:231`, `:239`), so it can be interrupted while waiting.

## 3. Low-level API: `effect/workers/WorkerRunner` (worker side)

File: `packages/effect/src/workers/WorkerRunner.ts` (61 lines).

| Export | Signature | Cite |
| --- | --- | --- |
| `WorkerRunner<O, I>` | `run(handler: (portId: number, message: I) => Effect<A,E,R> \| void): Effect<void, WorkerError, R>`; `send(portId, message: O, transfers?): Effect<void>`; `sendUnsafe(portId, message, transfers?): void`; `disconnects?: Queue.Dequeue<number>` | `:25-40` |
| `PlatformMessage<I>` | parent→worker wire: `readonly [request: 0, I] \| readonly [close: 1]` | `:50` |
| `WorkerRunnerPlatform` (service) | `{ start<O, I>(): Effect<WorkerRunner<O, I>, WorkerError> }` | `:59-61` |

`portId` is always `0` for Bun and Node dedicated workers (`packages/platform/bun/src/BunWorkerRunner.ts:60`, `packages/platform/node/src/NodeWorkerRunner.ts:67`). Multi-port (SharedWorker) is only relevant to the browser platform. `disconnects` is not set by Bun or Node.

## 4. Wire protocol (complete)

```
parent → worker:  [0, payload]   request/data            (Worker.ts:180)
                  [1]            close request            (BunWorker.ts:58, NodeWorker.ts:59)
worker → parent:  [0]            ready handshake          (BunWorkerRunner.ts:90, NodeWorkerRunner.ts:122)
                  [1, payload]   data                     (BunWorkerRunner.ts:96, NodeWorkerRunner.ts:47)
```

- Serialization is plain **structured clone** via `postMessage`. Effect does no encoding at this layer. For Node child processes (`fork`), it is `process.send` (JSON/advanced IPC serialization per Node options) and **transfers are ignored** (`NodeWorker.ts:46-48`, `NodeWorkerRunner.ts:45`).
- Transfer lists: parent passes `transfers` as the second positional arg to `postMessage` (`Worker.ts:180`). The Bun runner passes `{ transfer }` (`BunWorkerRunner.ts:96-98`).
- RPC layer on top: messages are RPC `FromClientEncoded`/`FromServerEncoded` objects encoded with `Schema.toCodecJson` (JSON-shaped values), then structured-cloned. `RpcSerialization` is **not** used for workers (`packages/effect/src/rpc/RpcClient.ts:1472-1474`, `packages/effect/src/rpc/RpcServer.ts:1579-1581`).

### Transferables (`effect/workers/Transferable`, `packages/effect/src/workers/Transferable.ts`)

- `Collector` service (`:28-37`), `makeCollectorUnsafe`/`makeCollector` (`:47-76`), `addAll(iterable)` (`:86-94`, a no-op when there is no collector in context), `getterAddAll(f)` (`:104-114`).
- `Transferable.schema(self, f)` / `schema(f)(self)` (`:139-161`): wraps a schema so that **encoding** pushes `f(encoded)` into the current `Collector`. Its JSON codec is passthrough (`:153-155`, `:163-166`), so the raw object survives `toCodecJson`.
- Ready-made: `Transferable.ImageData` (`:175`), `Transferable.MessagePort` (`:187`), `Transferable.Uint8Array` (`:199-202`, which transfers `.buffer`).
- Wiring: the RPC client creates a collector per request when the protocol `supportsTransferables` (`RpcClient.ts:691-697`). The worker client protocol reports `true` (`RpcClient.ts:1471`), and so does the worker server (`RpcServer.ts:1576`; per-response collector `RpcServer.ts:818-821`, provided at `:757`). So use `Transferable.Uint8Array` in an RPC payload or success schema to move a buffer without copying. Caveat: a transferred buffer is detached in the sender (standard web semantics; not tested here).

## 5. Platform implementations

### Bun parent: `packages/platform/bun/src/BunWorker.ts`

- `layer(spawn: (id: number) => globalThis.Worker): Layer<WorkerPlatform | Spawner>` (`:30-36`). `layerPlatform` (`:47-95`).
- `setup` (`:49-67`): listens for the Bun-specific `"close"` event to resolve `closeDeferred`. It adds a scope finalizer that does `worker.postMessage([1])`, awaits `close` with `Effect.timeout(5000)`, and on any failure or timeout calls `worker.terminate()`. The 5 s is hard-coded and not configurable.
- `listen` (`:69-93`): `message` → `emit(event.data)`; `error` → fails the run with `WorkerError(WorkerUnknownError("An error event was emitted", cause: event.error ?? event.message))`. Listeners are removed on scope close. **There is no `messageerror` listener, and the `close` event is not treated as failure.** Compare Node below. Consequence (observed): a worker that exits without an `error` event leaves `run` pending forever.
- Spawning is entirely your callback. Effect never builds the URL. Use `new globalThis.Worker(new URL("./worker.ts", import.meta.url).href)`. Bun runs `.ts` worker entrypoints directly (observed). Bun `WorkerOptions` include `smol`, `ref`, `env`, `argv`, `preload`, `name`, `type`. `resourceLimits` is **commented out** in the bun-types typings (`node_modules/bun-types/bun.d.ts:702` in bun-types 1.4.4), so there are no per-worker heap limits on Bun (inference: unsupported).

### Bun worker: `packages/platform/bun/src/BunWorkerRunner.ts`

- `layer: Layer<WorkerRunnerPlatform>` (`:35-103`). It uses the global `self` (`declare const self: MessagePort`, `:24`).
- `start` fails with `WorkerSpawnError("not in a Worker context")` only if `!("postMessage" in self)` (`:37-41`). Observed: running the worker file directly on the Bun **main** thread does *not* fail. Bun's main-thread global has `postMessage`, so the runner waits forever.
- `run` (`:43-93`) forks each request handler with the captured context (`:49-50`, `:60-65`) and tracks fibers in the run scope (`Fiber.runIn(scope)`, `:48`). Handler failures that are not interrupt-only are only **logged** (`"unhandled error in worker"`, `:51-56`). They do not reach the parent at this layer. `messageerror` fails `run` with `WorkerReceiveError` (`:70-80`). `run` posts `[0]` (`:90`) and then waits for the close message.
- On `[1]`, it completes `closeLatch` (`:66-68`). That closes the scope, which interrupts in-flight handler fibers (inference: `Fiber.runIn(scope)`). It deliberately does **not** call `self.close()`/`port.close()`. That call was removed in `be560ff3a` ("Fix Bun worker graceful shutdown without self.close", 2026-10-09). The worker then exits when its event loop drains, which fires the parent's `close` event. Observed graceful shutdown: about 10-50 ms.

### Node, for comparison: `packages/platform/node/src/NodeWorker.ts`, `NodeWorkerRunner.ts`

- The parent accepts `worker_threads.Worker` **or** `child_process.ChildProcess` (fork with IPC) (`NodeWorker.ts:34-51`, `:118-124`). The kill path is `terminate()` or `kill("SIGKILL")` after the 5 s timeout (`:55-66`).
- Node `listen` fails the run on `messageerror`, `error` **and `exit`** (`"The worker has exited with code: N"`) (`NodeWorker.ts:69-104`). So Node detects a dead worker and Bun does not.
- The Node runner supports `parentPort` or `process.send` (`NodeWorkerRunner.ts:37-47`). On close it calls `parentPort.close()` or `process.channel.unref()` (`:73-79`). Recent fixes: await termination (`c76524e1d`), preserve `sendUnsafe` payloads (`9252a00ba`; test `packages/platform/node/test/NodeWorkerRunner.test.ts:12-30`, fixture `packages/platform/node/test/fixtures/worker-runner.ts`).
- The child-process variant is the only built-in path to **process-level** isolation (a separate heap that can be SIGKILLed). Bun's `BunWorker` only handles `globalThis.Worker` (a thread). The Node RPC e2e over `CP.fork` is **commented out** in `packages/platform/node/test/RpcServer.test.ts:226-240`, so there is no CI coverage for it.

## 6. Typed layer: RPC over workers (the v4 replacement for `SerializedWorker`)

### Parent: `RpcClient.makeProtocolWorker` / `layerProtocolWorker` (`packages/effect/src/rpc/RpcClient.ts:1311-1502`)

```ts
layerProtocolWorker(
  | { size: number; concurrency?: number; targetUtilization?: number }
  | { minSize: number; maxSize: number; concurrency?: number; targetUtilization?: number; timeToLive: Duration.Input }
): Layer<RpcClient.Protocol, WorkerError, Worker.WorkerPlatform | Worker.Spawner>
```

- **Pool**: each pool item is one native worker. `acquire` does `worker.spawn(workerId++)` and forks `backing.run(...)` (`:1344-1401`). With `size`, the pool is `Pool.make` (fixed size). With `minSize/maxSize/timeToLive`, it is `Pool.makeWithTTL` (`:1406-1420`). `concurrency` is the number of permits per worker, i.e. max in-flight RPCs per worker, default `1` (`packages/effect/src/Pool.ts:227-228`, `:365`). `targetUtilization` is clamped to [0.1, 1], default 1 (`Pool.ts:230-236`, `:374`). The TTL strategy is "usage" by default (`Pool.ts:313-326`).
- Workers in a fixed pool are spawned **eagerly** at layer build (observed: `spawn id 0`, `spawn id 1` print before the first call). The layer also does `Effect.scoped(Pool.get(pool))` once (`:1465`). With `concurrency > 1`, the pool fills one worker before using the next. Observed: 8 concurrent calls with `size: 2, concurrency: 4` split 4/4 across threadIds 1 and 2.
- **Per-request lease**: a `Request` takes `Pool.get`, registers `{ clientId, worker, latch }`, sends, and holds the lease until the latch opens on `Exit` (`:1438-1447`). So a streaming RPC holds a worker permit for the whole stream. `Interrupt` and `Ack` are routed to the same worker (`:1449-1461`).
- **Crash handling**: if `backing.run` fails, `tapCause` releases that worker's entries and broadcasts `ClientProtocolError(RpcClientError{ reason: WorkerErrorReason | RpcClientDefect })` (`:1377-1393`). The client turns that into a failure of **all** pending requests on that client (`RpcClient.ts:775-781`). Then `Effect.retry(Schedule.spaced(1000))` re-runs `backing.run`, which calls the spawner again with the **same id**, i.e. respawns (`:1394`). Requests the pool routes to that item while it respawns sit in the `Worker.send` buffer (Worker.ts:244-251) until the new worker is ready (observed: about 1 s stall).
- **InitialMessage**: if `RpcWorker.InitialMessage` is in context, `onSpawn` sends `{ _tag: "InitialMessage", value }` with transfers on every (re)spawn (`:1370-1375`). Build it with `RpcWorker.layerInitialMessage(schema, effect)` (`packages/effect/src/rpc/RpcWorker.ts:98-108`) and read it in the worker with `RpcWorker.initialMessage(schema)` (`RpcWorker.ts:118-125`). Use it for per-worker config such as DB URLs or a processor id. Inference: if the parent provides no initial message, `initialMessage` in the worker waits forever (`RpcServer.ts:1537`, `:1574`, a Deferred that is never completed).
- Error type: `RpcClientError` with `reason: WorkerErrorReason | SocketErrorReason | HttpClientError | RpcClientDefect` (`packages/effect/src/rpc/RpcClientError.ts:41-61`).

### Worker: `RpcServer.makeProtocolWorkerRunner` / `layerProtocolWorkerRunner` (`packages/effect/src/rpc/RpcServer.ts:1528-1596`)

- `layerProtocolWorkerRunner: Layer<RpcServer.Protocol, WorkerError, WorkerRunnerPlatform>`. It starts the runner and routes `InitialMessage` to a Deferred and everything else to the RPC server (`:1534-1546`). When the runner's `run` ends (close message), it interrupts the protocol's fiber (`:1547-1553`), which tears down the server and lets the worker exit.
- Combine with `RpcServer.layer(group, { concurrency?, disableFatalDefects?, disableTracing?, spanPrefix?, spanAttributes? })` (`RpcServer.ts:916-929`). Server `concurrency` defaults to `"unbounded"` (`:128`). It is in addition to the client pool's per-worker `concurrency`.
- **Interruption propagation**: when the client fiber is interrupted, the client sends `Interrupt` (`RpcClient.ts:681`, `:551-559`). The worker server does `fiber.interruptUnsafe(..., ClientAbort)` on the handler fiber (`RpcServer.ts:210-221`). Observed: `c.Slow({ms:5000}).pipe(Effect.timeout(200))` → the handler's `onInterrupt` ran in the worker. When the client scope closes with a call in flight, the call fails, the worker logs the interrupt, and shutdown completes in about 10 ms (observed).
- **Fatal defects (important)**: by default (`disableFatalDefects: false`, `:129`), a handler that **dies** sends a `Defect` frame instead of an `Exit` (`:326-331`, `:479-490`). The worker protocol's client side then releases *every* entry in the map, across all workers (`RpcClient.ts:1356-1362`). The RPC client fails **all** in-flight requests with that defect (`clearEntries(Exit.die(...))`, `RpcClient.ts:603-605`, `:303-314`). Observed: an unrelated in-flight `Slow` call failed with `Die("boom")`, and so did a call issued right after. Calls made 300 ms later succeeded, and the worker was not restarted. With `disableFatalDefects: true` (as the Deno/browser fixtures use, `packages/platform/deno/test/fixtures/rpc-schemas.ts:143-145`), only the dying call fails (observed). **A job queue should set `disableFatalDefects: true`.**

### Tests and examples

- RPC worker e2e: `packages/platform/deno/test/RpcWorker.test.ts` with fixture `packages/platform/deno/test/fixtures/rpc-worker.ts`, and `packages/platform/browser/test/RpcWorker.test.ts`. There is **no Bun worker test** (`packages/platform/bun/test` has none) and no Bun e2e in CI.
- `~/reference-repos/Effect-TS/examples` (HEAD `91e24b0`, 2025-10-12) has no Worker/WorkerRunner/RPC-worker usage (grep found nothing).

## 7. Errors (`packages/effect/src/workers/WorkerError.ts`)

- `WorkerError` (`_tag: "WorkerError"`, `reason: WorkerErrorReason`). Its `message` delegates to the reason, and its `cause` is copied from `reason.cause` (`:135-159`). Guard: `isWorkerError` (`:32`). Errors are Schema-based (`Schema.Error`), so they serialize.
- Reasons (each `{ message: string, cause?: Defect }`):
  - `WorkerSpawnError` (`:41-47`): `start()` outside a worker (`BunWorkerRunner.ts:38-40`, `NodeWorkerRunner.ts:37-41`).
  - `WorkerSendError` (`:56-62`): `postMessage` threw (`Worker.ts:179-188`).
  - `WorkerReceiveError` (`:72-78`): `messageerror`, Node `error`, Node `exit` (`NodeWorker.ts:73-104`, `BunWorkerRunner.ts:70-80`).
  - `WorkerUnknownError` (`:87-93`): Bun `error` event (`BunWorker.ts:73-82`).
- `WorkerErrorReason` schema union (`:115-125`) is embedded in `RpcClientError.reason` (`RpcClientError.ts:43-48`).

## 8. Writing the worker entrypoint (Bun)

Pattern (mirrors `packages/platform/deno/test/fixtures/rpc-worker.ts:7-12`):

```ts
// worker.ts
import * as BunRuntime from "@effect/platform-bun/BunRuntime"
import * as BunWorkerRunner from "@effect/platform-bun/BunWorkerRunner"
import { Effect, Layer } from "effect"
import * as RpcServer from "effect/rpc/RpcServer"
import { JobRpcs } from "./rpcs.ts"

const Handlers = JobRpcs.toLayer(Effect.succeed(JobRpcs.of({ /* handlers */ })))
BunRuntime.runMain(Layer.launch(
  RpcServer.layer(JobRpcs, { disableFatalDefects: true }).pipe(
    Layer.provide(Handlers),
    Layer.provide(RpcServer.layerProtocolWorkerRunner),
    Layer.provide(BunWorkerRunner.layer)
  )
))
```

- `runMain` vs `runFork`: Deno uses `Effect.runFork`. `BunRuntime.runMain` is `NodeRuntime.runMain` (`packages/platform/bun/src/BunRuntime.ts:40-54`). It installs SIGINT/SIGTERM handlers and calls `process.exit(code)` on a non-zero exit (`packages/platform/node-shared/src/NodeRuntime.ts:38-61`). Inside a worker, that `process.exit` kills only the worker thread, and the Bun parent will not notice (see §5). Both work (observed with `runMain`).
- Handler `R` requirements (DB pools, etc.) are provided by layers **inside the worker**. Each worker builds its own resources, and nothing is shared with the parent (separate isolate).
- Keep the worker module free of imports that start the parent app. The worker re-imports anything it touches.

## 9. End-to-end example (ran)

Scratch dir `/tmp/effw.*` (since deleted). Setup: `bun init`, `bun add effect@4.0.5 @effect/platform-bun@4.0.5`, Bun 1.4.4, macOS arm64. Type-checks with `tsc` 5 except one `env:` option typing nit, which was dropped below.

```ts
// rpcs.ts
import { Schema } from "effect"
import * as Rpc from "effect/rpc/Rpc"
import * as RpcGroup from "effect/rpc/RpcGroup"

export class JobFailed extends Schema.Error<JobFailed>("JobFailed")({
  _tag: Schema.tag("JobFailed"), reason: Schema.String
}) {}

export const JobRpcs = RpcGroup.make(
  Rpc.make("Process", {
    payload: { jobId: Schema.String, n: Schema.Number },
    success: Schema.Struct({ jobId: Schema.String, result: Schema.Number, threadId: Schema.Number }),
    error: JobFailed
  }),
  Rpc.make("Slow", { payload: { ms: Schema.Number }, success: Schema.Number }),
  Rpc.make("Progress", { payload: { steps: Schema.Number }, success: Schema.Number, stream: true })
)
```

```ts
// worker.ts
import * as BunRuntime from "@effect/platform-bun/BunRuntime"
import * as BunWorkerRunner from "@effect/platform-bun/BunWorkerRunner"
import { Effect, Layer, Stream } from "effect"
import * as RpcServer from "effect/rpc/RpcServer"
import { threadId } from "node:worker_threads"
import { JobFailed, JobRpcs } from "./rpcs.ts"

const Handlers = JobRpcs.toLayer(Effect.succeed(JobRpcs.of({
  Process: ({ jobId, n }) =>
    n < 0 ? Effect.fail(new JobFailed({ reason: "negative" })) : Effect.succeed({ jobId, result: n * 2, threadId }),
  Slow: ({ ms }) => Effect.sleep(ms).pipe(Effect.as(ms), Effect.onInterrupt(() => Effect.log("interrupted"))),
  Progress: ({ steps }) => Stream.range(1, steps)
})))

BunRuntime.runMain(Layer.launch(
  RpcServer.layer(JobRpcs, { disableFatalDefects: true }).pipe(
    Layer.provide(Handlers),
    Layer.provide(RpcServer.layerProtocolWorkerRunner),
    Layer.provide(BunWorkerRunner.layer)
  )
))
```

```ts
// main.ts
import * as BunWorker from "@effect/platform-bun/BunWorker"
import { Context, Effect, Layer, Stream } from "effect"
import * as RpcClient from "effect/rpc/RpcClient"
import type { RpcClientError } from "effect/rpc/RpcClientError"
import type * as RpcGroup from "effect/rpc/RpcGroup"
import { JobRpcs } from "./rpcs.ts"

class JobClient extends Context.Service<
  JobClient, RpcClient.RpcClient<RpcGroup.Rpcs<typeof JobRpcs>, RpcClientError>
>()("JobClient") {
  static layer = Layer.effect(JobClient)(RpcClient.make(JobRpcs))
}

const ClientLayer = JobClient.layer.pipe(
  Layer.provide(RpcClient.layerProtocolWorker({ size: 2, concurrency: 4 })),
  Layer.provide(BunWorker.layer(() => new globalThis.Worker(new URL("./worker.ts", import.meta.url).href)))
)

const program = Effect.gen(function*() {
  const c = yield* JobClient
  const rs = yield* Effect.forEach([0, 1, 2, 3, 4, 5, 6, 7], (n) => c.Process({ jobId: `j${n}`, n }), { concurrency: "unbounded" })
  console.log(rs)                                                     // threadId 1 ×4, threadId 2 ×4
  console.log(yield* Effect.exit(c.Process({ jobId: "x", n: -1 })))   // Failure(Fail(JobFailed))
  console.log(yield* Stream.runCollect(c.Progress({ steps: 5 })))     // [1,2,3,4,5]
  yield* c.Slow({ ms: 5000 }).pipe(Effect.timeout(200), Effect.exit)  // worker logs "interrupted"
})

await Effect.runPromise(program.pipe(Effect.provide(ClientLayer)))
```

Observed runs (all `bun src/main.ts <mode>`):

| Scenario | Result |
| --- | --- |
| basic: 8 calls, typed failure, stream, timeout | All correct. Typed `JobFailed` round-trips. Interrupt reached the worker. Total 384 ms including spawn of 2 workers and graceful shutdown. |
| handler `Effect.die` (default fatal defects) | The dying call **and** a concurrent unrelated `Slow` call both failed `Die("boom")`. An immediate follow-up call also failed. Calls after 300 ms succeeded, with no respawn. |
| same with `disableFatalDefects: true` | Only the dying call failed. The concurrent call and follow-ups succeeded. |
| uncaught async `throw` in worker (`error` event) | The in-flight call failed with `RpcClientError(WorkerUnknownError: An error event was emitted)` in about 60 ms. Spawner called again with id 0 (new threadId 3). The next call stalled about 1 s (retry spacing), then succeeded. |
| `process.exit(3)` in worker | Call **hung** (hit 3 s test timeout). The next call routed to the same dead worker also hung. **No respawn** (spawn count stayed 2). |
| scope closed with a 10 s call in flight | Call failed immediately. Worker ran `onInterrupt`. Shutdown took about 10 ms (no 5 s terminate fallback needed). |
| low-level `Worker`/`WorkerRunner` (no RPC), `send` before `run` | Message buffered and delivered after the handshake. `onSpawn` fired. Reply received. Worker's `run` returned on close. Total 50 ms. |

Low-level variant (worker side):

```ts
const runner = yield* (yield* WorkerRunner.WorkerRunnerPlatform).start<{ doubled: number }, { n: number }>()
yield* runner.run((portId, msg) => runner.send(portId, { doubled: msg.n * 2 }))
// provided with BunWorkerRunner.layer; parent: (yield* Worker.WorkerPlatform).spawn(0) → w.run(handler) + w.send(x)
```

## 10. Open questions / gotchas

1. **Name shadowing (observed)**: `import * as Worker from "effect/workers/Worker"` shadows the global `Worker`. `new Worker(...)` then throws `TypeError: Module is not a constructor`. That error was a silent `Die` inside a forked `run`, so the program just hung. Use `new globalThis.Worker(...)`.
2. **Bun does not detect worker exit** (`BunWorker.ts:69-93`, no `close` → failure; observed hang). Node does (`NodeWorker.ts:95-104`). For a job queue you must add your own guard. Options: a per-job timeout on the client call; wrapping `BunWorker.layerPlatform` with a custom `Worker.makePlatform` whose `listen` fails the deferred on `close`; or a heartbeat RPC. This is the main gap versus BullMQ sandboxed processors, which detect child exit and fail the job. Worth an upstream issue.
3. **Fatal defects are on by default**. One dying handler fails every in-flight RPC on that client (§6). Set `disableFatalDefects: true` in the worker's `RpcServer.layer`.
4. **Respawn affects the whole worker**: on a worker error, all in-flight calls on that worker fail with `RpcClientError`, not only the culprit (`RpcClient.ts:1377-1393`). Retry backoff is fixed at 1 s and not configurable. Calls routed to the respawning slot wait in an unbounded in-memory buffer.
5. **No hard isolation on Bun**: threads share the process. There is no `resourceLimits` in bun-types, `terminate()` is the only kill, and a native crash or OOM takes down the whole process. For a real sandbox (separate heap, SIGKILL, memory caps), the only built-in route is Node's `child_process.fork` + `NodeWorker`. That path has no CI coverage (`RpcServer.test.ts:226-240` commented out), and it is unclear whether it works under Bun's `node:child_process` IPC. Not tested; open question. Alternative: Bun `spawn` with your own stdio RPC (`RpcServer.layerProtocolStdio`, `RpcServer.ts:1514`). Not investigated.
6. **Graceful shutdown timeout is fixed at 5 s**, then `terminate()` (`BunWorker.ts:62-63`). A job that ignores interruption (blocking sync code) is cut off after 5 s. A job queue wanting "finish current job then stop" semantics must drain at the queue level *before* closing the client layer, because closing the scope interrupts in-flight calls immediately (observed).
7. **CPU-bound sync handlers**: interruption is cooperative. A tight sync loop in a worker can't be interrupted and blocks `Interrupt` and `close` handling in that worker until the 5 s terminate (inference). That is fine as a sandbox (terminate kills it) but loses the job result.
8. **Pool routing is not job-aware**: `concurrency` permits per worker, and the fill-first-worker behaviour (observed 4/4 split only once the first worker was saturated) means with `concurrency > 1` one worker can take all load. Use `concurrency: 1, size: N` for BullMQ-like "N sandboxed processors" semantics. Inference: TTL pool (`minSize/maxSize/timeToLive`) gives elastic scaling, but scaled-down workers are released via the 5 s close path.
9. **Running the worker file on the main thread hangs** rather than failing (Bun main global has `postMessage`; observed). Guard with `import { isMainThread } from "node:worker_threads"` if needed.
10. Worker-side handler errors at the **low-level** layer are only logged (`BunWorkerRunner.ts:51-56`). Correlation, errors and interrupts only exist with the RPC layer. Do not build on raw `Worker` unless you reimplement those.
11. Not verified: transferable `Uint8Array` round-trip under Bun; behaviour of `Worker` `ref`/`unref` on shutdown; whether Bun fires `error` for a top-level import failure in the worker module (inference: yes, it would surface as `WorkerUnknownError` and loop respawning every 1 s forever, since `Effect.retry(Schedule.spaced(1000))` has no limit, `RpcClient.ts:1394`).
12. Everything here is `@stability unstable`. The modules changed paths in Sept 2026 (`1b4461ec3`) and got Bun shutdown fixes in Oct 2026 (`be560ff3a`). Pin exact versions.

**Suitability as a job-processor sandbox:** good for typed, pooled, off-main-thread execution with interruption, typed errors and progress streams. It is roughly BullMQ's `useWorkerThreads` mode, not its child-process mode. Not sufficient alone as a crash sandbox on Bun. You need (a) a fix or wrapper so worker `close`/exit fails in-flight calls, (b) `disableFatalDefects: true`, (c) per-job timeouts, and (d) for memory or native-crash isolation, a process boundary, which Effect only provides on Node (`child_process.fork`), untested in CI.
