# Effect `CircuitBreaker` (effect 4.1.3)

Source of truth: `~/reference-repos/Effect-TS/effect-4.1.3`, at tag `effect@4.1.3`.
Citations are relative to `packages/effect/src/persistence/CircuitBreaker.ts`
(1743 lines) unless a path is given. The project now installs `effect@4.1.3`.

Docs page: https://effect.website/docs/v4/api/effect/persistence/CircuitBreaker
(generated from the same module docs; see the end of this file).

- **Added in:** 4.0.7 (`785577e86`). So it is **not in 4.0.5**, the version the
  other `effect-*.md` files describe.
- **Later changes:**
  - `ad62cd791` added `onRejection`.
  - `ba406a5e1` added the classifier's `{ probe }` context; the `Classifier` type is "Since 4.1.1".
- **Stability:** marked `@stability experimental` (`:154`). That is a step below
  PersistedQueue's `unstable`.

Import: `import { CircuitBreaker } from "effect/persistence"` (`src/persistence/index.ts:12`).

---

## 1. TL;DR

- Keyed circuits: one breaker policy guards many keys (hosts, tenants,
  providers). State lives in a `CircuitBreakerStore`:
  - **memory**: per process;
  - **Redis**: shared across processes, using 4 Lua scripts and Redis `TIME`.
  - There is **no SQL store**.
- `breaker.execute({ key, classify?, onRejection? })` wraps an effect. The circuit
  has three states:
  - **Closed:** calls run, and the trip policy decides when to open.
  - **Open:** calls fail with `CircuitOpen { retryAfter }`.
  - **HalfOpen:** exactly one probe runs. Other calls fail with `CircuitHalfOpen`.
    A successful probe closes the circuit, a failed one reopens it.
- Trip policies: `consecutive(n)` or `rate({ threshold, size, minimumCalls })`.
- `openDuration` can be a fixed duration or a `Schedule`, for exponential
  backoff across repeated openings.
- **The breaker never waits or retries.** You handle rejections yourself.
- **Queue-relevant finding (ran on Bun 1.4.4 + effect 4.1.3):** inside a
  `PersistedQueue.take` handler, a `CircuitOpen` rejection **counts as a failed
  attempt**. Jobs that hit an open circuit can be dead-lettered without ever
  reaching the dependency (§7). Fix: on `CircuitOpen`, sleep `retryAfter` and then
  interrupt the handler. Interruption releases the job without spending an attempt.

## 2. Public API

| Export | Signature / meaning | Line |
|---|---|---|
| `CircuitBreaker` (interface + service tag) | `{ execute, state(key): Effect<State, CircuitBreakerError>, transitions: Stream<Transition> }` | `:381-403`, `:445` |
| `make(options)` | `Effect<CircuitBreaker, never, CircuitBreakerStore \| Scope>` | `:494-584` |
| `layer(options)` | `Layer<CircuitBreaker, never, CircuitBreakerStore>` | `:597-602` |
| `TripPolicy`, `consecutive(failures)`, `rate({ threshold?, size?, minimumCalls? })` | trip policies; invalid arguments **throw `RangeError` synchronously** | `:673-733` |
| `Classifier<A, E, R2>` | `(exit, { probe }) => Outcome \| Effect<Outcome, never, R2>` | `:750` |
| `Outcome`, `success`, `ignored`, `failure({ retryAfter? })` | classification results | `:762-842` |
| `State` | `Closed` / `Open { retryAfter, consecutiveOpenings }` / `HalfOpen { probing, consecutiveOpenings }` | `:860` |
| `Transition` | legal edges only: Closed→Open, HalfOpen→Open, Open→HalfOpen, HalfOpen→Closed | `:883` |
| Errors | `CircuitBreakerError { reason: CircuitOpen { key, retryAfter } \| CircuitHalfOpen { key } \| CircuitBreakerStoreError { message, cause? } }` | `:901-1033` |
| `CircuitBreakerStore` (service) | `admit(key)` (scoped), `record({ key, generation, outcome, tripPolicy, openFor })`, `state(key)` | `:1057` |
| `Admission` | `{ generation, probe, consecutiveOpenings, transition }`; `generation` is a fencing token | `:1084` |
| `layerStoreMemory({ idleTimeToLive? = 1h })` | in-process store | `:1119` |
| `layerStoreRedis({ prefix? = "circuitbreaker:", probeLease? = 10s, idleTimeToLive? = 1h })`, `layerStoreRedisConfig` | `Layer<CircuitBreakerStore, _, Redis.Redis>` | `:1327-1352` |
| `TypeId`, `ErrorTypeId` | brands | |

### `make` options (`:494-499`)

| Option | Default | Meaning |
|---|---|---|
| `tripPolicy` | required | when a Closed circuit opens |
| `openDuration` | required | `Duration.Input` or `Schedule<unknown, number>`. The n-th consecutive opening lasts the schedule's n-th delay, and the last delay repeats after the schedule ends. The schedule is replayed on a simulated clock (`:632-654`), so `upTo`/`during` measure time spent open, not wall time. `cron` is not supported (`:458-459`). |
| `maxOpenDuration` | `1 hour` | caps only a `failure({ retryAfter })` hint, **never** `openDuration` (`:460-461`, `:525`) |
| `onStoreError` | `"allow"` | when the store can't admit: `"allow"` runs the call unrecorded and logs it; `"fail"` fails with `CircuitBreakerStoreError` (`:548-550`) |

### `execute` options (`:384-398`)

- `key`: the circuit's id.
- `classify`: maps the call's `Exit` to an `Outcome`. Defaults:
  - success → `Success`;
  - **any failure, defects included** → `Failure`;
  - interrupt-only → always `Ignored` (`:620-625`).
- `onRejection`:
  - `"fail"` (default) fails the call.
  - `"allow"` runs a rejected call *unrecorded*. Admitted calls are recorded as usual.
    Use it for calls that must always run, such as writes (`:543-546`).

## 3. Semantics (from source)

- **Admission and recording.** `execute` runs under `uninterruptibleMask`
  (`:537-575`), in order:
  1. `admit` runs in a scope that stays open while the call runs.
  2. The call runs with interruption restored.
  3. The exit is classified.
  4. The outcome is recorded against the admission's `generation`.
  - An outcome stamped with a stale generation changes nothing (`:1043-1044`, Lua
    `:1613`). So calls admitted before a trip still run, but their outcomes are
    discarded (`:34-35`).
- **Classifier failures.** If `classify` throws or dies, the outcome is `Ignored`
  and the call dies (`:217`, `:556`, `:571-573`).
- **Trip policies.**
  - `Consecutive`: counts failures in order of **completion**, not start. Only a
    `Success` resets the streak (`:661-662`).
  - `Rate`: a ring of the last `size` outcomes. Trips when there are at least
    `minimumCalls` outcomes, at least 1 failure, and failures/size ≥ `threshold`
    (`:663-665`, `:1684`). `minimumCalls` defaults to `size` (100), so by default
    nothing trips before 100 recorded calls.
  - `Ignored` outcomes never count.
- **HalfOpen.**
  - The first call after the open time becomes the probe. Others get `CircuitHalfOpen`.
  - A probe that is interrupted or classified `Ignored` frees the slot (`:14`, Lua
    `:1636-1641`).
  - `classify` receives `{ probe: true }`, so something normally ignored (e.g. a 429)
    can reopen the circuit on the probe (`:741-743`).
- **Backoff memory.**
  - `consecutiveOpenings` survives a close.
  - It resets only once the circuit has stayed closed for as long as its last opening
    lasted (`resetAt = closeTime + lastOpenFor`, `:1047-1051`, Lua `:1525-1528`).
  - Cap an exponential `openDuration` (`Schedule.upTo`, or `Schedule.min` with
    `spaced`), or a flapping dependency keeps growing it (`:42-44`).
- **Observability.**
  - No metrics or spans. You get `state(key)` (reads the shared store) and
    `transitions` (this instance only: a `PubSub.sliding(128)`, ending when the
    scope closes, `:503-504`).
  - Store errors that the breaker swallows are logged at
    `References.UnhandledLogLevel` (`:604-612`).
  - The module docs show a `Metric.counter` labelled by `from`/`to` (`:337-375`).
- **Composition.**
  - Put `Effect.retry` and `Effect.timeout` **inside** the breaker, so it sees one
    outcome per call. A timeout inside counts as a `Failure`. A timeout outside
    interrupts the call, which is `Ignored` (`:223-255`).
  - Retry rejections **outside** the breaker. Wait at least `retryAfter` for
    `CircuitOpen` and use jittered backoff for `CircuitHalfOpen` (`:76-122`).
- **Gotcha: shared keys.** Breakers that share a key and a store share one circuit,
  and nothing checks that their policies match (`:31-33`).

## 4. Stores

**Memory** (`:1119-1298`):

- A `Map` of entries driven by `Clock`, so it works with `TestClock`.
- Idle keys are swept every `idleTimeToLive`. An Open key is kept that long past
  `openUntil`, and a key whose probe is running is never dropped.
- A dropped key restarts as Closed with its backoff reset.

**Redis** (`:1354-1743`):

- One hash per circuit at `${prefix}${key}`, with fields `state`, `generation`,
  `openUntil`, `openings`, `lastOpenFor`, `resetAt`, `leaseUntil`, `streak`,
  `ring` (a string of `0`/`1` characters), `failures`.
- 4 scripts through `Redis.eval`: `admit`, `record`, `state` (read-only), `renew`.
- All times come from Redis `TIME` (`:1487-1489`), so **client clock skew doesn't
  matter**. This contrasts with PersistedQueue's Redis store, which scores delays
  with the client clock.
- Requires Redis ≥ 5.
- Generations are `max(prev + 1, nowMicros)`, so an expired and recreated key never
  reissues a generation an old permit holds (`:1473-1476`).
- **Probe lease:**
  - The probe holds a `probeLease` (10 s), renewed every `lease/3` by a forked fiber
    while it runs (`:1363`, `:1374-1385`, `:1402-1404`).
  - If renewals can't reach Redis, the lease lapses, a second probe can start, and
    the first probe's outcome is discarded (`:1308-1310`, `:1318-1319`).
- Every write uses `PEXPIRE` (idle TTL, plus `openFor` or the lease), so keys clean
  themselves up.
- Durations above 2^50 ms fail with `CircuitBreakerStoreError` (`:1320-1321`).
- Uses only `Redis.eval`, so it works with `BunRedis.layer` with no blocking
  commands. **Tested upstream only via NodeRedis**
  (`packages/platform/node/test/NodeRedis.integration.test.ts:58-60`); there is no
  Bun integration test, the same gap noted in `effect-redis.md`.

**Custom store:**

- Implement `CircuitBreakerStore` (`admit`/`record`/`state`).
- The test suite `test/persistence/CircuitBreakerTest.ts` is parameterised by store
  (`CircuitBreakerTest.suite(name, layer, adjustClock)`) and is the conformance
  spec. Memory: `test/persistence/CircuitBreaker.test.ts:7`; Redis:
  `CircuitBreakerRedisTest.ts`.

## 5. HTTP integration

`HttpClient.withCircuitBreaker({ breaker, key?, classify? })` (`src/http/HttpClient.ts:1497-1616`):

- **Keys:** by request origin by default.
- **Classification:** `HttpClient.circuitBreakerClassifier` (`:1671`) by default.
  It reads status codes and `Retry-After` into `failure({ retryAfter })`, and treats
  timeouts and transport errors as failures.
- **Recommended order:** `withRateLimiter` → `retryTransient` →
  `withCircuitBreaker` (outermost), so an open circuit skips the retry loop.
  `retryTransient` never retries a `CircuitBreakerError`.
- **Gotchas** (`:1511-1519`):
  - The breaker only sees response headers. To count an error that's in the body,
    lift it into the error channel first.
  - `withRateLimiter` retries 429 without limit by default, which can hold the probe
    slot for minutes. Set its `times`.

## 6. Example: basic (ran)

```ts
import { Data, Effect } from "effect"
import { CircuitBreaker } from "effect/persistence"

class PaymentsError extends Data.TaggedError("PaymentsError") {}

const program = Effect.gen(function*() {
  const breaker = yield* CircuitBreaker.make({
    tripPolicy: CircuitBreaker.consecutive(2),
    openDuration: "30 seconds"
  })
  const charge = Effect.fail(new PaymentsError()).pipe(breaker.execute({ key: "payments" }))
  yield* Effect.flip(charge)
  yield* Effect.flip(charge)
  return yield* charge.pipe(
    Effect.catchReason("CircuitBreakerError", "CircuitOpen", (r) => Effect.succeed(`${r.key} is open`))
  )
}).pipe(Effect.scoped, Effect.provide(CircuitBreaker.layerStoreMemory()))
// Observed: "payments is open", retryAfter = 30000 millis
```

For a shared circuit across processes on Bun:

```ts
CircuitBreaker.layer({ tripPolicy, openDuration }).pipe(
  Layer.provide(CircuitBreaker.layerStoreRedis()),
  Layer.provide(BunRedis.layer({ url })) // from @effect/platform-bun (not installed yet)
)
```

The Redis wiring is not run here.

## 7. Using it inside queue workers (ran, Bun 1.4.4, effect 4.1.3, memory stores)

**Setup:**

- `PersistedQueue` with `maxAttempts: 3` and `retrySchedule: Schedule.spaced("10 millis")`.
- Breaker: `consecutive(1)`, `openDuration: "300 millis"`.
- Two jobs, `trip` and `victim`. `trip`'s first call fails and trips the circuit;
  the dependency is healthy from then on.

| Worker strategy | Log (`job#attempt:result`) | Result |
|---|---|---|
| Plain: rejection fails the handler | `trip#1:DepError, victim#1:CircuitOpen, trip#2:CircuitOpen, victim#2:CircuitOpen, trip#3:CircuitOpen, victim#3:CircuitOpen` | **Both jobs dead-lettered** after 3 attempts, even though the dependency had recovered after its first failure. Each rejection costs an attempt, and the 10 ms retry delay fires well inside the 300 ms open window. |
| Check `breaker.state(key)` before `take`, and sleep `retryAfter` if Open | `trip#1:DepError, victim#1:ok, trip#2:ok` | Works for this case. It doesn't cover the circuit opening while a job is in flight, or several workers. |
| **On `CircuitOpen`: sleep `retryAfter`, then `Effect.interrupt`** | `trip#1:DepError, victim#1:CircuitOpen, trip#2:ok, victim#1:ok` | **Works.** `victim` came back with its attempt count unchanged (`#1` twice), because PersistedQueue releases an interrupted take without counting an attempt (`effect-persisted-queue.md` §5). |

The pattern that worked:

```ts
const handler = (job: Job, meta: { readonly attempts: number }) =>
  callDependency(job).pipe(
    breaker.execute({ key: "dep" }),
    // Rejected by an open circuit: hold this worker until the circuit may
    // admit again, then release the job without spending an attempt.
    Effect.catchReason("CircuitBreakerError", "CircuitOpen", (r) =>
      Effect.andThen(Effect.sleep(r.retryAfter), Effect.interrupt))
  )

// The worker loop must survive the self-interrupt: use Effect.exit, not Effect.ignore
const worker = queue.take(handler).pipe(Effect.exit, Effect.forever)
```

**Notes and inferences:**

- Sleeping inside the handler holds the job's claim, so its lock keeps refreshing.
  With a long `openDuration`, expect workers to sit idle holding claims. This is
  intended backpressure, but size worker concurrency with it in mind.
- Handle `CircuitHalfOpen` the same way, with a short jittered sleep instead of
  `retryAfter`.
- BullMQ has the same idea built in: `RateLimitError` / `Worker.RateLimitError`
  re-queues a job at the head without counting an attempt (`bullmq-core.md` §5, §7).
- **Not verified on the Redis/SQL PersistedQueue stores.** Their docs say
  interruption releases the element without counting an attempt, but I only ran
  the memory store.
- This makes CircuitBreaker a natural per-dependency guard for job handlers. In a
  BullMQ-style queue built on Effect, a queue-level "pause this dependency" could be
  derived from `transitions` (Closed→Open pauses workers for that key).

## 8. Gaps / gotchas

1. **Experimental**: the API changed twice within the 4.0.7–4.1.1 range (`onRejection`, `Classifier` context).
2. **No SQL store.** Cross-process state needs Redis, or a custom store that passes `CircuitBreakerTest.suite`.
3. **No Bun integration test** for the Redis store.
4. `rate()` defaults `minimumCalls = size = 100`: a low-traffic key never trips. Set `minimumCalls` explicitly.
5. `consecutive`/`rate` throw synchronously on bad arguments; they are not Effect failures.
6. By default **defects count as failures** (rejected promises surface as defects). Bugs in your own code can open the circuit; use `classify` to exclude them.
7. `transitions` is per instance and lossy (sliding buffer of 128). It is not a cross-process event stream.
8. With `onStoreError: "allow"` (the default), a Redis outage silently disables the breaker apart from logs. Choose `"fail"` if the breaker protects something that must not be hammered.

## 9. Docs page vs source

The page https://effect.website/docs/v4/api/effect/persistence/CircuitBreaker
(read 2026-11-10) shows effect 4.1.3. Its source links point to commit
`7865dbbb7`, the same commit as the `effect@4.1.3` worktree, so it is generated
from exactly the code above. It lists 30 exports, all "Since v4.0.7" except
`Classifier` ("Since v4.1.1"). It shows the same 9 examples as the module's JSDoc.

**Only difference:** the page shows **no stability label**, but the source marks
every export `@stability experimental`. Treat it as experimental.
