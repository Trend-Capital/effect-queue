import { BunRedis } from '@effect/platform-bun';
import { PgClient } from '@effect/sql-pg';
import { Clock, Context, Effect, Layer, Redacted } from 'effect';
import { Redis } from 'effect/persistence';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { QueueBackendShape } from '../../src/backend/queue-backend.service.ts';
import * as RedisBackend from '../../src/backend/redis.backend.ts';
import { POSTGRES_URL } from './postgres.util.ts';
import { REDIS_URL } from './redis.util.ts';

/** A backend whose store goes by a clock that only `setTime` moves, in epoch milliseconds. Never move it back. */
export type VirtualStore = {
  readonly backend: QueueBackendShape;
  readonly setTime: (now: number) => Effect.Effect<void, unknown>;
};

export const VIRTUAL_START = 1_800_000_000_000;

/** The memory backend, called under a clock of its own, whatever clock its caller has. */
export const memoryVirtualStore = Effect.gen(function* () {
  let now = VIRTUAL_START;
  const live = yield* Clock.Clock;
  const clock: Clock.Clock = {
    currentTimeMillisUnsafe: () => now,
    currentTimeMillis: Effect.sync(() => now),
    currentTimeNanosUnsafe: () => BigInt(now) * 1_000_000n,
    currentTimeNanos: Effect.sync(() => BigInt(now) * 1_000_000n),
    monotonicTimeNanosUnsafe: () => live.monotonicTimeNanosUnsafe(),
    monotonicTimeNanos: live.monotonicTimeNanos,
    sleep: (duration) => live.sleep(duration),
  };
  const backend = Context.get(yield* Layer.build(MemoryBackend.layer), QueueBackend);
  return {
    backend: withClock(backend, clock),
    setTime: (time) =>
      Effect.sync(() => {
        now = time;
      }),
  } satisfies VirtualStore;
});

function withClock(backend: QueueBackendShape, clock: Clock.Clock): QueueBackendShape {
  return Object.fromEntries(
    Object.entries(backend).map(([name, method]) => [
      name,
      // One operation takes no arguments, so it is an effect and not a function.
      Effect.isEffect(method)
        ? Effect.provideService(method, Clock.Clock, clock)
        : (...args: ReadonlyArray<unknown>) => {
            const result = (method as (...args: ReadonlyArray<unknown>) => unknown)(...args);
            return Effect.isEffect(result) ? Effect.provideService(result, Clock.Clock, clock) : result;
          },
    ]),
  ) as unknown as QueueBackendShape;
}

/**
 * What every script gets in front: a `redis.call` that answers `TIME` from a key, and keeps expiries in a sorted set by
 * that time. The scripts use no other command that depends on the time. The key is the last argument and not in the text:
 * Redis keeps every script that it has seen, so a text for each store would fill its memory.
 */
const LUA_CLOCK = `
local realRedis = redis
local clockKey = table.remove(ARGV)
local virtualNow = tonumber(realRedis.call('GET', clockKey))
local expiries = clockKey .. ':expiries'
for _, expired in ipairs(realRedis.call('ZRANGEBYSCORE', expiries, '-inf', virtualNow)) do
  realRedis.call('DEL', expired)
  realRedis.call('ZREM', expiries, expired)
end
local function setExpiry(name, ms)
  realRedis.call('ZADD', expiries, string.format('%.0f', virtualNow + tonumber(ms)), name)
end
local redis = {
  pcall = realRedis.pcall,
  call = function(command, ...)
    local args = { ... }
    if command == 'TIME' then
      return { tostring(math.floor(virtualNow / 1000)), tostring(virtualNow % 1000 * 1000) }
    elseif command == 'PEXPIRE' then
      if string.find(args[1], ':mailbox:', 1, true) then
        return 1 -- The process that collects from it goes by the real time.
      end
      if realRedis.call('EXISTS', args[1]) == 0 then
        return 0
      end
      setExpiry(args[1], args[2])
      return 1
    elseif command == 'PTTL' then
      local at = realRedis.call('ZSCORE', expiries, args[1])
      return at and tonumber(at) - virtualNow or -1
    elseif command == 'SET' then
      local plain, ttl = {}, nil
      local i = 1
      while i <= #args do
        if i > 2 and args[i] == 'PX' then
          ttl = args[i + 1]
          i = i + 2
        else
          plain[#plain + 1] = args[i]
          i = i + 1
        end
      end
      local reply = realRedis.call('SET', unpack(plain))
      if reply then
        realRedis.call('ZREM', expiries, args[1])
        if ttl then
          setExpiry(args[1], ttl)
        end
      end
      return reply
    elseif command == 'DEL' or command == 'UNLINK' then
      realRedis.call('ZREM', expiries, ...)
    elseif command == 'XADD' then
      for i = 2, #args do
        if args[i] == '*' then
          args[i] = string.format('%.0f-*', virtualNow)
          break
        end
      end
      return realRedis.call('XADD', unpack(args))
    end
    return realRedis.call(command, ...)
  end,
}
`;

export const redisVirtualStore = Effect.gen(function* () {
  const clockKey = `virtual-clock:${crypto.randomUUID()}`;
  const redis = Context.get(yield* Layer.build(BunRedis.layer({ url: REDIS_URL })), Redis.Redis);
  yield* Effect.addFinalizer(() => Effect.ignore(redis.send('DEL', clockKey, `${clockKey}:expiries`)));
  const setTime = (now: number) => Effect.asVoid(redis.send('SET', clockKey, String(now)));
  yield* setTime(VIRTUAL_START);
  const evaluate: typeof redis.eval = (script) =>
    redis.eval(
      Object.setPrototypeOf(
        {
          ...script,
          lua: LUA_CLOCK + script.lua,
          params: (...params: Parameters<typeof script.params>) => [...script.params(...params), clockKey],
        },
        Object.getPrototypeOf(script) as object,
      ) as typeof script,
    );
  const send = ((command: string, ...args: ReadonlyArray<string>) =>
    command === 'TIME'
      ? Effect.map(redis.send<string>('GET', clockKey), (now) => [
          Math.floor(Number(now) / 1000),
          (Number(now) % 1000) * 1000,
        ])
      : redis.send(command, ...args)) as typeof redis.send;
  const virtual = Layer.succeed(Redis.Redis, { ...redis, eval: evaluate, send });
  const context = yield* Layer.build(RedisBackend.layer({ prefix: 'eqv' }).pipe(Layer.provide(virtual)));
  return { backend: Context.get(context, QueueBackend), setTime } satisfies VirtualStore;
});

/**
 * Postgres with a `clock_timestamp` of ours, which comes first in the search path. Each store has a schema of its own, for its
 * clock and its tables.
 */
export const postgresVirtualStore = Effect.gen(function* () {
  const schema = `eq_virtual_${crypto.randomUUID().replaceAll('-', '')}`;
  const connect = (options: { readonly startupOptions?: string; readonly maxConnections: number }) =>
    Layer.build(PgClient.layer({ url: Redacted.make(POSTGRES_URL), ...options }));
  const plain = Context.get(yield* connect({ maxConnections: 1 }), PgClient.PgClient);
  yield* Effect.acquireRelease(
    Effect.gen(function* () {
      yield* plain`CREATE SCHEMA ${plain(schema)}`;
      yield* plain`CREATE TABLE ${plain(schema)}.clock AS SELECT ${VIRTUAL_START}::bigint AS now`;
      yield* plain`
        CREATE FUNCTION ${plain(schema)}.clock_timestamp() RETURNS timestamptz LANGUAGE sql VOLATILE AS $$
          SELECT to_timestamp(now / 1000.0) FROM ${plain.literal(schema)}.clock
        $$
      `;
    }),
    () => Effect.ignore(plain`DROP SCHEMA ${plain(schema)} CASCADE`),
  );
  const virtual = yield* connect({ maxConnections: 5, startupOptions: `-c search_path=${schema},pg_catalog` });
  const context = yield* Layer.build(
    PostgresBackend.layer({ pollInterval: 20 }).pipe(Layer.provide(Layer.succeedContext(virtual))),
  );
  return {
    backend: Context.get(context, QueueBackend),
    setTime: (now) => Effect.asVoid(plain`UPDATE ${plain(schema)}.clock SET now = ${now}`),
  } satisfies VirtualStore;
});
