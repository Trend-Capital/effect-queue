import { Cause, Clock, Effect, Exit, Scope } from 'effect';
import type { Fiber } from 'effect';
import { Redis } from 'effect/persistence';
import { slotOf } from '../../redis/hash-slot.util.ts';
import { QueueBackendError } from '../queue-backend.service.ts';
import type { Waiter } from '../queue-backend.service.ts';
import type { RedisInternals } from './internal.redis.ts';

/** Connections that wait at once, per slot of a cluster. Up to as many queues have one each, and more share them. */
const MAX_LANES = 4;
/**
 * How long to wait for a connection. If it takes longer the client's pool has none left, or the server is gone. Workers then
 * look for jobs once in that time.
 */
const OPEN_TIMEOUT = '1 second';
const WARNING_INTERVAL_MS = 300_000;
/** How long after the end of a blocking call its reply may take. A worker gives up its wait a little later than that. */
const REPLY_GRACE_MS = 4_000;

type RedisClient = Redis.Redis['Service'];

/** Somebody who waits for the wake-up token of a queue. */
type Wait = {
  readonly key: string;
  /** By the monotonic clock. */
  readonly deadline: number;
  /** Gives the token back, if it came when nobody here waited for it any more. */
  readonly passOn: Effect.Effect<void, QueueBackendError>;
  readonly end: (result: Effect.Effect<void, QueueBackendError>) => void;
};

/** A connection that waits for the tokens of one or more queues. */
type Lane = {
  readonly group: string;
  /** A key that it waits for as well. A blocked connection takes no commands, so this is how to make it start over. */
  readonly nudgeKey: string;
  readonly scope: Scope.Closeable;
  readonly waits: Set<Wait>;
  connection: Redis.Connection | undefined;
  /** What it was told to wait for, and until when. */
  blocked: { readonly waits: ReadonlyMap<string, Wait>; readonly until: number } | undefined;
  isNudged: boolean;
  /** Runs while there are waits. */
  fiber: Fiber.Fiber<void> | undefined;
};

/** ARGV: nothing. The key does not outlive a process that dies before it takes it. */
const nudgeScript = Redis.script((key: string) => [key], {
  numberOfKeys: 1,
  lua: `
redis.call('RPUSH', KEYS[1], '1')
redis.call('PEXPIRE', KEYS[1], 60000)
`,
}).withReturnType<null>();

/** By client, because it is the client's connections that are shared. */
const hubs = new WeakMap<RedisClient, ReturnType<typeof makeHub>>();

/**
 * Waits for work on few connections. With one for each worker, the idle workers of a program with many queues would take
 * the whole pool, and whoever came next would never hear of a job.
 */
export function makeWaiter(
  { isCluster, prefixOf, redis }: RedisInternals,
  wake: (queue: string) => Effect.Effect<void, QueueBackendError>,
): (queue: string) => Effect.Effect<Waiter, never, Scope.Scope> {
  const hub = hubs.get(redis) ?? makeHub(redis);
  hubs.set(redis, hub);
  return (queue) => {
    const key = `${prefixOf(queue)}marker`;
    // On a cluster, a call can only wait for keys of one slot.
    const group = isCluster ? String(slotOf(key)) : '';
    return Effect.as(
      Effect.acquireRelease(hub.enter(group), () => hub.leave(group)),
      { await: (timeoutMs) => hub.await(group, key, wake(queue), Math.max(timeoutMs, 10)) },
    );
  };
}

function makeHub(redis: RedisClient) {
  const nudge = redis.eval(nudgeScript);
  const lanes = new Set<Lane>();
  /** How many waiters there are for each group. */
  const users = new Map<string, number>();
  let warnedAt = -Infinity;

  /** Ends a lane, with whatever still waits on it. */
  const close = (lane: Lane, result: Effect.Effect<void, QueueBackendError>): Effect.Effect<void> =>
    Effect.suspend(() => {
      lanes.delete(lane);
      endWaits(lane, [...lane.waits], result);
      return Scope.close(lane.scope, Exit.void);
    });

  /** Does so when nobody is left who waits on it, and while it may still wait for the store. */
  const abandon = (lane: Lane): Effect.Effect<void> =>
    Effect.suspend(() => {
      lane.fiber?.interruptUnsafe();
      return close(lane, Effect.void);
    });

  const open = (lane: Lane, key: string) =>
    Effect.gen(function* () {
      const connection = yield* Scope.provide(redis.reserve, lane.scope);
      // A client for several servers only takes a connection to one of them once there is a command for it.
      yield* connection.send('EXISTS', key);
      return connection;
    }).pipe(Effect.timeoutOrElse({ duration: OPEN_TIMEOUT, orElse: () => Effect.undefined }));

  /** Has another lane take over from one that got no connection, or else the workers look for themselves. */
  const doWithout = (lane: Lane) =>
    Effect.gen(function* () {
      const other = leastBusy([...lanes].filter(({ connection, group }) => group === lane.group && connection));
      if (other !== undefined) {
        const waits = [...lane.waits];
        lane.waits.clear();
        yield* close(lane, Effect.void);
        yield* Effect.forEach(waits, (wait) => join(other, wait), { discard: true });
        return;
      }
      const now = monotonicMillis(yield* Clock.Clock);
      if (now - warnedAt >= WARNING_INTERVAL_MS) {
        warnedAt = now;
        yield* Effect.logWarning(
          'The Redis client gave idle workers no connection to wait on, so they poll. If it goes on, raise its maxConnections',
        );
      }
      yield* close(lane, Effect.void);
    });

  /** Waits for tokens until nobody does any more. */
  const run = (lane: Lane) =>
    Effect.gen(function* () {
      const clock = yield* Clock.Clock;
      while (lane.waits.size > 0) {
        if (lane.connection === undefined) {
          const [first] = lane.waits;
          lane.connection = yield* open(lane, first?.key ?? '');
          if (lane.connection === undefined) {
            return yield* doWithout(lane);
          }
          // Others may have joined meanwhile, or all have left.
          continue;
        }
        const waits = new Map([...lane.waits].map((wait) => [wait.key, wait]));
        const until = Math.min(...[...lane.waits].map(({ deadline }) => deadline));
        const timeoutMs = Math.max(until - monotonicMillis(clock), 10);
        lane.blocked = { waits, until };
        const reply = yield* lane.connection
          .send<unknown>('BLPOP', ...waits.keys(), lane.nudgeKey, (timeoutMs / 1000).toFixed(3))
          .pipe(Effect.timeout(timeoutMs + REPLY_GRACE_MS));
        lane.blocked = undefined;
        const key = Array.isArray(reply) ? String(reply[0]) : undefined;
        if (key === lane.nudgeKey) {
          lane.isNudged = false;
        } else if (key !== undefined) {
          const wait = [...lane.waits].find((candidate) => candidate.key === key);
          if (wait === undefined) {
            yield* waits.get(key)?.passOn ?? Effect.void;
          } else {
            endWaits(lane, [wait], Effect.void);
          }
        }
        const now = monotonicMillis(clock);
        endWaits(
          lane,
          [...lane.waits].filter(({ deadline }) => deadline <= now + 1),
          Effect.void,
        );
      }
      lane.fiber = undefined;
    }).pipe(
      Effect.catchCause((cause) =>
        close(
          lane,
          Effect.fail(
            new QueueBackendError({ message: 'Redis backend failed to wait for work', cause: Cause.squash(cause) }),
          ),
        ),
      ),
    );

  /** Adds a wait to a lane, which starts, or starts over if it does not wait for this yet. */
  const join = (lane: Lane, wait: Wait): Effect.Effect<void> =>
    Effect.withFiber((caller) => {
      lane.waits.add(wait);
      if (lane.fiber === undefined) {
        lane.fiber = Effect.runForkWith(caller.context)(Effect.andThen(Effect.yieldNow, run(lane)));
        return Effect.void;
      }
      const { blocked } = lane;
      if (blocked === undefined || lane.isNudged || (blocked.waits.has(wait.key) && blocked.until <= wait.deadline)) {
        return Effect.void;
      }
      lane.isNudged = true;
      return Effect.catch(nudge(lane.nudgeKey), ({ cause }) =>
        close(
          lane,
          Effect.fail(new QueueBackendError({ message: 'Redis backend failed to wait for more work', cause })),
        ),
      );
    });

  function laneFor(group: string, key: string): Lane {
    const known = [...lanes].filter((lane) => lane.group === group);
    const same = known.find((lane) => lane.blocked?.waits.has(key) === true || hasWaitFor(lane, key));
    const found = same ?? known.find((lane) => lane.waits.size === 0);
    if (found !== undefined) {
      return found;
    }
    const shared = known.length >= MAX_LANES ? leastBusy(known) : undefined;
    if (shared !== undefined) {
      return shared;
    }
    const lane: Lane = {
      group,
      // In the same slot as the others.
      nudgeKey: `${key.slice(0, key.indexOf('}') + 1)}:nudge:${crypto.randomUUID()}`,
      scope: Scope.makeUnsafe(),
      waits: new Set(),
      connection: undefined,
      blocked: undefined,
      isNudged: false,
      fiber: undefined,
    };
    lanes.add(lane);
    return lane;
  }

  return {
    enter: (group: string) =>
      Effect.sync(() => {
        users.set(group, (users.get(group) ?? 0) + 1);
      }),

    leave: (group: string) =>
      Effect.suspend(() => {
        const left = (users.get(group) ?? 1) - 1;
        if (left > 0) {
          users.set(group, left);
          return Effect.void;
        }
        users.delete(group);
        return Effect.forEach(
          [...lanes].filter((lane) => lane.group === group),
          abandon,
          { discard: true },
        );
      }),

    await: (group: string, key: string, passOn: Wait['passOn'], timeoutMs: number) =>
      Effect.withFiber<void, QueueBackendError>((caller) =>
        Effect.callback((resume) => {
          const deadline = monotonicMillis(caller.getRef(Clock.Clock)) + timeoutMs;
          const wait: Wait = { key, deadline, passOn, end: resume };
          Effect.runForkWith(caller.context)(join(laneFor(group, key), wait));
          return Effect.suspend(() => {
            // It may be on another lane by now.
            const current = [...lanes].find(({ waits }) => waits.delete(wait));
            return current?.waits.size === 0 ? abandon(current) : Effect.void;
          });
        }),
      ),
  };
}

function endWaits(lane: Lane, waits: ReadonlyArray<Wait>, result: Effect.Effect<void, QueueBackendError>): void {
  for (const wait of waits) {
    lane.waits.delete(wait);
    wait.end(result);
  }
}

function hasWaitFor(lane: Lane, key: string): boolean {
  return [...lane.waits].some((wait) => wait.key === key);
}

function leastBusy(lanes: ReadonlyArray<Lane>): Lane | undefined {
  return lanes.toSorted((a, b) => a.waits.size - b.waits.size)[0];
}

function monotonicMillis(clock: Clock.Clock): number {
  return Number(clock.monotonicTimeNanosUnsafe()) / 1e6;
}
