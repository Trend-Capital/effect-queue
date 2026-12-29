import { Effect } from 'effect';
import { Redis } from 'effect/persistence';
import type { StoredLaneLimits } from '../contract/lanes.type.ts';
import type { LimitOperations, StoredLimits } from '../contract/limits.type.ts';
import { PRELUDE } from '../redis.lua.ts';
import { whole } from './internal.redis.ts';
import type { RedisInternals } from './internal.redis.ts';
import { LIMITS } from './limits.lua.ts';

/** `wakeAny` wakes a worker if there is any work, for when the limits have changed. */
const WAKE_ANY = `
local function wakeAny()
  if redis.call('EXISTS', key('ready'), key('delayed'), key('lane-turns'), key('lane-clock')) > 0 then
    wake()
  end
end
`;

/**
 * ARGV: prefix, then the concurrency, rate and window (ms), each empty if not set, and then those that hold for each lane, as
 * one value like `limits` in meta. Returns 1 if there are lanes left to put in their place, for `walkLanesScript`.
 */
const setLimitsScript = Redis.script(
  (prefix: string, { perLane = {}, ...limits }: StoredLimits) => [
    prefix,
    prefix,
    ...limitArgs(limits),
    limitArgs(perLane).join(';'),
  ],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${LIMITS}${WAKE_ANY}
local limits = ARGV[2] .. ';' .. ARGV[3] .. ';' .. ARGV[4]
if ARGV[3] == '' then
  redis.call('HDEL', key('meta'), 'rateStartedAt', 'rateCount')
end
if limits == ';;' and tonumber(redis.call('HGET', key('meta'), 'stoppedUntil') or '0') <= now then
  redis.call('HDEL', key('meta'), 'limits', 'stoppedUntil')
else
  redis.call('HSET', key('meta'), 'limits', limits)
  register()
end
if ARGV[5] == ';;' then
  redis.call('HDEL', key('meta'), 'laneLimits')
else
  redis.call('HSET', key('meta'), 'laneLimits', ARGV[5])
  register()
end
local isLeft = false
if redis.call('EXISTS', key('lanes')) == 1 then
  redis.call('HSET', key('meta'), 'laneWalk', '')
  isLeft = lanes().walk()
end
wakeAny()
return isLeft and 1 or 0
`,
  },
).withReturnType<number>();

/** ARGV: prefix. Does the next part of what `setLimitsScript` began, and returns 1 if there is more. Claims do so too. */
const walkLanesScript = Redis.script((prefix: string) => [prefix, prefix], {
  numberOfKeys: 1,
  lua: `${PRELUDE}${WAKE_ANY}
local isLeft = lanes().walk()
wakeAny()
return isLeft and 1 or 0
`,
}).withReturnType<number>();

/** ARGV: prefix, duration (ms). */
const rateLimitScript = Redis.script((prefix: string, durationMs: number) => [prefix, prefix, durationMs], {
  numberOfKeys: 1,
  lua: `${PRELUDE}${LIMITS}
stopClaims(tonumber(ARGV[2]))
`,
});

/** ARGV: prefix. Returns milliseconds. */
const getRateLimitDelayScript = Redis.script((prefix: string) => [prefix, prefix], {
  numberOfKeys: 1,
  lua: `${PRELUDE}${LIMITS}
return int((rateIn(redis.call('HGET', key('meta'), 'limits') or ';;')))
`,
}).withReturnType<string>();

/** ARGV: prefix. */
const clearRateLimitScript = Redis.script((prefix: string) => [prefix, prefix], {
  numberOfKeys: 1,
  lua: `${PRELUDE}${WAKE_ANY}
redis.call('HDEL', key('meta'), 'stoppedUntil', 'rateStartedAt', 'rateCount')
if redis.call('HGET', key('meta'), 'limits') == ';;' then
  redis.call('HDEL', key('meta'), 'limits')
end
wakeAny()
`,
});

export function limitOperations({ prefixOf, redis, run }: RedisInternals): LimitOperations {
  const setLimits = redis.eval(setLimitsScript);
  const walkLanes = redis.eval(walkLanesScript);
  const rateLimit = redis.eval(rateLimitScript);
  const getRateLimitDelay = redis.eval(getRateLimitDelayScript);
  const clearRateLimit = redis.eval(clearRateLimitScript);
  return {
    setLimits: (queue, limits) =>
      run(
        Effect.gen(function* () {
          let isLeft = yield* setLimits(prefixOf(queue), limits);
          while (isLeft === 1) {
            isLeft = yield* walkLanes(prefixOf(queue));
          }
        }),
        'set the limits',
      ),
    getLimits: (queue) =>
      run(
        redis.send<ReadonlyArray<string | null>>('HMGET', `${prefixOf(queue)}meta`, 'limits', 'laneLimits'),
        'read the limits',
      ).pipe(Effect.map(([limits, perLane]) => parseAllLimits(limits ?? '', perLane ?? ''))),
    rateLimit: (queue, durationMs) =>
      Effect.asVoid(run(rateLimit(prefixOf(queue), whole(durationMs)), 'stop the queue')),
    getRateLimitDelay: (queue) => Effect.map(run(getRateLimitDelay(prefixOf(queue)), 'read the rate limit'), Number),
    clearRateLimit: (queue) => Effect.asVoid(run(clearRateLimit(prefixOf(queue)), 'clear the rate limit')),
  };
}

/** The concurrency, rate and window (ms), each empty if not set. */
export function limitArgs({ concurrency, rate }: StoredLaneLimits): ReadonlyArray<string | number> {
  return [
    concurrency === undefined ? '' : Math.floor(concurrency),
    rate === undefined ? '' : Math.floor(rate.max),
    rate === undefined ? '' : Math.max(1, whole(rate.durationMs)),
  ];
}

export function parseAllLimits(limits: string, perLane: string): StoredLimits {
  return { ...parseLimits(limits), ...(perLane === '' ? {} : { perLane: parseLimits(perLane) }) };
}

export function parseLimits(limits: string): StoredLaneLimits {
  const [concurrency = '', max = '', durationMs = ''] = limits.split(';');
  return {
    ...(concurrency === '' ? {} : { concurrency: Number(concurrency) }),
    ...(max === '' ? {} : { rate: { max: Number(max), durationMs: Number(durationMs) } }),
  };
}
