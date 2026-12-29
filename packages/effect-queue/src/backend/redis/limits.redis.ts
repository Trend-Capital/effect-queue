import { Effect } from 'effect';
import { Redis } from 'effect/persistence';
import type { LimitOperations, StoredLimits } from '../contract/limits.type.ts';
import { PRELUDE } from '../redis.lua.ts';
import { whole } from './internal.redis.ts';
import type { RedisInternals } from './internal.redis.ts';
import { LIMITS } from './limits.lua.ts';

/** `wakeAny` wakes a worker if there is any work, for when the limits have changed. */
const WAKE_ANY = `
local function wakeAny()
  if redis.call('ZCARD', key('ready')) > 0 or redis.call('ZCARD', key('delayed')) > 0 then
    wake()
  end
end
`;

/** ARGV: prefix, then the concurrency, rate and window (ms), each empty if not set. */
const setLimitsScript = Redis.script(
  (prefix: string, { concurrency, rate }: StoredLimits) => [
    prefix,
    prefix,
    concurrency === undefined ? '' : Math.floor(concurrency),
    rate === undefined ? '' : Math.floor(rate.max),
    rate === undefined ? '' : Math.max(1, whole(rate.durationMs)),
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
wakeAny()
`,
  },
);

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
  const rateLimit = redis.eval(rateLimitScript);
  const getRateLimitDelay = redis.eval(getRateLimitDelayScript);
  const clearRateLimit = redis.eval(clearRateLimitScript);
  return {
    setLimits: (queue, limits) => Effect.asVoid(run(setLimits(prefixOf(queue), limits), 'set the limits')),
    getLimits: (queue) =>
      run(redis.send<string | null>('HGET', `${prefixOf(queue)}meta`, 'limits'), 'read the limits').pipe(
        Effect.map((limits) => parseLimits(limits ?? '')),
      ),
    rateLimit: (queue, durationMs) =>
      Effect.asVoid(run(rateLimit(prefixOf(queue), whole(durationMs)), 'stop the queue')),
    getRateLimitDelay: (queue) => Effect.map(run(getRateLimitDelay(prefixOf(queue)), 'read the rate limit'), Number),
    clearRateLimit: (queue) => Effect.asVoid(run(clearRateLimit(prefixOf(queue)), 'clear the rate limit')),
  };
}

export function parseLimits(limits: string): StoredLimits {
  const [concurrency = '', max = '', durationMs = ''] = limits.split(';');
  return {
    ...(concurrency === '' ? {} : { concurrency: Number(concurrency) }),
    ...(max === '' ? {} : { rate: { max: Number(max), durationMs: Number(durationMs) } }),
  };
}
