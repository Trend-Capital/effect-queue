import { Effect } from 'effect';
import { Redis } from 'effect/persistence';
import type { LaneOperations, StoredLane } from '../contract/lanes.type.ts';
import { PRELUDE } from '../redis.lua.ts';
import { whole } from './internal.redis.ts';
import type { RedisInternals } from './internal.redis.ts';
import { limitArgs, parseLimits } from './limits.redis.ts';

type LaneChange = 'limit' | 'pause' | 'resume' | 'stop' | 'clear';

/** ARGV: prefix, a lane, a `LaneChange`, then what that takes: the limits like `limits` in meta, or a duration (ms). */
const changeLaneScript = Redis.script(
  (prefix: string, lane: string, change: LaneChange, value: string | number) => [prefix, prefix, lane, change, value],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}
local name, change = ARGV[2], ARGV[3]
if change == 'stop' then
  lanes().stop(name, tonumber(ARGV[4]))
elseif change == 'clear' then
  lanes().forgetRate(name)
else
  local settings = redis.call('HGET', key('lane-settings'), name) or '0'
  local isPaused, limits = string.match(settings, '^(%d)(.*)$')
  if change == 'limit' then
    limits = ARGV[4] == '' and '' or ';' .. ARGV[4]
  else
    isPaused = change == 'pause' and '1' or '0'
  end
  if isPaused == '0' and limits == '' then
    redis.call('HDEL', key('lane-settings'), name)
  else
    redis.call('HSET', key('lane-settings'), name, isPaused .. limits)
  end
end
register()
if lanes().placeAnew(name) or redis.call('ZSCORE', key('lane-clock'), name) then
  wake()
end
`,
  },
);

/** `describe(name)` returns what `parseLane` reads. */
const DESCRIBE_LANE = `
local function describe(name)
  local lane = lanes().read(name)
  return {
    name, redis.call('ZCARD', lanes().waitingKey(name)), lane.active, lane.isPaused and 1 or 0, lane.ownLimits or '',
    int(lanes().delayOf(lane)),
  }
end
`;

/** ARGV: prefix, a lane. */
const getLaneScript = Redis.script((prefix: string, lane: string) => [prefix, prefix, lane], {
  numberOfKeys: 1,
  lua: `${PRELUDE}${DESCRIBE_LANE}
return describe(ARGV[2])
`,
}).withReturnType<ReadonlyArray<string | number>>();

/** ARGV: prefix, the lane to go on after (or empty), how many. */
const listLanesScript = Redis.script((prefix: string, after: string, limit: number) => [prefix, prefix, after, limit], {
  numberOfKeys: 1,
  lua: `${PRELUDE}${DESCRIBE_LANE}
local result = {}
for i, name in ipairs(redis.call('ZRANGEBYLEX', key('lanes'), '(' .. ARGV[2], '+', 'LIMIT', 0, ARGV[3])) do
  result[i] = describe(name)
end
return result
`,
}).withReturnType<ReadonlyArray<ReadonlyArray<string | number>>>();

export function laneOperations({ prefixOf, redis, run }: RedisInternals): LaneOperations {
  const changeLane = redis.eval(changeLaneScript);
  const getLane = redis.eval(getLaneScript);
  const listLanes = redis.eval(listLanesScript);

  const change = (queue: string, lane: string, kind: LaneChange, value: string | number = '') =>
    Effect.asVoid(run(changeLane(prefixOf(queue), lane, kind, value), `${kind} a lane`));

  return {
    setLaneLimits: (queue, lane, limits) =>
      change(queue, lane, 'limit', limits === undefined ? '' : limitArgs(limits).join(';')),
    pauseLane: (queue, lane) => change(queue, lane, 'pause'),
    resumeLane: (queue, lane) => change(queue, lane, 'resume'),
    rateLimitLane: (queue, lane, durationMs) => change(queue, lane, 'stop', whole(durationMs)),
    clearLaneRateLimit: (queue, lane) => change(queue, lane, 'clear'),
    getLane: (queue, lane) => Effect.map(run(getLane(prefixOf(queue), lane), 'read a lane'), parseLane),
    listLanes: (queue, { after = '', limit }) =>
      limit <= 0
        ? Effect.succeed([])
        : Effect.map(run(listLanes(prefixOf(queue), after, Math.floor(limit)), 'list the lanes'), (lanes) =>
            lanes.map(parseLane),
          ),
  };
}

function parseLane([lane, waiting, active, isPaused, limits, rateLimitDelay]: ReadonlyArray<
  string | number
>): StoredLane {
  return {
    lane: String(lane),
    waiting: Number(waiting),
    active: Number(active),
    isPaused: Number(isPaused) === 1,
    limits: limits === '' ? undefined : parseLimits(String(limits)),
    rateLimitDelay: Number(rateLimitDelay),
  };
}
