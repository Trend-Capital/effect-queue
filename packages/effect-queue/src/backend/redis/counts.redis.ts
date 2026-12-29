import { Effect } from 'effect';
import { Redis } from 'effect/persistence';
import { whole } from '../backend.util.ts';
import type { CountOperations, EndedCounts } from '../contract/counts.type.ts';
import { firstToRead, minuteOf } from '../counts.util.ts';
import { PRELUDE } from '../redis.lua.ts';
import { DROP_COUNTS } from './counts.lua.ts';
import { toFieldMap } from './internal.redis.ts';
import type { RedisInternals } from './internal.redis.ts';

const MINUTES_PER_HOUR = 60;
/** Hours read by one script: well under a millisecond of the server's time. */
const HOUR_BATCH = 24;
/** The letter each outcome is stored under. */
const OUTCOMES = { completed: 'c', failed: 'f', cancelled: 'x' } as const;

/** ARGV: prefix, then how long to keep a minute (ms), or nothing to keep none. */
const keepScript = Redis.script(
  (prefix: string, keepMs: number | undefined) => [prefix, prefix, ...(keepMs === undefined ? [] : [whole(keepMs)])],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${DROP_COUNTS}
local old = redis.call('HGET', key('meta'), 'keepCounts')
if not ARGV[2] then
  dropCounts()
  redis.call('HDEL', key('meta'), 'keepCounts')
elseif not old then
  redis.call('HSET', key('counts'), 'since', int(now), 'completeFrom', int(now))
  redis.call('HSET', key('meta'), 'keepCounts', ARGV[2])
  register()
else
  eachCounted(function(startsAt, hour)
    redis.call('PEXPIREAT', hour, int(startsAt + 3600000 + tonumber(ARGV[2])))
  end)
  local from = tonumber(redis.call('HGET', key('counts'), 'completeFrom'))
  -- What was too old to keep until now is gone, and so is what is too old from now on.
  from = math.max(from, now - math.min(tonumber(old), tonumber(ARGV[2])))
  redis.call('HSET', key('counts'), 'completeFrom', int(from))
  redis.call('HSET', key('meta'), 'keepCounts', ARGV[2])
end
`,
  },
);

/** ARGV: prefix. Returns the time and how long minutes are kept, both in ms, then `counts` as fields and values. */
const readScript = Redis.script((prefix: string) => [prefix, prefix], {
  numberOfKeys: 1,
  lua: `${PRELUDE}
local keep = redis.call('HGET', key('meta'), 'keepCounts')
if not keep then
  return false
end
return { int(now), keep, redis.call('HGETALL', key('counts')) }
`,
}).withReturnType<readonly [string, string, ReadonlyArray<string>] | null>();

/** ARGV: prefix, the first hour since the epoch, and how many. Returns the fields and values of each. */
const readHoursScript = Redis.script((prefix: string, first: number, count: number) => [prefix, prefix, first, count], {
  numberOfKeys: 1,
  lua: `
local hours = {}
for i = 0, tonumber(ARGV[3]) - 1 do
  hours[i + 1] = redis.call('HGETALL', ARGV[1] .. 'counts:' .. string.format('%.0f', tonumber(ARGV[2]) + i))
end
return hours
`,
}).withReturnType<ReadonlyArray<ReadonlyArray<string>>>();

export function countOperations({ prefixOf, redis, run }: RedisInternals): CountOperations {
  const keep = redis.eval(keepScript);
  const read = redis.eval(readScript);
  const readHours = redis.eval(readHoursScript);

  /** The minutes of some hours since the epoch that have any counts. */
  const readMinutes = (queue: string, firstHour: number, count: number) =>
    Effect.map(readHours(prefixOf(queue), firstHour, count), (replies) =>
      replies.flatMap((reply, i) => {
        const fields = toFieldMap(reply);
        const places = new Set([...fields.keys()].map((field) => field.slice(0, -1)));
        return [...places].map((place) => ({
          minute: (firstHour + i) * MINUTES_PER_HOUR + Number(place),
          ...endedIn(fields, place),
        }));
      }),
    );

  return {
    keepMinuteCounts: (queue, keepMs) =>
      run(Effect.asVoid(keep(prefixOf(queue), keepMs)), 'keep the counts per minute'),

    getMinuteCounts: (queue, lastMs) =>
      run(
        Effect.gen(function* () {
          const reply = yield* read(prefixOf(queue));
          if (reply === null) {
            return undefined;
          }
          const now = Number(reply[0]);
          const keepMs = Number(reply[1]);
          const fields = toFieldMap(reply[2]);
          const since = Number(fields.get('since') ?? now);
          const completeFrom = Number(fields.get('completeFrom') ?? since);
          const first = Math.max(firstToRead({ now, keepMs }, lastMs), minuteOf(completeFrom));
          const firstHour = Math.floor(first / MINUTES_PER_HOUR);
          const count = Math.floor(minuteOf(now) / MINUTES_PER_HOUR) - firstHour + 1;
          const batches = Array.from({ length: Math.ceil(count / HOUR_BATCH) }, (_, i) => i * HOUR_BATCH);
          const minutes = yield* Effect.forEach(batches, (at) =>
            readMinutes(queue, firstHour + at, Math.min(HOUR_BATCH, count - at)),
          );
          return {
            now,
            keepMs,
            since,
            completeFrom,
            total: endedIn(fields, ''),
            minutes: minutes.flat().filter(({ minute }) => minute >= first && minute <= minuteOf(now)),
          };
        }),
        'read the counts per minute',
      ),
  };
}

export function endedIn(fields: ReadonlyMap<string, string>, place: string): EndedCounts {
  const amount = (outcome: string) => Number(fields.get(place + outcome) ?? 0);
  return {
    completed: amount(OUTCOMES.completed),
    failed: amount(OUTCOMES.failed),
    cancelled: amount(OUTCOMES.cancelled),
  };
}
