import { Effect } from 'effect';
import { Redis } from 'effect/persistence';
import { packTag, searchedValues } from '../../job/job-metadata.util.ts';
import type { RecordSearch, SearchOperations } from '../contract/search.type.ts';
import { PRELUDE, READ_JOB } from '../redis.lua.ts';
import { decodeCursor, encodeCursor, orderOf, SEARCH_SCAN } from '../search.util.ts';
import { parseJob } from './internal.redis.ts';
import type { RedisInternals } from './internal.redis.ts';

/** Priorities counted by one script. */
const PRIORITY_BATCH = 1_000;

/**
 * ARGV: prefix, state (or empty), '1' for descending, createdAfter and createdBefore (or empty), limit, how many jobs to
 * look at, the place to go on from as a score and a member (or both empty), then the tags to have. Returns the place to
 * go on from, as a score and a member, both empty when nothing is left, then what `readJob` returns per job.
 *
 * It reads one sorted set in its order and checks each job it finds there against the job itself. That makes a member
 * that a worker of an older version left behind harmless, and it is dropped.
 */
const searchScript = Redis.script(
  (prefix: string, options: RecordSearch, place: ReadonlyArray<string>, tags: ReadonlyArray<string>) => [
    prefix,
    prefix,
    options.state ?? '',
    options.order === 'desc' ? '1' : '0',
    options.createdAfter ?? '',
    options.createdBefore ?? '',
    options.limit,
    SEARCH_SCAN,
    place[0] ?? '',
    place[1] ?? '',
    ...tags,
  ],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${READ_JOB}
local state, isDescending = ARGV[2], ARGV[3] == '1'
local createdAfter, createdBefore = tonumber(ARGV[4]), tonumber(ARGV[5])
local limit, scan = tonumber(ARGV[6]), tonumber(ARGV[7])
local fromScore, fromMember = tonumber(ARGV[8]), ARGV[9]
local list = key(state == 'waiting' and 'ready' or state)

-- The order of members in a sorted set. Lua's own comparison of strings depends on the server's locale.
local function precedes(a, b)
  for i = 1, math.min(#a, #b) do
    local x, y = string.byte(a, i), string.byte(b, i)
    if x ~= y then
      return x < y
    end
  end
  return #a < #b
end

local function hasTag(meta, tag)
  return string.find(',' .. (optionIn(meta, 'tags') or '') .. ',', ',+' .. tag .. ',', 1, true) ~= nil
end

local function matches(meta, jobState)
  if state ~= '' and (jobState or 'waiting') ~= state then
    return false
  end
  local createdAt = tonumber(string.match(meta, '^%d+;%-?%d+;(%d+);'))
  if createdAfter and createdAt < createdAfter or createdBefore and createdAt >= createdBefore then
    return false
  end
  for i = 10, #ARGV do
    if not hasTag(meta, ARGV[i]) then
      return false
    end
  end
  return true
end

local found = {}
local nextScore, nextMember = '', ''

-- Goes through jobs that are few enough to sort. placeOf gives the score and the member that a job is sorted by.
local function searchAmong(ids, placeOf)
  local rows = {}
  for _, id in ipairs(ids) do
    local job = redis.call('HMGET', jobKey(id), 'meta', 'state', 'processedAt')
    if job[1] and matches(job[1], job[2]) then
      local member, score = placeOf(id, job[1], job[3])
      local row = { id = id, score = tonumber(score), member = member }
      local isLater = not fromScore or row.score > fromScore
        or row.score == fromScore and precedes(fromMember, member)
      local isPlace = row.score == fromScore and member == fromMember
      if not fromScore or not isPlace and isLater ~= isDescending then
        rows[#rows + 1] = row
      end
    end
  end
  table.sort(rows, function(a, b)
    if isDescending then
      a, b = b, a
    end
    if a.score ~= b.score then
      return a.score < b.score
    end
    return precedes(a.member, b.member)
  end)
  for i = 1, math.min(limit, #rows) do
    found[i] = rows[i].id
  end
  if #rows > limit then
    nextScore, nextMember = int(rows[limit].score), rows[limit].member
  end
end

-- How many members of a sorted set come before the place to go on from, or before and at it.
local function rankOfPlace(set, isIncluded)
  local first = redis.call('ZCOUNT', set, '-inf', '(' .. int(fromScore))
  local last = first + redis.call('ZCOUNT', set, int(fromScore), int(fromScore))
  while first < last do
    local middle = math.floor((first + last) / 2)
    local member = redis.call('ZRANGE', set, middle, middle)[1]
    if precedes(member, fromMember) or isIncluded and member == fromMember then
      first = middle + 1
    else
      last = middle
    end
  end
  return first
end

-- Goes through a sorted set in its order, as far as the limits allow: the index of a tag, or without one the list of a
-- state.
local function searchThrough(set, tag)
  local low, high = 0, redis.call('ZCARD', set) - 1
  if tag and createdAfter then
    low = redis.call('ZCOUNT', set, '-inf', '(' .. int(createdAfter))
  end
  if tag and createdBefore then
    high = redis.call('ZCOUNT', set, '-inf', '(' .. int(createdBefore)) - 1
  end
  if fromScore and isDescending then
    high = math.min(high, rankOfPlace(set, false) - 1)
  elseif fromScore then
    low = math.max(low, rankOfPlace(set, true))
  end
  local stale = {}
  while low <= high and scan > 0 and #found < limit do
    local size = math.min(100, scan, high - low + 1)
    local first = isDescending and high - size + 1 or low
    local page = redis.call('ZRANGE', set, first, first + size - 1, 'WITHSCORES')
    for i = 1, size do
      local at = (isDescending and size - i or i - 1) * 2 + 1
      local member = page[at]
      local id = tag and string.sub(member, 11) or member
      local job = redis.call('HMGET', jobKey(id), 'meta', 'state')
      -- The id may be in use again, or the job have been replaced.
      if tag and not (job[1] and indexMember(id, job[1]) == member and hasTag(job[1], tag)) then
        stale[#stale + 1] = member
      elseif job[1] and matches(job[1], job[2]) then
        found[#found + 1] = id
      end
      scan = scan - 1
      if isDescending then
        high = high - 1
      else
        low = low + 1
      end
      if #found == limit or scan == 0 then
        nextScore, nextMember = int(tonumber(page[at + 1])), member
        break
      end
    end
  end
  if low > high then
    nextScore, nextMember = '', ''
  end
  if #stale > 0 then
    redis.call('ZREM', set, unpack(stale))
  end
end

if #ARGV < 10 then
  if state == 'active' then
    -- They are in no order, so all are read, as for getJobs. There are no more than the workers have slots.
    searchAmong(redis.call('SMEMBERS', list), function(id, meta, processedAt)
      return string.format('%016.0f', tonumber(scoreIn(meta)) + 4294967296), processedAt or '0'
    end)
  else
    searchThrough(list)
  end
else
  local tag, size
  for i = 10, #ARGV do
    local count = redis.call('ZCARD', key('index:' .. ARGV[i]))
    if not size or count < size then
      tag, size = ARGV[i], count
    end
  end
  local listed = state ~= '' and redis.call(state == 'active' and 'SCARD' or 'ZCARD', list)
  if listed and listed < size and listed <= scan then
    -- Few jobs are in the state, so looking at each of them finds all there is.
    searchAmong(state == 'active' and redis.call('SMEMBERS', list) or redis.call('ZRANGE', list, 0, -1), indexMember)
  else
    searchThrough(key('index:' .. tag), tag)
  end
end
local result = { nextScore, nextMember }
for _, id in ipairs(found) do
  result[#result + 1] = readJob(id)
end
return result
`,
  },
).withReturnType<readonly [string, string, ...ReadonlyArray<ReadonlyArray<string | number>>]>();

/**
 * ARGV: prefix, the lowest priority to count, how many to count. Returns a priority and its count in turn, for as many
 * priorities. The scores of a priority go from the lowest sequence given out to the highest, around priority * 2^32.
 */
const countByPriorityScript = Redis.script((prefix: string, from: number) => [prefix, prefix, from, PRIORITY_BATCH], {
  numberOfKeys: 1,
  lua: `${PRELUDE}
local result = {}
local from = tonumber(ARGV[2])
local lowest = tonumber(redis.call('HGET', key('meta'), 'lifo') or '0')
for _ = 1, tonumber(ARGV[3]) do
  local first = redis.call('ZRANGEBYSCORE', key('ready'), int(from * 4294967296 + lowest), '+inf', 'WITHSCORES', 'LIMIT', 0, 1)
  if not first[2] then
    break
  end
  local priority = math.floor((tonumber(first[2]) - lowest) / 4294967296)
  from = priority + 1
  result[#result + 1] = priority
  result[#result + 1] = redis.call(
    'ZCOUNT', key('ready'), int(priority * 4294967296 + lowest), '(' .. int(from * 4294967296 + lowest))
end
return result
`,
}).withReturnType<ReadonlyArray<number>>();

export function searchOperations({ prefixOf, redis, run }: RedisInternals): SearchOperations {
  const search = redis.eval(searchScript);
  const countByPriority = redis.eval(countByPriorityScript);
  return {
    search: (queue, options) =>
      Effect.gen(function* () {
        const by = yield* orderOf(options);
        const place = (yield* decodeCursor(options.cursor, by, 2, true)) ?? [];
        const tags = Object.entries(searchedValues(options)).map(([field, value]) => packTag(field, value));
        const [score, member, ...jobs] = yield* run(search(prefixOf(queue), options, place, tags), 'search for jobs');
        return {
          jobs: jobs.map(parseJob),
          next: score === '' ? undefined : encodeCursor(by, [score, member]),
        };
      }),

    getCountsByPriority: (queue) => {
      const from = (priority: number): ReturnType<SearchOperations['getCountsByPriority']> =>
        run(countByPriority(prefixOf(queue), priority), 'count jobs by priority').pipe(
          Effect.flatMap((reply) => {
            const counts = Array.from({ length: reply.length / 2 }, (_, i) => ({
              priority: Number(reply[i * 2]),
              count: Number(reply[i * 2 + 1]),
            }));
            const last = counts.at(-1);
            return last === undefined || counts.length < PRIORITY_BATCH
              ? Effect.succeed(counts)
              : Effect.map(from(last.priority + 1), (rest) => [...counts, ...rest]);
          }),
        );
      return from(0);
    },
  };
}
