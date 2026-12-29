import { COUNT_INTO } from './counts.lua.ts';

/**
 * The short way for the two scripts that every job goes through.
 *
 * Each call of a script creates all of its Lua functions again, and the shared prelude has so many that this took longer
 * than the commands of a plain job. So these scripts begin with code for plain jobs that needs none of them, and hand over
 * to the whole script, `rest`, at the first thing that is not plain. That is one function, whose inside costs nothing until
 * it is called.
 *
 * What is here comes to the same as the whole script would, with fewer commands: `redis-plain.spec.ts` compares what the
 * two leave in Redis. So a change to one of them has to be made to the other, or be handed over.
 */
const HEAD = `
local call, prefix = redis.call, ARGV[1]
local time = call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local nowText = string.format('%.0f', now)

-- Lua cannot unpack more than about 8,000.
local function callMany(command, name, args)
  if #args <= 5000 then
    return call(command, name, unpack(args))
  end
  for first = 1, #args, 5000 do
    call(command, name, unpack(args, first, math.min(first + 4999, #args)))
  end
end
`;

/**
 * Defines `addFrom(first)`, which adds the jobs from ARGV[first] on, as `ADD_JOBS` says. A plain job is one that is due
 * at once, first-in, first-out, without a deduplication key, tags or a lane, on a queue that had a job before.
 * `rest(at, results, hasNew)` adds those from ARGV[at] on. It needs no prelude.
 *
 * Returns nothing if each job was added as itself, which the caller can tell from the jobs.
 */
export function addPlainFirst(rest: string): string {
  return `
local function addFrom(first)
local function rest(at, results, hasNew)
${rest}
end
${HEAD}
local meta = call('HMGET', prefix .. 'meta', 'paused', 'limits', 'sequence')
if not meta[3] then
  return rest(first, {}, false)
end
local last = first - 1
while last < #ARGV and ARGV[last + 5] == '0' and ARGV[last + 7] == '' and string.sub(ARGV[last + 4], 1, 1) ~= '-'
  and not string.find(ARGV[last + 3], ';tags=', 1, true) and not string.find(ARGV[last + 3], ';lane=', 1, true) do
  last = last + 10
end
local results, places = {}, {}
local areAllNew = true
if last > first then
  local count = (last + 1 - first) / 10
  local reserved = redis.pcall('HINCRBY', prefix .. 'meta', 'sequence', count)
  if type(reserved) == 'table' then
    -- Redis is full. A job that exists needs no memory: the whole script looks for it before it writes.
    return rest(first, {}, false)
  end
  local sequence = reserved - count
  local events = prefix .. 'events'
  for i = first, last, 10 do
    local id = ARGV[i]
    local jobKey = prefix .. 'job:' .. id
    results[#results + 1] = id
    if call('EXISTS', jobKey) == 1 then
      results[#results + 1] = 1
      areAllNew = false
    else
      results[#results + 1] = 0
      sequence = sequence + 1
      local priority = ARGV[i + 3]
      local place = string.format('%.0f', sequence)
      local stored = priority .. ';' .. place .. ';' .. nowText .. ';' .. ARGV[i + 2]
      if ARGV[i + 5] == '' then
        call('HSET', jobKey, 'data', ARGV[i + 1], 'meta', stored)
      else
        call('HSET', jobKey, 'data', ARGV[i + 1], 'meta', stored, 'trace', ARGV[i + 5])
      end
      places[#places + 1] = priority == '0' and place or string.format('%.0f', tonumber(priority) * 4294967296 + sequence)
      places[#places + 1] = id
      call('XADD', events, 'MAXLEN', '~', '10000', '*', 'type', 'added', 'job', id)
    end
  end
  if sequence < reserved then
    call('HINCRBY', prefix .. 'meta', 'sequence', sequence - reserved)
  end
end
if #places > 0 then
  callMany('ZADD', prefix .. 'ready', places)
end
if last < #ARGV or (#places > 0 and meta[2]) then
  return rest(last + 1, results, #places > 0)
end
if #places > 0 and meta[1] ~= '1' and call('LLEN', prefix .. 'marker') == 0 then
  call('RPUSH', prefix .. 'marker', '1')
end
return areAllNew and {} or results
end
`;
}

/**
 * Settles jobs and claims others, as `settleAndClaim` says. Plain is the completion of a job that has no deduplication key, no
 * parent and nobody who waits for it, with the retention of the first in the batch and nothing to record. So is a claim
 * that is under no limit and has no delayed job to promote. `rest(at, settlements, result)` does those from ARGV[at] on.
 */
export function settlePlainFirst(rest: string): string {
  return `
local function rest(at, settlements, result)
${rest}
end
${HEAD}
local settlements = tonumber(ARGV[2])
local meta = call('HMGET', prefix .. 'meta', 'paused', 'awaitedDue', 'scheduleDue', 'finishScore', 'hasHistory', 'keepCounts',
  'limits', 'hasCancels', 'hasIndex', 'laneTurn')
if meta[7] or meta[8] or meta[9] or meta[10] then
  return rest(3, settlements, {})
end

local result = {}
if settlements > 0 then
  local mode, count, age = ARGV[7], ARGV[8], ARGV[9]
  local plain, locks = 0, {}
  for i = 3, 2 + settlements * 8, 8 do
    if ARGV[i] ~= 'complete' or ARGV[i + 4] ~= mode or ARGV[i + 5] ~= count or ARGV[i + 6] ~= age then
      break
    end
    plain = plain + 1
    locks[plain] = prefix .. 'lock:' .. ARGV[i + 1]
  end
  if plain == 0 then
    return rest(3, settlements, result)
  end
  local tokens = call('MGET', unpack(locks))
  local events = prefix .. 'events'
  local score = math.max(now * 1000, tonumber(meta[4] or '0') + 1) - 1
  -- What is written once for all of them. ended has the ids, finished also their scores, gone the keys to delete.
  local ended, finished, gone = {}, {}, {}
  -- By id, how many attempts a job has made, and where its arguments are.
  local made, places = {}, {}

  local function drop(id)
    local n = #gone
    gone[n + 1], gone[n + 2] = prefix .. 'job:' .. id, prefix .. 'children:' .. id
    if meta[5] then
      gone[n + 3], gone[n + 4] = prefix .. 'attempts:' .. id, prefix .. 'logs:' .. id
    end
  end

  for n = 1, plain do
    local i = n * 8 - 5
    local id = ARGV[i + 1]
    if tokens[n] ~= ARGV[i + 2] or made[id] then
      result[n] = 0
    else
      local job = call('HMGET', prefix .. 'job:' .. id, 'made', 'dedup', 'parentQueue', 'awaited')
      if job[2] or job[3] or job[4] then
        plain = n - 1
        break
      end
      result[n] = 1
      made[id], places[id] = (job[1] or 0) + 1, i
      ended[#ended + 1] = id
      gone[#gone + 1] = locks[n]
    end
  end

  if #ended > 0 then
    -- The first write, because a Redis without memory left refuses a script that begins to take some.
    call('SREM', prefix .. 'active', unpack(ended))
    for _, id in ipairs(ended) do
      if mode == 'remove' then
        drop(id)
      else
        call('HSET', prefix .. 'job:' .. id,
          'state', 'completed', 'result', ARGV[places[id] + 3], 'finishedAt', nowText, 'made', made[id])
        score = score + 1
        finished[#finished + 1] = string.format('%.0f', score)
        finished[#finished + 1] = id
      end
      call('XADD', events, 'MAXLEN', '~', '10000', '*', 'type', 'completed', 'job', id)
    end
    if #finished > 0 then
      local completed = prefix .. 'completed'
      call('ZADD', completed, unpack(finished))
      call('HSET', prefix .. 'meta', 'finishScore', finished[#finished - 1])
      if mode == 'limit' and age ~= '-1' then
        local old = call('ZRANGEBYSCORE', completed, '-inf', '(' .. string.format('%.0f', (now - tonumber(age)) * 1000),
          'LIMIT', 0, 1000)
        if #old > 0 then
          call('ZREM', completed, unpack(old))
          for _, id in ipairs(old) do
            drop(id)
          end
        end
      end
      if mode == 'limit' and count ~= '-1' then
        local excess = call('ZCARD', completed) - tonumber(count)
        if excess > 0 then
          -- Each with its score.
          local old = call('ZPOPMIN', completed, math.min(excess, 1000))
          for at = 1, #old, 2 do
            drop(old[at])
          end
        end
      end
    end
    for first = 1, #gone, 5000 do
      call('UNLINK', unpack(gone, first, math.min(first + 4999, #gone)))
    end
    if meta[6] then
      ${COUNT_INTO}
      countInto(prefix, now, meta[6], { c = #ended })
    end
  end
  if plain < settlements then
    return rest(3 + plain * 8, settlements - plain, result)
  end
end

local at = 3 + settlements * 8
if not ARGV[at] then
  return result
end
local due = call('ZRANGE', prefix .. 'delayed', 0, 0, 'WITHSCORES')[2]
if meta[1] == '1' or ARGV[at + 2] ~= '0' or (due and tonumber(due) <= now) then
  return rest(at, 0, result)
end
local count = tonumber(ARGV[at + 4])
local popped = call('ZPOPMIN', prefix .. 'ready', count)
local claimed
if #popped == 0 then
  claimed = { 'empty', due and tonumber(due) - now or -1 }
  if due then
    -- As insist does in the whole script.
    call('DEL', prefix)
    call('HSET', prefix .. 'meta', 'awaitedDue', due)
  end
else
  claimed = { 'claimed' }
  local ids = {}
  local token, lockMs, events = ARGV[at], ARGV[at + 1], prefix .. 'events'
  for i = 1, #popped, 2 do
    local id = popped[i]
    local jobKey = prefix .. 'job:' .. id
    ids[#ids + 1] = id
    call('SET', prefix .. 'lock:' .. id, token, 'PX', lockMs)
    local job = call('HGETALL', jobKey)
    local size, started = #job, 1
    -- One that never ran and has nothing special has two fields.
    if size > 4 then
      for field = 1, size, 2 do
        if job[field] == 'started' then
          started = tonumber(job[field + 1]) + 1
        elseif job[field] == 'dedup' then
          local dedup = job[field + 1]
          local held = call('HMGET', prefix .. 'dedup:' .. dedup, 'job', 'mode')
          if held[1] == id and held[2] == 'debounce' then
            call('DEL', prefix .. 'dedup:' .. dedup)
            call('ZREM', prefix .. 'dedups', dedup)
          end
        end
      end
    end
    call('HSET', jobKey, 'state', 'active', 'processedAt', nowText, 'started', started)
    call('XADD', events, 'MAXLEN', '~', '10000', '*', 'type', 'active', 'job', id)
    job[size + 1], job[size + 2], job[size + 3], job[size + 4] = 'id', id, 'state', 'active'
    job[size + 5], job[size + 6], job[size + 7], job[size + 8] = 'processedAt', nowText, 'started', started
    claimed[#claimed + 1] = job
  end
  callMany('SADD', prefix .. 'active', ids)
  -- Work is left that no idle worker knows of, as in claimReady.
  local isNewDue = due and tonumber(due) ~= tonumber(meta[2] or -1)
  if (isNewDue or #ids == count) and call('LLEN', prefix .. 'marker') == 0
    and (isNewDue or call('EXISTS', prefix .. 'ready') == 1) then
    call('RPUSH', prefix .. 'marker', '1')
  end
end
if meta[3] then
  claimed[#claimed + 1] = { 'schedule', math.max(0, tonumber(meta[3]) - now) }
end
result[#result + 1] = claimed
return result
`;
}
