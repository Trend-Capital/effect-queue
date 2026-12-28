import { Redis } from 'effect/persistence';
import { REMOVED_REASON } from './backend.util.ts';

/**
 * Lua scripts for the Redis backend. Each script is one atomic state transition.
 *
 * Every script takes the queue's key prefix as ARGV[1] and builds its keys from it, so scripts declare no KEYS. That
 * rules out Redis Cluster, which Bun's client does not support anyway.
 *
 * Numbers written back to Redis go through `int`, because Lua formats large numbers with an exponent (`%.14g`),
 * which loses the low digits of scores and timestamps.
 *
 * Keys under the prefix:
 *   job:<id>   hash    the job record
 *   lock:<id>  string  the lock token, with a PX expiry
 *   ready      zset    waiting jobs, scored priority * 2^32 + sequence
 *   delayed    zset    delayed jobs, scored by due time (ms)
 *   waiting-children zset  jobs that wait for their children, scored like ready
 *   active     set     claimed jobs
 *   completed  zset    finished jobs, scored by finish time (ms)
 *   failed     zset    same, for failed jobs
 *   meta       hash    paused flag, sequence counter, score of the last job to finish, and the due time that the last
 *                      worker with nothing to claim was told to wait for
 *   marker     list    at most one wake-up token for idle workers
 *   limiter    string  claims in the current rate-limit window
 *   stalled-check string  throttles the stalled sweep across workers
 *   events     stream  lifecycle events, capped
 *   children:<id> hash the children of a job. For the one at place <n>: q:<n> its queue, j:<n> its id, p:<n> its
 *                      failure policy, s:<n> its state, v:<n> its result or failure reason. Then `count`, `pending`,
 *                      and `failed`, the number of failures that fail the parent
 *   state:<group> hash  a state group: `d:<key>` holds a value and `v:<key>` its version
 *   dedup:<id> hash    a deduplication key: `job`, `mode`, `expiresAt` (throttle), and for keep-last the kept dispatch
 *                      in `nextId`, `nextData`, `nextOptions`, `nextPriority`, `nextDelay` and `nextTrace`
 *   dedups     zset    the deduplication keys in use, scored by when they expire (+inf for those that do not)
 *   groups     zset    the state groups, scored by when they were first written (microseconds, each unique)
 */
const PRELUDE = `
local prefix = ARGV[1]
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)

local function int(n) return string.format('%.0f', n) end
local function key(name) return prefix .. name end
local function jobKey(id) return prefix .. 'job:' .. id end
local function lockKey(id) return prefix .. 'lock:' .. id end

local function emit(eventType, id, detail)
  local args = { key('events'), 'MAXLEN', '~', '10000', '*', 'type', eventType, 'at', int(now) }
  if id then
    table.insert(args, 'job')
    table.insert(args, id)
  end
  if detail then
    table.insert(args, 'detail')
    table.insert(args, detail)
  end
  redis.call('XADD', unpack(args))
end

local function isPaused()
  return redis.call('HGET', key('meta'), 'paused') == '1'
end

-- Leaves one wake-up token for idle workers, unless one is already there.
local function wake()
  if not isPaused() and redis.call('LLEN', key('marker')) == 0 then
    redis.call('RPUSH', key('marker'), '1')
  end
end

local function toReady(id)
  local score = redis.call('HGET', jobKey(id), 'score')
  redis.call('HSET', jobKey(id), 'state', 'waiting')
  redis.call('ZADD', key('ready'), score, id)
end

local function holds(id, token)
  return redis.call('GET', lockKey(id)) == token
end

local function childrenKey(id) return prefix .. 'children:' .. id end

local function deleteJob(id)
  redis.call('DEL', jobKey(id), lockKey(id), childrenKey(id))
end

-- mode is 'keep', 'remove' or 'limit'; count and age are -1 when unset.
local function applyRetention(list, id, mode, count, age)
  local listKey = key(list)
  if mode == 'remove' then
    redis.call('ZREM', listKey, id)
    deleteJob(id)
    return
  end
  if mode ~= 'limit' then
    return
  end
  if age >= 0 then
    local old = redis.call('ZRANGEBYSCORE', listKey, '-inf', '(' .. int((now - age) * 1000), 'LIMIT', 0, 1000)
    for _, oldId in ipairs(old) do
      redis.call('ZREM', listKey, oldId)
      deleteJob(oldId)
    end
  end
  if count >= 0 then
    local excess = redis.call('ZCARD', listKey) - count
    if excess > 0 then
      local old = redis.call('ZRANGE', listKey, 0, math.min(excess, 1000) - 1)
      for _, oldId in ipairs(old) do
        redis.call('ZREM', listKey, oldId)
        deleteJob(oldId)
      end
    end
  end
end

-- Finished jobs are scored by finish time in microsecond-sized slots, and each score is at least one above the last,
-- so jobs finishing in the same millisecond keep their finish order (equal scores would sort by id). 1.8e15 is still
-- exact in a double.
local function finishScore()
  local last = tonumber(redis.call('HGET', key('meta'), 'finishScore') or '0')
  local score = math.max(now * 1000, last + 1)
  redis.call('HSET', key('meta'), 'finishScore', int(score))
  return int(score)
end

-- Puts a job that is new, or done waiting for its children, in line. The caller wakes the workers.
local function enqueue(id, delay)
  if delay > 0 then
    local processAt = int(now + delay)
    redis.call('HSET', jobKey(id), 'state', 'delayed', 'processAt', processAt)
    redis.call('ZADD', key('delayed'), processAt, id)
    emit('delayed', id, int(delay))
  else
    toReady(id)
    emit('added', id, nil)
  end
end

-- Stores a new job in no list yet. The caller has checked that the id is free.
local function createJob(id, data, options, priority, trace)
  local sequence = redis.call('HINCRBY', key('meta'), 'sequence', 1)
  local score = int(priority * 4294967296 + sequence)
  redis.call('HSET', jobKey(id),
    'id', id, 'data', data, 'options', options, 'priority', int(priority), 'score', score,
    'attemptsMade', 0, 'attemptsStarted', 0, 'stalledCount', 0, 'createdAt', int(now))
  if trace ~= '' then
    redis.call('HSET', jobKey(id), 'trace', trace)
  end
end

-- Stores a new job and puts it in line. The caller has checked that the id is free, and wakes the workers.
local function storeJob(id, data, options, priority, delay, trace, dedup)
  createJob(id, data, options, priority, trace)
  if dedup ~= '' then
    redis.call('HSET', jobKey(id), 'dedup', dedup)
  end
  enqueue(id, delay)
end

local function dedupKey(dedup) return key('dedup:' .. dedup) end

local function freeKey(dedup)
  redis.call('DEL', dedupKey(dedup))
  redis.call('ZREM', key('dedups'), dedup)
end

local function takeKey(dedup, id, mode, ttl)
  redis.call('DEL', dedupKey(dedup))
  redis.call('HSET', dedupKey(dedup), 'job', id, 'mode', mode)
  local expiresAt = '+inf'
  if mode == 'throttle' then
    expiresAt = int(now + ttl)
    redis.call('HSET', dedupKey(dedup), 'expiresAt', expiresAt)
  end
  redis.call('ZADD', key('dedups'), expiresAt, dedup)
end

-- The job holding a key, or nil when none does.
local function holderOf(dedup)
  local entry = redis.call('HMGET', dedupKey(dedup), 'job', 'expiresAt')
  if not entry[1] or (entry[2] and tonumber(entry[2]) <= now) then
    return nil
  end
  return entry[1]
end

-- Adds the dispatch that keep-last set aside, if there is one. It takes over the key, unless isFreed.
local function addNext(dedup, isFreed)
  local next = redis.call('HMGET', dedupKey(dedup),
    'nextId', 'nextData', 'nextOptions', 'nextPriority', 'nextDelay', 'nextTrace')
  freeKey(dedup)
  if next[1] and redis.call('EXISTS', jobKey(next[1])) == 0 then
    storeJob(next[1], next[2], next[3], tonumber(next[4]), tonumber(next[5]), next[6], dedup)
    if not isFreed then
      takeKey(dedup, next[1], 'keep-last', 0)
    end
    wake()
  end
end

-- Frees the key of a job that finished or was removed. A throttle key outlives a job that finished.
local function settleKey(id, isRemoved)
  local dedup = redis.call('HGET', jobKey(id), 'dedup')
  if not dedup then
    return
  end
  local entry = redis.call('HMGET', dedupKey(dedup), 'job', 'mode')
  if entry[1] == id and (isRemoved or entry[2] ~= 'throttle') then
    addNext(dedup, false)
  end
end

-- The root of every queue's keys, and this queue's name. Neither a queue name nor what follows it has a brace.
local function splitPrefix()
  return string.match(prefix, '^(.*){([^{}]*)}:$')
end

-- Runs f with the keys of another queue.
local function within(queue, f)
  local own = prefix
  prefix = splitPrefix() .. '{' .. queue .. '}:'
  f()
  prefix = own
end

local function waitForChildren(id)
  redis.call('HSET', jobKey(id), 'state', 'waiting-children')
  redis.call('ZADD', key('waiting-children'), redis.call('HGET', jobKey(id), 'score'), id)
  emit('waiting-children', id, nil)
end

-- Calls f(parentId, place) with the keys of the job's parent, if the parent is there and has the job in the given
-- state. The caller may have deleted the job since it read link: parentQueue, parentId and childPosition.
local function withParent(id, link, state, f)
  if not link[1] then
    return
  end
  local _, queue = splitPrefix()
  within(link[1], function()
    local entry = redis.call('HMGET', childrenKey(link[2]), 'q:' .. link[3], 'j:' .. link[3], 's:' .. link[3])
    if entry[1] == queue and entry[2] == id and entry[3] == state then
      f(link[2], link[3], queue)
    end
  end)
end

local function parentOf(id)
  return redis.call('HMGET', jobKey(id), 'parentQueue', 'parentId', 'childPosition')
end

local function retentionOf(id, option)
  local retention = cjson.decode(redis.call('HGET', jobKey(id), 'options'))[option]
  if retention == true then
    return 'remove', -1, -1
  elseif type(retention) == 'table' then
    return 'limit', tonumber(retention.count) or -1, tonumber(retention.age) or -1
  end
  return 'keep', -1, -1
end

local markFailed

-- Records how a child ended with its parent, and fails the parent or puts it in line if that decides it.
local function settleParent(id, link, state, value)
  withParent(id, link, 'pending', function(parentId, place, queue)
    local children = childrenKey(parentId)
    redis.call('HSET', children, 's:' .. place, state, 'v:' .. place, value)
    local pending = redis.call('HINCRBY', children, 'pending', -1)
    local isFailure = state == 'failed' and redis.call('HGET', children, 'p:' .. place) == 'fail'
    if isFailure then
      redis.call('HINCRBY', children, 'failed', 1)
    end
    local parent = redis.call('HMGET', jobKey(parentId), 'state', 'releaseDelay')
    if parent[1] ~= 'waiting-children' then
      return
    end
    if isFailure then
      redis.call('ZREM', key('waiting-children'), parentId)
      redis.call('HSET', jobKey(parentId), 'finishedAt', int(now))
      markFailed(parentId, 'child job ' .. id .. ' on ' .. queue .. ' failed: ' .. value,
        retentionOf(parentId, 'removeOnFail'))
    elseif pending == 0 then
      redis.call('ZREM', key('waiting-children'), parentId)
      -- Set without a delay as well: it is due from now, not from when it was dispatched.
      redis.call('HSET', jobKey(parentId), 'processAt', int(now + tonumber(parent[2])))
      enqueue(parentId, tonumber(parent[2]))
      wake()
    end
  end)
end

-- Takes a job out of the failed ones, as if it had never run.
local function reopen(id)
  redis.call('ZREM', key('failed'), id)
  redis.call('HSET', jobKey(id), 'attemptsMade', 0, 'stalledCount', 0)
  redis.call('HDEL', jobKey(id), 'finishedAt')
end

-- Makes the parent of a failed job that is retried wait for it again.
local function reopenWithParent(id)
  withParent(id, parentOf(id), 'failed', function(parentId, place)
    local children = childrenKey(parentId)
    redis.call('HSET', children, 's:' .. place, 'pending')
    redis.call('HDEL', children, 'v:' .. place)
    redis.call('HINCRBY', children, 'pending', 1)
    if redis.call('HGET', children, 'p:' .. place) == 'fail'
      and redis.call('HINCRBY', children, 'failed', -1) == 0
      and redis.call('HGET', jobKey(parentId), 'state') == 'failed' then
      reopen(parentId)
      waitForChildren(parentId)
      reopenWithParent(parentId)
    end
  end)
end

local function finish(id)
  redis.call('DEL', lockKey(id))
  redis.call('SREM', key('active'), id)
  redis.call('HINCRBY', jobKey(id), 'attemptsMade', 1)
  redis.call('HSET', jobKey(id), 'finishedAt', int(now))
end

-- Makes a job that is in no list a failed one.
markFailed = function(id, reason, mode, count, age)
  redis.call('HSET', jobKey(id), 'state', 'failed', 'failedReason', reason)
  redis.call('ZADD', key('failed'), finishScore(), id)
  emit('failed', id, reason)
  settleKey(id, false)
  local link = parentOf(id)
  applyRetention('failed', id, mode, count, age)
  settleParent(id, link, 'failed', reason)
end

local function failJob(id, reason, mode, count, age)
  finish(id)
  markFailed(id, reason, mode, count, age)
end
`;

/**
 * `addJobs(first, last)` adds the jobs in ARGV[first..last], ten values each: id, data, options, priority, delayMs,
 * traceContext (or empty), then the deduplication: key (or empty), mode, ttlMs, whether to extend (1 or 0). It returns
 * two values per job: the id of the job that stands for it, and 1 if that is no job of its own, or 0. It wakes idle
 * workers for a new or changed job: a delayed one too, because they may be blocked past its due time.
 */
const ADD_JOBS = `
-- Puts a dispatch in the place of a job that has not started. Its id, age and place in line stay.
local function replaceJob(id, data, options, priority, delay, trace)
  local place = redis.call('HMGET', jobKey(id), 'score', 'priority')
  local sequence = tonumber(place[1]) - tonumber(place[2]) * 4294967296
  local score = int(priority * 4294967296 + sequence)
  redis.call('HSET', jobKey(id), 'data', data, 'options', options, 'priority', int(priority), 'score', score)
  redis.call('HDEL', jobKey(id), 'trace', 'processAt')
  if trace ~= '' then
    redis.call('HSET', jobKey(id), 'trace', trace)
  end
  redis.call('ZREM', key('ready'), id)
  redis.call('ZREM', key('delayed'), id)
  if delay > 0 then
    local processAt = int(now + delay)
    redis.call('HSET', jobKey(id), 'state', 'delayed', 'processAt', processAt)
    redis.call('ZADD', key('delayed'), processAt, id)
  else
    toReady(id)
  end
end

-- What a dispatch comes to while holder has its key: the id that stands for it and whether that is a duplicate, or
-- nil when it may take the key over.
local function absorb(holder, id, data, options, priority, delay, trace, dedup, mode, ttl, isExtended)
  if mode == 'until-finished' or mode == 'throttle' then
    if isExtended and redis.call('HEXISTS', dedupKey(dedup), 'expiresAt') == 1 then
      takeKey(dedup, holder, 'throttle', ttl)
    end
    return holder, 1
  end
  local job = redis.call('HMGET', jobKey(holder), 'state', 'attemptsStarted', 'dedup')
  if job[3] ~= dedup then
    -- A throttle key outlives its job, whose id may belong to another job by now.
    return nil
  end
  if job[2] == '0' then
    replaceJob(holder, data, options, priority, delay, trace)
    wake()
    return holder, 1
  end
  -- A dispatch kept for later has not started either, so debounce replaces it like keep-last does.
  local nextId = redis.call('HGET', dedupKey(dedup), 'nextId')
  if (mode == 'debounce' and not nextId) or job[1] == 'completed' or job[1] == 'failed' then
    return nil
  end
  redis.call('HSET', dedupKey(dedup), 'mode', 'keep-last', 'nextId', nextId or id, 'nextData', data, 'nextOptions', options,
    'nextPriority', int(priority), 'nextDelay', int(delay), 'nextTrace', trace)
  redis.call('HDEL', dedupKey(dedup), 'expiresAt')
  redis.call('ZADD', key('dedups'), '+inf', dedup)
  return nextId or id, nextId and 1 or 0
end

local function addJobs(first, last)
  local results = {}
  local hasNew = false
  for i = first, last, 10 do
    local id, dedup, mode = ARGV[i], ARGV[i + 6], ARGV[i + 7]
    local priority, delay, ttl = tonumber(ARGV[i + 3]), tonumber(ARGV[i + 4]), tonumber(ARGV[i + 8])
    local standsFor, isDuplicate
    if redis.call('EXISTS', jobKey(id)) == 1 then
      standsFor, isDuplicate = id, 1
    elseif dedup ~= '' then
      local expired = redis.call('ZRANGEBYSCORE', key('dedups'), '-inf', int(now), 'LIMIT', 0, 100)
      for _, old in ipairs(expired) do
        freeKey(old)
      end
      local holder = holderOf(dedup)
      if holder then
        standsFor, isDuplicate = absorb(
          holder, id, ARGV[i + 1], ARGV[i + 2], priority, delay, ARGV[i + 5], dedup, mode, ttl, ARGV[i + 9] == '1')
        if isDuplicate == 1 then
          emit('deduplicated', standsFor, dedup)
        end
      end
    end
    if not standsFor then
      storeJob(id, ARGV[i + 1], ARGV[i + 2], priority, delay, ARGV[i + 5], dedup)
      if dedup ~= '' then
        takeKey(dedup, id, mode, ttl)
      end
      hasNew = true
      standsFor, isDuplicate = id, 0
    end
    table.insert(results, standsFor)
    table.insert(results, isDuplicate)
  end
  if hasNew then
    wake()
  end
  return results
end
`;

/** ARGV: prefix, then the jobs, as `addJobs` takes them. Returns what it returns. */
export const add = Redis.script((prefix: string, args: ReadonlyArray<string | number>) => [prefix, ...args], {
  numberOfKeys: 0,
  lua: `${PRELUDE}${ADD_JOBS}
return addJobs(2, #ARGV)
`,
}).withReturnType<ReadonlyArray<string | number>>();

/**
 * ARGV: prefix, then twelve values per job, parents before their children: queue, id, data, options, priority,
 * delayMs, traceContext (or empty), the number of children, then the parent's queue and id, the job's place among its
 * siblings and its failure policy, all empty for the root. Returns 0, or the number (from 1) of the first job whose id
 * exists, in which case nothing is added.
 */
export const addFlow = Redis.script((prefix: string, args: ReadonlyArray<string | number>) => [prefix, ...args], {
  numberOfKeys: 0,
  lua: `${PRELUDE}
for i = 2, #ARGV, 12 do
  local exists
  within(ARGV[i], function()
    exists = redis.call('EXISTS', jobKey(ARGV[i + 1])) == 1
  end)
  if exists then
    return (i - 2) / 12 + 1
  end
end
for i = 2, #ARGV, 12 do
  local queue, id, delay, childCount = ARGV[i], ARGV[i + 1], tonumber(ARGV[i + 5]), tonumber(ARGV[i + 7])
  local parentQueue, parentId, place = ARGV[i + 8], ARGV[i + 9], ARGV[i + 10]
  within(queue, function()
    createJob(id, ARGV[i + 2], ARGV[i + 3], tonumber(ARGV[i + 4]), ARGV[i + 6])
    if parentQueue ~= '' then
      redis.call('HSET', jobKey(id), 'parentQueue', parentQueue, 'parentId', parentId, 'childPosition', place)
    end
    if childCount > 0 then
      redis.call('HSET', childrenKey(id), 'count', childCount, 'pending', childCount, 'failed', 0)
      redis.call('HSET', jobKey(id), 'releaseDelay', int(delay))
      waitForChildren(id)
    else
      enqueue(id, delay)
      wake()
    end
  end)
  if parentQueue ~= '' then
    within(parentQueue, function()
      redis.call('HSET', childrenKey(parentId),
        'q:' .. place, queue, 'j:' .. place, id, 'p:' .. place, ARGV[i + 11], 's:' .. place, 'pending')
    end)
  end
end
return 0
`,
}).withReturnType<number>();

/** ARGV: prefix, id. Returns five values per child: queue, id, failure policy, state, and its result or reason. */
export const getChildren = Redis.script((prefix: string, id: string) => [prefix, id], {
  numberOfKeys: 0,
  lua: `${PRELUDE}
local result = {}
local children = childrenKey(ARGV[2])
for n = 0, tonumber(redis.call('HGET', children, 'count') or '0') - 1 do
  local entry = redis.call('HMGET', children, 'q:' .. n, 'j:' .. n, 'p:' .. n, 's:' .. n, 'v:' .. n)
  for part = 1, 5 do
    table.insert(result, entry[part] or '')
  end
end
return result
`,
}).withReturnType<ReadonlyArray<string>>();

/**
 * ARGV: prefix, group, the number of writes, then key, value, ifVersion (-1 for none) per write, then the jobs as
 * for `add`. Returns 1, or 0 when a write's ifVersion did not match, in which case nothing is written or added.
 */
export const putState = Redis.script(
  (prefix: string, group: string, writes: ReadonlyArray<string | number>, jobs: ReadonlyArray<string | number>) => [
    prefix,
    group,
    writes.length / 3,
    ...writes,
    ...jobs,
  ],
  {
    numberOfKeys: 0,
    lua: `${PRELUDE}${ADD_JOBS}
local stateKey = key('state:' .. ARGV[2])
local last = 3 + tonumber(ARGV[3]) * 3
for i = 4, last, 3 do
  local expected = tonumber(ARGV[i + 2])
  if expected >= 0 and tonumber(redis.call('HGET', stateKey, 'v:' .. ARGV[i]) or '0') ~= expected then
    return 0
  end
end
for i = 4, last, 3 do
  redis.call('HSET', stateKey, 'd:' .. ARGV[i], ARGV[i + 1])
  redis.call('HINCRBY', stateKey, 'v:' .. ARGV[i], 1)
end
if last > 3 and not redis.call('ZSCORE', key('groups'), ARGV[2]) then
  local newest = redis.call('ZREVRANGE', key('groups'), 0, 0, 'WITHSCORES')
  redis.call('ZADD', key('groups'), int(math.max(now * 1000, tonumber(newest[2] or '0') + 1)), ARGV[2])
end
addJobs(last + 1, #ARGV)
return 1
`,
  },
).withReturnType<number>();

/**
 * ARGV: prefix, token, lockMs, limiterMax (0 for none), limiterDurationMs, count.
 * Returns {'paused'}, {'empty', msUntilNextDelayed or -1}, {'limited', retryInMs} or {'claimed', jobHash, ...}: one
 * HGETALL reply per claimed job, at most `count` of them, in claim order.
 */
export const claim = Redis.script(
  (prefix: string, token: string, lockMs: number, limiterMax: number, limiterDurationMs: number, count: number) => [
    prefix,
    token,
    lockMs,
    limiterMax,
    limiterDurationMs,
    count,
  ],
  {
    numberOfKeys: 0,
    lua: `${PRELUDE}
if isPaused() then
  return { 'paused' }
end
local due = redis.call('ZRANGEBYSCORE', key('delayed'), '-inf', int(now), 'LIMIT', 0, 1000)
for _, id in ipairs(due) do
  redis.call('ZREM', key('delayed'), id)
  toReady(id)
end
local nextDue = redis.call('ZRANGE', key('delayed'), 0, 0, 'WITHSCORES')[2]
local ready = redis.call('ZCARD', key('ready'))
if ready == 0 then
  if not nextDue then
    return { 'empty', -1 }
  end
  redis.call('HSET', key('meta'), 'awaitedDue', nextDue)
  return { 'empty', int(math.max(0, tonumber(nextDue) - now)) }
end
local granted = math.min(tonumber(ARGV[6]), ready)
local limiterMax = tonumber(ARGV[4])
if limiterMax > 0 then
  local left = limiterMax - tonumber(redis.call('GET', key('limiter')) or '0')
  if left <= 0 then
    return { 'limited', int(math.max(1, redis.call('PTTL', key('limiter')))) }
  end
  granted = math.min(granted, left)
  if redis.call('INCRBY', key('limiter'), granted) == granted then
    redis.call('PEXPIRE', key('limiter'), ARGV[5])
  end
end
local ids = redis.call('ZRANGE', key('ready'), 0, granted - 1)
local result = { 'claimed' }
for _, id in ipairs(ids) do
  redis.call('ZREM', key('ready'), id)
  redis.call('SADD', key('active'), id)
  redis.call('SET', lockKey(id), ARGV[2], 'PX', ARGV[3])
  redis.call('HSET', jobKey(id), 'state', 'active', 'processedAt', int(now))
  redis.call('HINCRBY', jobKey(id), 'attemptsStarted', 1)
  local dedup = redis.call('HGET', jobKey(id), 'dedup')
  if dedup then
    local entry = redis.call('HMGET', dedupKey(dedup), 'job', 'mode')
    if entry[1] == id and entry[2] == 'debounce' then
      freeKey(dedup)
    end
  end
  emit('active', id, nil)
  table.insert(result, redis.call('HGETALL', jobKey(id)))
end
-- Work is left that no idle worker knows of: a ready job, or a delayed one that none was told to wait for.
if redis.call('ZCARD', key('ready')) > 0
  or (nextDue and nextDue ~= redis.call('HGET', key('meta'), 'awaitedDue')) then
  wake()
end
return result
`,
  },
).withReturnType<ReadonlyArray<string | number | ReadonlyArray<string | number>>>();

/** ARGV: prefix, id, token, result, retention mode, count, age. Returns 1, or 0 when the lock is not held. */
export const complete = Redis.script(
  (prefix: string, id: string, token: string, result: string, retention: RetentionArgs) => [
    prefix,
    id,
    token,
    result,
    ...retention,
  ],
  {
    numberOfKeys: 0,
    lua: `${PRELUDE}
local id = ARGV[2]
if not holds(id, ARGV[3]) then
  return 0
end
finish(id)
redis.call('HSET', jobKey(id), 'state', 'completed', 'result', ARGV[4])
redis.call('ZADD', key('completed'), finishScore(), id)
emit('completed', id, nil)
settleKey(id, false)
local link = parentOf(id)
applyRetention('completed', id, ARGV[5], tonumber(ARGV[6]), tonumber(ARGV[7]))
settleParent(id, link, 'completed', ARGV[4])
return 1
`,
  },
).withReturnType<number>();

/** ARGV: prefix, id, token, delayMs, reason ('' for none), isAttempt (1 or 0). Returns 1, or 0 when not held. */
export const retry = Redis.script(
  (prefix: string, id: string, token: string, delayMs: number, reason: string, isAttempt: boolean) => [
    prefix,
    id,
    token,
    delayMs,
    reason,
    isAttempt ? 1 : 0,
  ],
  {
    numberOfKeys: 0,
    lua: `${PRELUDE}
local id = ARGV[2]
if not holds(id, ARGV[3]) then
  return 0
end
redis.call('DEL', lockKey(id))
redis.call('SREM', key('active'), id)
if ARGV[6] == '1' then
  redis.call('HINCRBY', jobKey(id), 'attemptsMade', 1)
end
local reason = nil
if ARGV[5] ~= '' then
  reason = ARGV[5]
  redis.call('HSET', jobKey(id), 'failedReason', reason)
end
emit('retrying', id, reason)
local delay = tonumber(ARGV[4])
if delay > 0 then
  local processAt = int(now + delay)
  redis.call('HSET', jobKey(id), 'state', 'delayed', 'processAt', processAt)
  redis.call('ZADD', key('delayed'), processAt, id)
else
  toReady(id)
end
wake()
return 1
`,
  },
).withReturnType<number>();

/** ARGV: prefix, id, token, reason, retention mode, count, age. Returns 1, or 0 when the lock is not held. */
export const fail = Redis.script(
  (prefix: string, id: string, token: string, reason: string, retention: RetentionArgs) => [
    prefix,
    id,
    token,
    reason,
    ...retention,
  ],
  {
    numberOfKeys: 0,
    lua: `${PRELUDE}
local id = ARGV[2]
if not holds(id, ARGV[3]) then
  return 0
end
failJob(id, ARGV[4], ARGV[5], tonumber(ARGV[6]), tonumber(ARGV[7]))
return 1
`,
  },
).withReturnType<number>();

/** ARGV: prefix, lockMs, then id, token pairs. Returns the ids whose lock is not held. */
export const extendLocks = Redis.script(
  (prefix: string, lockMs: number, pairs: ReadonlyArray<string>) => [prefix, lockMs, ...pairs],
  {
    numberOfKeys: 0,
    lua: `${PRELUDE}
local lost = {}
for i = 3, #ARGV, 2 do
  local id = ARGV[i]
  if holds(id, ARGV[i + 1]) then
    redis.call('PEXPIRE', lockKey(id), ARGV[2])
  else
    table.insert(lost, id)
  end
end
return lost
`,
  },
).withReturnType<ReadonlyArray<string>>();

/** ARGV: prefix, id, token, progress. Returns 1, or 0 when the lock is not held. */
export const updateProgress = Redis.script(
  (prefix: string, id: string, token: string, progress: string) => [prefix, id, token, progress],
  {
    numberOfKeys: 0,
    lua: `${PRELUDE}
local id = ARGV[2]
if not holds(id, ARGV[3]) then
  return 0
end
redis.call('HSET', jobKey(id), 'progress', ARGV[4])
emit('progress', id, ARGV[4])
return 1
`,
  },
).withReturnType<number>();

/**
 * ARGV: prefix, maxStalledCount, intervalMs, failure reason. Returns {requeued ids, failed ids}. Skips the sweep
 * when another worker ran one within the interval.
 */
export const recoverStalled = Redis.script(
  (prefix: string, maxStalledCount: number, intervalMs: number, reason: string) => [
    prefix,
    maxStalledCount,
    intervalMs,
    reason,
  ],
  {
    numberOfKeys: 0,
    lua: `${PRELUDE}
if not redis.call('SET', key('stalled-check'), '1', 'NX', 'PX', ARGV[3]) then
  return { {}, {} }
end
local requeued = {}
local failed = {}
local maxStalledCount = tonumber(ARGV[2])
for _, id in ipairs(redis.call('SMEMBERS', key('active'))) do
  if redis.call('EXISTS', lockKey(id)) == 0 then
    redis.call('SREM', key('active'), id)
    local count = redis.call('HINCRBY', jobKey(id), 'stalledCount', 1)
    emit('stalled', id, nil)
    if count > maxStalledCount then
      -- finish() counts the stalled run as an attempt; the lock is already gone.
      redis.call('SADD', key('active'), id)
      failJob(id, ARGV[4], retentionOf(id, 'removeOnFail'))
      table.insert(failed, id)
    else
      toReady(id)
      table.insert(requeued, id)
    end
  end
end
if #requeued > 0 then
  wake()
end
return { requeued, failed }
`,
  },
).withReturnType<readonly [ReadonlyArray<string>, ReadonlyArray<string>]>();

/** ARGV: prefix, id. Returns the job hash as a flat array, empty when missing. */
export const getJob = Redis.script((prefix: string, id: string) => [prefix, id], {
  numberOfKeys: 0,
  lua: `${PRELUDE}
return redis.call('HGETALL', jobKey(ARGV[2]))
`,
}).withReturnType<ReadonlyArray<string | number>>();

/** ARGV: prefix, state, offset, limit. Returns one flat hash per job. */
export const getJobs = Redis.script(
  (prefix: string, state: string, offset: number, limit: number) => [prefix, state, offset, limit],
  {
    numberOfKeys: 0,
    lua: `${PRELUDE}
local state = ARGV[2]
local start = tonumber(ARGV[3])
local stop = start + tonumber(ARGV[4]) - 1

-- Sorts { id, time, ... } pairs by time, then by the job's waiting score, and returns ranks first..last (1-based).
local function slice(pairs, first, last)
  local rows = {}
  for i = 1, #pairs, 2 do
    table.insert(rows, {
      id = pairs[i],
      at = tonumber(pairs[i + 1]) or 0,
      score = tonumber(redis.call('HGET', jobKey(pairs[i]), 'score')) or 0,
    })
  end
  table.sort(rows, function(a, b)
    if a.at ~= b.at then
      return a.at < b.at
    end
    if a.score ~= b.score then
      return a.score < b.score
    end
    return a.id < b.id
  end)
  local ids = {}
  for i = math.max(first, 1), math.min(last, #rows) do
    table.insert(ids, rows[i].id)
  end
  return ids
end

local ids
if state == 'waiting' then
  ids = redis.call('ZRANGE', key('ready'), start, stop)
elseif state == 'waiting-children' then
  ids = redis.call('ZRANGE', key('waiting-children'), start, stop)
elseif state == 'delayed' then
  -- The zset orders equal due times by id. So the page is taken from every job due at the page's own due times,
  -- sorted the way the other backends sort them.
  local page = redis.call('ZRANGE', key('delayed'), start, stop, 'WITHSCORES')
  ids = {}
  if #page > 0 then
    local low = page[2]
    local high = page[#page]
    local before = redis.call('ZCOUNT', key('delayed'), '-inf', '(' .. low)
    local group = redis.call('ZRANGEBYSCORE', key('delayed'), low, high, 'WITHSCORES')
    ids = slice(group, start - before + 1, stop - before + 1)
  end
elseif state == 'completed' or state == 'failed' then
  ids = redis.call('ZREVRANGE', key(state), start, stop)
else
  local claimed = {}
  for _, id in ipairs(redis.call('SMEMBERS', key('active'))) do
    table.insert(claimed, id)
    table.insert(claimed, redis.call('HGET', jobKey(id), 'processedAt') or '0')
  end
  ids = slice(claimed, start + 1, stop + 1)
end
local jobs = {}
for _, id in ipairs(ids) do
  table.insert(jobs, redis.call('HGETALL', jobKey(id)))
end
return jobs
`,
  },
).withReturnType<ReadonlyArray<ReadonlyArray<string | number>>>();

/** ARGV: prefix. Returns waiting, delayed, active, completed, failed and waiting-children counts. */
export const getCounts = Redis.script((prefix: string) => [prefix], {
  numberOfKeys: 0,
  lua: `${PRELUDE}
return {
  redis.call('ZCARD', key('ready')),
  redis.call('ZCARD', key('delayed')),
  redis.call('SCARD', key('active')),
  redis.call('ZCARD', key('completed')),
  redis.call('ZCARD', key('failed')),
  redis.call('ZCARD', key('waiting-children')),
}
`,
}).withReturnType<ReadonlyArray<number>>();

/** ARGV: prefix, '1' to pause or '0' to resume. */
export const setPaused = Redis.script((prefix: string, isPaused: boolean) => [prefix, isPaused ? '1' : '0'], {
  numberOfKeys: 0,
  lua: `${PRELUDE}
redis.call('HSET', key('meta'), 'paused', ARGV[2])
if ARGV[2] == '1' then
  emit('paused', nil, nil)
else
  emit('resumed', nil, nil)
  if redis.call('ZCARD', key('ready')) > 0 or redis.call('ZCARD', key('delayed')) > 0 then
    wake()
  end
end
`,
});

/** ARGV: prefix, id. Returns 'removed', 'not-found' or 'active'. */
export const remove = Redis.script((prefix: string, id: string) => [prefix, id], {
  numberOfKeys: 0,
  lua: `${PRELUDE}
local id = ARGV[2]
local state = redis.call('HGET', jobKey(id), 'state')
if not state then
  return 'not-found'
end
if state == 'active' then
  return 'active'
end
redis.call('ZREM', key('ready'), id)
redis.call('ZREM', key('delayed'), id)
redis.call('ZREM', key('completed'), id)
redis.call('ZREM', key('failed'), id)
redis.call('ZREM', key('waiting-children'), id)
settleKey(id, true)
local link = parentOf(id)
deleteJob(id)
emit('removed', id, nil)
settleParent(id, link, 'failed', '${REMOVED_REASON}')
return 'removed'
`,
}).withReturnType<string>();

/** ARGV: prefix, deduplication key. Returns the id of the job that holds it, or nil. */
export const getDeduplicationJob = Redis.script((prefix: string, id: string) => [prefix, id], {
  numberOfKeys: 0,
  lua: `${PRELUDE}
return holderOf(ARGV[2])
`,
}).withReturnType<string | null>();

/** ARGV: prefix, deduplication key. Returns 1, or 0 when no job holds it. */
export const releaseDeduplication = Redis.script((prefix: string, id: string) => [prefix, id], {
  numberOfKeys: 0,
  lua: `${PRELUDE}
if not holderOf(ARGV[2]) then
  return 0
end
addNext(ARGV[2], true)
return 1
`,
}).withReturnType<number>();

/**
 * ARGV: prefix, id. Moves a failed job back to waiting. Returns 1, or 0 when the job is not failed, or failed because
 * of a child.
 */
export const retryJob = Redis.script((prefix: string, id: string) => [prefix, id], {
  numberOfKeys: 0,
  lua: `${PRELUDE}
local id = ARGV[2]
if redis.call('HGET', jobKey(id), 'state') ~= 'failed' then
  return 0
end
local children = redis.call('HMGET', childrenKey(id), 'pending', 'failed')
if children[2] and children[2] ~= '0' then
  return 0
end
reopen(id)
if children[1] and children[1] ~= '0' then
  waitForChildren(id)
else
  toReady(id)
  emit('added', id, nil)
  wake()
end
reopenWithParent(id)
return 1
`,
}).withReturnType<number>();

/**
 * ARGV: prefix, key, group prefix (or empty), the score to start below (or empty), limit, how many groups to look at.
 * Returns the score to go on below (or empty when no group is left), then four values per group: name, score, value
 * and version.
 */
export const listState = Redis.script(
  (prefix: string, stateKey: string, groupPrefix: string, after: string, limit: number, scan: number) => [
    prefix,
    stateKey,
    groupPrefix,
    after,
    limit,
    scan,
  ],
  {
    numberOfKeys: 0,
    lua: `${PRELUDE}
local max = '+inf'
if ARGV[4] ~= '' then
  max = '(' .. ARGV[4]
end
local limit, scan = tonumber(ARGV[5]), tonumber(ARGV[6])
local page = redis.call('ZREVRANGEBYSCORE', key('groups'), max, '-inf', 'WITHSCORES', 'LIMIT', 0, scan)
local result = { '' }
local found = 0
for i = 1, #page, 2 do
  local group = page[i]
  if string.sub(group, 1, #ARGV[3]) == ARGV[3] then
    local entry = redis.call('HMGET', key('state:' .. group), 'd:' .. ARGV[2], 'v:' .. ARGV[2])
    if entry[1] then
      found = found + 1
      table.insert(result, group)
      table.insert(result, int(tonumber(page[i + 1])))
      table.insert(result, entry[1])
      table.insert(result, entry[2])
    end
  end
  if found == limit or i + 1 == scan * 2 then
    result[1] = int(tonumber(page[i + 1]))
    break
  end
end
return result
`,
  },
).withReturnType<ReadonlyArray<string>>();

/**
 * ARGV: prefix, group. Returns every field of a state group and its value in turn. A script, because clients turn the
 * reply of a plain HGETALL into different things.
 */
export const getStateGroup = Redis.script((prefix: string, group: string) => [prefix, group], {
  numberOfKeys: 0,
  lua: `${PRELUDE}
return redis.call('HGETALL', key('state:' .. ARGV[2]))
`,
}).withReturnType<ReadonlyArray<string>>();

/** ARGV: prefix, group. Deletes a state group. */
export const removeState = Redis.script((prefix: string, group: string) => [prefix, group], {
  numberOfKeys: 0,
  lua: `${PRELUDE}
redis.call('UNLINK', key('state:' .. ARGV[2]))
redis.call('ZREM', key('groups'), ARGV[2])
`,
});

/**
 * ARGV: prefix, limit. Deletes up to `limit` jobs, state groups and deduplication keys, each of them whole. Returns 1 once none are left
 * and the queue's own keys are deleted too, or 0 when it has to be called again.
 */
export const obliterate = Redis.script((prefix: string, limit: number) => [prefix, limit], {
  numberOfKeys: 0,
  lua: `${PRELUDE}
local left = tonumber(ARGV[2])
local _, own = splitPrefix()
-- Drops the jobs in ids[1], ids[1 + step] and so on, which are in no list any more. All are deleted before any parent
-- is settled: that can reach back, through a parent on another queue, to a job of this one and put it in line.
local function drop(ids, step)
  local links = {}
  for i = 1, #ids, step do
    links[i] = parentOf(ids[i])
    deleteJob(ids[i])
    left = left - 1
  end
  for i = 1, #ids, step do
    -- A finished job has settled its parent, and a parent on this queue is deleted too.
    if links[i][1] ~= own then
      settleParent(ids[i], links[i], 'failed', '${REMOVED_REASON}')
    end
  end
end
drop(redis.call('SPOP', key('active'), left), 1)
local lists = { 'ready', 'delayed', 'waiting-children', 'completed', 'failed' }
for _, list in ipairs(lists) do
  if left > 0 then
    -- ZPOPMIN replies with each member followed by its score.
    drop(redis.call('ZPOPMIN', key(list), left), 2)
  end
end
for list, name in pairs({ groups = 'state:', dedups = 'dedup:' }) do
  if left > 0 then
    local popped = redis.call('ZPOPMIN', key(list), left)
    for i = 1, #popped, 2 do
      redis.call('UNLINK', key(name .. popped[i]))
      left = left - 1
    end
  end
end
if left <= 0 then
  return 0
end
-- Settling a parent on another queue can move a job of this one, further up the same flow, to a list already emptied.
for _, list in ipairs(lists) do
  if redis.call('EXISTS', key(list)) == 1 then
    return 0
  end
end
redis.call('UNLINK', key('meta'), key('marker'), key('limiter'), key('stalled-check'), key('events'))
return 1
`,
}).withReturnType<number>();

/** Retention as script arguments: mode ('keep', 'remove' or 'limit'), count, age; -1 when unset. */
export type RetentionArgs = readonly [mode: string, count: number, age: number];
