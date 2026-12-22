import { Redis } from 'effect/persistence';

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
 *   active     set     claimed jobs
 *   completed  zset    finished jobs, scored by finish time (ms)
 *   failed     zset    same, for failed jobs
 *   meta       hash    paused flag, sequence counter
 *   marker     list    at most one wake-up token for idle workers
 *   limiter    string  claims in the current rate-limit window
 *   stalled-check string  throttles the stalled sweep across workers
 *   events     stream  lifecycle events, capped
 *   state:<group> hash  a state group: `d:<key>` holds a value and `v:<key>` its version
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

local function deleteJob(id)
  redis.call('DEL', jobKey(id), lockKey(id))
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

local function finish(id)
  redis.call('DEL', lockKey(id))
  redis.call('SREM', key('active'), id)
  redis.call('HINCRBY', jobKey(id), 'attemptsMade', 1)
  redis.call('HSET', jobKey(id), 'finishedAt', int(now))
end

local function failJob(id, reason, mode, count, age)
  finish(id)
  redis.call('HSET', jobKey(id), 'state', 'failed', 'failedReason', reason)
  redis.call('ZADD', key('failed'), finishScore(), id)
  emit('failed', id, reason)
  applyRetention('failed', id, mode, count, age)
end
`;

/**
 * `addJobs(first, last)` adds the jobs in ARGV[first..last], six values each: id, data, options, priority, delayMs,
 * traceContext (or empty). It returns 1 per duplicate id and 0 otherwise, and wakes idle workers if it added any.
 */
const ADD_JOBS = `
local function addJobs(first, last)
  local results = {}
  -- Whether to wake idle workers: a new ready job, or a delayed one they need to schedule a wait for.
  local hasNew = false
  for i = first, last, 6 do
    local id = ARGV[i]
    if redis.call('EXISTS', jobKey(id)) == 1 then
      table.insert(results, 1)
    else
      local priority = tonumber(ARGV[i + 3])
      local delay = tonumber(ARGV[i + 4])
      local sequence = redis.call('HINCRBY', key('meta'), 'sequence', 1)
      local score = int(priority * 4294967296 + sequence)
      redis.call('HSET', jobKey(id),
        'id', id, 'data', ARGV[i + 1], 'options', ARGV[i + 2], 'priority', int(priority), 'score', score,
        'attemptsMade', 0, 'attemptsStarted', 0, 'stalledCount', 0, 'createdAt', int(now))
      if ARGV[i + 5] ~= '' then
        redis.call('HSET', jobKey(id), 'trace', ARGV[i + 5])
      end
      if delay > 0 then
        local processAt = int(now + delay)
        redis.call('HSET', jobKey(id), 'state', 'delayed', 'processAt', processAt)
        redis.call('ZADD', key('delayed'), processAt, id)
        emit('delayed', id, int(delay))
      else
        redis.call('HSET', jobKey(id), 'state', 'waiting')
        redis.call('ZADD', key('ready'), score, id)
        emit('added', id, nil)
      end
      -- Idle workers may be blocked past a delayed job's due time; waking them lets them recompute their wait.
      hasNew = true
      table.insert(results, 0)
    end
  end
  if hasNew then
    wake()
  end
  return results
end
`;

/** ARGV: prefix, then id, data, options, priority, delayMs, traceContext (or empty) per job. Returns 1 per duplicate id, 0 otherwise. */
export const add = Redis.script((prefix: string, args: ReadonlyArray<string | number>) => [prefix, ...args], {
  numberOfKeys: 0,
  lua: `${PRELUDE}${ADD_JOBS}
return addJobs(2, #ARGV)
`,
}).withReturnType<ReadonlyArray<number>>();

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
local ready = redis.call('ZCARD', key('ready'))
if ready == 0 then
  local delayed = redis.call('ZRANGE', key('delayed'), 0, 0, 'WITHSCORES')
  if #delayed == 0 then
    return { 'empty', -1 }
  end
  return { 'empty', int(math.max(0, tonumber(delayed[2]) - now)) }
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
  emit('active', id, nil)
  table.insert(result, redis.call('HGETALL', jobKey(id)))
end
if redis.call('ZCARD', key('ready')) > 0 then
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
applyRetention('completed', id, ARGV[5], tonumber(ARGV[6]), tonumber(ARGV[7]))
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
      local retention = cjson.decode(redis.call('HGET', jobKey(id), 'options')).removeOnFail
      local mode, retentionCount, retentionAge = 'keep', -1, -1
      if retention == true then
        mode = 'remove'
      elseif type(retention) == 'table' then
        mode = 'limit'
        retentionCount = tonumber(retention.count) or -1
        retentionAge = tonumber(retention.age) or -1
      end
      -- finish() counts the stalled run as an attempt; the lock is already gone.
      redis.call('SADD', key('active'), id)
      failJob(id, ARGV[4], mode, retentionCount, retentionAge)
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

/** ARGV: prefix. Returns waiting, delayed, active, completed, failed counts. */
export const getCounts = Redis.script((prefix: string) => [prefix], {
  numberOfKeys: 0,
  lua: `${PRELUDE}
return {
  redis.call('ZCARD', key('ready')),
  redis.call('ZCARD', key('delayed')),
  redis.call('SCARD', key('active')),
  redis.call('ZCARD', key('completed')),
  redis.call('ZCARD', key('failed')),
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
deleteJob(id)
emit('removed', id, nil)
return 'removed'
`,
}).withReturnType<string>();

/** ARGV: prefix, id. Moves a failed job back to waiting. Returns 1, or 0 when the job is not failed. */
export const retryJob = Redis.script((prefix: string, id: string) => [prefix, id], {
  numberOfKeys: 0,
  lua: `${PRELUDE}
local id = ARGV[2]
if redis.call('HGET', jobKey(id), 'state') ~= 'failed' then
  return 0
end
redis.call('ZREM', key('failed'), id)
redis.call('HSET', jobKey(id), 'attemptsMade', 0, 'stalledCount', 0)
redis.call('HDEL', jobKey(id), 'finishedAt')
toReady(id)
emit('added', id, nil)
wake()
return 1
`,
}).withReturnType<number>();

/** ARGV: prefix, group. Deletes a state group. */
export const removeState = Redis.script((prefix: string, group: string) => [prefix, group], {
  numberOfKeys: 0,
  lua: `${PRELUDE}
redis.call('UNLINK', key('state:' .. ARGV[2]))
redis.call('ZREM', key('groups'), ARGV[2])
`,
});

/**
 * ARGV: prefix, limit. Deletes up to `limit` jobs and state groups, each of them whole. Returns 1 once none are left
 * and the queue's own keys are deleted too, or 0 when it has to be called again.
 */
export const obliterate = Redis.script((prefix: string, limit: number) => [prefix, limit], {
  numberOfKeys: 0,
  lua: `${PRELUDE}
local left = tonumber(ARGV[2])
for _, id in ipairs(redis.call('SPOP', key('active'), left)) do
  deleteJob(id)
  left = left - 1
end
for _, list in ipairs({ 'ready', 'delayed', 'completed', 'failed' }) do
  if left > 0 then
    -- ZPOPMIN replies with each member followed by its score.
    local popped = redis.call('ZPOPMIN', key(list), left)
    for i = 1, #popped, 2 do
      deleteJob(popped[i])
      left = left - 1
    end
  end
end
if left > 0 then
  local popped = redis.call('ZPOPMIN', key('groups'), left)
  for i = 1, #popped, 2 do
    redis.call('UNLINK', key('state:' .. popped[i]))
    left = left - 1
  end
end
if left <= 0 then
  return 0
end
redis.call('UNLINK', key('meta'), key('marker'), key('limiter'), key('stalled-check'), key('events'))
return 1
`,
}).withReturnType<number>();

/** Retention as script arguments: mode ('keep', 'remove' or 'limit'), count, age; -1 when unset. */
export type RetentionArgs = readonly [mode: string, count: number, age: number];
