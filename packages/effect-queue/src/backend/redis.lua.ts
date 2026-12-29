import { Redis } from 'effect/persistence';
import { MAX_ATTEMPTS_KEPT } from '../job/job-history.type.ts';
import { REMOVED_REASON } from './backend.util.ts';
import type { StateCheck } from './queue-backend.service.ts';
import { COUNT_INTO, DROP_COUNTS } from './redis/counts.lua.ts';
import { LANES } from './redis/lanes.lua.ts';
import { LIMITS } from './redis/limits.lua.ts';
import { addPlainFirst, settlePlainFirst } from './redis/plain.lua.ts';
import { MAILBOX_TTL_MS } from './results-hub.util.ts';

/** What a job's `meta` field starts with: priority, sequence, creation time, and the options up to removeOnFail. */
const BEFORE_REMOVE_ON_FAIL = '[^;]*;'.repeat(8);

/**
 * Lua scripts for the Redis backend. Each script is one atomic state transition.
 *
 * Every script takes the queue's key prefix as KEYS[1] and as ARGV[1], and builds its keys from it. It is declared so that a
 * cluster knows the slot, which all keys of the queue are in. There must never be a key of that name: a server that has given
 * away a part of the slot refuses a script whose key is missing, and would run one whose key is still there with half of the
 * queue. Only flows reach other queues, and `checkTogether` makes sure that those are in the same slot.
 *
 * Numbers written back to Redis go through `int`, because Lua formats large numbers with an exponent (`%.14g`),
 * which loses the low digits of scores and timestamps.
 *
 * Keys under the prefix:
 *   job:<id>   hash    the job record. Every field costs about 60 bytes, so a new job has only two: `data`, and `meta`
 *                      with what seldom changes: priority, sequence and creation time, then the options as
 *                      `packJobOptions` writes them, all separated by semicolons. The sequence of a last-in, first-out
 *                      job is below zero. The rest is added when there is
 *                      something to say: no `state` means waiting, and no `made`, `started` (attempts) or `stalls`
 *                      means none. `cancel` is there once a running job is to be cancelled, and holds the reason.
 *                      The options can end in `tags`: the job's metadata and name as `packTags` writes them.
 *                      `error` is the failure of a failed job as JSON, if it is typed. `awaited` names the mailboxes
 *                      of the processes that wait for it: `<mailbox>:<nonce>:<when registered>`, separated by commas.
 *                      `logsDropped` counts the lines that its log no longer has.
 *   attempts:<id> list the runs of a job that were recorded, as `history.util.ts` describes
 *   logs:<id>  list    a job's log: `<time>;<number of the run>;<line>`
 *                      `waits` has a line, its first place, number of children and key, for each time its handler waited for children.
 *   lock:<id>  string  the lock token, with a PX expiry
 *   ready      zset    waiting jobs without a lane, for the others see `LANES`. Scored priority * 2^32 + sequence. So those of a priority are between
 *                      priority * 2^32 plus the lowest and the highest sequence given out, `lifo` and `sequence` in meta
 *   delayed    zset    delayed jobs, scored by due time (ms)
 *   waiting-children zset  jobs that wait for their children, scored like ready
 *   active     set     claimed jobs
 *   completed  zset    finished jobs, scored by finish time (ms)
 *   failed     zset    same, for failed jobs
 *   cancelled  zset    same, for cancelled jobs
 *   cancels    set     active jobs that are to be cancelled
 *   index:<field>:<value> zset  the jobs with that value in a field that is indexed, scored by creation time (ms). A member
 *                      is the job's sequence plus 2^32 in ten digits, then its id. An empty field holds the job's name
 *   meta       hash    paused flag, sequence counter, `lifo`, which counts down for last-in, first-out jobs, score of the
 *                      last job to finish, the due time that the last worker with nothing to claim was told to wait for,
 *                      `hasCancels` while `cancels` has any, `hasIndex` once a job was indexed, `hasHistory` once one had
 *                      an `attempts` or `logs` key, the queue's own limits as in `LIMITS`, `scheduleDue`, when the first
 *                      schedule is due, `version` of the worker that started last, and the last revision of a schedule
 *   counts     hash    if jobs that end are counted, by `keepCounts` in meta (ms): `since` when, `completeFrom`, and the
 *                      totals `c` (completed), `f` (failed) and `x` (cancelled)
 *   counts:<hour> hash the counts of an hour since the epoch: `<minute><c, f or x>`. It expires
 *   workers    hash    the workers that are alive: `<started>;<last seen>;<report as JSON>` (ms) by id
 *   worker-expiry zset their ids, scored by when they count as dead (ms)
 *   marker     list    at most one wake-up token for idle workers
 *   limiter    string  claims in the current window of the workers' `limiter`
 *   stalled-check string  throttles the stalled sweep across workers
 *   events     stream  lifecycle events, capped
 *   children:<id> hash the children of a job. For the one at place <n>: q:<n> its queue, j:<n> its id, p:<n> its
 *                      failure policy, s:<n> its state, v:<n> its result or failure reason, and e:<n> its error, if it
 *                      is typed. Then `count`, the places given out, `pending`, `failed`, the number of failures that
 *                      fail the parent, and `failures`, that of all. `holes` counts the places whose child was forgotten,
 *                      `from` is the first place of what the job waited for last, if its handler added it, `failedBy` a
 *                      place that failed while the parent did not wait, and `spawn` is as in `flow.lua.ts`
 *   spawns     set     big flows whose jobs are still put in place, see `flow.lua.ts`
 *   state:<group> hash  a state group: `d:<key>` holds a value and `v:<key>` its version
 *   dedup:<id> hash    a deduplication key: `job`, `mode`, `expiresAt` (throttle), and for keep-last the kept dispatch
 *                      in `nextId`, `nextData`, `nextOptions`, `nextPriority`, `nextDelay`, `nextTrace` and
 *                      `nextAwaited`
 *   kept       hash    the deduplication key of every kept dispatch, by the id its job will have
 *   mailbox:<id> stream  how the jobs ended that a process waits for, until it has collected them
 *   dedups     zset    the deduplication keys in use, scored by when they expire (+inf for those that do not)
 *   schedules  zset    the ids of the schedules, all scored 0, so sorted by id
 *   schedule:<id> hash a schedule: revision, timing, data, options, priority (a priorityCode), createdAt, runs, and if there is one:
 *                      jobName, tags, group, dueAt, lastDueAt, paused, dedupId, dedupMode, dedupTtl and dedupExtend
 *   due-schedules zset the schedules that have a due time, scored by it
 *   schedule-groups hash the declared groups of schedules, with the version that wrote them last, or nothing
 *   schedule-group:<name> zset the ids of a group's schedules, like schedules
 *   groups     zset    the state groups, scored by when they were first written (microseconds, each unique)
 *
 * Keys of the store, with the root of the prefix only:
 *   queues     set     the names of the queues that have had anything stored
 *   queues-complete string  there once the queues from before that set are in it
 */
export const PRELUDE = `
local prefix = ARGV[1]
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)

local function int(n) return string.format('%.0f', n) end
-- A score as the text that it has in Redis. Dragonfly gives scripts a number, which Lua would shorten.
local function textOf(score) return type(score) == 'number' and int(score) or score end
local function key(name) return prefix .. name end
-- The root of what belongs to no queue. A queue with a hash tag of its own has it before its name: root:{tag}{queue}:
local function rootPrefix() return (string.gsub(string.match(prefix, '^(.*){'), '{[^{}]*}$', '')) end
-- One for all queues.
local function mailboxChannel(mailbox) return rootPrefix() .. 'mailbox:' .. mailbox end
local function jobKey(id) return prefix .. 'job:' .. id end
local function lockKey(id) return prefix .. 'lock:' .. id end

local function emit(eventType, id, detail)
  if not id then
    redis.call('XADD', key('events'), 'MAXLEN', '~', '10000', '*', 'type', eventType)
  elseif detail then
    redis.call('XADD', key('events'), 'MAXLEN', '~', '10000', '*', 'type', eventType, 'job', id, 'detail', detail)
  else
    redis.call('XADD', key('events'), 'MAXLEN', '~', '10000', '*', 'type', eventType, 'job', id)
  end
end

-- How many more jobs may be active, by the concurrency that limits (a field of meta) starts with, or nil if it has none.
local function roomIn(limits)
  local concurrency = tonumber(string.match(limits, '^%d*'))
  return concurrency and concurrency - redis.call('SCARD', key('active'))
end

-- Leaves one wake-up token for idle workers, unless one is already there, or a worker could do nothing. When there is room
-- again, wakeFreed leaves one.
local function wake()
  local meta = redis.call('HMGET', key('meta'), 'paused', 'limits')
  if meta[1] == '1' or (meta[2] and (roomIn(meta[2]) or 1) <= 0) then
    return
  end
  if redis.call('LLEN', key('marker')) == 0 then
    redis.call('RPUSH', key('marker'), '1')
  end
end

-- Calls a command that takes any number of arguments, for as many as there are. Lua cannot unpack more than about 8,000.
local function callMany(command, name, args)
  for first = 1, #args, 5000 do
    redis.call(command, name, unpack(args, first, math.min(first + 4999, #args)))
  end
end

-- A job's place in line: by priority, then in the order jobs were added.
local function scoreIn(meta)
  local priority, sequence = string.match(meta, '^(%d+);(%-?%d+);')
  return int(tonumber(priority) * 4294967296 + tonumber(sequence))
end

local function scoreOf(id)
  return scoreIn(redis.call('HGET', jobKey(id), 'meta'))
end

${LANES}
-- Puts a job in line. meta is its field of that name, if the caller has read it.
local function toReady(id, meta)
  redis.call('HDEL', jobKey(id), 'state')
  meta = meta or redis.call('HGET', jobKey(id), 'meta')
  local lane = laneIn(meta)
  if lane then
    lanes().enter(id, scoreIn(meta), lane)
  else
    redis.call('ZADD', key('ready'), scoreIn(meta), id)
  end
end

-- Takes a job that is not active out of the list of its state.
local function leaveList(id, state, meta)
  local lane = state == 'waiting' and laneIn(meta)
  if lane then
    lanes().leave(id, lane)
  else
    redis.call('ZREM', key(state == 'waiting' and 'ready' or state), id)
  end
end

-- Whatever ends the run of a job calls this. meta is that of the job, or nil if the queue has no lanes. Returns whether a
-- worker has to be woken, because the lane of the job was at its limit, unless the script claims next.
local function leaveActive(id, meta)
  redis.call('SREM', key('active'), id)
  local lane = meta and laneIn(meta)
  return lane and lanes().leaveActive(lane)
end

-- Lets a script go on when Redis has no memory left, by its maxmemory. Redis then refuses a script whose first write could take
-- more, and none that began with one that cannot. So this comes first in what has to go on for jobs to leave the store, and
-- does nothing: there is no key of that name.
local function insist()
  redis.call('DEL', prefix)
end

local function holds(id, token)
  return redis.call('GET', lockKey(id)) == token
end

-- Tells whoever waits for a job how it ended, given the job's field for that. An empty value is none.
local function answer(id, awaited, state, value, err)
  if not awaited then
    return
  end
  redis.call('HDEL', jobKey(id), 'awaited')
  for mailbox, nonce in string.gmatch(awaited, '([^:,]+):(%d+):') do
    local box = key('mailbox:' .. mailbox)
    redis.call('XADD', box, '*', 'id', id, 'nonce', nonce, 'state', state, 'value', value or '', 'error', err or '')
    redis.call('PEXPIRE', box, ${MAILBOX_TTL_MS})
    redis.call('PUBLISH', mailboxChannel(mailbox), '1')
  end
end

local function childrenKey(id) return prefix .. 'children:' .. id end

-- One of the options that only some jobs have, as packJobOptions writes them, or nil.
local function optionIn(meta, name)
  return string.match(meta, ';' .. name .. '=([^;]*)')
end

-- By queue: whether it has jobs in an index, so that a queue without any pays one read per script at most.
local hasIndex = {}
local function isIndexed()
  if hasIndex[prefix] == nil then
    hasIndex[prefix] = redis.call('HGET', key('meta'), 'hasIndex') == '1'
  end
  return hasIndex[prefix]
end

-- A job in an index. Jobs created in one millisecond are in the order of their members, so the sequence, which can be
-- below zero, is written as ten digits.
local function indexMember(id, meta)
  local sequence, createdAt = string.match(meta, '^%d+;(%-?%d+);(%d+);')
  return string.format('%010.0f', tonumber(sequence) + 4294967296) .. id, createdAt
end

-- Calls f with the name of each index a job is in, by what its meta says.
local function eachIndex(meta, f)
  if not string.find(meta, ';tags=', 1, true) then
    return
  end
  for tag in string.gmatch(optionIn(meta, 'tags'), '[^,]+') do
    if string.sub(tag, 1, 1) == '+' then
      f(key('index:' .. string.sub(tag, 2)))
    end
  end
end

local function indexJob(id, meta)
  eachIndex(meta, function(index)
    if not isIndexed() then
      redis.call('HSET', key('meta'), 'hasIndex', '1')
      hasIndex[prefix] = true
    end
    local member, createdAt = indexMember(id, meta)
    redis.call('ZADD', index, createdAt, member)
  end)
end

local function unindexJob(id, meta)
  eachIndex(meta, function(index)
    redis.call('ZREM', index, (indexMember(id, meta)))
  end)
end

-- Whatever deletes a job calls this first.
local function forgetJob(id)
  local meta = isIndexed() and redis.call('HGET', jobKey(id), 'meta')
  if meta then
    unindexJob(id, meta)
  end
end

local function attemptsKey(id) return prefix .. 'attempts:' .. id end
local function logsKey(id) return prefix .. 'logs:' .. id end

-- Whether a queue has jobs with a history, by its prefix, once that is known. Deleting a job names the keys of its history
-- only then, so that queues without any do not pay for it.
local histories = {}
local function hasHistory()
  if histories[prefix] == nil then
    histories[prefix] = redis.call('HGET', key('meta'), 'hasHistory') == '1'
  end
  return histories[prefix]
end

local function noteHistory()
  if not hasHistory() then
    redis.call('HSET', key('meta'), 'hasHistory', '1')
    histories[prefix] = true
  end
end

local function deleteJob(id)
  forgetJob(id)
  if hasHistory() then
    redis.call('UNLINK', jobKey(id), lockKey(id), childrenKey(id), attemptsKey(id), logsKey(id))
  else
    redis.call('UNLINK', jobKey(id), lockKey(id), childrenKey(id))
  end
end

-- While a batch of jobs is settled: the finish score of each queue, and what to trim of each list, both dealt with once
-- at its end. lastScore is the last one stored for this queue, if the script has read it.
local finishScores, trims, lastScore

local function dropOldest(listKey, ids)
  local keys = {}
  for i, id in ipairs(ids) do
    forgetJob(id)
    keys[i * 2 - 1] = jobKey(id)
    keys[i * 2] = childrenKey(id)
  end
  if #ids > 0 and hasHistory() then
    for _, id in ipairs(ids) do
      keys[#keys + 1] = attemptsKey(id)
      keys[#keys + 1] = logsKey(id)
    end
  end
  if #ids > 0 then
    callMany('ZREM', listKey, ids)
    redis.call('UNLINK', unpack(keys))
  end
end

-- count and age are -1 when unset.
local function trim(list, count, age)
  local listKey = key(list)
  if age >= 0 then
    dropOldest(listKey, redis.call('ZRANGEBYSCORE', listKey, '-inf', '(' .. int((now - age) * 1000), 'LIMIT', 0, 1000))
  end
  if count >= 0 then
    local excess = redis.call('ZCARD', listKey) - count
    if excess > 0 then
      dropOldest(listKey, redis.call('ZRANGE', listKey, 0, math.min(excess, 1000) - 1))
    end
  end
end

-- Trims a list later, to what is left of it when it is trimmed now and then gets the jobs that finish after. So a count
-- grows by one with each of those.
local function trimLater(list, count, age)
  local later = trims[prefix .. list]
  if not later then
    later = { prefix = prefix, list = list, count = -1, age = -1 }
    trims[prefix .. list] = later
  end
  if later.count >= 0 then
    later.count = later.count + 1
  end
  if count >= 0 and (later.count < 0 or count < later.count) then
    later.count = count
  end
  if age >= 0 and (later.age < 0 or age < later.age) then
    later.age = age
  end
end

local function trimAll()
  local own = prefix
  for _, later in pairs(trims) do
    prefix = later.prefix
    trim(later.list, later.count, later.age)
  end
  prefix = own
  trims = {}
end

-- For a job that was just put in a list of finished ones. mode is 'keep', 'remove' or 'limit'; count and age are -1 when
-- unset.
local function applyRetention(list, id, mode, count, age)
  if mode == 'remove' then
    redis.call('ZREM', key(list), id)
    deleteJob(id)
  elseif trims then
    trimLater(list, count, age)
  elseif mode == 'limit' then
    trim(list, count, age)
  end
end

-- By queue: how long it keeps counts per minute, or false if it has none. finishScore reads it along, so that a queue that
-- counts nothing pays no command for it. While a batch is settled, counted has what to add at its end.
local keepCounts, counted = {}, nil

${COUNT_INTO}
local function addCounts(outcomes)
  countInto(prefix, now, keepCounts[prefix], outcomes)
end

-- For a job that just ended as 'c' (completed), 'f' (failed) or 'x' (cancelled), once keepCounts is known.
local function countEnd(outcome)
  if not keepCounts[prefix] then
    return
  end
  if counted then
    counted[prefix] = counted[prefix] or {}
    counted[prefix][outcome] = (counted[prefix][outcome] or 0) + 1
  else
    addCounts({ [outcome] = 1 })
  end
end

-- Finished jobs are scored by finish time in microsecond-sized slots, and each score is at least one above the last,
-- so jobs finishing in the same millisecond keep their finish order (equal scores would sort by id). 1.8e15 is still
-- exact in a double.
local function finishScore()
  local last = finishScores and finishScores[prefix] or prefix == ARGV[1] and lastScore
  if not last then
    local meta = redis.call('HMGET', key('meta'), 'finishScore', 'keepCounts')
    last, keepCounts[prefix] = tonumber(meta[1] or '0'), meta[2]
  end
  local score = math.max(now * 1000, last + 1)
  if finishScores then
    finishScores[prefix] = score
  else
    redis.call('HSET', key('meta'), 'finishScore', int(score))
  end
  return int(score)
end

-- The delay from now on that a dueCode stands for: a delay, or below zero the point in time when the job is due.
local function delayFrom(due)
  if due < 0 then
    return math.max(0, -due - now)
  end
  return due
end

-- Puts a job that is new, or done waiting for its children, in line. The caller wakes the workers.
local function enqueue(id, due)
  local delay = delayFrom(due)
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

-- What comes before the name of this queue in its keys, and its name. Neither a queue name nor what follows it has a brace.
local function splitPrefix()
  return string.match(prefix, '^(.*){([^{}]*)}:$')
end

-- Adds the queue to the list of those in the store. Whatever can be the first thing to be stored of a queue calls this.
-- The list is in one slot, so on a cluster this fails for most queues, and registerQueues does it.
local function register()
  local _, name = splitPrefix()
  redis.pcall('SADD', rootPrefix() .. 'queues', name)
end

-- Stores a new job in no list yet, and returns its place in line. The caller has checked that the id is free. A
-- priority below zero is that of a last-in, first-out job, as priorityCode writes it.
local function createJob(id, data, options, priority, trace, dedup)
  local sequence
  if priority < 0 then
    priority = -1 - priority
    sequence = redis.call('HINCRBY', key('meta'), 'lifo', -1)
  else
    sequence = redis.call('HINCRBY', key('meta'), 'sequence', 1)
  end
  if sequence == 1 or sequence == -1 then
    register()
  end
  local meta = int(priority) .. ';' .. int(sequence) .. ';' .. int(now) .. ';' .. options
  local fields = { 'data', data, 'meta', meta }
  if trace ~= '' then
    fields[5], fields[6] = 'trace', trace
  end
  if dedup ~= '' then
    fields[#fields + 1] = 'dedup'
    fields[#fields + 1] = dedup
  end
  redis.call('HSET', jobKey(id), unpack(fields))
  if string.find(options, ';tags=', 1, true) then
    indexJob(id, meta)
  end
  return int(priority * 4294967296 + sequence)
end

-- Stores a new job and puts it in line. The caller has checked that the id is free, and wakes the workers.
local function storeJob(id, data, options, priority, due, trace, dedup)
  local score = createJob(id, data, options, priority, trace, dedup)
  if due ~= 0 then
    enqueue(id, due)
  else
    local lane = laneIn(options)
    if lane then
      lanes().enter(id, score, lane)
    else
      redis.call('ZADD', key('ready'), score, id)
    end
    emit('added', id, nil)
  end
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

-- Passes the waits for a dispatch that was set aside on to the job with its id. Without one they learn that it is gone.
local function passWaits(id, awaited)
  local job = redis.call('HMGET', jobKey(id), 'meta', 'awaited', 'finishedAt', 'state', 'result', 'failedReason', 'error')
  if not job[1] then
    answer(id, awaited, 'removed')
  elseif job[3] then
    answer(id, awaited, job[4], job[5] or job[6], job[7])
  else
    redis.call('HSET', jobKey(id), 'awaited', job[2] and job[2] .. ',' .. awaited or awaited)
  end
end

-- Adds the dispatch that keep-last set aside, if there is one. It takes over the key, unless isFreed.
local function addNext(dedup, isFreed)
  local next = redis.call('HMGET', dedupKey(dedup),
    'nextId', 'nextData', 'nextOptions', 'nextPriority', 'nextDelay', 'nextTrace', 'nextAwaited')
  freeKey(dedup)
  if not next[1] then
    return
  end
  redis.call('HDEL', key('kept'), next[1])
  if trims then
    -- A job with its id may be one that is only still there because it is trimmed later.
    trimAll()
  end
  if redis.call('EXISTS', jobKey(next[1])) == 0 then
    storeJob(next[1], next[2], next[3], tonumber(next[4]), tonumber(next[5]), next[6], dedup)
    if not isFreed then
      takeKey(dedup, next[1], 'keep-last', 0)
    end
    wake()
  end
  if next[7] then
    passWaits(next[1], next[7])
  end
end

-- Frees the key of a job that finished or was removed. A throttle key outlives a job that finished.
local function settleKey(id, dedup, isRemoved)
  if not dedup then
    return
  end
  local entry = redis.call('HMGET', dedupKey(dedup), 'job', 'mode')
  if entry[1] == id and (isRemoved or entry[2] ~= 'throttle') then
    addNext(dedup, false)
  end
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
  redis.call('ZADD', key('waiting-children'), scoreOf(id), id)
  emit('waiting-children', id, nil)
end

-- Calls f(parentId, place, queue, state) with the keys of the job's parent, if the parent is there and has recorded the
-- job as pending, or as ended, or as either if isPending is nil. The caller may have deleted the job since it read link: parentQueue, parentId and childPosition.
local function withParent(id, link, isPending, f)
  if not link[1] then
    return
  end
  local _, queue = splitPrefix()
  within(link[1], function()
    local entry = redis.call('HMGET', childrenKey(link[2]), 'q:' .. link[3], 'j:' .. link[3], 's:' .. link[3])
    if entry[1] == queue and entry[2] == id and (isPending == nil or (entry[3] == 'pending') == isPending) then
      f(link[2], link[3], queue, entry[3])
    end
  end)
end

local function parentOf(id)
  return redis.call('HMGET', jobKey(id), 'parentQueue', 'parentId', 'childPosition')
end

-- What to do with a job that ends as 'failed' or 'cancelled', by its own options.
local function retentionOf(id, state)
  local meta = redis.call('HGET', jobKey(id), 'meta')
  local retention = state == 'cancelled' and optionIn(meta, 'cancel')
    or string.match(meta, '^${BEFORE_REMOVE_ON_FAIL}([^;]*)')
  if retention == '1' then
    return 'remove', -1, -1
  end
  local count, age = string.match(retention or '', '^(%d*)/(%d*)$')
  if not count then
    return 'keep', -1, -1
  end
  return 'limit', tonumber(count) or -1, tonumber(age) or -1
end

-- Puts a job that is in no list in line, now that it has no child to wait for.
local function stopWaiting(id, due)
  -- Set without a delay as well: it is due from now, not from when it was dispatched.
  redis.call('HSET', jobKey(id), 'processAt', int(now + delayFrom(due)))
  enqueue(id, due)
  wake()
end

-- Counts failures of children, whatever they mean, unless an older version stored the job, which did not.
local function countFailures(children, by)
  if redis.call('HEXISTS', children, 'failures') == 1 then
    redis.call('HINCRBY', children, 'failures', by)
  end
end

-- Puts a job that waits for its children in line if none of them is pending.
local function stopIfDone(id)
  local job = redis.call('HMGET', jobKey(id), 'state', 'releaseDelay')
  if job[1] == 'waiting-children' and redis.call('HGET', childrenKey(id), 'pending') == '0' then
    redis.call('ZREM', key('waiting-children'), id)
    stopWaiting(id, tonumber(job[2]))
  end
end

-- Drops what a job has recorded of a child, which leaves its place empty. The caller calls stopIfDone.
local function dropRecord(id, place)
  local children = childrenKey(id)
  local record = redis.call('HMGET', children, 's:' .. place, 'p:' .. place)
  redis.call('HDEL', children, 'q:' .. place, 'j:' .. place, 'p:' .. place, 's:' .. place, 'v:' .. place, 'e:' .. place)
  redis.call('HINCRBY', children, 'holes', 1)
  if record[1] == 'pending' then
    redis.call('HINCRBY', children, 'pending', -1)
  elseif record[1] == 'failed' then
    countFailures(children, -1)
    if record[2] == 'fail' then
      redis.call('HINCRBY', children, 'failed', -1)
    end
  end
end

-- Makes a job that is still there one without a parent, unless its id is in use again.
local function dropLink(id, link)
  local current = parentOf(id)
  if current[1] == link[1] and current[2] == link[2] and current[3] == link[3] then
    redis.call('HDEL', jobKey(id), 'parentQueue', 'parentId', 'childPosition')
  end
end

local endJob

local function failByChild(id, childId, queue, reason)
  local child = childId .. ' on ' .. queue
  local store = string.match(queue, '^~to/(.*)$')
  if store then
    -- A stand-in has its child in its id.
    local childQueue, realId = string.match(childId, '^[^{]*{([^}]*)}(.*)$')
    child = realId and realId .. ' on ' .. childQueue .. ' in the store ' .. store or child
  end
  endJob('failed', id, 'child job ' .. child .. ' failed: ' .. reason, retentionOf(id, 'failed'))
end

-- Records how a child ended with its parent, and fails the parent or puts it in line if that decides it.
local function settleParent(id, link, state, value, err)
  local isForgotten = false
  withParent(id, link, true, function(parentId, place, queue)
    local children = childrenKey(parentId)
    local policy = state == 'failed' and redis.call('HGET', children, 'p:' .. place)
    if policy == 'remove' then
      isForgotten = true
      dropRecord(parentId, place)
      stopIfDone(parentId)
      return
    end
    redis.call('HSET', children, 's:' .. place, state, 'v:' .. place, value)
    if err then
      redis.call('HSET', children, 'e:' .. place, err)
    end
    local pending = redis.call('HINCRBY', children, 'pending', -1)
    if policy then
      countFailures(children, 1)
    end
    if policy == 'fail' then
      redis.call('HINCRBY', children, 'failed', 1)
    end
    local parent = redis.call('HMGET', jobKey(parentId), 'state', 'releaseDelay')
    if parent[1] ~= 'waiting-children' then
      if policy == 'fail' then
        redis.call('HSET', children, 'failedBy', place)
      end
      return
    end
    if policy == 'fail' then
      redis.call('ZREM', key('waiting-children'), parentId)
      failByChild(parentId, id, queue, value)
    elseif pending == 0 or policy == 'continue' then
      redis.call('ZREM', key('waiting-children'), parentId)
      stopWaiting(parentId, tonumber(parent[2]))
    end
  end)
  if isForgotten then
    dropLink(id, link)
  end
end

-- Ends a job that is in no list as 'failed' or 'cancelled'. Only a cancelled one can have no reason, and only a failed one
-- an error.
endJob = function(state, id, reason, mode, count, age, err)
  local link = parentOf(id)
  local job = redis.call('HMGET', jobKey(id), 'dedup', 'awaited')
  if reason then
    redis.call('HSET', jobKey(id), 'state', state, 'failedReason', reason, 'finishedAt', int(now))
  else
    redis.call('HSET', jobKey(id), 'state', state, 'finishedAt', int(now))
    redis.call('HDEL', jobKey(id), 'failedReason')
  end
  if err then
    redis.call('HSET', jobKey(id), 'error', err)
  end
  if trims and job[1] then
    -- Its key may bring a trim forward, which must not count this job among those to keep.
    trimAll()
  end
  redis.call('ZADD', key(state), finishScore(), id)
  emit(state, id, reason)
  countEnd(state == 'failed' and 'f' or 'x')
  answer(id, job[2], state, reason, err)
  settleKey(id, job[1], false)
  applyRetention(state, id, mode, count, age)
  if state == 'cancelled' then
    reason = reason and 'cancelled: ' .. reason or 'cancelled'
  end
  settleParent(id, link, 'failed', reason, err)
end

-- Records how the run of a job ended, unless the job wants none recorded. The note is what the worker says of it, or nil.
local function recordAttempt(id, outcome, note)
  local job = redis.call('HMGET', jobKey(id), 'meta', 'started', 'processedAt')
  if optionIn(job[1], 'record') == 'none' then
    return
  end
  local list = attemptsKey(id)
  local count = 1
  if outcome == 'released' then
    local last = redis.call('LINDEX', list, -1)
    local released = last and string.match(last, '^%d+;released;%d*;%d+;(%d+);')
    if released then
      count = tonumber(released) + 1
      redis.call('RPOP', list)
    end
  end
  redis.call('RPUSH', list, table.concat(
    { job[2] or '0', outcome, job[3] or '', int(now), int(count), note or '' }, ';'))
  redis.call('LTRIM', list, -${MAX_ATTEMPTS_KEPT}, -1)
  noteHistory()
end

-- Fails a job that was claimed, and that nobody holds any more.
local function failJob(id, reason, mode, count, age, err)
  redis.call('HINCRBY', jobKey(id), 'made', 1)
  endJob('failed', id, reason, mode, count, age, err)
end

-- Cancels a job that is in no list. An empty reason is none.
local function cancelJob(id, reason)
  endJob('cancelled', id, reason ~= '' and reason or nil, retentionOf(id, 'cancelled'))
end

-- Notes that an active job is to be cancelled. The flag in meta costs a script that settles jobs no command of its own.
local function requestCancel(id, reason)
  insist()
  redis.call('HSETNX', jobKey(id), 'cancel', reason)
  redis.call('SADD', key('cancels'), id)
  redis.call('HSET', key('meta'), 'hasCancels', '1')
end

local function dropCancel(id)
  redis.call('SREM', key('cancels'), id)
  if redis.call('EXISTS', key('cancels')) == 0 then
    redis.call('HDEL', key('meta'), 'hasCancels')
  end
end

-- Cancels a job that was claimed, and that nobody holds any more, if that was asked for. Returns whether it was.
local function cancelIfAsked(id, note)
  local reason = redis.call('HGET', jobKey(id), 'cancel')
  if not reason then
    return false
  end
  dropCancel(id)
  redis.call('HDEL', jobKey(id), 'cancel')
  recordAttempt(id, 'cancelled', note)
  cancelJob(id, reason)
  return true
end
`;

/**
 * `placeDue(id, due, old)` puts a waiting or delayed job in line for when it is due, and returns the delay that comes to. If
 * its meta was replaced, old is what that was.
 */
export const PLACE_DUE = `
local function placeDue(id, due, old)
  local delay = delayFrom(due)
  local meta = redis.call('HGET', jobKey(id), 'meta')
  local lane = laneIn(old or meta)
  -- One that stays in line in its lane is only moved there, by toReady.
  if not lane or delay > 0 or lane ~= laneIn(meta) then
    leaveList(id, 'waiting', old or meta)
  end
  redis.call('ZREM', key('delayed'), id)
  if delay > 0 then
    local processAt = int(now + delay)
    redis.call('HSET', jobKey(id), 'state', 'delayed', 'processAt', processAt)
    redis.call('ZADD', key('delayed'), processAt, id)
  else
    -- One that never had a delay is due since it was dispatched.
    if redis.call('HEXISTS', jobKey(id), 'processAt') == 1 then
      redis.call('HSET', jobKey(id), 'processAt', int(now))
    end
    toReady(id, meta)
  end
  return delay
end
`;

/**
 * `treeOf(id)` returns a job and the ones below it in its flow as { queue, id } pairs, each after its parent. Read it before
 * anything changes: ending a job may delete it, and what it knows of its children. `dropUnplaced(jobs)` keeps the jobs below
 * these from being put in place, for those that are yet to be (see `flow.lua.ts`). `isCarriedOver` and `isRunning` are about
 * stand-ins, see `contract/link.type.ts`.
 */
export const TREE = `
-- Whether a job is a stand-in whose child may be in the other store by now.
local function isCarriedOver(id)
  if not string.find(prefix, '{~to/', 1, true) then
    return false
  end
  local job = redis.call('HMGET', jobKey(id), 'started', 'finishedAt')
  return job[1] and not job[2]
end

-- Whether a job in this state is left alone by those who remove its flow.
local function isRunning(id, state)
  return state == 'active' or isCarriedOver(id)
end

local function treeOf(id)
  local _, own = splitPrefix()
  local jobs = { { own, id } }
  local at = 1
  while jobs[at] do
    local queue, parentId = jobs[at][1], jobs[at][2]
    local children = {}
    within(queue, function()
      local record = childrenKey(parentId)
      local own = redis.call('HMGET', record, 'count', 'spawn')
      jobs[at].spawn = own[2]
      for place = 0, tonumber(own[1] or '0') - 1 do
        local child = redis.call('HMGET', record, 'q:' .. place, 'j:' .. place)
        if child[1] then
          children[#children + 1] = child
        end
      end
    end)
    for _, child in ipairs(children) do
      within(child[1], function()
        -- The child may be gone, and its id in use again.
        local link = parentOf(child[2])
        if link[1] == queue and link[2] == parentId then
          jobs[#jobs + 1] = child
        end
      end)
    end
    at = at + 1
  end
  return jobs
end

local function dropUnplaced(jobs)
  for _, job in ipairs(jobs) do
    local spawn, home = string.match(job.spawn or '', '^([^:]*):%d+:(.*)$')
    if spawn then
      within(home, function()
        if redis.call('EXISTS', key('spawn:' .. spawn)) == 1 then
          redis.call('SADD', key('skip:' .. spawn), job[1] .. '\\n' .. job[2])
        end
      end)
    end
  end
end
`;

/**
 * `addJobs(first, last)` adds the jobs in ARGV[first..last], ten values each: id, data, options, `priorityCode`,
 * `dueCode`, traceContext (or empty), then the deduplication: key (or empty), mode, ttlMs, whether to extend (1 or 0). It returns
 * two values per job: the id of the job that stands for it, and 1 if that is no job of its own, or 0. It wakes idle
 * workers for a new or changed job: a delayed one too, because they may be blocked past its due time.
 */
export const ADD_JOBS = `${PLACE_DUE}
-- Puts a dispatch in the place of a job that has not started, but for when it is due. Its id, age and place in line stay.
-- Returns what the meta of the job was.
local function replaceJob(id, data, options, priority, trace)
  if priority < 0 then
    priority = -1 - priority
  end
  local old = redis.call('HGET', jobKey(id), 'meta')
  local meta = int(priority) .. string.match(old, '^%d+(;%-?%d+;%d+;)') .. options
  unindexJob(id, old)
  indexJob(id, meta)
  redis.call('HSET', jobKey(id), 'data', data, 'meta', meta)
  if trace ~= '' then
    redis.call('HSET', jobKey(id), 'trace', trace)
  else
    redis.call('HDEL', jobKey(id), 'trace')
  end
  redis.call('HDEL', jobKey(id), 'processAt')
  return old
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
  local job = redis.call('HMGET', jobKey(holder), 'finishedAt', 'started', 'dedup')
  if job[3] ~= dedup or job[1] then
    -- A throttle key outlives its job, whose id may belong to another job by now.
    return nil
  end
  if not job[2] then
    local old
    if not isExtended then
      old = replaceJob(holder, data, options, priority, trace)
    end
    placeDue(holder, delay, old)
    wake()
    return holder, 1
  end
  -- A dispatch kept for later has not started either, so debounce replaces it like keep-last does.
  local nextId = redis.call('HGET', dedupKey(dedup), 'nextId')
  if mode == 'debounce' and not nextId then
    return nil
  end
  if nextId and isExtended then
    redis.call('HSET', dedupKey(dedup), 'nextDelay', int(delay))
    return nextId, 1
  end
  redis.call('HSET', dedupKey(dedup), 'mode', 'keep-last', 'nextId', nextId or id, 'nextData', data, 'nextOptions', options,
    'nextPriority', int(priority), 'nextDelay', int(delay), 'nextTrace', trace)
  redis.call('HDEL', dedupKey(dedup), 'expiresAt')
  redis.call('ZADD', key('dedups'), '+inf', dedup)
  if not nextId then
    redis.call('HSET', key('kept'), id, dedup)
  end
  return nextId or id, nextId and 1 or 0
end

-- Adds a job, or lets the one that holds its key stand for it. Returns the id of the job that stands for it, 1 if that
-- is no job of its own or 0, and whether a job was stored, for which the caller wakes the workers.
local function addJob(id, data, options, priority, due, trace, dedup, mode, ttl, isExtended)
  if redis.call('EXISTS', jobKey(id)) == 1 then
    return id, 1, false
  end
  if dedup ~= '' then
    local expired = redis.call('ZRANGEBYSCORE', key('dedups'), '-inf', int(now), 'LIMIT', 0, 100)
    for _, old in ipairs(expired) do
      freeKey(old)
    end
    local holder = holderOf(dedup)
    if holder then
      local standsFor, isDuplicate = absorb(holder, id, data, options, priority, due, trace, dedup, mode, ttl, isExtended)
      if isDuplicate == 1 then
        emit('deduplicated', standsFor, dedup)
      end
      if standsFor then
        return standsFor, isDuplicate, false
      end
    end
  end
  storeJob(id, data, options, priority, due, trace, dedup)
  if dedup ~= '' then
    takeKey(dedup, id, mode, ttl)
  end
  return id, 0, true
end

local function addJobs(first, last, results, hasNew)
  results = results or {}
  local args = ARGV
  if last == first + 1 then
    args = cjson.decode(ARGV[last])
    first, last = 1, #args
  end
  for i = first, last, 10 do
    local standsFor, isDuplicate, isNew = addJob(args[i], args[i + 1], args[i + 2], tonumber(args[i + 3]),
      tonumber(args[i + 4]), args[i + 5], args[i + 6], args[i + 7], tonumber(args[i + 8]), args[i + 9] == '1')
    hasNew = hasNew or isNew
    table.insert(results, standsFor)
    table.insert(results, isDuplicate)
  end
  if hasNew then
    wake()
  end
  return results
end
`;

/** All of the script `add`, for any jobs. */
export const ADD = `${PRELUDE}${ADD_JOBS}
return addJobs(at, #ARGV, results, hasNew)
`;

const ADD_FROM = addPlainFirst(ADD);

/**
 * ARGV: prefix, then the jobs, as `addJobs` takes them. Returns what it returns, or nothing if each job was added as
 * itself.
 */
export const add = Redis.script((prefix: string, args: ReadonlyArray<string | number>) => [prefix, prefix, ...args], {
  numberOfKeys: 1,
  lua: `${ADD_FROM}
return addFrom(2)
`,
}).withReturnType<ReadonlyArray<string | number>>();

/** Whether a key of the state group at `stateKey` holds a value, or is not there if `isThere` is '0'. */
const STATE_CHECK = `
local function holds(stateKey, name, isThere, value)
  local stored = redis.call('HGET', stateKey, 'd:' .. name)
  if isThere == '0' then
    return not stored
  end
  return stored == value
end
`;

/** A check as `holds` takes it. */
export function checkArgs({ key, value }: StateCheck): ReadonlyArray<string | number> {
  return [key, value === undefined ? 0 : 1, value ?? ''];
}

/**
 * ARGV: prefix, group, the number of writes, the number of checks, then key, value, ifVersion (-1 for none) per write,
 * then the checks as `holds` takes them, then the jobs as for `add`. Returns 1, or 0 when a write's ifVersion or a check
 * did not match, in which case nothing is written or added.
 */
export const putState = Redis.script(
  (
    prefix: string,
    group: string,
    writes: ReadonlyArray<string | number>,
    checks: ReadonlyArray<string | number>,
    jobs: ReadonlyArray<string | number>,
  ) => [prefix, prefix, group, writes.length / 3, checks.length / 3, ...writes, ...checks, ...jobs],
  {
    numberOfKeys: 1,
    lua: `${ADD_FROM}${STATE_CHECK}
-- Without the prelude: a workflow runs this twice for each of its steps.
local stateKey, groups = ARGV[1] .. 'state:' .. ARGV[2], ARGV[1] .. 'groups'
local last = 4 + tonumber(ARGV[3]) * 3
local lastCheck = last + tonumber(ARGV[4]) * 3
for i = 5, last, 3 do
  local expected = tonumber(ARGV[i + 2])
  if expected >= 0 and tonumber(redis.call('HGET', stateKey, 'v:' .. ARGV[i]) or '0') ~= expected then
    return 0
  end
end
for i = last + 1, lastCheck, 3 do
  if not holds(stateKey, ARGV[i], ARGV[i + 1], ARGV[i + 2]) then
    return 0
  end
end
for i = 5, last, 3 do
  redis.call('HSET', stateKey, 'd:' .. ARGV[i], ARGV[i + 1])
  redis.call('HINCRBY', stateKey, 'v:' .. ARGV[i], 1)
end
if last > 4 and not redis.call('ZSCORE', groups, ARGV[2]) then
  local newest = redis.call('ZREVRANGE', groups, 0, 0, 'WITHSCORES')
  local time = redis.call('TIME')
  local millis = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
  redis.call('ZADD', groups, string.format('%.0f', math.max(millis * 1000, tonumber(newest[2] or '0') + 1)), ARGV[2])
end
if lastCheck < #ARGV then
  addFrom(lastCheck + 1)
end
return 1
`,
  },
).withReturnType<number>();

/**
 * `startJob(id, token, lockMs)` locks a job that is in no list any more, and returns its fields and values as `claimJobs` does. The
 * caller adds it to the active ones.
 */
export const START_JOB = `
local claimedAt = int(now)
local function startJob(id, token, lockMs)
  redis.call('SET', lockKey(id), token, 'PX', lockMs)
  local job = redis.call('HGETALL', jobKey(id))
  local started, dedup = 0, nil
  for field = 1, #job, 2 do
    if job[field] == 'started' then
      started = tonumber(job[field + 1])
    elseif job[field] == 'dedup' then
      dedup = job[field + 1]
    end
  end
  redis.call('HSET', jobKey(id), 'state', 'active', 'processedAt', claimedAt, 'started', started + 1)
  if dedup then
    local entry = redis.call('HMGET', dedupKey(dedup), 'job', 'mode')
    if entry[1] == id and entry[2] == 'debounce' then
      freeKey(dedup)
    end
  end
  emit('active', id, nil)
  for _, value in ipairs({ 'id', id, 'state', 'active', 'processedAt', claimedAt, 'started', int(started + 1) }) do
    job[#job + 1] = value
  end
  return job
end
`;

/**
 * `claimJobs` returns {'paused'}, {'empty', msUntilNextDelayed or -1}, {'full', msUntilNextDelayed or -1},
 * {'limited', retryInMs, 1 if by the queue's own rate or 0 if by the limiter} or {'claimed', job, ...}: the fields and
 * values of each claimed job, at most `count` of them, in claim order. A field can be there twice: the last one counts.
 * If the queue has schedules, `claimJobs` puts `{'schedule', ms until one is due}` after that.
 */
const CLAIM_JOBS = `${LIMITS}${START_JOB}
-- Puts jobs that are due in line, as { id, meta } pairs: in the order in which they are due, then by their places in line,
-- because their lanes take turns in the order in which they get jobs.
local function promoteLaned(jobs)
  for _, job in ipairs(jobs) do
    job.dueAt, job.score = tonumber(redis.call('HGET', jobKey(job[1]), 'processAt')), tonumber(scoreIn(job[2]))
  end
  table.sort(jobs, function(a, b)
    if a.dueAt ~= b.dueAt then
      return a.dueAt < b.dueAt
    end
    return a.score < b.score
  end)
  for _, job in ipairs(jobs) do
    toReady(job[1], job[2])
  end
end

local function claimReady(meta, token, lockMs, limiterMax, limiterMs, count)
  if meta[1] == '1' then
    return { 'paused' }
  end
  local hasLanes = meta[5] and true
  local due = redis.call('ZRANGEBYSCORE', key('delayed'), '-inf', int(now), 'LIMIT', 0, 1000)
  local laned = {}
  for _, id in ipairs(due) do
    redis.call('ZREM', key('delayed'), id)
    local jobMeta = redis.call('HGET', jobKey(id), 'meta')
    if laneIn(jobMeta) then
      laned[#laned + 1] = { id, jobMeta }
    else
      toReady(id, jobMeta)
    end
  end
  if #laned > 0 then
    hasLanes = true
    promoteLaned(laned)
  end
  if hasLanes then
    insist()
    hasLanes = lanes().prepare()
  end
  local nextDue
  local function readNextDue()
    nextDue = redis.call('ZRANGE', key('delayed'), 0, 0, 'WITHSCORES')[2]
    if hasLanes then
      nextDue = lanes().nextDueAfter(nextDue)
    end
  end
  readNextDue()
  local function idle(answer)
    if not nextDue then
      return { answer, -1 }
    end
    insist()
    redis.call('HSET', key('meta'), 'awaitedDue', nextDue)
    return { answer, int(math.max(0, tonumber(nextDue) - now)) }
  end
  local ready = redis.call('ZCARD', key('ready'))
  if ready == 0 and not (hasLanes and redis.call('EXISTS', key('lane-turns')) == 1) then
    return idle('empty')
  end
  -- How many jobs the lanes have that may run is only known once they are taken.
  local granted = hasLanes and count or math.min(count, ready)
  if limiterMax > 0 or meta[3] then
    insist()
  end
  if limiterMax > 0 then
    local left = limiterMax - tonumber(redis.call('GET', key('limiter')) or '0')
    if left <= 0 then
      -- A worker without this limiter may take what this one was woken for.
      wake()
      return { 'limited', int(math.max(1, redis.call('PTTL', key('limiter')))), 0 }
    end
    granted = math.min(granted, left)
  end
  local room, wait, left, startedAt, made
  if meta[3] then
    wait, left, startedAt, made = rateIn(meta[3])
    if wait > 0 then
      return { 'limited', int(wait), 1 }
    end
    room = roomIn(meta[3])
    if room and room <= 0 then
      return idle('full')
    end
    granted = math.min(granted, room or granted, left or granted)
  end
  local ids = {}
  if hasLanes then
    ids = lanes().take(granted)
    granted = #ids
    readNextDue()
    if granted == 0 then
      return idle('empty')
    end
  else
    local popped = redis.call('ZPOPMIN', key('ready'), granted)
    for i = 1, #popped, 2 do
      ids[#ids + 1] = popped[i]
    end
  end
  if meta[3] then
    if left then
      redis.call('HSET', key('meta'), 'rateStartedAt', int(startedAt), 'rateCount', int(made + granted))
    elseif not room then
      -- There was only a stop, and it is over.
      redis.call('HDEL', key('meta'), 'limits', 'stoppedUntil')
    end
  end
  if limiterMax > 0 then
    if redis.call('INCRBY', key('limiter'), granted) == granted then
      redis.call('PEXPIRE', key('limiter'), limiterMs)
    end
  end
  local result = { 'claimed' }
  for _, id in ipairs(ids) do
    result[#result + 1] = startJob(id, token, lockMs)
  end
  callMany('SADD', key('active'), ids)
  -- Work is left that no idle worker knows of: a ready job, or a delayed one that none was told to wait for. If the queue is
  -- full now, whatever frees a slot wakes one.
  local isLeft = ready > granted
  if hasLanes then
    isLeft = redis.call('EXISTS', key('ready'), key('lane-turns')) > 0
  end
  if (isLeft or (nextDue and textOf(nextDue) ~= meta[2])) and (not room or room > granted)
    and redis.call('LLEN', key('marker')) == 0 then
    redis.call('RPUSH', key('marker'), '1')
  end
  return result
end

local function claimJobs(token, lockMs, limiterMax, limiterMs, count)
  local meta = redis.call('HMGET', key('meta'), 'paused', 'awaitedDue', 'limits', 'scheduleDue', 'laneTurn')
  local result = claimReady(meta, token, lockMs, limiterMax, limiterMs, count)
  if meta[4] then
    result[#result + 1] = { 'schedule', int(math.max(0, tonumber(meta[4]) - now)) }
  end
  return result
end
`;

/**
 * Script arguments that settle one job: `complete`, `retry` or `fail`, the job's id, its token, then five more. What the
 * worker says of the run, if anything, goes before them.
 */
export type SettlementArgs = readonly [
  ...note: readonly [] | readonly ['note', note: string],
  kind: 'complete' | 'retry' | 'fail',
  id: string,
  token: string,
  ...(
    | readonly [result: string, ...retention: RetentionArgs, unused: '']
    | readonly [reason: string, delayMs: number, isAttempt: 0 | 1, rateLimitMs: number, laneLimitMs: number]
    | readonly [reason: string, ...retention: RetentionArgs, error: string]
  ),
];

/** Script arguments for a claim, as `claimJobs` takes them. */
export type ClaimArgs = readonly [
  token: string,
  lockMs: number,
  limiterMax: number,
  limiterDurationMs: number,
  count: number,
];

/** All of the script `settleAndClaim`, for `settlements` jobs from ARGV[at] on. It adds to `result`, and returns that. */
export const SETTLE_AND_CLAIM = `${PRELUDE}${CLAIM_JOBS}
finishScores, trims, counted = {}, {}, {}

local function completeJob(id, result, mode, count, age, note)
  local job = redis.call('HMGET', jobKey(id), 'made', 'dedup', 'parentQueue', 'parentId', 'childPosition', 'awaited')
  if mode == 'remove' then
    deleteJob(id)
  else
    redis.call('HSET', jobKey(id),
      'state', 'completed', 'result', result, 'finishedAt', int(now), 'made', int(tonumber(job[1] or '0') + 1))
    if note then
      recordAttempt(id, 'completed', note)
    end
    redis.call('ZADD', key('completed'), finishScore(), id)
    applyRetention('completed', id, mode, count, age)
  end
  emit('completed', id, nil)
  countEnd('c')
  answer(id, job[6], 'completed', result)
  settleKey(id, job[2], false)
  settleParent(id, { job[3], job[4], job[5] }, 'completed', result)
end

local function retryJob(id, reason, delay, isAttempt, note)
  recordAttempt(id, isAttempt and 'retried' or 'released', note)
  if isAttempt then
    redis.call('HINCRBY', jobKey(id), 'made', 1)
  end
  if reason ~= '' then
    redis.call('HSET', jobKey(id), 'failedReason', reason)
    emit('retrying', id, reason)
  else
    emit('retrying', id, nil)
  end
  if delay > 0 then
    local processAt = int(now + delay)
    redis.call('HSET', jobKey(id), 'state', 'delayed', 'processAt', processAt)
    redis.call('ZADD', key('delayed'), processAt, id)
  else
    toReady(id)
  end
  wake()
end

local canBeCancelled, hasLanes, isLaneFreed = false, false, false
local limits
if settlements > 0 then
  local meta = redis.call(
    'HMGET', key('meta'), 'finishScore', 'hasCancels', 'hasIndex', 'hasHistory', 'limits', 'keepCounts', 'laneTurn')
  lastScore, canBeCancelled = tonumber(meta[1] or '0'), meta[2] == '1'
  hasIndex[prefix], histories[prefix] = meta[3] == '1', meta[4] == '1'
  limits, keepCounts[prefix], hasLanes = meta[5], meta[6], meta[7] and true
end
local i = at
for _ = 1, settlements do
  local note
  if ARGV[i] == 'note' then
    note = ARGV[i + 1]
    i = i + 2
  end
  local kind, id = ARGV[i], ARGV[i + 1]
  if holds(id, ARGV[i + 2]) then
    redis.call('DEL', lockKey(id))
    local jobMeta = hasLanes and redis.call('HGET', jobKey(id), 'meta')
    if kind == 'retry' and ARGV[i + 6] ~= '0' then
      stopClaims(tonumber(ARGV[i + 6]))
    end
    if kind == 'retry' and ARGV[i + 7] ~= '0' and jobMeta and laneIn(jobMeta) then
      lanes().stop(laneIn(jobMeta), tonumber(ARGV[i + 7]))
    end
    isLaneFreed = leaveActive(id, jobMeta) or isLaneFreed
    local outcome = 1
    if canBeCancelled and cancelIfAsked(id, note) then
      outcome = 'cancelled'
    elseif kind == 'complete' then
      completeJob(id, ARGV[i + 3], ARGV[i + 4], tonumber(ARGV[i + 5]), tonumber(ARGV[i + 6]), note)
    elseif kind == 'fail' then
      recordAttempt(id, 'failed', note)
      local err = ARGV[i + 7] ~= '' and ARGV[i + 7] or nil
      failJob(id, ARGV[i + 3], ARGV[i + 4], tonumber(ARGV[i + 5]), tonumber(ARGV[i + 6]), err)
    else
      retryJob(id, ARGV[i + 3], tonumber(ARGV[i + 4]), ARGV[i + 5] == '1', note)
    end
    result[#result + 1] = outcome
  else
    result[#result + 1] = 0
  end
  i = i + 8
end
for queue, score in pairs(finishScores) do
  redis.call('HSET', queue .. 'meta', 'finishScore', int(score))
end
for queue, outcomes in pairs(counted) do
  prefix = queue
  addCounts(outcomes)
end
prefix = ARGV[1]
trimAll()
if #ARGV >= i then
  result[#result + 1] = claimJobs(
    ARGV[i], ARGV[i + 1], tonumber(ARGV[i + 2]), ARGV[i + 3], tonumber(ARGV[i + 4]))
elseif isLaneFreed then
  wake()
elseif limits then
  wakeFreed()
end
return result
`;

/**
 * Settles jobs in turn, then claims others if asked to: what a worker with a free slot has to say, in one round trip.
 *
 * A batch comes to the same as settling its jobs one by one. An error partway would keep what was written before it, so
 * nothing here may fail on its input: the backend makes every number a whole one.
 *
 * ARGV: prefix, the number of settlements, the settlements as `SettlementArgs`, then `ClaimArgs` or nothing. Returns 1
 * per settlement, 0 when its lock is not held, or the state the job ended in when that is not what was asked for. Then
 * what `claimJobs` returns.
 */
export const settleAndClaim = Redis.script(
  (prefix: string, settlements: ReadonlyArray<SettlementArgs>, claim: ClaimArgs | undefined) => [
    prefix,
    prefix,
    settlements.length,
    ...settlements.flat(),
    ...(claim ?? []),
  ],
  {
    numberOfKeys: 1,
    lua: settlePlainFirst(SETTLE_AND_CLAIM),
  },
).withReturnType<ReadonlyArray<number | ReadonlyArray<string | number | ReadonlyArray<string | number>>>>();

/** ARGV: prefix, lockMs, then id, token pairs. Returns the ids whose lock is not held. */
export const extendLocks = Redis.script(
  (prefix: string, lockMs: number, pairs: ReadonlyArray<string>) => [prefix, prefix, lockMs, ...pairs],
  {
    numberOfKeys: 1,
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
  (prefix: string, id: string, token: string, progress: string) => [prefix, prefix, id, token, progress],
  {
    numberOfKeys: 1,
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
 * ARGV: prefix, maxStalledCount, intervalMs, failure reason. Returns {requeued ids, failed ids, cancelled ids, spawns
 * that a crash may have left unfinished}. Skips the sweep when another worker ran one within the interval.
 */
export const recoverStalled = Redis.script(
  (prefix: string, maxStalledCount: number, intervalMs: number, reason: string) => [
    prefix,
    prefix,
    maxStalledCount,
    intervalMs,
    reason,
  ],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${LIMITS}
insist()
if not redis.call('SET', key('stalled-check'), '1', 'NX', 'PX', ARGV[3]) then
  return { {}, {}, {}, {} }
end
local requeued = {}
local failed = {}
local cancelled = {}
local meta = redis.call('HMGET', key('meta'), 'hasCancels', 'laneTurn')
local canBeCancelled, isLaneFreed = meta[1] == '1', false
local maxStalledCount = tonumber(ARGV[2])
for _, id in ipairs(redis.call('SMEMBERS', key('active'))) do
  if redis.call('EXISTS', lockKey(id)) == 0 then
    isLaneFreed = leaveActive(id, meta[2] and redis.call('HGET', jobKey(id), 'meta')) or isLaneFreed
    local count = redis.call('HINCRBY', jobKey(id), 'stalls', 1)
    emit('stalled', id, nil)
    if canBeCancelled and cancelIfAsked(id) then
      table.insert(cancelled, id)
    elseif count > maxStalledCount then
      recordAttempt(id, 'stalled')
      -- Its lock is gone already. The stalled run counts as an attempt.
      failJob(id, ARGV[4], retentionOf(id, 'failed'))
      table.insert(failed, id)
    else
      recordAttempt(id, 'stalled')
      toReady(id)
      table.insert(requeued, id)
    end
  end
end
if canBeCancelled then
  -- A worker of an older version does not look at the requests, so it may have ended a job and left its request behind.
  for _, id in ipairs(redis.call('SMEMBERS', key('cancels'))) do
    local job = redis.call('HMGET', jobKey(id), 'cancel', 'finishedAt')
    if not job[1] or job[2] then
      dropCancel(id)
    end
  end
end
if #requeued > 0 or isLaneFreed then
  wake()
elseif #failed + #cancelled > 0 then
  wakeFreed()
end
return { requeued, failed, cancelled, redis.call('SMEMBERS', key('spawns')) }
`,
  },
).withReturnType<
  readonly [
    requeued: ReadonlyArray<string>,
    failed: ReadonlyArray<string>,
    cancelled: ReadonlyArray<string>,
    spawns: ReadonlyArray<string>,
  ]
>();

/** `readJob` returns the fields and values of a job with its id, or nothing when there is no such job. */
export const READ_JOB = `
local function readJob(id)
  local job = redis.call('HGETALL', jobKey(id))
  if #job > 0 then
    job[#job + 1] = 'id'
    job[#job + 1] = id
  end
  return job
end
`;

/** ARGV: prefix, id. Returns what `readJob` returns. */
export const getJob = Redis.script((prefix: string, id: string) => [prefix, prefix, id], {
  numberOfKeys: 1,
  lua: `${PRELUDE}${READ_JOB}
return readJob(ARGV[2])
`,
}).withReturnType<ReadonlyArray<string | number>>();

/** The most delayed jobs, besides those of the page, that are read to put those with the same due time in order. */
const MAX_SORTED = 2_000;

/** ARGV: prefix, state, offset, limit, '1' for the reverse of its usual order. Returns what `readJob` returns, per job. */
export const getJobs = Redis.script(
  (prefix: string, state: string, offset: number, limit: number, isReversed: boolean) => [
    prefix,
    prefix,
    state,
    offset,
    limit,
    isReversed ? '1' : '0',
  ],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${READ_JOB}
local state = ARGV[2]
local start = tonumber(ARGV[3])
-- Whoever wants every job asks for 2^53 - 1. More than that is no whole number any more, and Dragonfly refuses it.
local stop = math.min(start + tonumber(ARGV[4]) - 1, 9007199254740991)
if ARGV[5] == '1' then
  -- The same page counted from the other end, turned round when it is returned.
  local count = state == 'active' and redis.call('SCARD', key('active'))
    or redis.call('ZCARD', key(state == 'waiting' and 'ready' or state))
  if state == 'waiting' then
    count = count + redis.call('ZCARD', key('laned'))
  end
  if start >= count then
    return {}
  end
  start, stop = math.max(0, count - 1 - stop), count - 1 - start
end

-- Sorts { id, time, ... } pairs by time, then by the job's waiting score, and returns ranks first..last (1-based).
local function slice(pairs, first, last)
  local rows = {}
  for i = 1, #pairs, 2 do
    table.insert(rows, {
      id = pairs[i],
      at = tonumber(pairs[i + 1]) or 0,
      score = tonumber(scoreOf(pairs[i])),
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
  -- First those without a lane.
  ids = redis.call('ZRANGE', key('ready'), start, stop)
  if #ids < stop - start + 1 and redis.call('EXISTS', key('laned')) == 1 then
    local free = redis.call('ZCARD', key('ready'))
    if stop >= free then
      for _, id in ipairs(redis.call('ZRANGE', key('laned'), math.max(0, start - free), stop - free)) do
        ids[#ids + 1] = id
      end
    end
  end
elseif state == 'waiting-children' then
  ids = redis.call('ZRANGE', key('waiting-children'), start, stop)
elseif state == 'delayed' then
  -- The zset orders equal due times by id. So the page is taken from every job due at the page's own due times,
  -- sorted the way the other backends sort them. If those are very many, reading them all would hold up the server.
  local page = redis.call('ZRANGE', key('delayed'), start, stop, 'WITHSCORES')
  ids = {}
  if #page > 0 then
    local low = textOf(page[2])
    local high = textOf(page[#page])
    if redis.call('ZCOUNT', key('delayed'), low, high) > ${MAX_SORTED} + #page / 2 then
      for i = 1, #page, 2 do
        ids[#ids + 1] = page[i]
      end
    else
      local before = redis.call('ZCOUNT', key('delayed'), '-inf', '(' .. low)
      local group = redis.call('ZRANGEBYSCORE', key('delayed'), low, high, 'WITHSCORES')
      ids = slice(group, start - before + 1, stop - before + 1)
    end
  end
elseif state == 'completed' or state == 'failed' or state == 'cancelled' then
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
for i, id in ipairs(ids) do
  jobs[ARGV[5] == '1' and #ids + 1 - i or i] = readJob(id)
end
return jobs
`,
  },
).withReturnType<ReadonlyArray<ReadonlyArray<string | number>>>();

/** ARGV: prefix. Returns waiting, delayed, active, completed, failed, waiting-children and cancelled counts. */
export const getCounts = Redis.script((prefix: string) => [prefix, prefix], {
  numberOfKeys: 1,
  lua: `${PRELUDE}
return {
  redis.call('ZCARD', key('ready')) + redis.call('ZCARD', key('laned')),
  redis.call('ZCARD', key('delayed')),
  redis.call('SCARD', key('active')),
  redis.call('ZCARD', key('completed')),
  redis.call('ZCARD', key('failed')),
  redis.call('ZCARD', key('waiting-children')),
  redis.call('ZCARD', key('cancelled')),
}
`,
}).withReturnType<ReadonlyArray<number>>();

/** ARGV: prefix, '1' to pause or '0' to resume. */
export const setPaused = Redis.script((prefix: string, isPaused: boolean) => [prefix, prefix, isPaused ? '1' : '0'], {
  numberOfKeys: 1,
  lua: `${PRELUDE}
redis.call('HSET', key('meta'), 'paused', ARGV[2])
register()
if ARGV[2] == '1' then
  emit('paused', nil, nil)
else
  emit('resumed', nil, nil)
  if redis.call('EXISTS', key('ready'), key('delayed'), key('lane-turns'), key('lane-clock')) > 0 then
    wake()
  end
end
`,
});

/** ARGV: prefix, deduplication key. Returns the id of the job that holds it, or nil. */
export const getDeduplicationJob = Redis.script((prefix: string, id: string) => [prefix, prefix, id], {
  numberOfKeys: 1,
  lua: `${PRELUDE}
return holderOf(ARGV[2])
`,
}).withReturnType<string | null>();

/** ARGV: prefix, deduplication key. Returns 1, or 0 when no job holds it. */
export const releaseDeduplication = Redis.script((prefix: string, id: string) => [prefix, prefix, id], {
  numberOfKeys: 1,
  lua: `${PRELUDE}
if not holderOf(ARGV[2]) then
  return 0
end
addNext(ARGV[2], true)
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
    prefix,
    stateKey,
    groupPrefix,
    after,
    limit,
    scan,
  ],
  {
    numberOfKeys: 1,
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
export const getStateGroup = Redis.script((prefix: string, group: string) => [prefix, prefix, group], {
  numberOfKeys: 1,
  lua: `${PRELUDE}
return redis.call('HGETALL', key('state:' .. ARGV[2]))
`,
}).withReturnType<ReadonlyArray<string>>();

/** ARGV: prefix, group, then a check as `holds` takes it, if there is one. Deletes a state group. */
export const removeState = Redis.script(
  (prefix: string, group: string, check: ReadonlyArray<string | number>) => [prefix, prefix, group, ...check],
  {
    numberOfKeys: 1,
    lua: `${STATE_CHECK}
local stateKey = ARGV[1] .. 'state:' .. ARGV[2]
if ARGV[3] and not holds(stateKey, ARGV[3], ARGV[4], ARGV[5]) then
  return
end
redis.call('UNLINK', stateKey)
redis.call('ZREM', ARGV[1] .. 'groups', ARGV[2])
`,
  },
);

/**
 * ARGV: prefix, limit. Deletes up to `limit` jobs, schedules, state groups and deduplication keys, each of them whole. Returns 1 once none are left
 * and the queue's own keys are deleted too, or 0 when it has to be called again.
 */
export const obliterate = Redis.script((prefix: string, limit: number) => [prefix, prefix, limit], {
  numberOfKeys: 1,
  lua: `${PRELUDE}${DROP_COUNTS}
local left = tonumber(ARGV[2])
local _, own = splitPrefix()
-- Drops the jobs in ids[1], ids[1 + step] and so on, which are in no list any more. All are deleted before any parent
-- is settled: that can reach back, through a parent on another queue, to a job of this one and put it in line.
local function drop(ids, step)
  local links = {}
  for i = 1, #ids, step do
    links[i] = parentOf(ids[i])
    local awaited = redis.call('HGET', jobKey(ids[i]), 'awaited')
    deleteJob(ids[i])
    answer(ids[i], awaited, 'removed')
    left = left - 1
  end
  for i = 1, #ids, step do
    -- A finished job has settled its parent, and a parent on this queue is deleted too.
    if links[i][1] ~= own then
      settleParent(ids[i], links[i], 'failed', '${REMOVED_REASON}')
    end
  end
end
-- Nothing is claimed from a lane any more, whose jobs go with those of the others.
redis.call('UNLINK', key('lane-turns'), key('lane-clock'))
drop(redis.call('SPOP', key('active'), left), 1)
local lists = { 'ready', 'laned', 'delayed', 'waiting-children', 'completed', 'failed', 'cancelled' }
for _, list in ipairs(lists) do
  if left > 0 then
    -- ZPOPMIN replies with each member followed by its score.
    drop(redis.call('ZPOPMIN', key(list), left), 2)
  end
end
local records = { groups = 'state:', dedups = 'dedup:', schedules = 'schedule:', lanes = 'lane:' }
for list, name in pairs(records) do
  if left > 0 then
    local popped = redis.call('ZPOPMIN', key(list), left)
    for i = 1, #popped, 2 do
      if list == 'dedups' then
        local next = redis.call('HMGET', dedupKey(popped[i]), 'nextId', 'nextAwaited')
        answer(next[1], next[2], 'removed')
      end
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
if redis.call('EXISTS', key('lanes')) == 1 then
  return 0
end
for _, group in ipairs(redis.call('HKEYS', key('schedule-groups'))) do
  redis.call('UNLINK', key('schedule-group:' .. group))
end
dropCounts()
redis.pcall('SREM', rootPrefix() .. 'queues', own)
redis.call('UNLINK', key('workers'), key('worker-expiry'), key('cancels'), key('kept'), key('spawns'), key('meta'), key('marker'), key('limiter'), key('stalled-check'), key('events'),
  key('due-schedules'), key('schedule-groups'), key('lane-turns'), key('lane-clock'), key('lane-active'), key('lane-settings'),
  key('lane-rates'), key('lane-ends'))
return 1
`,
}).withReturnType<number>();

/** Retention as script arguments: mode ('keep', 'remove' or 'limit'), count, age; -1 when unset. */
export type RetentionArgs = readonly [mode: string, count: number, age: number];
