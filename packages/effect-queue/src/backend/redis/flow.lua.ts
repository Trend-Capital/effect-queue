import { Redis } from 'effect/persistence';
import { PRELUDE, READ_JOB, TREE } from '../redis.lua.ts';
import { REMOVE_JOB, STATE_OF } from './control.redis.ts';
import { LIMITS } from './limits.lua.ts';

/**
 * Scripts for flows.
 *
 * Jobs of flows go to them as twelve values each, parents before their children: queue, id, data, options, `priorityCode`,
 * `dueCode`, traceContext (or empty), the number of children, then the parent's queue and id, the job's place among its
 * siblings and its failure policy, all empty for a root.
 *
 * One script puts 200 jobs in place in a few milliseconds, during which the server does nothing else. So a bigger
 * lot is a spawn, which takes several:
 *
 * 1. Its jobs are staged: written to a list that nothing reads yet, and that expires.
 * 2. One short script decides that they are added. From then on the lot is in `spawns`, and a parent that is there
 *    already counts all its new children as pending. So nobody runs before the last of them is in place and has ended.
 * 3. The jobs are put in place, part by part. If whoever does that is gone, the next stalled sweep of the queue goes on.
 *
 * Keys under the prefix of the queue of the first root, or of the job that got the children, for each <spawn>:
 *   spawn:<spawn> list  the jobs that are not in place yet
 *   skip:<spawn>  set   the jobs whose children are not to be added any more, as their queue, a newline and their id
 *
 * The `spawn` field of a `children:<id>` hash tells from which spawn the job gets children: its name, the place of the
 * first of these and the queue whose keys it is under, separated by colons.
 */
const FLOWS = `
local PARTS = 12

local function isTaken(v, i)
  local taken
  within(v[i], function()
    taken = redis.call('EXISTS', jobKey(v[i + 1])) == 1
  end)
  return taken
end

-- Goes through the jobs in v from first on, of which the first ones belong to a flow whose root exists if isDuplicate.
-- Returns the number (from 0) of the first one below a new root whose id exists, or -1, the numbers of the roots that
-- exist, and whether that of the last job does.
local function checkFlows(v, first, isDuplicate)
  local roots = {}
  for i = first, #v, PARTS do
    if v[i + 8] == '' then
      isDuplicate = isTaken(v, i)
      if isDuplicate then
        roots[#roots + 1] = (i - first) / PARTS
      end
    elseif not isDuplicate and isTaken(v, i) then
      return (i - first) / PARTS, roots, isDuplicate
    end
  end
  return -1, roots, isDuplicate
end

local wakes = {}

local function recordChild(v, i, place)
  within(v[i + 8], function()
    redis.call('HSET', childrenKey(v[i + 9]),
      'q:' .. place, v[i], 'j:' .. place, v[i + 1], 'p:' .. place, v[i + 11], 's:' .. place, 'pending')
  end)
end

-- Puts the job at v[i] in place, whose id is free. The caller calls wakeAll at the end. spawn is that of its children.
local function storeFlowJob(v, i, place, isRecorded, spawn)
  local queue, id, due, childCount = v[i], v[i + 1], tonumber(v[i + 5]), tonumber(v[i + 7])
  within(queue, function()
    createJob(id, v[i + 2], v[i + 3], tonumber(v[i + 4]), v[i + 6], '')
    if v[i + 8] ~= '' then
      redis.call('HSET', jobKey(id), 'parentQueue', v[i + 8], 'parentId', v[i + 9], 'childPosition', place)
    end
    if childCount > 0 then
      redis.call('HSET', childrenKey(id), 'count', childCount, 'pending', childCount, 'failed', 0, 'failures', 0)
      if spawn then
        redis.call('HSET', childrenKey(id), 'spawn', spawn)
      end
      redis.call('HSET', jobKey(id), 'releaseDelay', int(due))
      waitForChildren(id)
    else
      enqueue(id, due)
      wakes[queue] = true
    end
  end)
  if isRecorded then
    recordChild(v, i, place)
  end
end

local function wakeAll()
  for queue in pairs(wakes) do
    within(queue, wake)
  end
end

-- The spawn of a children hash, if some of its jobs are not in place yet: its name and its queue.
local function unfinishedSpawn(value)
  local spawn, home = string.match(value or '', '^([^:]*):%d+:(.*)$')
  local isThere = false
  if spawn then
    within(home, function()
      isThere = redis.call('EXISTS', key('spawn:' .. spawn)) == 1
    end)
  end
  if isThere then
    return { 'busy', spawn, home }
  end
end
`;

type Values = ReadonlyArray<string | number>;

/**
 * ARGV: prefix, the time after which nothing is to be added (or empty), then the jobs. Adds the flows whose root is new. Returns
 * the number (from 0) of the first job below a new root whose id exists, in which case nothing is added, or -1, then the
 * numbers of the roots that exist. -3 alone if it is too late.
 */
export const addFlows = Redis.script(
  (prefix: string, notAfter: number | '', jobs: Values) => [prefix, prefix, notAfter, ...jobs],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${FLOWS}
if ARGV[2] ~= '' and now > tonumber(ARGV[2]) then
  return { -3 }
end
local conflict, roots = checkFlows(ARGV, 3, false)
if conflict >= 0 then
  return { conflict }
end
local at = 1
local isSkipped = false
for i = 3, #ARGV, PARTS do
  if ARGV[i + 8] == '' then
    isSkipped = roots[at] == (i - 3) / PARTS
    at = isSkipped and at + 1 or at
  end
  if not isSkipped then
    storeFlowJob(ARGV, i, ARGV[i + 10], ARGV[i + 8] ~= '')
  end
end
wakeAll()
return { -1, unpack(roots) }
`,
  },
).withReturnType<ReadonlyArray<number>>();

/**
 * ARGV: prefix, a new spawn, for how long its list is kept unless it is added (ms), how long the list is by now, '1' if
 * the first of the jobs are of a flow whose root exists, then the jobs. Returns what `addFlows` does, but for the last two
 * values: the new length of the list, and 1 if the last job is of a flow whose root exists. -2 comes first if the list is
 * not as long as it was: it has expired.
 */
export const stageJobs = Redis.script(
  (prefix: string, spawn: string, ttlMs: number, length: number, isDuplicate: boolean, jobs: Values) => [
    prefix,
    prefix,
    spawn,
    ttlMs,
    length,
    isDuplicate ? '1' : '0',
    ...jobs,
  ],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${FLOWS}
local list, isSkipped = key('spawn:' .. ARGV[2]), ARGV[5] == '1'
if redis.call('LLEN', list) ~= tonumber(ARGV[4]) then
  redis.call('UNLINK', list)
  return { -2 }
end
local conflict, roots, isDuplicate = checkFlows(ARGV, 6, isSkipped)
if conflict >= 0 then
  redis.call('UNLINK', list)
  return { conflict }
end
local at = 1
local values = {}
for i = 6, #ARGV, PARTS do
  if ARGV[i + 8] == '' then
    isSkipped = roots[at] == (i - 6) / PARTS
    at = isSkipped and at + 1 or at
  end
  if not isSkipped then
    for part = i, i + PARTS - 1 do
      values[#values + 1] = ARGV[part]
    end
  end
end
callMany('RPUSH', list, values)
redis.call('PEXPIRE', list, ARGV[3])
roots[#roots + 1] = redis.call('LLEN', list)
roots[#roots + 1] = isDuplicate and 1 or 0
return { -1, unpack(roots) }
`,
  },
).withReturnType<ReadonlyArray<number>>();

/**
 * ARGV: prefix, a spawn, the time after which it is not to be added (or empty). Adds what was staged. Returns 0 if that is
 * gone, and -3 if it is too late.
 */
export const commitSpawn = Redis.script(
  (prefix: string, spawn: string, notAfter: number | '') => [prefix, prefix, spawn, notAfter],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}
if ARGV[3] ~= '' and now > tonumber(ARGV[3]) then
  redis.call('UNLINK', key('spawn:' .. ARGV[2]))
  return -3
end
if redis.call('PERSIST', key('spawn:' .. ARGV[2])) == 0 then
  return 0
end
redis.call('SADD', key('spawns'), ARGV[2])
return 1
`,
  },
).withReturnType<number>();

/**
 * ARGV: prefix, a spawn, how many jobs. Puts the next jobs of a spawn in place. Returns 1 if there are no more, then the
 * queue and id of each root that exists by now. Any number of callers can do this at once.
 */
export const putSpawn = Redis.script((prefix: string, spawn: string, count: number) => [prefix, prefix, spawn, count], {
  numberOfKeys: 1,
  lua: `${PRELUDE}${FLOWS}
local list, skips, size = key('spawn:' .. ARGV[2]), key('skip:' .. ARGV[2]), tonumber(ARGV[3]) * PARTS
local _, home = splitPrefix()
local v = redis.call('LRANGE', list, 0, size - 1)
redis.call('LTRIM', list, size, -1)

local parents = {}
local function parentAt(queue, id)
  local name = queue .. '\\n' .. id
  if not parents[name] then
    local spawn
    within(queue, function()
      spawn = redis.call('HGET', childrenKey(id), 'spawn')
    end)
    local own, base = string.match(spawn or '', '^([^:]*):(%d+):')
    parents[name] = {
      isSkipped = redis.call('SISMEMBER', skips, name) == 1,
      -- Not if it is gone, or another job has its id by now.
      isRecorded = own == ARGV[2],
      base = tonumber(base or '0'),
    }
  end
  return parents[name]
end

local function skipChildren(i)
  if v[i + 7] ~= '0' then
    redis.call('SADD', skips, v[i] .. '\\n' .. v[i + 1])
  end
end

local result = { 0 }
for i = 1, #v, PARTS do
  local queue, id, parentQueue, parentId = v[i], v[i + 1], v[i + 8], v[i + 9]
  local parent = parentQueue ~= '' and parentAt(parentQueue, parentId)
  local place = parent and int(parent.base + tonumber(v[i + 10]))
  if parent and parent.isSkipped then
    skipChildren(i)
    if parent.isRecorded then
      within(parentQueue, function()
        redis.call('HINCRBY', childrenKey(parentId), 'holes', 1)
        redis.call('HINCRBY', childrenKey(parentId), 'pending', -1)
        stopIfDone(parentId)
      end)
    end
  elseif not isTaken(v, i) then
    storeFlowJob(v, i, place, parent and parent.isRecorded, ARGV[2] .. ':0:' .. home)
  else
    skipChildren(i)
    if not parent then
      result[#result + 1] = queue
      result[#result + 1] = id
    elseif parent.isRecorded then
      recordChild(v, i, place)
      within(queue, function()
        settleParent(id, { parentQueue, parentId, place }, 'failed', 'a job with its id exists already')
      end)
      parents = {}
    end
  end
end
wakeAll()
if #v < size then
  redis.call('SREM', key('spawns'), ARGV[2])
  redis.call('UNLINK', skips)
  result[1] = 1
end
return result
`,
}).withReturnType<readonly [isLast: number, ...duplicates: ReadonlyArray<string>]>();

/**
 * ARGV: prefix, id, token, the key of the wait, a spawn that was staged (or empty, or '?' if that found an id that
 * exists), the number of children, what the worker says of the run if it is to be recorded (or empty), then the jobs if there
 * is no spawn. The places of the children count from 0. Returns {'settled', the job's state, 1 if the
 * children were added}, {'conflict', the number (from 0) of the first job whose id exists, unless staging found it}, {'lost'}, {'expired'} if the
 * spawn is gone, or {'busy', spawn, queue} if one from before has jobs that are not in place yet.
 */
export const suspend = Redis.script(
  (
    prefix: string,
    id: string,
    token: string,
    waitKey: string,
    spawn: string,
    count: number,
    note: string,
    jobs: Values,
  ) => [prefix, prefix, id, token, waitKey, spawn, count, note, ...jobs],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${LIMITS}${FLOWS}
local id, waitKey, spawn, added = ARGV[2], ARGV[4], ARGV[5], tonumber(ARGV[6])
if not holds(id, ARGV[3]) then
  redis.call('UNLINK', key('spawn:' .. spawn))
  return { 'lost' }
end
local _, own = splitPrefix()
local children = childrenKey(id)
local job = redis.call('HMGET', jobKey(id), 'cancel', 'waits', 'meta')
local record = redis.call('HMGET', children, 'count', 'failed', 'spawn')
local waits = job[2] or ''
local isAdded = 0
if not job[1] and (record[2] or '0') == '0'
  and not string.find(waits .. '\\n', ';' .. waitKey .. '\\n', 1, true) then
  isAdded = 1
  local base = tonumber(record[1] or '0')
  if spawn == '?' then
    return { 'conflict' }
  elseif spawn == '' then
    local conflict = checkFlows(ARGV, 8, false)
    if conflict >= 0 then
      return { 'conflict', conflict }
    end
  else
    local busy = unfinishedSpawn(record[3])
    if busy then
      return busy
    elseif redis.call('PERSIST', key('spawn:' .. spawn)) == 0 then
      return { 'expired' }
    end
    redis.call('SADD', key('spawns'), spawn)
    redis.call('HSET', children, 'spawn', spawn .. ':' .. int(base) .. ':' .. own)
  end
  if not record[1] then
    redis.call('HSET', children, 'pending', 0, 'failed', 0, 'failures', 0)
  end
  redis.call('HSET', children, 'count', int(base + added), 'from', int(base))
  redis.call('HINCRBY', children, 'pending', added)
  local wait = int(base) .. ';' .. int(added) .. ';' .. waitKey
  redis.call('HSET', jobKey(id), 'waits', waits == '' and wait or waits .. '\\n' .. wait)
  for i = 8, #ARGV, PARTS do
    local isOwn = ARGV[i + 8] == own and ARGV[i + 9] == id
    storeFlowJob(ARGV, i, isOwn and int(base + tonumber(ARGV[i + 10])) or ARGV[i + 10], true)
  end
end

if isAdded == 0 and spawn ~= '' then
  redis.call('UNLINK', key('spawn:' .. spawn))
end
redis.call('DEL', lockKey(id))
local isLaneFreed = leaveActive(id, job[3])
if not cancelIfAsked(id, ARGV[7]) then
  if ARGV[7] ~= '' then
    recordAttempt(id, 'suspended', ARGV[7])
  end
  redis.call('HSET', jobKey(id), 'releaseDelay', 0)
  local left = redis.call('HMGET', children, 'pending', 'failed', 'failedBy', 'count')
  if left[2] and left[2] ~= '0' then
    local function failureAt(place)
      local child = redis.call('HMGET', children, 's:' .. place, 'p:' .. place, 'j:' .. place, 'q:' .. place, 'v:' .. place)
      return child[1] == 'failed' and child[2] == 'fail' and child
    end
    local cause = failureAt(left[3] or '0')
    local place = 0
    -- That one may have been retried since.
    while not cause and place < tonumber(left[4]) do
      cause = failureAt(place)
      place = place + 1
    end
    failByChild(id, cause[3], cause[4], cause[5])
  elseif left[1] and left[1] ~= '0' then
    waitForChildren(id)
  else
    stopWaiting(id, 0)
  end
end
local state = redis.call('HMGET', jobKey(id), 'state', 'meta')
wakeAll()
if isLaneFreed then
  wake()
end
wakeFreed()
-- Its own retention may have deleted it, which happens to no job that goes on.
return { 'settled', state[1] or state[2] and 'waiting' or job[1] and 'cancelled' or 'failed', isAdded }
`,
  },
).withReturnType<readonly [outcome: string, ...detail: ReadonlyArray<string | number>]>();

/**
 * ARGV: prefix, id, the first place, how many places, '1' to read the jobs too. Returns the number of places, how many are
 * empty, how many children are pending and how many failed, then per child its place, queue, id, failure policy, state,
 * result or reason, error, and its job as `readJob` returns it.
 */
export const readChildren = Redis.script(
  (prefix: string, id: string, from: number, limit: number, withJobs: boolean) => [
    prefix,
    prefix,
    id,
    from,
    limit,
    withJobs ? '1' : '0',
  ],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${READ_JOB}
local children = childrenKey(ARGV[2])
local own = redis.call('HMGET', children, 'count', 'holes', 'pending', 'failures')
local count, failures = tonumber(own[1] or '0'), own[4]
if not failures then
  -- An older version stored it, without that.
  failures = 0
  for place = 0, count - 1 do
    if redis.call('HGET', children, 's:' .. place) == 'failed' then
      failures = failures + 1
    end
  end
end
local result = { count, tonumber(own[2] or '0'), tonumber(own[3] or '0'), tonumber(failures) }
local from = tonumber(ARGV[3])
for place = from, math.min(count, from + tonumber(ARGV[4])) - 1 do
  local child = redis.call('HMGET', children,
    'q:' .. place, 'j:' .. place, 'p:' .. place, 's:' .. place, 'v:' .. place, 'e:' .. place)
  if child[1] then
    local job = {}
    if ARGV[5] == '1' then
      within(child[1], function()
        job = readJob(child[2])
      end)
    end
    result[#result + 1] = { place, child[1], child[2], child[3], child[4], child[5] or '', child[6] or '', job }
  end
end
return result
`,
  },
).withReturnType<
  readonly [
    count: number,
    holes: number,
    pending: number,
    failures: number,
    ...children: ReadonlyArray<ReadonlyArray<unknown>>,
  ]
>();

/** ARGV: prefix, id. Returns a `DetachResult`. */
export const detachChild = Redis.script((prefix: string, id: string) => [prefix, prefix, id], {
  numberOfKeys: 1,
  lua: `${PRELUDE}
local id = ARGV[2]
if redis.call('EXISTS', jobKey(id)) == 0 then
  return 'not-found'
end
local link = parentOf(id)
if not link[1] then
  return 'no-parent'
end
withParent(id, link, nil, function(parentId, place)
  dropRecord(parentId, place)
  stopIfDone(parentId)
end)
dropLink(id, link)
return 'detached'
`,
}).withReturnType<string>();

/**
 * ARGV: prefix, id, the first place, how many places. Removes the children at these places that are pending, with the jobs
 * below them, unless one of them is active. Returns {'removed', how many children, the next place or -1}, or what
 * `suspend` does for a spawn that is not in place yet.
 */
export const removePendingChildren = Redis.script(
  (prefix: string, id: string, from: number, limit: number) => [prefix, prefix, id, from, limit],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${STATE_OF}${REMOVE_JOB}${TREE}${FLOWS}
local id, from, limit = ARGV[2], tonumber(ARGV[3]), tonumber(ARGV[4])
local _, own = splitPrefix()
local children = childrenKey(id)
local record = redis.call('HMGET', children, 'count', 'spawn')
local busy = unfinishedSpawn(record[2])
if busy then
  return busy
end
local count = tonumber(record[1] or '0')
local removed = 0
for place = from, math.min(count, from + limit) - 1 do
  local child = redis.call('HMGET', children, 'q:' .. place, 'j:' .. place, 's:' .. place)
  if child[3] == 'pending' then
    local jobs = {}
    within(child[1], function()
      local link = parentOf(child[2])
      if link[1] == own and link[2] == id then
        jobs = treeOf(child[2])
      end
    end)
    local isLeft = #jobs == 0
    for _, job in ipairs(jobs) do
      within(job[1], function()
        job.state = stateOf(job[2])
        isLeft = isLeft or isRunning(job[2], job.state)
      end)
    end
    if not isLeft then
      dropUnplaced(jobs)
      -- From the top, so that nothing is settled for the jobs that go away with it.
      dropRecord(id, place)
      for _, job in ipairs(jobs) do
        within(job[1], function()
          removeJob(job[2], job.state)
        end)
      end
      removed = removed + 1
    end
  end
end
stopIfDone(id)
return { 'removed', removed, from + limit < count and from + limit or -1 }
`,
  },
).withReturnType<readonly [outcome: string, ...detail: ReadonlyArray<string | number>]>();
