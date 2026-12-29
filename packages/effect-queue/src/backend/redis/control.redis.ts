import { Effect } from 'effect';
import { Redis } from 'effect/persistence';
import { JobState } from '../../job/job.type.ts';
import { REMOVED_REASON, sumBatches, whole } from '../backend.util.ts';
import type {
  CleanableState,
  ControlOperations,
  EditResult,
  PromoteResult,
  RemoveResult,
  RetryResult,
} from '../contract/control.type.ts';
import type { QueueBackendError } from '../queue-backend.service.ts';
import { PLACE_DUE, PRELUDE, TREE } from '../redis.lua.ts';
import type { RedisInternals } from './internal.redis.ts';
import { packStoredTags } from './internal.redis.ts';

/** Jobs that one script changes: a few milliseconds of the server's time. */
const BATCH = 250;
/** Finished jobs that one script deletes, which is less work for each. */
const CLEAN_BATCH = 1_000;

/** `stateOf(id)` returns a job's state and its `meta` field, or nothing when there is no such job. */
export const STATE_OF = `
local function stateOf(id)
  local job = redis.call('HMGET', jobKey(id), 'state', 'meta')
  if job[2] then
    return job[1] or 'waiting', job[2]
  end
end
`;

export const REMOVE_JOB = `
-- Deletes a job that is not active, and all that belongs to it.
local function removeJob(id, state)
  local job = redis.call('HMGET', jobKey(id), 'dedup', 'awaited', 'meta')
  leaveList(id, state, job[3])
  settleKey(id, job[1], true)
  local link = parentOf(id)
  deleteJob(id)
  emit('removed', id, nil)
  answer(id, job[2], 'removed')
  settleParent(id, link, 'failed', '${REMOVED_REASON}')
end
`;

const PROMOTE_JOB = `
-- Puts a delayed job in line. The caller wakes the workers.
local function promoteJob(id)
  redis.call('ZREM', key('delayed'), id)
  redis.call('HSET', jobKey(id), 'processAt', int(now))
  toReady(id)
  emit('added', id, nil)
end
`;

const RETRY_JOB = `
-- Takes a job out of its list, and from its holder if it has one, and makes it as if it had never run.
local function reset(id, state)
  local meta = (state == 'active' or state == 'waiting') and redis.call('HGET', jobKey(id), 'meta')
  if state == 'active' then
    redis.call('DEL', lockKey(id))
    if leaveActive(id, meta) then
      wake()
    end
  else
    leaveList(id, state, meta)
  end
  redis.call('HDEL', jobKey(id), 'made', 'stalls', 'finishedAt', 'cancel', 'result', 'error')
  if state == 'cancelled' then
    redis.call('HDEL', jobKey(id), 'failedReason')
  end
  local job = redis.call('HMGET', jobKey(id), 'started', 'meta', 'waits')
  if job[1] then
    local _, waits = string.gsub(job[3] and job[3] .. '\\n' or '', '\\n', '')
    local options, tags = string.gsub(job[2], ';before=[^;]*', ''), ''
    local tagsAt = string.find(options, ';tags=', 1, true)
    if tagsAt then
      options, tags = string.sub(options, 1, tagsAt - 1), string.sub(options, tagsAt)
    end
    redis.call('HSET', jobKey(id), 'meta', options .. ';before=' .. int(tonumber(job[1]) - waits) .. tags)
  end
end

-- Makes the parent of a finished job that is retried wait for it again.
local function reopenParent(id)
  withParent(id, parentOf(id), false, function(parentId, place, _, record)
    local parentState = redis.call('HGET', jobKey(parentId), 'state') or 'waiting'
    if record == 'completed' and (parentState == 'waiting' or parentState == 'delayed' or parentState == 'active') then
      -- It has been given the results of its children, and may be reading them.
      return
    end
    local children = childrenKey(parentId)
    local own = redis.call('HMGET', children, 'from', 'p:' .. place)
    local isCause = record == 'failed' and own[2] == 'fail'
    if not isCause and tonumber(place) < tonumber(own[1] or '0') then
      -- Its outcome was used, before the handler of the parent added the children that it waits for now.
      return
    end
    redis.call('HSET', children, 's:' .. place, 'pending')
    redis.call('HDEL', children, 'v:' .. place, 'e:' .. place)
    redis.call('HINCRBY', children, 'pending', 1)
    if record == 'failed' then
      countFailures(children, -1)
    end
    local isReopened = isCause and redis.call('HINCRBY', children, 'failed', -1) == 0 and parentState == 'failed'
    if string.find(prefix, '{~for/', 1, true) then
      isReopened = parentState ~= 'waiting-children'
    end
    if isReopened then
      reset(parentId, parentState)
      waitForChildren(parentId)
      reopenParent(parentId)
    end
  end)
end

-- Lets a job run although children have failed it, if none of those is there any more to be retried. Returns false if one
-- is. It finds their failures among the outcomes then, as if they had been added with 'ignore'.
local function excuseGoneChildren(id)
  local children = childrenKey(id)
  local _, own = splitPrefix()
  local excused = {}
  for place = 0, tonumber(redis.call('HGET', children, 'count')) - 1 do
    local child = redis.call('HMGET', children, 's:' .. place, 'p:' .. place, 'q:' .. place, 'j:' .. place)
    if child[1] == 'failed' and child[2] == 'fail' then
      local isThere = string.sub(child[3], 1, 4) == '~to/'
      within(child[3], function()
        local link = parentOf(child[4])
        isThere = isThere or (link[1] == own and link[2] == id)
      end)
      if isThere then
        return false
      end
      excused[#excused + 1] = place
    end
  end
  for _, place in ipairs(excused) do
    redis.call('HSET', children, 'p:' .. place, 'ignore')
  end
  redis.call('HSET', children, 'failed', 0)
  return true
end

-- Returns a RetryResult. The caller wakes the workers. Without isByHand, a job that a child has failed stays as it is.
local function retryJob(id, isByHand)
  local state = stateOf(id)
  if not state then
    return 'not-found'
  elseif state ~= 'completed' and state ~= 'failed' and state ~= 'cancelled' then
    return 'unfinished'
  end
  local children = redis.call('HMGET', childrenKey(id), 'pending', 'failed')
  if children[2] and children[2] ~= '0' and not (isByHand and excuseGoneChildren(id)) then
    return 'failed-by-child'
  end
  reset(id, state)
  if children[1] and children[1] ~= '0' then
    waitForChildren(id)
  else
    toReady(id)
    emit('added', id, nil)
  end
  reopenParent(id)
  return 'retried'
end
`;

/** ARGV: prefix, id. Returns a `PromoteResult`. */
const promoteScript = Redis.script((prefix: string, id: string) => [prefix, prefix, id], {
  numberOfKeys: 1,
  lua: `${PRELUDE}${STATE_OF}${PROMOTE_JOB}
local state = stateOf(ARGV[2])
if not state then
  return 'not-found'
elseif state ~= 'delayed' then
  return 'not-delayed'
end
promoteJob(ARGV[2])
wake()
return 'promoted'
`,
}).withReturnType<string>();

/** ARGV: prefix, id, delayMs. Returns an `EditResult`. */
const changeDelayScript = Redis.script((prefix: string, id: string, delayMs: number) => [prefix, prefix, id, delayMs], {
  numberOfKeys: 1,
  lua: `${PRELUDE}${STATE_OF}${PLACE_DUE}
local id = ARGV[2]
local state = stateOf(id)
if not state then
  return 'not-found'
elseif state == 'active' then
  return 'active'
elseif state == 'waiting-children' then
  redis.call('HSET', jobKey(id), 'releaseDelay', ARGV[3])
elseif state == 'waiting' or state == 'delayed' then
  local delay = placeDue(id, tonumber(ARGV[3]))
  if delay > 0 then
    emit('delayed', id, int(delay))
  elseif state == 'delayed' then
    emit('added', id, nil)
  end
  wake()
else
  return 'finished'
end
return 'changed'
`,
}).withReturnType<string>();

/** ARGV: prefix, id, priority. Returns an `EditResult`. */
const changePriorityScript = Redis.script(
  (prefix: string, id: string, priority: number) => [prefix, prefix, id, priority],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${STATE_OF}
local id = ARGV[2]
local state, meta = stateOf(id)
if not state then
  return 'not-found'
elseif state == 'active' then
  return 'active'
elseif state == 'completed' or state == 'failed' or state == 'cancelled' then
  return 'finished'
end
meta = string.gsub(meta, '^%d+', ARGV[3])
redis.call('HSET', jobKey(id), 'meta', meta)
if state == 'waiting' then
  toReady(id, meta)
elseif state ~= 'delayed' then
  redis.call('ZADD', key(state), scoreIn(meta), id)
end
return 'changed'
`,
  },
).withReturnType<string>();

/** ARGV: prefix, id, data, then what `packStoredTags` writes if the tags are to be replaced. Returns an `EditResult`. */
const updatePayloadScript = Redis.script(
  (prefix: string, id: string, data: string, tags: ReadonlyArray<string>) => [prefix, prefix, id, data, ...tags],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${STATE_OF}
local state, old = stateOf(ARGV[2])
if not state then
  return 'not-found'
elseif state == 'active' then
  return 'active'
end
redis.call('HSET', jobKey(ARGV[2]), 'data', ARGV[3])
if ARGV[4] then
  local meta = string.gsub(old, ';tags=[^;]*', '') .. ARGV[4]
  if meta ~= old then
    unindexJob(ARGV[2], old)
    indexJob(ARGV[2], meta)
    redis.call('HSET', jobKey(ARGV[2]), 'meta', meta)
  end
end
return 'changed'
`,
  },
).withReturnType<string>();

/** ARGV: prefix, id, '1' to remove the jobs below it too. Returns a `RemoveResult`. */
const removeScript = Redis.script(
  (prefix: string, id: string, hasChildren: boolean) => [prefix, prefix, id, hasChildren ? '1' : '0'],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${STATE_OF}${REMOVE_JOB}${TREE}
local id = ARGV[2]
if not stateOf(id) then
  return 'not-found'
end
local _, own = splitPrefix()
local jobs = ARGV[3] == '1' and treeOf(id) or { { own, id } }
for _, job in ipairs(jobs) do
  local isKept
  within(job[1], function()
    job.state = stateOf(job[2])
    isKept = job.state == 'active' or (ARGV[3] == '1' and isCarriedOver(job[2]))
  end)
  if isKept then
    return 'active'
  end
end
dropUnplaced(jobs)
-- From the top, so that a parent is not failed by the children that are removed with it.
for _, job in ipairs(jobs) do
  within(job[1], function()
    removeJob(job[2], job.state)
  end)
end
return 'removed'
`,
  },
).withReturnType<string>();

/** ARGV: prefix, then ids. Returns a `RemoveResult` for each. */
const removeManyScript = Redis.script((prefix: string, ids: ReadonlyArray<string>) => [prefix, prefix, ...ids], {
  numberOfKeys: 1,
  lua: `${PRELUDE}${STATE_OF}${REMOVE_JOB}
local results = {}
for i = 2, #ARGV do
  local state = stateOf(ARGV[i])
  if not state then
    results[i - 1] = 'not-found'
  elseif state == 'active' then
    results[i - 1] = 'active'
  else
    removeJob(ARGV[i], state)
    results[i - 1] = 'removed'
  end
end
return results
`,
}).withReturnType<ReadonlyArray<string>>();

/** ARGV: prefix, id. Returns a `RetryResult`. */
const retryJobScript = Redis.script((prefix: string, id: string) => [prefix, prefix, id], {
  numberOfKeys: 1,
  lua: `${PRELUDE}${STATE_OF}${RETRY_JOB}
local result = retryJob(ARGV[2], true)
if result == 'retried' then
  wake()
end
return result
`,
}).withReturnType<string>();

/**
 * ARGV: prefix, state, the score to go on after (or empty), the highest score to look at (or empty for the last there is),
 * how many jobs. Returns how many were retried, 1 if there are no more, the score to go on after, the highest, and how many a
 * failed child kept from it.
 *
 * A job that fails again meanwhile gets a higher score than any there was, so it is not retried twice.
 */
const retryJobsScript = Redis.script(
  (prefix: string, state: string, after: string, last: string, count: number) => [
    prefix,
    prefix,
    state,
    after,
    last,
    count,
  ],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${STATE_OF}${RETRY_JOB}
local list, after, last, size = key(ARGV[2]), ARGV[3], ARGV[4], tonumber(ARGV[5])
if last == '' then
  last = textOf(redis.call('ZREVRANGE', list, 0, 0, 'WITHSCORES')[2])
  if not last then
    return { 0, 1, '', '', 0 }
  end
end
local page = redis.call(
  'ZRANGEBYSCORE', list, after == '' and '-inf' or '(' .. after, last, 'WITHSCORES', 'LIMIT', 0, size)
local count, held = 0, 0
for i = 1, #page, 2 do
  -- Retrying one before it may have moved it on already: a parent goes back to waiting for its child.
  if stateOf(page[i]) == ARGV[2] then
    if retryJob(page[i]) == 'retried' then
      count = count + 1
    else
      held = held + 1
    end
  end
  after = textOf(page[i + 1])
end
if count > 0 then
  wake()
end
return { count, #page < size * 2 and 1 or 0, after, last, held }
`,
  },
).withReturnType<readonly [count: number, isLast: number, after: string, last: string, held: number]>();

type WalkAction = 'promote' | 'drain' | 'clean';

/** A list of jobs that wait: that of a state, or the waiting jobs of all lanes, which are not in that of theirs. */
type WalkedList = Exclude<CleanableState, JobState.WAITING> | 'ready' | 'laned';

/**
 * Where a walk through a list is. It keeps to the jobs that were dispatched before it began, as the counters of that moment
 * tell, and goes on after the last job that it left in the list, by its score. So jobs that come and go do not throw it
 * off.
 */
type WalkPosition = readonly [
  id: string,
  score: string,
  /** Delayed jobs only: the last due time there was, so that later ones do not keep the walk going. */
  last: string,
  sequence: string | number,
  lifo: string | number,
  startedAt: string | number,
];

const WALK_START: WalkPosition = ['', '', '', '', '', ''];

/**
 * Goes through a list of jobs that wait. A page of a list that is in order of priority has the jobs of one: those that the
 * walk is about have scores next to each other, with the LIFO jobs dispatched since before them and the others after them.
 *
 * ARGV: prefix, a `WalkedList`, a `WalkAction`, a `WalkPosition`, for `clean` the age, how many jobs to look at, and how many to
 * change at most. Returns how many it changed, 1 if there are no more, and the new position.
 */
const walkScript = Redis.script(
  (
    prefix: string,
    list: WalkedList,
    action: WalkAction,
    position: WalkPosition,
    olderThanMs: number,
    size: number,
    limit: number,
  ) => [prefix, prefix, list, action, ...position, olderThanMs, size, limit],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${STATE_OF}${REMOVE_JOB}${PROMOTE_JOB}
local state, action, lastId, lastScore, lastDue = ARGV[2], ARGV[3], ARGV[4], ARGV[5], ARGV[6]
local sequence, lifo, startedAt = tonumber(ARGV[7]), tonumber(ARGV[8]), tonumber(ARGV[9])
local size, limit = tonumber(ARGV[11]), tonumber(ARGV[12])
local counters = redis.call('HMGET', key('meta'), 'sequence', 'lifo')
local highest, lowest = tonumber(counters[1] or '0'), tonumber(counters[2] or '0')
if not startedAt then
  sequence, lifo, startedAt = highest, lowest, now
end
local createdBefore = action == 'clean' and startedAt - tonumber(ARGV[10]) or math.huge

local list = key(state)
if state == 'ready' or state == 'laned' then
  state = 'waiting'
end
local page, isLast = {}, true
if state == 'delayed' then
  if lastDue == '' then
    lastDue = textOf(redis.call('ZREVRANGE', list, 0, 0, 'WITHSCORES')[2]) or ''
  end
  local from, offset = lastScore == '' and '-inf' or lastScore, 0
  if lastId ~= '' and textOf(redis.call('ZSCORE', list, lastId)) == lastScore then
    -- Many jobs can be due at one time. If that one has moved, they are looked at again.
    offset = redis.call('ZRANK', list, lastId) + 1 - redis.call('ZCOUNT', list, '-inf', '(' .. lastScore)
  end
  if lastDue ~= '' then
    page = redis.call('ZRANGEBYSCORE', list, from, lastDue, 'WITHSCORES', 'LIMIT', offset, size)
  end
  isLast = #page < size * 2
else
  -- Each round is a priority that the walk has nothing in, or its page.
  for _ = 1, size do
    local first = redis.call(
      'ZRANGEBYSCORE', list, lastScore == '' and '-inf' or '(' .. lastScore, '+inf', 'WITHSCORES', 'LIMIT', 0, 1)[2]
    isLast = not first
    if isLast then
      break
    end
    local base = math.floor((tonumber(first) - lowest) / 4294967296) * 4294967296
    page = redis.call('ZRANGEBYSCORE', list, int(math.max(tonumber(first), base + lifo)), int(base + sequence),
      'WITHSCORES', 'LIMIT', 0, size)
    if #page < size * 2 then
      -- The next priority is the next to look at, whatever becomes of these.
      lastScore = int(base + highest)
    end
    if #page > 0 then
      break
    end
  end
end
local isPageLast = #page < size * 2
local function leave(id, score)
  if state == 'delayed' or not isPageLast then
    lastId, lastScore = id, textOf(score)
  end
end
local count = 0
for i = 1, #page, 2 do
  local id = page[i]
  local current, meta = stateOf(id)
  if current ~= state then
    -- What was done to one before it has moved it on, unless the list is wrong.
    if redis.call('ZSCORE', list, id) then
      leave(id, page[i + 1])
    end
  else
    local place, createdAt = string.match(meta, '^%d+;(%-?%d+);(%d+)')
    place = tonumber(place)
    local isDue = tonumber(createdAt) <= createdBefore and (place < 0 and place >= lifo or place > 0 and place <= sequence)
    if isDue and action == 'promote' then
      -- One that has run since it began was put back for later by its worker.
      isDue = tonumber(redis.call('HGET', jobKey(id), 'processedAt') or '0') <= startedAt
    end
    if not isDue then
      leave(id, page[i + 1])
    else
      if action == 'promote' then
        promoteJob(id)
      else
        local dedup = action == 'drain' and redis.call('HGET', jobKey(id), 'dedup')
        if dedup and redis.call('HGET', dedupKey(dedup), 'job') == id then
          local next = redis.call('HMGET', dedupKey(dedup), 'nextId', 'nextAwaited')
          freeKey(dedup)
          if next[1] then
            redis.call('HDEL', key('kept'), next[1])
          end
          if next[2] then
            passWaits(next[1], next[2])
          end
        end
        removeJob(id, state)
      end
      count = count + 1
      if count == limit then
        break
      end
    end
  end
end
if count > 0 and action == 'promote' then
  wake()
end
return { count, isLast and 1 or 0, lastId, lastScore, lastDue, int(sequence), int(lifo), int(startedAt) }
`,
  },
).withReturnType<readonly [count: number, isLast: number, ...WalkPosition]>();

/**
 * ARGV: prefix, state, the lowest score to keep (or empty), the age, how many jobs. Deletes the jobs that ended at least that
 * long ago. Returns how many, and the lowest score to keep.
 */
const cleanFinishedScript = Redis.script(
  (prefix: string, state: string, keepFrom: string, olderThanMs: number, count: number) => [
    prefix,
    prefix,
    state,
    keepFrom,
    olderThanMs,
    count,
  ],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}
local list, keepFrom = key(ARGV[2]), ARGV[3]
if keepFrom == '' then
  keepFrom = int((now - tonumber(ARGV[4]) + 1) * 1000)
end
local ids = redis.call('ZRANGEBYSCORE', list, '-inf', '(' .. keepFrom, 'LIMIT', 0, ARGV[5])
dropOldest(list, ids)
return { #ids, keepFrom }
`,
  },
).withReturnType<readonly [count: number, keepFrom: string]>();

export function controlOperations({ prefixOf, redis, run }: RedisInternals): ControlOperations {
  const promote = redis.eval(promoteScript);
  const changeDelay = redis.eval(changeDelayScript);
  const changePriority = redis.eval(changePriorityScript);
  const updatePayload = redis.eval(updatePayloadScript);
  const remove = redis.eval(removeScript);
  const removeMany = redis.eval(removeManyScript);
  const retryJob = redis.eval(retryJobScript);
  const retryJobs = redis.eval(retryJobsScript);
  const walk = redis.eval(walkScript);
  const cleanFinished = redis.eval(cleanFinishedScript);

  /** Walks through a list of jobs once. Returns how many it changed, and when it began, for another walk like it. */
  function walkThrough(
    queue: string,
    list: WalkedList,
    action: WalkAction,
    { from = WALK_START, limit = Infinity, olderThanMs = 0 } = {},
  ): Effect.Effect<{ readonly count: number; readonly from: WalkPosition }, QueueBackendError> {
    return Effect.suspend(() => {
      let position = from;
      return sumBatches((done) =>
        run(
          walk(prefixOf(queue), list, action, position, olderThanMs, BATCH, Math.min(BATCH, limit - done)),
          `${action} jobs`,
        ).pipe(
          Effect.map(([count, isLast, ...next]) => {
            position = next;
            return { count, isLast: isLast === 1 || done + count >= limit };
          }),
        ),
      ).pipe(Effect.map((count) => ({ count, from: ['', '', '', position[3], position[4], position[5]] })));
    });
  }

  /** Walks through the jobs in these states until none is left: removing a child can put its parent behind the walk. */
  function removeAll(
    queue: string,
    states: ReadonlyArray<CleanableState>,
    action: WalkAction,
    { limit = Infinity, olderThanMs = 0 } = {},
  ): Effect.Effect<number, QueueBackendError> {
    return Effect.suspend(() => {
      let from = WALK_START;
      return sumBatches((done) =>
        Effect.gen(function* () {
          let count = 0;
          for (const list of states.flatMap(listsOf)) {
            if (done + count >= limit) {
              break;
            }
            const walked = yield* walkThrough(queue, list, action, { from, olderThanMs, limit: limit - done - count });
            count += walked.count;
            from = walked.from;
          }
          return { count, isLast: count === 0 || done + count >= limit };
        }),
      );
    });
  }

  return {
    promote: (queue, id) =>
      run(promote(prefixOf(queue), id), 'promote a job').pipe(Effect.map((result) => result as PromoteResult)),

    changeDelay: (queue, id, delayMs) =>
      run(changeDelay(prefixOf(queue), id, whole(delayMs)), 'change the delay of a job').pipe(
        Effect.map((result) => result as EditResult),
      ),

    changePriority: (queue, id, priority) =>
      run(changePriority(prefixOf(queue), id, Math.floor(priority)), 'change the priority of a job').pipe(
        Effect.map((result) => result as EditResult),
      ),

    updatePayload: (queue, id, data, tags) =>
      run(
        updatePayload(prefixOf(queue), id, data, tags === undefined ? [] : [packStoredTags(tags)]),
        'update the payload of a job',
      ).pipe(Effect.map((result) => result as Exclude<EditResult, 'finished'>)),

    remove: (queue, id, { children = false } = {}) =>
      run(remove(prefixOf(queue), id, children), 'remove a job').pipe(Effect.map((result) => result as RemoveResult)),

    removeMany: (queue, ids) => {
      const batches = Array.from({ length: Math.ceil(ids.length / BATCH) }, (_, i) =>
        ids.slice(i * BATCH, (i + 1) * BATCH),
      );
      return Effect.forEach(batches, (batch) => run(removeMany(prefixOf(queue), batch), 'remove jobs')).pipe(
        Effect.map((results) => results.flat() as ReadonlyArray<RemoveResult>),
      );
    },

    retryJob: (queue, id) =>
      run(retryJob(prefixOf(queue), id), 'retry a job').pipe(Effect.map((result) => result as RetryResult)),

    retryJobs: (queue, { limit = Infinity, state }) =>
      Effect.suspend(() => {
        let after = '';
        let last = '';
        let isHeld = false;
        let hasRetried = false;
        return limit <= 0
          ? Effect.succeed(0)
          : sumBatches((done) =>
              run(
                retryJobs(prefixOf(queue), state, after, last, Math.min(BATCH, Math.floor(limit) - done)),
                'retry jobs',
              ).pipe(
                Effect.map((reply) => {
                  const [count, isPassOver, , , held] = reply;
                  [, , after, last] = reply;
                  hasRetried ||= count > 0;
                  isHeld ||= held > 0;
                  // The child that keeps a parent from it may have been retried after the parent's turn.
                  const isRepeated = isPassOver === 1 && hasRetried && isHeld;
                  if (isRepeated) {
                    after = '';
                    hasRetried = false;
                    isHeld = false;
                  }
                  return { count, isLast: (isPassOver === 1 && !isRepeated) || done + count >= limit };
                }),
              ),
            );
      }),

    promoteAll: (queue) => Effect.map(walkThrough(queue, JobState.DELAYED, 'promote'), ({ count }) => count),

    drain: (queue, { delayed = false }) =>
      removeAll(queue, delayed ? [JobState.DELAYED, JobState.WAITING] : [JobState.WAITING], 'drain'),

    clean: (queue, { limit = Infinity, olderThanMs, state }) => {
      if (limit <= 0) {
        return Effect.succeed(0);
      }
      const age = whole(olderThanMs);
      if (state === JobState.WAITING || state === JobState.DELAYED || state === JobState.WAITING_CHILDREN) {
        return removeAll(queue, [state], 'clean', { olderThanMs: age, limit: Math.floor(limit) });
      }
      return Effect.suspend(() => {
        let keepFrom = '';
        return sumBatches((done) => {
          const size = Math.min(CLEAN_BATCH, Math.floor(limit) - done);
          return run(cleanFinished(prefixOf(queue), state, keepFrom, age, size), 'clean jobs').pipe(
            Effect.map((reply) => {
              keepFrom = reply[1];
              return { count: reply[0], isLast: reply[0] < size || done + reply[0] >= limit };
            }),
          );
        });
      });
    },

    // Not a script: it is one command.
    trimEvents: (queue, count) =>
      run(redis.send<number>('XTRIM', `${prefixOf(queue)}events`, 'MAXLEN', String(whole(count))), 'trim events').pipe(
        Effect.map(Number),
      ),
  };
}

function listsOf(state: CleanableState): ReadonlyArray<WalkedList> {
  return state === JobState.WAITING ? ['ready', 'laned'] : [state];
}
