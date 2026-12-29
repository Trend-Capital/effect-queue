/** Lanes that one script puts in their place, at most: a few milliseconds of the server's time. */
export const LANE_BATCH = 500;

/**
 * Lanes, as `LaneOperations` describes them. This is a part of the `PRELUDE`, because every way in and out of the waiting and
 * the active jobs goes through it.
 *
 * Its functions are made when a script first calls `lanes()`, so that a script which meets no lane pays for one function.
 * A queue without waiting or active jobs in lanes has no `laneTurn` in its `meta`, and reads nothing else for them.
 *
 * Keys under the prefix, where <name> is a lane as it was given:
 *   lane:<name>   zset  the waiting jobs of a lane, scored like ready, which has only those without one
 *   laned         zset  the waiting jobs of all lanes, scored like ready
 *   lanes         zset  the lanes that have waiting jobs, all scored 0, so sorted by name
 *   lane-turns    zset  the lanes that a job can be claimed from, scored by their turn: a claim takes the lowest
 *   lane-clock    zset  the lanes with waiting jobs that a stop or their rate holds back, scored by when it ends (ms)
 *   lane-active   hash  the number of active jobs per lane that has any
 *   lane-settings hash  what was set for a lane: '1' if it is paused or '0', then a semicolon and its limits, if it has any
 *                       of its own, written like `limits` in meta
 *   lane-rates    hash  <stopped until>;<start of the window of its rate>;<jobs claimed in it>;<its end>, until both are over.
 *                       A longer rate that is set later leaves that end as it is
 *   lane-ends     zset  the lanes in lane-rates, scored by when that is over. The two keys expire with the last of them
 *
 * In meta: `laneTurn`, the last turn given out, `freeTurn`, that of the jobs without a lane, `laneLimits`, those of the lanes
 * that have none of their own, and `laneWalk`, the last lane that has been put in its place since these have changed.
 */
export const LANES = `
-- The lane that a job's meta or options name, or nil.
local function laneIn(meta)
  if not string.find(meta, ';lane=', 1, true) then
    return nil
  end
  local packed = string.match(meta, ';lane=([^;]*)')
  return (string.gsub(packed, '%%(%x%x)', function(code)
    return string.char(tonumber(code, 16))
  end))
end

local laneFunctions
local function lanes()
  if laneFunctions then
    return laneFunctions
  end
  local call = redis.call
  local function waitingKey(name) return prefix .. 'lane:' .. name end

  -- By queue: the limits of the lanes that have none of their own.
  local sharedLimits = {}

  local function read(name)
    local settings = call('HGET', key('lane-settings'), name)
    local limits = settings and string.match(settings, '^%d;(.*)$')
    local lane = { name = name, ownLimits = limits, isPaused = settings and string.sub(settings, 1, 1) == '1' }
    if not limits then
      sharedLimits[prefix] = sharedLimits[prefix] or call('HGET', key('meta'), 'laneLimits') or ';;'
      limits = sharedLimits[prefix]
    end
    local concurrency, max, duration = string.match(limits, '^(%d*);(%d*);(%d*)$')
    lane.concurrency, lane.max, lane.duration = tonumber(concurrency), tonumber(max), tonumber(duration)
    lane.active = tonumber(call('HGET', key('lane-active'), name) or '0')
    local rate = call('HGET', key('lane-rates'), name)
    local stoppedUntil, startedAt, count, endsAt = string.match(rate or '0;0;0;0', '^(%d+);(%d+);(%d+);(%d+)$')
    lane.stoppedUntil, lane.startedAt = tonumber(stoppedUntil), tonumber(startedAt)
    lane.count, lane.endsAt = tonumber(count), tonumber(endsAt)
    return lane
  end

  -- The start of the current window of its rate, the jobs claimed in it, and its end: a new one if the last one is over.
  local function windowOf(lane)
    local endsAt = math.min(lane.endsAt, lane.startedAt + lane.duration)
    if now < lane.startedAt or now >= endsAt then
      return now, 0, now + lane.duration
    end
    return lane.startedAt, lane.count, endsAt
  end

  -- How long a stop or its rate holds a lane back.
  local function delayOf(lane)
    local delay = math.max(0, lane.stoppedUntil - now)
    if lane.max then
      local _, count, endsAt = windowOf(lane)
      if count >= lane.max then
        delay = math.max(delay, endsAt - now)
      end
    end
    return delay
  end

  local function forgetRate(name)
    call('HDEL', key('lane-rates'), name)
    call('ZREM', key('lane-ends'), name)
  end

  local function storeRate(lane)
    local endsAt = lane.stoppedUntil
    if lane.count > 0 then
      endsAt = math.max(endsAt, lane.endsAt)
    end
    if endsAt <= now then
      forgetRate(lane.name)
      return
    end
    local rates, ends = key('lane-rates'), key('lane-ends')
    call('HSET', rates, lane.name, table.concat({
      int(lane.stoppedUntil), int(lane.startedAt), int(lane.count), int(lane.endsAt),
    }, ';'))
    call('ZADD', ends, int(endsAt), lane.name)
    if call('PTTL', rates) < endsAt - now then
      call('PEXPIRE', rates, int(endsAt - now))
      call('PEXPIRE', ends, int(endsAt - now))
    end
  end

  -- Puts a lane where it belongs now: behind the others if a job of it can be claimed and it has no turn yet, or was just
  -- served, or among those that time holds back, or nowhere. Returns whether it got a turn.
  local function place(lane, isServed)
    local name = lane.name
    local delay = delayOf(lane)
    local isWaiting = not lane.isPaused and call('EXISTS', waitingKey(name)) == 1
    if isWaiting and delay > 0 then
      call('ZADD', key('lane-clock'), int(now + delay), name)
    else
      call('ZREM', key('lane-clock'), name)
    end
    if isWaiting and delay == 0 and (not lane.concurrency or lane.active < lane.concurrency) then
      if not isServed and call('ZSCORE', key('lane-turns'), name) then
        return false
      end
      call('ZADD', key('lane-turns'), int(call('HINCRBY', key('meta'), 'laneTurn', 1)), name)
      return true
    end
    call('ZREM', key('lane-turns'), name)
    return false
  end

  -- For when something else than its jobs has changed.
  local function placeAnew(name)
    return place(read(name))
  end

  -- Another waiting job more or less makes no difference to a lane, unless time held it back until now.
  local function touch(name)
    local heldUntil = call('ZSCORE', key('lane-clock'), name)
    if heldUntil and tonumber(heldUntil) <= now then
      place(read(name))
    end
  end

  -- Puts a job in line in its lane, or moves it there if it is in line, which leaves the place of the lane as it is.
  local function enter(id, score, name)
    local waiting = waitingKey(name)
    call('ZADD', key('laned'), score, id)
    if call('ZADD', waiting, score, id) == 0 then
      return
    end
    if call('ZCARD', waiting) == 1 then
      call('HSETNX', key('meta'), 'laneTurn', 0)
      call('ZADD', key('lanes'), 0, name)
      place(read(name))
    else
      touch(name)
    end
  end

  -- Takes a waiting job out of its lane.
  local function leave(id, name)
    call('ZREM', key('laned'), id)
    if call('ZREM', waitingKey(name), id) == 0 then
      return
    end
    if call('EXISTS', waitingKey(name)) == 0 then
      call('ZREM', key('lanes'), name)
      call('ZREM', key('lane-turns'), name)
      call('ZREM', key('lane-clock'), name)
    else
      touch(name)
    end
  end

  -- Counts a job of a lane as active that was claimed out of turn.
  local function join(name)
    call('HSETNX', key('meta'), 'laneTurn', 0)
    call('HINCRBY', key('lane-active'), name, 1)
    place(read(name))
  end

  -- Counts a job of a lane as active no longer. Returns whether that lets the lane go on.
  local function leaveActive(name)
    if call('HINCRBY', key('lane-active'), name, -1) <= 0 then
      call('HDEL', key('lane-active'), name)
    end
    return place(read(name))
  end

  -- Stops a lane for a time, unless it is stopped for longer.
  local function stop(name, duration)
    local lane = read(name)
    lane.stoppedUntil = math.max(lane.stoppedUntil, now + duration)
    storeRate(lane)
    return place(lane)
  end

  -- Goes on with putting lanes in their place after the limits of all have changed. Returns whether there are more.
  local function walk()
    local last = call('HGET', key('meta'), 'laneWalk')
    if not last then
      return false
    end
    local names = call('ZRANGEBYLEX', key('lanes'), '(' .. last, '+', 'LIMIT', 0, ${LANE_BATCH})
    for _, name in ipairs(names) do
      placeAnew(name)
    end
    if #names < ${LANE_BATCH} then
      call('HDEL', key('meta'), 'laneWalk')
      return false
    end
    call('HSET', key('meta'), 'laneWalk', names[#names])
    return true
  end

  -- What a claim begins with: lets the lanes go on that time held back until now, and forgets what is over. Returns whether
  -- any lane has waiting or active jobs. Without them, the queue is one like any other until the next one comes.
  local function prepare()
    if call('EXISTS', key('lanes'), key('lane-active')) == 0 then
      call('HDEL', key('meta'), 'laneTurn', 'freeTurn', 'laneWalk')
      return false
    end
    for _, name in ipairs(call('ZRANGEBYSCORE', key('lane-clock'), '-inf', int(now), 'LIMIT', 0, ${LANE_BATCH})) do
      place(read(name))
    end
    for _, name in ipairs(call('ZRANGEBYSCORE', key('lane-ends'), '-inf', int(now), 'LIMIT', 0, ${LANE_BATCH})) do
      forgetRate(name)
    end
    walk()
    return true
  end

  -- When a claim can find more than now, or nil: the due time of the next delayed job, nextDue, or when the first lane is let
  -- go on that time holds back.
  local function nextDueAfter(nextDue)
    if call('HEXISTS', key('meta'), 'laneWalk') == 1 then
      return int(now)
    end
    local held = textOf(call('ZRANGE', key('lane-clock'), 0, 0, 'WITHSCORES')[2])
    if held and (not nextDue or tonumber(held) < tonumber(nextDue)) then
      return held
    end
    return nextDue
  end

  -- Takes up to count jobs from the lanes in turn and from those without one, and returns their ids.
  local function take(count)
    local ids = {}
    local free = call('ZCARD', key('ready'))
    local freeTurn = tonumber(call('HGET', key('meta'), 'freeTurn') or '0')
    while #ids < count do
      local first = call('ZRANGE', key('lane-turns'), 0, 0, 'WITHSCORES')
      local name = first[1]
      if free > 0 and (not name or freeTurn < tonumber(first[2])) then
        local popped = call('ZPOPMIN', key('ready'), name and 1 or count - #ids)
        for i = 1, #popped, 2 do
          ids[#ids + 1] = popped[i]
          free = free - 1
        end
        freeTurn = call('HINCRBY', key('meta'), 'laneTurn', 1)
        call('HSET', key('meta'), 'freeTurn', int(freeTurn))
      elseif not name then
        break
      else
        local lane = read(name)
        if delayOf(lane) > 0 or lane.isPaused or lane.concurrency and lane.active >= lane.concurrency then
          -- Its limits have changed, and walk has not come to it yet.
          place(lane)
        else
          local id = call('ZPOPMIN', waitingKey(name))[1]
          if id then
            ids[#ids + 1] = id
            call('ZREM', key('laned'), id)
            lane.active = call('HINCRBY', key('lane-active'), name, 1)
            if lane.max then
              lane.startedAt, lane.count, lane.endsAt = windowOf(lane)
              lane.count = lane.count + 1
              storeRate(lane)
            end
          end
          if call('EXISTS', waitingKey(name)) == 0 then
            call('ZREM', key('lanes'), name)
          end
          place(lane, true)
        end
      end
    end
    return ids
  end

  laneFunctions = {
    delayOf = delayOf, enter = enter, forgetRate = forgetRate, join = join, leave = leave, leaveActive = leaveActive,
    nextDueAfter = nextDueAfter, placeAnew = placeAnew, prepare = prepare, read = read, stop = stop, take = take,
    waitingKey = waitingKey, walk = walk,
  }
  return laneFunctions
end
`;
