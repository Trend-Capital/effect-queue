/**
 * What scripts need to keep to a queue's own limits, on top of the `PRELUDE`.
 *
 * All of it is in the queue's `meta`. A script looks at one field first, `limits`, which is only there while a limit is set
 * or claims are stopped: concurrency, rate and window (ms), separated by semicolons and each empty if not set. The rest is
 * `stoppedUntil`, and of the rate's current window `rateStartedAt` and `rateCount`.
 */
export const LIMITS = `
-- How long until the queue's rate limits let a job be claimed: 0 if they do now. Then, if there is a rate, how many jobs its
-- window has room for, when that began and how many it had.
local function rateIn(limits)
  local max, duration = string.match(limits, '^%d*;(%d*);(%d*)$')
  local state = redis.call('HMGET', key('meta'), 'stoppedUntil', 'rateStartedAt', 'rateCount')
  local wait = math.max(0, tonumber(state[1] or '0') - now)
  if max == '' then
    return wait
  end
  local startedAt, count = tonumber(state[2] or '0'), tonumber(state[3] or '0')
  local endsAt = startedAt + tonumber(duration)
  if now < startedAt or now >= endsAt then
    startedAt, count = now, 0
  end
  local left = tonumber(max) - count
  if left <= 0 then
    wait = math.max(wait, endsAt - now)
  end
  return wait, left, startedAt, count
end

-- Stops all claims for a time, unless they are stopped for longer.
local function stopClaims(duration)
  local stoppedUntil = tonumber(redis.call('HGET', key('meta'), 'stoppedUntil') or '0')
  redis.call('HSET', key('meta'), 'stoppedUntil', int(math.max(stoppedUntil, now + duration)))
  redis.call('HSETNX', key('meta'), 'limits', ';;')
end

-- Wakes a worker once jobs are no longer active, if the queue has a concurrency and work that it may have held back. A
-- script that takes jobs out of 'active' has to call this, unless it claims next, because nothing else wakes a worker for
-- them.
local function wakeFreed()
  local meta = redis.call('HMGET', key('meta'), 'limits', 'awaitedDue', 'laneTurn')
  if not meta[1] or string.sub(meta[1], 1, 1) == ';' then
    return
  end
  local nextDue = redis.call('ZRANGE', key('delayed'), 0, 0, 'WITHSCORES')[2]
  if meta[3] then
    nextDue = lanes().nextDueAfter(nextDue)
  end
  if redis.call('EXISTS', key('ready'), key('lane-turns')) > 0 or nextDue and (textOf(nextDue) ~= meta[2] or tonumber(nextDue) <= now) then
    wake()
  end
end
`;
