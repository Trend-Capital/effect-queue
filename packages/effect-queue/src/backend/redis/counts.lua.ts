/**
 * `countInto(prefix, now, keep, outcomes)` adds to a queue's counts of the minute, and in all, what `outcomes` has: how many
 * jobs ended as 'c' (completed), 'f' (failed) or 'x' (cancelled). `keep` is the queue's `keepCounts`. It needs no prelude.
 */
export const COUNT_INTO = `
local function countInto(prefix, now, keep, outcomes)
  local minute = math.floor(now / 60000)
  local hour = prefix .. 'counts:' .. string.format('%.0f', math.floor(minute / 60))
  for outcome, amount in pairs(outcomes) do
    redis.call('HINCRBY', prefix .. 'counts', outcome, amount)
    if redis.call('HINCRBY', hour, minute % 60 .. outcome, amount) == amount then
      redis.call('PEXPIREAT', hour, string.format('%.0f', math.floor(minute / 60 + 1) * 3600000 + tonumber(keep)))
    end
  end
end
`;

/**
 * `dropCounts()` deletes a queue's counts per minute, and `eachCounted(f)` calls f with the start (ms) and the key of each
 * hour that may have any. To go after the prelude, whose `countEnd` writes them.
 */
export const DROP_COUNTS = `
local function eachCounted(f)
  local keep = redis.call('HGET', key('meta'), 'keepCounts')
  local since = redis.call('HGET', key('counts'), 'since')
  if keep and since then
    local first = math.max(tonumber(since), now - tonumber(keep))
    for hour = math.floor(first / 3600000), math.floor(now / 3600000) do
      f(hour * 3600000, key('counts:' .. int(hour)))
    end
  end
end

local function dropCounts()
  eachCounted(function(_, hour)
    redis.call('DEL', hour)
  end)
  redis.call('DEL', key('counts'))
end
`;
