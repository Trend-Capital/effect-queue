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
