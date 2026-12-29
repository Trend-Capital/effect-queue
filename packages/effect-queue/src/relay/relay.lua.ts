import { Redis } from 'effect/persistence';

// The relay on Redis 7 or later. The keys of a namespace, all behind its prefix:
//
//   id            the last id given out: a message, a lease or a node. It is the server's time in microseconds, or one more
//                 than the last, so it goes on growing after the key expired.
//   inbox:<node>  a stream with what one process has not read yet, `0-1`, `0-2` and so on, so that it notices when entries
//                 are missing. It expires when the process has not been heard of for its resume window, and that is
//                 also what ends the process's registration.
//   node:<node>   a hash: `name`, `at`, and a field `p:<pattern>` for each pattern it listens to
//   nodes         a sorted set of the nodes, by when their inbox expires
//   subs          a hash of the patterns: the nodes that listen, each followed by a comma
//   shapes        a hash of the shapes that the patterns with wildcards have (see `topic.util.ts`): how many patterns
//   v:<topic>     the retained message of a topic
//   topics        a sorted set of the topics with a retained message, all with score 0, so that they are found by prefix
//   expiry        the same topics, by when their message expires
//   l:<name>      a lease: owner|token|holder
//   leases        a sorted set of the leases, by when they expire
//
// A message is stored and sent as id|flag|topic|data, where the flag is 1 if it is retained.

const PRELUDE = `
local prefix = ARGV[1]
local function key(name) return prefix .. name end
local time = redis.call('TIME')
local micros = tonumber(time[1]) * 1000000 + tonumber(time[2])
local now = math.floor(micros / 1000)
local function int(value) return string.format('%.0f', value) end

-- Reserves count ids that follow each other, and returns the first.
local function takeIds(count)
  local id = math.max(tonumber(redis.call('GET', key('id')) or '0') + 1, micros)
  redis.call('SET', key('id'), int(id + count - 1), 'PX', 86400000)
  return id
end

-- Lets the keys go when the last of their members has expired.
local function expireWithLast(index, ...)
  local last = redis.call('ZRANGE', key(index), -1, -1, 'WITHSCORES')[2]
  if last then
    redis.call('PEXPIREAT', key(index), int(last))
    for _, name in ipairs({ ... }) do
      redis.call('PEXPIREAT', key(name), int(last))
    end
  end
end

local function forgetPattern(node, pattern)
  local nodes = redis.call('HGET', key('subs'), pattern)
  if not nodes then
    return
  end
  local first, last = string.find(nodes, node .. ',', 1, true)
  if not first then
    return
  end
  nodes = string.sub(nodes, 1, first - 1) .. string.sub(nodes, last + 1)
  if nodes ~= '' then
    redis.call('HSET', key('subs'), pattern, nodes)
    return
  end
  redis.call('HDEL', key('subs'), pattern)
  if string.find(pattern, '[*>]') then
    local shape = string.gsub(string.gsub(pattern, '[^.*>]+', '-'), '%.', '')
    if redis.call('HINCRBY', key('shapes'), shape, -1) <= 0 then
      redis.call('HDEL', key('shapes'), shape)
    end
  end
end

local function forgetNode(node)
  for _, field in ipairs(redis.call('HKEYS', key('node:' .. node))) do
    if string.sub(field, 1, 2) == 'p:' then
      forgetPattern(node, string.sub(field, 3))
    end
  end
  redis.call('DEL', key('node:' .. node), key('inbox:' .. node))
  redis.call('ZREM', key('nodes'), node)
end

-- Keeps a node for another window, and clears up after those that are gone. Its keys outlive it by enough for another node
-- to do the same for it, and are gone soon after the last node.
local function keepNode(node, window)
  redis.call('ZADD', key('nodes'), int(now + window), node)
  for _, name in ipairs({ 'nodes', 'subs', 'shapes', 'node:' .. node }) do
    redis.call('PEXPIRE', key(name), int(window * 10))
  end
  for _, other in ipairs(redis.call('ZRANGEBYSCORE', key('nodes'), '-inf', int(now), 'LIMIT', 0, 10)) do
    forgetNode(other)
  end
end

-- The retained messages of a topic, or if there is a Lua pattern of the topics that start with it and match.
local function retained(start, match)
  if match == '' then
    return { redis.call('GET', key('v:' .. start)) or nil }
  end
  local found = {}
  local range = start == '' and { '-', '+' } or { '[' .. start, '[' .. start .. string.char(255) }
  for _, topic in ipairs(redis.call('ZRANGEBYLEX', key('topics'), range[1], range[2])) do
    if string.find(topic, match) then
      found[#found + 1] = redis.call('GET', key('v:' .. topic)) or nil
    end
  end
  return found
end
`;

/** ARGV: prefix, how many entries an inbox may have, and for each message its topic, for how long to retain it, and its data. */
export const publish = Redis.script(
  (prefix: string, maxBacklog: number, messages: ReadonlyArray<string | number>) => [
    prefix,
    prefix,
    maxBacklog,
    ...messages,
  ],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}
local count = (#ARGV - 2) / 3
local id = takeIds(count)
local shapes = redis.call('HKEYS', key('shapes'))
-- The inboxes that get a topic. Most batches have few topics.
local routes = {}

local function routeOf(topic)
  local patterns = { topic }
  if #shapes > 0 and string.sub(topic, 1, 1) ~= '$' then
    local segments = {}
    for segment in string.gmatch(topic, '[^.]+') do
      segments[#segments + 1] = segment
    end
    for _, shape in ipairs(shapes) do
      local isOpen = string.sub(shape, -1) == '>'
      if #segments == #shape or (isOpen and #segments > #shape) then
        local parts = {}
        for i = 1, #shape do
          local kind = string.sub(shape, i, i)
          parts[i] = kind == '-' and segments[i] or kind
        end
        patterns[#patterns + 1] = table.concat(parts, '.')
      end
    end
  end
  local inboxes, seen = {}, {}
  for _, nodes in ipairs(redis.call('HMGET', key('subs'), unpack(patterns))) do
    for node in string.gmatch(nodes or '', '[^,]+') do
      if not seen[node] then
        seen[node] = true
        inboxes[#inboxes + 1] = key('inbox:' .. node)
      end
    end
  end
  return inboxes
end

local hasRetained = false
for i = 0, count - 1 do
  local topic, retain, data = ARGV[i * 3 + 3], tonumber(ARGV[i * 3 + 4]), ARGV[i * 3 + 5]
  local message = int(id + i) .. (retain > 0 and '|1|' or '|0|') .. topic .. '|' .. data
  if retain > 0 then
    hasRetained = true
    redis.call('SET', key('v:' .. topic), message, 'PX', int(retain))
    redis.call('ZADD', key('topics'), 0, topic)
    redis.call('ZADD', key('expiry'), int(now + retain), topic)
  end
  local inboxes = routes[topic]
  if not inboxes then
    inboxes = routeOf(topic)
    routes[topic] = inboxes
  end
  for _, inbox in ipairs(inboxes) do
    -- An inbox that is gone stays gone: its process has to register again.
    redis.call('XADD', inbox, 'NOMKSTREAM', 'MAXLEN', '~', ARGV[2], '0-*', 'm', message)
  end
end
if hasRetained then
  for _, topic in ipairs(redis.call('ZRANGEBYSCORE', key('expiry'), '-inf', int(now), 'LIMIT', 0, count + 10)) do
    redis.call('ZREM', key('expiry'), topic)
    redis.call('ZREM', key('topics'), topic)
  end
  expireWithLast('expiry', 'topics')
end
return int(id)
`,
  },
).withReturnType<string>();

/** ARGV: prefix, resume window, name. Returns the new node's id. The first entry of its inbox is `0-1`. */
export const register = Redis.script(
  (prefix: string, windowMs: number, name: string) => [prefix, prefix, windowMs, name],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}
local window = tonumber(ARGV[2])
if redis.call('ZCOUNT', key('nodes'), '(' .. int(now), '+inf') == 0 then
  -- Nobody is left, so nobody listens. What was left behind may have lost the records that say whose it is.
  redis.call('DEL', key('subs'), key('shapes'))
end
local node = int(takeIds(1))
redis.call('HSET', key('node:' .. node), 'name', ARGV[3], 'at', int(now))
redis.call('XADD', key('inbox:' .. node), '0-1', 'hello', '')
redis.call('PEXPIRE', key('inbox:' .. node), int(window))
keepNode(node, window)
return node
`,
  },
).withReturnType<string>();

/** ARGV: prefix, resume window, node, the first entry of its inbox to keep. Returns 0 if the node is gone. */
export const heartbeat = Redis.script(
  (prefix: string, windowMs: number, node: string, firstEntry: string) => [prefix, prefix, windowMs, node, firstEntry],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}
local window, node = tonumber(ARGV[2]), ARGV[3]
if redis.call('PEXPIRE', key('inbox:' .. node), int(window)) == 0 then
  return 0
end
redis.call('XTRIM', key('inbox:' .. node), 'MINID', ARGV[4])
keepNode(node, window)
return 1
`,
  },
).withReturnType<number>();

export const unregister = Redis.script((prefix: string, node: string) => [prefix, prefix, node], {
  numberOfKeys: 1,
  lua: `${PRELUDE}
forgetNode(ARGV[2])
`,
});

/**
 * ARGV: prefix, resume window, node, and four for each change. To subscribe: the pattern, its token, what its topics start
 * with, and a Lua pattern that they match, or an empty string for a topic without wildcards. To unsubscribe: the pattern and
 * three empty strings. Returns 0 if the node is gone. The answers go to the inbox, so they are in line with the messages.
 */
export const change = Redis.script(
  (prefix: string, windowMs: number, node: string, changes: ReadonlyArray<string | number>) => [
    prefix,
    prefix,
    windowMs,
    node,
    ...changes,
  ],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}
local window, node = tonumber(ARGV[2]), ARGV[3]
local inbox = key('inbox:' .. node)
if redis.call('EXISTS', inbox) == 0 then
  return 0
end
for i = 4, #ARGV, 4 do
  local pattern, token, start, match = ARGV[i], ARGV[i + 1], ARGV[i + 2], ARGV[i + 3]
  if token == '' then
    if redis.call('HDEL', key('node:' .. node), 'p:' .. pattern) == 1 then
      forgetPattern(node, pattern)
    end
  else
    if redis.call('HSETNX', key('node:' .. node), 'p:' .. pattern, '') == 1 then
      local nodes = redis.call('HGET', key('subs'), pattern)
      redis.call('HSET', key('subs'), pattern, (nodes or '') .. node .. ',')
      if match ~= '' and not nodes then
        local shape = string.gsub(string.gsub(pattern, '[^.*>]+', '-'), '%.', '')
        redis.call('HINCRBY', key('shapes'), shape, 1)
      end
    end
    for _, message in ipairs(retained(start, match)) do
      redis.call('XADD', inbox, '0-*', 'r', token .. '|' .. message)
    end
    -- Without an id nothing was published for a day, and what comes next has at least the time of now.
    local last = redis.call('GET', key('id')) or int(micros - 1)
    redis.call('XADD', inbox, '0-*', 's', token .. '|' .. last)
  end
end
redis.call('PEXPIRE', key('subs'), int(window * 10))
redis.call('PEXPIRE', key('shapes'), int(window * 10))
return 1
`,
  },
).withReturnType<number>();

/** ARGV: prefix, what the topics start with, a Lua pattern or an empty string. */
export const getRetained = Redis.script(
  (prefix: string, start: string, match: string) => [prefix, prefix, start, match],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}
return retained(ARGV[2], ARGV[3])
`,
  },
).withReturnType<ReadonlyArray<string>>();

export const deleteRetained = Redis.script((prefix: string, topic: string) => [prefix, prefix, topic], {
  numberOfKeys: 1,
  lua: `${PRELUDE}
redis.call('ZREM', key('topics'), ARGV[2])
redis.call('ZREM', key('expiry'), ARGV[2])
return redis.call('DEL', key('v:' .. ARGV[2]))
`,
}).withReturnType<number>();

/** Returns the id and the fields of each node. */
export const getNodes = Redis.script((prefix: string) => [prefix, prefix], {
  numberOfKeys: 1,
  lua: `${PRELUDE}
local found = {}
for _, node in ipairs(redis.call('ZRANGEBYSCORE', key('nodes'), '(' .. int(now), '+inf')) do
  found[#found + 1] = { node, redis.call('HMGET', key('node:' .. node), 'name', 'at'), redis.call('HKEYS', key('node:' .. node)) }
end
return found
`,
}).withReturnType<ReadonlyArray<readonly [string, ReadonlyArray<string | null>, ReadonlyArray<string>]>>();

/** ARGV: prefix, name, owner, time to live, holder. Returns { token } or { '', milliseconds left, holder }. */
export const acquireLease = Redis.script(
  (prefix: string, name: string, owner: string, ttlMs: number, holder: string) => [
    prefix,
    prefix,
    name,
    owner,
    ttlMs,
    holder,
  ],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}
local lease, ttl = key('l:' .. ARGV[2]), tonumber(ARGV[4])
local current = redis.call('GET', lease)
local token
if current then
  local owner, held, holder = string.match(current, '^([^|]*)|([^|]*)|(.*)$')
  if owner ~= ARGV[3] then
    return { '', redis.call('PTTL', lease), holder }
  end
  token = held
else
  token = int(takeIds(1))
end
redis.call('SET', lease, ARGV[3] .. '|' .. token .. '|' .. ARGV[5], 'PX', int(ttl))
redis.call('ZADD', key('leases'), int(now + ttl), ARGV[2])
redis.call('ZREMRANGEBYSCORE', key('leases'), '-inf', int(now))
expireWithLast('leases')
return { token }
`,
  },
).withReturnType<ReadonlyArray<string | number>>();

/** ARGV: prefix, name, owner, time to live; 0 releases it. Returns 0 if the owner does not have it. */
export const updateLease = Redis.script(
  (prefix: string, name: string, owner: string, ttlMs: number) => [prefix, prefix, name, owner, ttlMs],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}
local lease, ttl = key('l:' .. ARGV[2]), tonumber(ARGV[4])
local current = redis.call('GET', lease)
if not current or string.match(current, '^[^|]*') ~= ARGV[3] then
  return 0
end
if ttl == 0 then
  redis.call('DEL', lease)
  redis.call('ZREM', key('leases'), ARGV[2])
else
  redis.call('PEXPIRE', lease, int(ttl))
  redis.call('ZADD', key('leases'), int(now + ttl), ARGV[2])
  expireWithLast('leases')
end
return 1
`,
  },
).withReturnType<number>();

/** Returns the name, the expiry and the value of each lease. */
export const getLeases = Redis.script((prefix: string) => [prefix, prefix], {
  numberOfKeys: 1,
  lua: `${PRELUDE}
local found = {}
for _, name in ipairs(redis.call('ZRANGEBYSCORE', key('leases'), '(' .. int(now), '+inf')) do
  local value = redis.call('GET', key('l:' .. name))
  if value then
    found[#found + 1] = { name, redis.call('ZSCORE', key('leases'), name), value }
  end
end
return found
`,
}).withReturnType<ReadonlyArray<readonly [string, string, string]>>();
