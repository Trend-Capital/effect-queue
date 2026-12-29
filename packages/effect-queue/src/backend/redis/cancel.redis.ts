import { Effect } from 'effect';
import { Redis } from 'effect/persistence';
import type { CancelOperations, CancelResult } from '../contract/cancel.type.ts';
import { packCancel } from '../link.util.ts';
import { PLACE_DUE, PRELUDE, TREE } from '../redis.lua.ts';
import type { RedisInternals } from './internal.redis.ts';

/**
 * ARGV: prefix, a job's id or a deduplication key, '1' if it is a key, the reason (or empty), '1' to cancel the jobs
 * below it too, `packCancel` of the reason. Returns a `CancelResult`.
 */
const cancelScript = Redis.script(
  (prefix: string, id: string, isKey: boolean, reason: string, hasChildren: boolean) => [
    prefix,
    prefix,
    id,
    isKey ? '1' : '0',
    reason,
    hasChildren ? '1' : '0',
    packCancel(reason),
  ],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${TREE}${PLACE_DUE}
local id, reason = ARGV[2], ARGV[4]
if ARGV[3] == '1' then
  id = holderOf(ARGV[2])
  -- A throttle key outlives its job, whose id may belong to another job by now.
  if not id or redis.call('HGET', jobKey(id), 'dedup') ~= ARGV[2] then
    return 'not-found'
  end
end

local function cancel(id)
  local job = redis.call('HMGET', jobKey(id), 'meta', 'state', 'finishedAt')
  local state = job[2] or 'waiting'
  if not job[1] then
    return 'not-found'
  elseif job[3] then
    return 'finished'
  elseif isCarriedOver(id) then
    redis.call('SREM', key('active'), id)
    redis.call('HSET', jobKey(id), 'progress', ARGV[6])
    redis.call('DEL', lockKey(id))
    placeDue(id, 0)
    wake()
    return 'requested'
  elseif state == 'active' then
    requestCancel(id, reason)
    return 'requested'
  end
  redis.call('ZREM', key(state == 'waiting' and 'ready' or state), id)
  cancelJob(id, reason)
  return 'cancelled'
end

local _, own = splitPrefix()
local jobs = ARGV[5] == '1' and treeOf(id) or { { own, id } }
dropUnplaced(jobs)

-- From the top, so that a parent is not failed by the children that are cancelled with it.
local result
for i, job in ipairs(jobs) do
  within(job[1], function()
    local outcome = cancel(job[2])
    result = result or outcome
  end)
end
return result
`,
  },
).withReturnType<string>();

export function cancelOperations({ prefixOf, redis, run }: RedisInternals): CancelOperations {
  const cancel = redis.eval(cancelScript);
  return {
    cancel: (queue, id, { children = false, reason = '' }) =>
      run(cancel(prefixOf(queue), id, false, reason, children), 'cancel a job').pipe(
        Effect.map((result) => result as CancelResult),
      ),
    cancelByDeduplication: (queue, key, { reason = '' }) =>
      run(cancel(prefixOf(queue), key, true, reason, false), 'cancel a job').pipe(
        Effect.map((result) => result as CancelResult),
      ),
    // Not a script: it is the command that every busy worker sends once a second.
    getCancelRequests: (queue) =>
      run(redis.send<ReadonlyArray<string>>('SMEMBERS', `${prefixOf(queue)}cancels`), 'read the cancel requests').pipe(
        // An array over RESP2, and with some clients a set over RESP3.
        Effect.map((ids) => Array.from(ids, String)),
      ),
  };
}
