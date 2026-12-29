import { Effect } from 'effect';
import { Redis } from 'effect/persistence';
import { whole } from '../backend.util.ts';
import type { LinkOperations } from '../contract/link.type.ts';
import { PRELUDE, START_JOB } from '../redis.lua.ts';
import { STATE_OF } from './control.redis.ts';
import { parseJob } from './internal.redis.ts';
import type { RedisInternals } from './internal.redis.ts';

/** ARGV: prefix, token, lockMs, then ids. Returns each claimed job, as `claimJobs` of a worker does. */
const claimJobsScript = Redis.script(
  (prefix: string, token: string, lockMs: number, ids: ReadonlyArray<string>) => [
    prefix,
    prefix,
    token,
    lockMs,
    ...ids,
  ],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${STATE_OF}${START_JOB}
local claimed, result = {}, {}
for i = 4, #ARGV do
  local id = ARGV[i]
  local state, meta = stateOf(id)
  if state == 'waiting' or state == 'delayed' then
    leaveList(id, state, meta)
    if laneIn(meta) then
      lanes().join(laneIn(meta))
    end
    result[#result + 1] = startJob(id, ARGV[2], ARGV[3])
    claimed[#claimed + 1] = id
  end
end
callMany('SADD', key('active'), claimed)
return result
`,
  },
).withReturnType<ReadonlyArray<ReadonlyArray<unknown>>>();

export function linkOperations({ prefixOf, redis, run }: RedisInternals): LinkOperations {
  const claimJobs = redis.eval(claimJobsScript);
  return {
    claimJobs: (queue, ids, { lockMs, token }) =>
      ids.length === 0
        ? Effect.succeed([])
        : run(claimJobs(prefixOf(queue), token, whole(lockMs), ids), 'claim jobs by their ids').pipe(
            Effect.map((jobs) => jobs.map(parseJob)),
          ),
  };
}
