import { Effect } from 'effect';
import { Redis } from 'effect/persistence';
import type { CopyOperations } from '../contract/copy.type.ts';
import { ADD_JOBS, PRELUDE } from '../redis.lua.ts';
import type { RedisInternals } from './internal.redis.ts';

/** ARGV: prefix, the id of the job, the id of its copy. Returns 1 if it was added, 0 for a duplicate, -1 without a job. */
const copyScript = Redis.script((prefix: string, id: string, newId: string) => [prefix, prefix, id, newId], {
  numberOfKeys: 1,
  lua: `${PRELUDE}${ADD_JOBS}
local job = redis.call('HMGET', jobKey(ARGV[2]), 'meta', 'data')
if not job[1] then
  return -1
end
local priority, options = string.match(job[1], '^(%d+);%-?%d+;%d+;(.*)$')
-- No value has a semicolon in it, so these are only ever the options.
options = string.gsub(string.gsub(options, ';schedule=[^;]*', ''), ';before=[^;]*', '')
local _, isDuplicate, isNew = addJob(ARGV[3], job[2] or 'null', options, tonumber(priority), 0, '', '', '', 0, false)
if isNew then
  wake()
end
return 1 - isDuplicate
`,
}).withReturnType<number>();

export function copyOperations({ prefixOf, redis, run }: RedisInternals): CopyOperations {
  const copy = redis.eval(copyScript);
  return {
    copyJob: (queue, id, newId) =>
      run(copy(prefixOf(queue), id, newId), 'copy a job').pipe(
        Effect.map((result) => (Number(result) === -1 ? undefined : { id: newId, isDuplicate: Number(result) === 0 })),
      ),
  };
}
