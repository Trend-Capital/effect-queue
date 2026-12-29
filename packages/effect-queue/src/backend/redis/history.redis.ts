import { Effect } from 'effect';
import { Redis } from 'effect/persistence';
import type { JobLogLine } from '../../job/job-history.type.ts';
import type { HistoryOperations } from '../contract/history.type.ts';
import { parseAttempt } from '../history.util.ts';
import { LockLostError } from '../queue-backend.service.ts';
import { PRELUDE } from '../redis.lua.ts';
import type { RedisInternals } from './internal.redis.ts';

/** ARGV: prefix, id, token, how many lines to keep, how many were left out, then the lines. Returns 1, or 0 without the lock. */
const appendLogsScript = Redis.script(
  (prefix: string, id: string, token: string, keep: number, skipped: number, lines: ReadonlyArray<string>) => [
    prefix,
    prefix,
    id,
    token,
    keep,
    skipped,
    ...lines,
  ],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}
local id, keep, skipped = ARGV[2], tonumber(ARGV[4]), tonumber(ARGV[5])
if not holds(id, ARGV[3]) then
  return 0
end
local list = logsKey(id)
local dropped = skipped
if skipped > 0 then
  dropped = dropped + redis.call('LLEN', list)
  redis.call('DEL', list)
end
local start = int(now) .. ';' .. (redis.call('HGET', jobKey(id), 'started') or '0') .. ';'
local lines = {}
for i = 6, #ARGV do
  lines[i - 5] = start .. ARGV[i]
end
callMany('RPUSH', list, lines)
local excess = redis.call('LLEN', list) - keep
if excess > 0 then
  redis.call('LTRIM', list, excess, -1)
  dropped = dropped + excess
end
if dropped > 0 then
  redis.call('HINCRBY', jobKey(id), 'logsDropped', dropped)
end
noteHistory()
return 1
`,
  },
).withReturnType<number>();

/** ARGV: prefix, id, offset, limit. Returns the number of lines, how many were dropped, and the page. */
const getLogsScript = Redis.script(
  (prefix: string, id: string, offset: number, limit: number) => [prefix, prefix, id, offset, limit],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}
local list, first, limit = logsKey(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4])
local total = redis.call('LLEN', list)
local lines = {}
if limit > 0 and first < total then
  lines = redis.call('LRANGE', list, first, math.min(total, first + limit) - 1)
end
return { total, tonumber(redis.call('HGET', jobKey(ARGV[2]), 'logsDropped') or '0'), lines }
`,
  },
).withReturnType<readonly [total: number, dropped: number, lines: ReadonlyArray<string>]>();

/** ARGV: prefix, id. */
const clearLogsScript = Redis.script((prefix: string, id: string) => [prefix, prefix, id], {
  numberOfKeys: 1,
  lua: `${PRELUDE}
redis.call('DEL', logsKey(ARGV[2]))
redis.call('HDEL', jobKey(ARGV[2]), 'logsDropped')
`,
});

export function historyOperations({ prefixOf, redis, run }: RedisInternals): HistoryOperations {
  const appendLogs = redis.eval(appendLogsScript);
  const getLogs = redis.eval(getLogsScript);
  const clearLogs = redis.eval(clearLogsScript);
  return {
    getAttempts: (queue, id) =>
      run(
        redis.send<ReadonlyArray<string>>('LRANGE', `${prefixOf(queue)}attempts:${id}`, '0', '-1'),
        'read the attempts of a job',
      ).pipe(Effect.map((entries) => entries.map(parseAttempt))),

    appendLogs: (queue, { id, keep, lines, skipped = 0, token }) =>
      run(appendLogs(prefixOf(queue), id, token, keep, skipped, lines), 'write the log of a job').pipe(
        Effect.flatMap((held) => (held === 1 ? Effect.void : Effect.fail(new LockLostError({ jobId: id })))),
      ),

    getLogs: (queue, id, { limit, offset }) =>
      run(getLogs(prefixOf(queue), id, offset, limit), 'read the log of a job').pipe(
        Effect.map(([total, dropped, lines]) => ({
          lines: lines.map(parseLine),
          total: Number(total),
          dropped: Number(dropped),
        })),
      ),

    clearLogs: (queue, id) => run(clearLogs(prefixOf(queue), id), 'clear the log of a job'),
  };
}

function parseLine(line: string): JobLogLine {
  const [, at, attempt, text = ''] = /^(\d+);(\d+);(.*)$/s.exec(line) ?? [];
  return { text, at: Number(at), attempt: Number(attempt) };
}
