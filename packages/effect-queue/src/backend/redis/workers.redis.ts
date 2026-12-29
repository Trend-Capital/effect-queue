import { Effect } from 'effect';
import { Redis } from 'effect/persistence';
import type { LiveWorker, WorkerOperations, WorkerReport } from '../contract/workers.type.ts';
import { QUEUE_READS } from '../overview.util.ts';
import { PRELUDE } from '../redis.lua.ts';
import { packReport, toLiveWorker } from '../workers.util.ts';
import { whole } from './internal.redis.ts';
import type { RedisInternals } from './internal.redis.ts';

/** ARGV: prefix, the worker's id, its report, its version and how long it counts as alive (ms). */
const reportScript = Redis.script(
  (prefix: string, report: WorkerReport, ttlMs: number) => [
    prefix,
    prefix,
    report.id,
    packReport(report),
    report.version,
    whole(ttlMs),
  ],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}
local dead = redis.call('ZRANGEBYSCORE', key('worker-expiry'), '-inf', int(now), 'LIMIT', 0, 100)
if #dead > 0 then
  redis.call('HDEL', key('workers'), unpack(dead))
  redis.call('ZREM', key('worker-expiry'), unpack(dead))
end
local id = ARGV[2]
local known = redis.call('HGET', key('workers'), id)
local startedAt = known and string.match(known, '^%d+') or int(now)
redis.call('HSET', key('workers'), id, startedAt .. ';' .. int(now) .. ';' .. ARGV[3])
redis.call('ZADD', key('worker-expiry'), int(now + tonumber(ARGV[5])), id)
if not known then
  register()
  redis.call('HSET', key('meta'), 'version', ARGV[4])
end
-- Both go by themselves once the last worker is dead.
local last = redis.call('ZRANGE', key('worker-expiry'), -1, -1, 'WITHSCORES')[2]
redis.call('PEXPIREAT', key('workers'), int(tonumber(last)))
redis.call('PEXPIREAT', key('worker-expiry'), int(tonumber(last)))
`,
  },
);

/** ARGV: prefix, id. */
const forgetScript = Redis.script((prefix: string, id: string) => [prefix, prefix, id], {
  numberOfKeys: 1,
  lua: `${PRELUDE}
redis.call('HDEL', key('workers'), ARGV[2])
redis.call('ZREM', key('worker-expiry'), ARGV[2])
`,
});

/** ARGV: prefix. Returns the ids of the workers that are alive, each followed by what is stored of it. */
const listScript = Redis.script((prefix: string) => [prefix, prefix], {
  numberOfKeys: 1,
  lua: `${PRELUDE}
local result = {}
for _, id in ipairs(redis.call('ZRANGEBYSCORE', key('worker-expiry'), '(' .. int(now), '+inf')) do
  result[#result + 1] = id
  result[#result + 1] = redis.call('HGET', key('workers'), id)
end
return result
`,
}).withReturnType<ReadonlyArray<string>>();

export function workerOperations({ prefixOf, redis, run }: RedisInternals): WorkerOperations {
  const report = redis.eval(reportScript);
  const forget = redis.eval(forgetScript);
  const list = redis.eval(listScript);
  return {
    reportWorker: (queue, worker, ttlMs) =>
      run(Effect.asVoid(report(prefixOf(queue), worker, ttlMs)), 'report a worker'),
    forgetWorker: (queue, id) => run(Effect.asVoid(forget(prefixOf(queue), id)), 'forget a worker'),
    getWorkers: (queues) =>
      run(
        Effect.forEach(queues, (queue) => Effect.map(list(prefixOf(queue)), (reply) => parseWorkers(queue, reply)), {
          concurrency: QUEUE_READS,
        }),
        'list the workers',
      ).pipe(Effect.map((workers) => workers.flat())),
  };
}

function parseWorkers(queue: string, reply: ReadonlyArray<string>): ReadonlyArray<LiveWorker> {
  return Array.from({ length: reply.length / 2 }, (_, i) => {
    const [, startedAt, lastSeenAt, packed = ''] = /^(\d+);(\d+);(.*)$/s.exec(reply[i * 2 + 1] ?? '') ?? [];
    return toLiveWorker(queue, reply[i * 2] ?? '', packed, Number(startedAt), Number(lastSeenAt));
  }).sort((a, b) => a.startedAt - b.startedAt || (a.id < b.id ? -1 : 1));
}
