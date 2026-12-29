import { Effect } from 'effect';
import { Redis } from 'effect/persistence';
import { JobState, QueueEventType } from '../../job/job.type.ts';
import type { OverviewOperations, StoredOverview } from '../contract/overview.type.ts';
import { countsBy, QUEUE_READS } from '../overview.util.ts';
import { PRELUDE } from '../redis.lua.ts';
import { endedIn } from './counts.redis.ts';
import { toFieldMap } from './internal.redis.ts';
import type { RedisInternals } from './internal.redis.ts';
import { parseAllLimits } from './limits.redis.ts';

/** Jobs that are looked at, at most, for the one that has waited the longest. */
const LOOKED_AT = 1_000;
const KEYS_SCANNED = 1_000;
const QUEUES_ADDED = 1_000;

/** The states in the order in which the script counts them. */
const COUNTED: ReadonlyArray<JobState> = [
  JobState.WAITING,
  JobState.DELAYED,
  JobState.ACTIVE,
  JobState.COMPLETED,
  JobState.FAILED,
  JobState.WAITING_CHILDREN,
  JobState.CANCELLED,
];

/**
 * ARGV: prefix, the number of jobs to look at. Returns the size of each list, the longest wait (ms), whether the queue is
 * paused, its limits, those of its lanes, its version and how long it keeps counts, the last four empty if there is none, then the counts.
 */
const overviewScript = Redis.script((prefix: string) => [prefix, prefix, LOOKED_AT], {
  numberOfKeys: 1,
  lua: `${PRELUDE}
local meta = redis.call('HMGET', key('meta'), 'paused', 'limits', 'version', 'keepCounts', 'lifo', 'laneLimits')
local lowest = tonumber(meta[5] or '0')
local left = tonumber(ARGV[2])
-- When the job began to wait that has waited the longest.
local oldest = now

-- Looks at jobs in the order in which they were added, from the first on. A job waits at the earliest from when it was added,
-- so the first one added after the oldest so far began to wait ends the search.
local function look(list, command, from, to)
  local offset, size = 0, 2
  while left > 0 do
    local ids = redis.call(command, list, from, to, 'LIMIT', offset, size)
    for _, id in ipairs(ids) do
      local job = redis.call('HMGET', jobKey(id), 'meta', 'processAt', 'processedAt')
      local since = tonumber(string.match(job[1], '^%d+;%-?%d+;(%d+);'))
      left = left - 1
      if since >= oldest then
        return
      end
      since = math.max(since, tonumber(job[2] or '0'), tonumber(job[3] or '0'))
      oldest = math.min(oldest, since)
    end
    if #ids < size then
      return
    end
    offset, size = offset + size, 50
  end
end

for _, list in ipairs({ key('ready'), key('laned') }) do
  -- From the lowest priority up, as jobs wait the longest there.
  local bound = '+inf'
  while left > 0 do
    local last = redis.call('ZREVRANGEBYSCORE', list, bound, '-inf', 'WITHSCORES', 'LIMIT', 0, 1)
    if not last[2] then
      break
    end
    local first = math.floor((tonumber(last[2]) - lowest) / 4294967296) * 4294967296
    look(list, 'ZRANGEBYSCORE', int(first), textOf(last[2]))
    if lowest < 0 then
      -- The last-in, first-out jobs, whose numbers count down.
      look(list, 'ZREVRANGEBYSCORE', '(' .. int(first), int(first + lowest))
    end
    bound = '(' .. int(first + lowest)
  end
  left = tonumber(ARGV[2])
end
local due = redis.call('ZRANGE', key('delayed'), 0, 0, 'WITHSCORES')[2]
oldest = math.min(oldest, tonumber(due or now))

return {
  redis.call('ZCARD', key('ready')) + redis.call('ZCARD', key('laned')), redis.call('ZCARD', key('delayed')),
  redis.call('SCARD', key('active')),
  redis.call('ZCARD', key('completed')), redis.call('ZCARD', key('failed')), redis.call('ZCARD', key('waiting-children')),
  redis.call('ZCARD', key('cancelled')),
  now - oldest, meta[1] == '1' and 1 or 0, meta[2] or '', meta[6] or '', meta[3] or '', meta[4] or '',
  meta[4] and redis.call('HGETALL', key('counts')) or {}
}
`,
}).withReturnType<ReadonlyArray<number | string | ReadonlyArray<string>>>();

/** ARGV: prefix, the event's type, its detail, and its job or nothing. */
const publishScript = Redis.script(
  (prefix: string, detail: string, jobId: string | undefined) => [
    prefix,
    prefix,
    QueueEventType.CUSTOM,
    detail,
    ...(jobId === undefined ? [] : [jobId]),
  ],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}
register()
if ARGV[4] then
  emit(ARGV[2], ARGV[4], ARGV[3])
else
  redis.call('XADD', key('events'), 'MAXLEN', '~', '10000', '*', 'type', ARGV[2], 'detail', ARGV[3])
end
`,
  },
);

type ScanReply = readonly [cursor: string | number, keys: ReadonlyArray<string>];

export function overviewOperations({ prefixOf, redis, rootPrefix, run }: RedisInternals): OverviewOperations {
  const overview = redis.eval(overviewScript);
  const publish = redis.eval(publishScript);
  const queuesKey = `${rootPrefix}:queues`;
  const completeKey = `${rootPrefix}:queues-complete`;

  /**
   * Adds the queues that are there from before queues were listed. That takes a scan of every key, so it is done once per
   * store. A queue that an older version makes later is listed when a worker of this one starts on it.
   */
  const adoptQueues = Effect.gen(function* () {
    const pattern = `${rootPrefix.replaceAll(/[\\*?[\]]/g, String.raw`\$&`)}:{*}:meta`;
    const found = new Set<string>();
    let cursor = '0';
    do {
      const [next, keys] = yield* redis.send<ScanReply>(
        'SCAN',
        cursor,
        'MATCH',
        pattern,
        'COUNT',
        String(KEYS_SCANNED),
      );
      cursor = String(next);
      for (const key of keys) {
        // With a hash tag it is `{tag}{queue}:meta`.
        found.add(key.slice(key.lastIndexOf('{') + 1, -'}:meta'.length));
      }
    } while (cursor !== '0');
    const names = [...found];
    for (let at = 0; at < names.length; at += QUEUES_ADDED) {
      yield* redis.send('SADD', queuesKey, ...names.slice(at, at + QUEUES_ADDED));
    }
    yield* redis.send('SET', completeKey, '1');
  });

  return {
    getQueues: run(
      Effect.gen(function* () {
        if ((yield* redis.send<number>('EXISTS', completeKey)) === 0) {
          yield* adoptQueues;
        }
        const queues = yield* redis.send<Iterable<string>>('SMEMBERS', queuesKey);
        return [...queues].sort();
      }),
      'list the queues',
    ),

    getOverviews: (queues) =>
      run(
        Effect.forEach(
          queues,
          (queue) => Effect.map(overview(prefixOf(queue)), (reply) => parseOverview(queue, reply)),
          { concurrency: QUEUE_READS },
        ),
        'read the queues',
      ),

    publishEvent: (queue, { detail, jobId }) =>
      run(Effect.asVoid(publish(prefixOf(queue), detail, jobId)), 'publish an event'),
  };
}

function parseOverview(queue: string, reply: ReadonlyArray<number | string | ReadonlyArray<string>>): StoredOverview {
  const [oldestWaitingMs, isPaused, limits, laneLimits, version, keepMs, counts] = reply.slice(COUNTED.length);
  const fields = toFieldMap(Array.isArray(counts) ? counts : []);
  return {
    queue,
    counts: countsBy((state) => Number(reply[COUNTED.indexOf(state)] ?? 0)),
    isPaused: Number(isPaused) === 1,
    limits: parseAllLimits(String(limits), String(laneLimits)),
    oldestWaitingMs: Number(oldestWaitingMs),
    ended:
      keepMs === ''
        ? undefined
        : { keepMs: Number(keepMs), since: Number(fields.get('since') ?? 0), total: endedIn(fields, '') },
    version: version === '' ? undefined : String(version),
  };
}
