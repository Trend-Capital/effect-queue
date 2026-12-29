import { Effect } from 'effect';
import { Redis } from 'effect/persistence';
import type { JobEnd, ResultOperations } from '../contract/results.type.ts';
import type { NewJob } from '../queue-backend.service.ts';
import { ADD_JOBS, PRELUDE } from '../redis.lua.ts';
import { makeResultOperations, RESULT_BATCH } from '../results-hub.util.ts';
import type { Answer, Mailbox, RegisteredWait, Registration } from '../results-hub.util.ts';
import { jobArgs, toFieldMap } from './internal.redis.ts';
import type { RedisInternals } from './internal.redis.ts';

/** How long after its last registration a mailbox counts as abandoned. A process registers its waits every 30 seconds. */
const ABANDONED_MS = 10 * 60_000;

/**
 * `awaitJob(id, mailbox, nonce)` returns {'pending'} once the job, or the dispatch kept for later that will be it, has the
 * wait. Or else how it ended: the state, then the result or the reason, then the typed error, or {'not-found'}.
 */
const AWAIT_JOB = `
-- Adds a wait to those of a job, one per mailbox, and leaves out the ones that nobody has renewed for long.
local function withWait(awaited, own, nonce)
  local waits = {}
  for mailbox, last, at in string.gmatch(awaited or '', '([^:,]+):(%d+):(%d+)') do
    if mailbox == own then
      nonce = math.max(nonce, tonumber(last))
    elseif now - tonumber(at) < ${ABANDONED_MS} then
      waits[#waits + 1] = mailbox .. ':' .. last .. ':' .. at
    end
  end
  waits[#waits + 1] = own .. ':' .. int(nonce) .. ':' .. int(now)
  return table.concat(waits, ',')
end

local function awaitJob(id, mailbox, nonce)
  local job = redis.call('HMGET', jobKey(id), 'meta', 'state', 'finishedAt', 'result', 'failedReason', 'error', 'awaited')
  if not job[1] then
    local dedup = redis.call('HGET', key('kept'), id)
    local next = dedup and redis.call('HMGET', dedupKey(dedup), 'nextId', 'nextAwaited') or {}
    if next[1] ~= id then
      return { 'not-found' }
    end
    redis.call('HSET', dedupKey(dedup), 'nextAwaited', withWait(next[2], mailbox, nonce))
    return { 'pending' }
  end
  if not job[3] then
    redis.call('HSET', jobKey(id), 'awaited', withWait(job[7], mailbox, nonce))
    return { 'pending' }
  end
  if job[2] == 'completed' then
    return { 'completed', job[4] or '' }
  end
  return { job[2], job[5] or '', job[6] or '' }
end
`;

/** ARGV: prefix, mailbox, then the id and nonce of each wait. Returns what `awaitJob` returns, per wait. */
const registerScript = Redis.script(
  (prefix: string, mailbox: string, waits: ReadonlyArray<string | number>) => [prefix, prefix, mailbox, ...waits],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${AWAIT_JOB}
local results = {}
for i = 3, #ARGV, 2 do
  results[#results + 1] = awaitJob(ARGV[i], ARGV[2], tonumber(ARGV[i + 1]))
end
return results
`,
  },
).withReturnType<ReadonlyArray<ReadonlyArray<string>>>();

/**
 * ARGV: prefix, mailbox, nonce, then one job as for `add`. Returns the id that stands for it, whether that is no job of its
 * own (1 or 0), and what `awaitJob` returns for it.
 */
const addAwaitedScript = Redis.script(
  (prefix: string, mailbox: string, nonce: number, job: ReadonlyArray<string | number>) => [
    prefix,
    prefix,
    mailbox,
    nonce,
    ...job,
  ],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${ADD_JOBS}${AWAIT_JOB}
local added = addJobs(4, #ARGV)
return { added[1], added[2], awaitJob(added[1], ARGV[2], tonumber(ARGV[3])) }
`,
  },
).withReturnType<readonly [string, string | number, ReadonlyArray<string>]>();

export function resultOperations({ prefixOf, redis, rootPrefix, run }: RedisInternals) {
  const register = redis.eval(registerScript);
  const addAwaited = redis.eval(addAwaitedScript);

  const openMailbox = (id: string): Mailbox => {
    const keyOf = (queue: string) => `${prefixOf(queue)}mailbox:${id}`;
    return {
      register: (queue, waits) =>
        run(register(prefixOf(queue), id, waits.flatMap(waitArgs)), 'wait for jobs').pipe(
          Effect.map((replies) => replies.map(parseRegistration)),
        ),

      add: (queue: string, job: NewJob, nonce) =>
        run(addAwaited(prefixOf(queue), id, nonce, jobArgs([job])), 'add a job and wait for it').pipe(
          Effect.map(([addedId, isDuplicate, reply]) => ({
            added: { id: String(addedId), isDuplicate: Number(isDuplicate) === 1 },
            registration: parseRegistration(reply),
          })),
        ),

      collect: (queues, deliver) =>
        Effect.forEach(
          queues,
          (queue) =>
            Effect.gen(function* () {
              const reply = yield* run(
                redis.send<unknown>('XRANGE', keyOf(queue), '-', '+', 'COUNT', String(RESULT_BATCH)),
                'collect results',
              );
              const entries = (Array.isArray(reply) ? reply : []) as ReadonlyArray<readonly [string, unknown]>;
              if (entries.length > 0) {
                // Before they are deleted: that can happen without this process hearing of it. If it did not, they are read
                // again, and answer nobody.
                deliver(entries.map(([, fields]) => parseAnswer(queue, fields)));
                yield* run(
                  redis.send('XDEL', keyOf(queue), ...entries.map(([entryId]) => entryId)),
                  'delete collected results',
                );
              }
              return entries.length;
            }),
          { concurrency: 'unbounded' },
        ).pipe(Effect.map((counts) => Math.max(0, ...counts))),

      signals: redis.subscribe(`${rootPrefix}:mailbox:${id}`),
      // One entry per job and process, which goes with the job.
      forget: () => {},
      close: (queues) =>
        // One by one, as they can be in different slots of a cluster.
        run(
          Effect.forEach(queues, (queue) => redis.send('DEL', keyOf(queue)), {
            concurrency: 'unbounded',
            discard: true,
          }),
          'delete a mailbox',
        ),
    };
  };

  return makeResultOperations(openMailbox, 'Redis') satisfies Effect.Effect<ResultOperations, never, unknown>;
}

function waitArgs({ id, nonce }: RegisteredWait): ReadonlyArray<string | number> {
  return [id, nonce];
}

function parseRegistration([state = '', value = '', error = '']: ReadonlyArray<string>): Registration {
  return state === 'pending' ? state : toEnd(state, String(value), String(error));
}

function parseAnswer(queue: string, reply: unknown): Answer {
  // An array over RESP2, and with some clients an object over RESP3.
  const fields = Array.isArray(reply)
    ? toFieldMap(reply)
    : new Map(Object.entries((reply ?? {}) as Record<string, string>));
  const field = (name: string) => fields.get(name) ?? '';
  return {
    queue,
    id: field('id'),
    nonce: Number(field('nonce')),
    end: toEnd(field('state'), field('value'), field('error')),
  };
}

function toEnd(state: string, value: string, error: string): JobEnd {
  switch (state) {
    case 'completed':
      return { state, result: value };
    case 'failed':
      return { state, reason: value, error: error === '' ? undefined : error };
    case 'cancelled':
      return { state, reason: value === '' ? undefined : value };
    case 'removed':
      return { state };
    default:
      return { state: 'not-found' };
  }
}
