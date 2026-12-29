import { Effect } from 'effect';
import { Redis } from 'effect/persistence';
import { packTags, unpackTags } from '../../job/job-metadata.util.ts';
import { packJobOptions, packScheduleId } from '../../job/job-options-codec.util.ts';
import type { DeduplicationMode } from '../../job/job.type.ts';
import { whole } from '../backend.util.ts';
import type {
  Firing,
  FiringOutcome,
  PutSchedulesResult,
  ScheduleOperations,
  SchedulePut,
  ScheduleRecord,
  ScheduleTiming,
} from '../contract/schedule.type.ts';
import { ADD_JOBS, PRELUDE } from '../redis.lua.ts';
import { parseOptions, priorityCode, TAGS, toFieldMap } from './internal.redis.ts';
import type { RedisInternals } from './internal.redis.ts';

/** `spread` as a whole number, because clients print fractions in their own ways. */
const SPREAD_STEPS = 1_000_000;

const SCHEDULES = `
local function scheduleKey(id) return key('schedule:' .. id) end
local function groupKey(name) return key('schedule-group:' .. name) end

-- Milliseconds until the first schedule is due, or -1. Kept in meta as well, which every claim reads anyway.
local function noteDue()
  local due = redis.call('ZRANGE', key('due-schedules'), 0, 0, 'WITHSCORES')[2]
  if not due then
    redis.call('HDEL', key('meta'), 'scheduleDue')
    return -1
  end
  due = tonumber(due)
  redis.call('HSET', key('meta'), 'scheduleDue', int(due))
  return int(math.max(0, due - now))
end

-- Notes that a schedule changed, and when it is due now, if ever: nil or an empty string.
local function setDue(id, dueAt)
  redis.call('HSET', scheduleKey(id), 'revision', int(redis.call('HINCRBY', key('meta'), 'scheduleRevision', 1)))
  if dueAt and dueAt ~= '' then
    redis.call('HSET', scheduleKey(id), 'dueAt', dueAt)
    redis.call('ZADD', key('due-schedules'), dueAt, id)
  else
    redis.call('HDEL', scheduleKey(id), 'dueAt')
    redis.call('ZREM', key('due-schedules'), id)
  end
end

local function dropSchedule(id)
  local group = redis.call('HGET', scheduleKey(id), 'group')
  if group then
    redis.call('ZREM', groupKey(group), id)
  end
  redis.call('ZREM', key('due-schedules'), id)
  redis.call('DEL', scheduleKey(id))
  return redis.call('ZREM', key('schedules'), id)
end
`;

const RUN_SCHEDULES = `${ADD_JOBS}
local TEMPLATE = { 'data', 'options', 'priority', 'dedupId', 'dedupMode', 'dedupTtl', 'dedupExtend', 'revision', 'dueAt', 'tags' }

-- Adds a job of a schedule, like addJob. encodedId is the schedule's id as the job's options hold it.
local function addRun(schedule, encodedId, jobId, dueAt)
  local options = schedule[2] .. ';schedule=' .. dueAt .. '/' .. encodedId
  if schedule[10] then
    options = options .. '${TAGS}' .. schedule[10]
  end
  return addJob(jobId, schedule[1], options, tonumber(schedule[3]), 0, '', schedule[4] or '', schedule[5] or '',
    tonumber(schedule[6] or '0'), schedule[7] == '1')
end
`;

/**
 * ARGV: prefix, group (or empty), ids. Returns the time, the group's version (or empty), the ids in it, then the fields
 * and values of each schedule, or nothing when there is none.
 */
const getScript = Redis.script(
  (prefix: string, group: string, ids: ReadonlyArray<string>) => [prefix, prefix, group, ...ids],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${SCHEDULES}
local result = { int(now), '', {} }
if ARGV[2] ~= '' then
  result[2] = redis.call('HGET', key('schedule-groups'), ARGV[2]) or ''
  result[3] = redis.call('ZRANGE', groupKey(ARGV[2]), 0, -1)
end
for i = 3, #ARGV do
  result[i + 1] = redis.call('HGETALL', scheduleKey(ARGV[i]))
end
return result
`,
  },
).withReturnType<readonly [string, string, ReadonlyArray<string>, ...Array<ReadonlyArray<string>>]>();

/** ARGV: prefix, group (or empty), the id to start after (or empty), limit. Returns id, fields and values in turn. */
const listScript = Redis.script(
  (prefix: string, group: string, after: string, limit: number) => [prefix, prefix, group, after, limit],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${SCHEDULES}
local list = ARGV[2] == '' and key('schedules') or groupKey(ARGV[2])
local ids = redis.call('ZRANGEBYLEX', list, ARGV[3] == '' and '-' or '(' .. ARGV[3], '+', 'LIMIT', 0, ARGV[4])
local result = {}
for i, id in ipairs(ids) do
  result[i * 2 - 1] = id
  result[i * 2] = redis.call('HGETALL', scheduleKey(id))
end
return result
`,
  },
).withReturnType<ReadonlyArray<string | ReadonlyArray<string>>>();

const PUT_ARGS = 14;

/**
 * ARGV: prefix, '1' if it writes a group, the group, its version (or empty), then for each schedule: id, ifRevision,
 * dueAt (empty for none, or 'now'), '1' if it is paused, timing, data, options, `priorityCode`, job name (or empty), then its
 * deduplication: key (or empty), mode, ttlMs, whether to extend, and last its tags (or empty). Returns 'conflict', 'outdated' or the ids it removed.
 */
const putScript = Redis.script(
  (prefix: string, group: ReadonlyArray<string | number>, puts: ReadonlyArray<string | number>) => [
    prefix,
    prefix,
    ...group,
    ...puts,
  ],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${SCHEDULES}
local isGroup, group, version = ARGV[2] == '1', ARGV[3], ARGV[4]
local stored = isGroup and redis.call('HGET', key('schedule-groups'), group) or ''
if version ~= '' and stored ~= '' and tonumber(stored) > tonumber(version) then
  return 'outdated'
end
for i = 5, #ARGV, ${PUT_ARGS} do
  local current = redis.call('HMGET', scheduleKey(ARGV[i]), 'revision', 'dueAt')
  local dueAt = tonumber(ARGV[i + 2])
  if (current[1] or '0') ~= ARGV[i + 1] or (dueAt and dueAt <= now and ARGV[i + 2] ~= current[2]) then
    return 'conflict'
  end
end

register()
local removed = {}
if isGroup then
  local isNamed = {}
  for i = 5, #ARGV, ${PUT_ARGS} do
    isNamed[ARGV[i]] = true
  end
  for _, id in ipairs(redis.call('ZRANGE', groupKey(group), 0, -1)) do
    if not isNamed[id] then
      dropSchedule(id)
      removed[#removed + 1] = id
    end
  end
  if version == '' then
    version = stored
  end
  if version == '' and #ARGV < 5 then
    redis.call('HDEL', key('schedule-groups'), group)
  else
    redis.call('HSET', key('schedule-groups'), group, version)
  end
end
for i = 5, #ARGV, ${PUT_ARGS} do
  local id, schedule = ARGV[i], scheduleKey(ARGV[i])
  redis.call('HSETNX', schedule, 'createdAt', int(now))
  redis.call('HDEL', schedule, 'paused', 'jobName', 'tags', 'dedupId', 'dedupMode', 'dedupTtl', 'dedupExtend')
  redis.call('HSET', schedule, 'timing', ARGV[i + 4], 'data', ARGV[i + 5], 'options', ARGV[i + 6], 'priority', ARGV[i + 7])
  if ARGV[i + 3] == '1' then
    redis.call('HSET', schedule, 'paused', '1')
  end
  if ARGV[i + 8] ~= '' then
    redis.call('HSET', schedule, 'jobName', ARGV[i + 8])
  end
  if ARGV[i + 9] ~= '' then
    redis.call('HSET', schedule, 'dedupId', ARGV[i + 9], 'dedupMode', ARGV[i + 10], 'dedupTtl', ARGV[i + 11],
      'dedupExtend', ARGV[i + 12])
  end
  if ARGV[i + 13] ~= '' then
    redis.call('HSET', schedule, 'tags', ARGV[i + 13])
  end
  redis.call('ZADD', key('schedules'), 0, id)
  if isGroup then
    local other = redis.call('HGET', schedule, 'group')
    if other and other ~= group then
      redis.call('ZREM', groupKey(other), id)
    end
    redis.call('HSET', schedule, 'group', group)
    redis.call('ZADD', groupKey(group), 0, id)
  end
  setDue(id, ARGV[i + 2] == 'now' and int(now) or ARGV[i + 2])
end
noteDue()
-- A worker has to hear of it, also while the queue is paused, which stops claims and not schedules.
if redis.call('LLEN', key('marker')) == 0 then
  redis.call('RPUSH', key('marker'), '1')
end
return removed
`,
  },
).withReturnType<'conflict' | 'outdated' | ReadonlyArray<string>>();

/** ARGV: prefix, id, '1' to pause it or '0' to remove it. Returns 1, or 0 when there is none. */
const stopScript = Redis.script(
  (prefix: string, id: string, isPause: boolean) => [prefix, prefix, id, isPause ? '1' : '0'],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${SCHEDULES}
if redis.call('EXISTS', scheduleKey(ARGV[2])) == 0 then
  return 0
end
if ARGV[3] == '1' then
  redis.call('HSET', scheduleKey(ARGV[2]), 'paused', '1')
  setDue(ARGV[2], nil)
else
  dropSchedule(ARGV[2])
end
noteDue()
return 1
`,
  },
).withReturnType<number>();

/** ARGV: prefix, id, the id as job options hold it, the job's id. Returns what `addJob` does, or nothing. */
const triggerScript = Redis.script(
  (prefix: string, id: string, encodedId: string, jobId: string) => [prefix, prefix, id, encodedId, jobId],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${SCHEDULES}${RUN_SCHEDULES}
local schedule = redis.call('HMGET', scheduleKey(ARGV[2]), unpack(TEMPLATE))
if not schedule[1] then
  return {}
end
local standsFor, isDuplicate, isNew = addRun(schedule, ARGV[3], ARGV[4], int(now))
if isNew then
  wake()
end
return { standsFor, isDuplicate }
`,
  },
).withReturnType<readonly [] | readonly [string, number]>();

/** ARGV: prefix, limit, spread. Returns the time, ms until one is due or -1, then six values per schedule. */
const dueScript = Redis.script((prefix: string, limit: number, spread: number) => [prefix, prefix, limit, spread], {
  numberOfKeys: 1,
  lua: `${PRELUDE}${SCHEDULES}
local limit = tonumber(ARGV[2])
local count = redis.call('ZCOUNT', key('due-schedules'), '-inf', int(now))
local result = { int(now), noteDue() }
if count > 0 then
  local start = math.floor(math.max(0, count - limit) * tonumber(ARGV[3]) / ${SPREAD_STEPS})
  for _, id in ipairs(redis.call('ZRANGE', key('due-schedules'), start, math.min(count, start + limit) - 1)) do
    local schedule = redis.call('HMGET', scheduleKey(id), 'revision', 'dueAt', 'runs', 'timing', 'jobName')
    if schedule[1] then
      result[#result + 1] = id
      for field = 1, 5 do
        result[#result + 1] = schedule[field] or ''
      end
    else
      -- An obliterate that is under way has deleted it.
      redis.call('ZREM', key('due-schedules'), id)
    end
  end
end
return result
`,
}).withReturnType<ReadonlyArray<string | number>>();

const FIRING_ARGS = 6;

/**
 * ARGV: prefix, then for each firing: id, revision, dueAt, nextAt (or empty), '1' to skip the run, the id as job options
 * hold it. Returns ms until one is due or -1, then a `FiringOutcome` per firing.
 */
const fireScript = Redis.script(
  (prefix: string, firings: ReadonlyArray<string | number>) => [prefix, prefix, ...firings],
  {
    numberOfKeys: 1,
    lua: `${PRELUDE}${SCHEDULES}${RUN_SCHEDULES}
local result = { '' }
local hasNew = false
for i = 2, #ARGV, ${FIRING_ARGS} do
  local id, dueAt = ARGV[i], ARGV[i + 2]
  local schedule = redis.call('HMGET', scheduleKey(id), unpack(TEMPLATE))
  local outcome = 'refused'
  if schedule[8] == ARGV[i + 1] and schedule[9] == dueAt then
    setDue(id, ARGV[i + 3])
    if ARGV[i + 4] == '1' then
      outcome = 'skipped'
    else
      redis.call('HINCRBY', scheduleKey(id), 'runs', 1)
      redis.call('HSET', scheduleKey(id), 'lastDueAt', dueAt)
      local _, isDuplicate, isNew = addRun(schedule, ARGV[i + 5], id .. ':' .. dueAt, dueAt)
      hasNew = hasNew or isNew
      outcome = isDuplicate == 1 and 'absorbed' or 'added'
    end
  end
  result[#result + 1] = outcome
end
if hasNew then
  wake()
end
result[1] = noteDue()
return result
`,
  },
).withReturnType<readonly [string | number, ...Array<FiringOutcome>]>();

export function scheduleOperations({ prefixOf, redis, run }: RedisInternals): ScheduleOperations {
  const get = redis.eval(getScript);
  const list = redis.eval(listScript);
  const put = redis.eval(putScript);
  const stop = redis.eval(stopScript);
  const trigger = redis.eval(triggerScript);
  const due = redis.eval(dueScript);
  const fire = redis.eval(fireScript);
  return {
    getSchedules: (queue, ids, group = '') =>
      run(get(prefixOf(queue), group, ids), 'read schedules').pipe(
        Effect.map(([now, version, members, ...found]) => ({
          now: Number(now),
          schedules: ids.map((id, i) => parseSchedule(id, found[i] ?? [])),
          group:
            group === ''
              ? undefined
              : { version: String(version) === '' ? undefined : Number(version), ids: members.map(String) },
        })),
      ),

    listSchedules: (queue, { after = '', group = '', limit }) =>
      run(list(prefixOf(queue), group, after, whole(limit)), 'list schedules').pipe(
        Effect.map((reply) =>
          Array.from({ length: reply.length / 2 }, (_, i) =>
            parseSchedule(String(reply[i * 2]), reply[i * 2 + 1] as ReadonlyArray<string>),
          ).filter((schedule) => schedule !== undefined),
        ),
      ),

    putSchedules: (queue, puts, group) =>
      run(
        put(
          prefixOf(queue),
          group === undefined ? ['0', '', ''] : ['1', group.name, group.version ?? ''],
          puts.flatMap(putArgs),
        ),
        'write schedules',
      ).pipe(
        Effect.map((reply): PutSchedulesResult => {
          if (reply === 'conflict') {
            return { _tag: 'Conflict' };
          }
          return reply === 'outdated' ? { _tag: 'Outdated' } : { _tag: 'Stored', removed: reply.map(String) };
        }),
      ),

    removeSchedule: (queue, id) =>
      run(stop(prefixOf(queue), id, false), 'remove a schedule').pipe(Effect.map((found) => found === 1)),

    pauseSchedule: (queue, id) =>
      run(stop(prefixOf(queue), id, true), 'pause a schedule').pipe(Effect.map((found) => found === 1)),

    triggerSchedule: (queue, id, jobId) =>
      run(trigger(prefixOf(queue), id, packScheduleId(id), jobId), 'trigger a schedule').pipe(
        Effect.map(([standsFor, isDuplicate]) =>
          standsFor === undefined ? undefined : { id: String(standsFor), isDuplicate: Number(isDuplicate) === 1 },
        ),
      ),

    getDueSchedules: (queue, { limit, spread }) =>
      run(due(prefixOf(queue), whole(limit), Math.floor(spread * SPREAD_STEPS)), 'read the due schedules').pipe(
        Effect.map(([now, nextIn, ...values]) => ({
          now: Number(now),
          nextInMs: parseNextIn(nextIn),
          schedules: Array.from({ length: values.length / 6 }, (_, i) => {
            const [id = '', revision, dueAt, runs, timing = '', jobName] = values.slice(i * 6, i * 6 + 6).map(String);
            return {
              id,
              revision: Number(revision),
              dueAt: Number(dueAt),
              runs: Number(runs),
              timing: JSON.parse(timing) as ScheduleTiming,
              jobName: jobName === '' ? undefined : jobName,
            };
          }),
        })),
      ),

    fireSchedules: (queue, firings) =>
      run(fire(prefixOf(queue), firings.flatMap(firingArgs)), 'fire schedules').pipe(
        Effect.map(([nextIn, ...outcomes]) => ({ outcomes, nextInMs: parseNextIn(nextIn) })),
      ),
  };
}

function parseNextIn(reply: string | number | undefined): number | undefined {
  const nextIn = Number(reply ?? -1);
  return nextIn < 0 ? undefined : nextIn;
}

function putArgs(put: SchedulePut): ReadonlyArray<string | number> {
  const { deduplication } = put;
  return [
    put.id,
    put.ifRevision,
    put.dueAt ?? '',
    put.isPaused ? 1 : 0,
    JSON.stringify(put.timing),
    put.data,
    packJobOptions(put.options),
    priorityCode(put),
    put.jobName ?? '',
    deduplication?.id ?? '',
    deduplication?.mode ?? '',
    whole(deduplication?.ttlMs ?? 0),
    deduplication?.isExtended === true ? 1 : 0,
    put.tags === undefined ? '' : packTags(put.tags),
  ];
}

function firingArgs({ dueAt, id, isSkipped, nextAt, revision }: Firing): ReadonlyArray<string | number> {
  return [id, revision, dueAt, nextAt ?? '', isSkipped ? 1 : 0, packScheduleId(id)];
}

function parseSchedule(id: string, fields: ReadonlyArray<string>): ScheduleRecord | undefined {
  if (fields.length === 0) {
    return undefined;
  }
  const map = toFieldMap(fields);
  const text = (field: string) => map.get(field);
  const optionalNumber = (field: string) => (map.has(field) ? Number(map.get(field)) : undefined);
  const place = Number(text('priority'));
  const dedupId = text('dedupId');
  const mode = text('dedupMode') as DeduplicationMode;
  return {
    id,
    revision: Number(text('revision')),
    timing: JSON.parse(text('timing') ?? '{}') as ScheduleTiming,
    data: text('data') ?? 'null',
    options: parseOptions(text('options') ?? ''),
    priority: place < 0 ? -1 - place : place,
    isLifo: place < 0 ? true : undefined,
    tags: map.has('tags') ? unpackTags(text('tags') ?? '') : undefined,
    jobName: text('jobName'),
    group: text('group'),
    isPaused: text('paused') === '1',
    dueAt: optionalNumber('dueAt'),
    runs: Number(text('runs') ?? 0),
    lastDueAt: optionalNumber('lastDueAt'),
    createdAt: Number(text('createdAt')),
    deduplication:
      dedupId === undefined
        ? undefined
        : mode === 'throttle'
          ? { id: dedupId, mode, ttlMs: Number(text('dedupTtl')), isExtended: text('dedupExtend') === '1' }
          : { id: dedupId, mode },
  };
}
