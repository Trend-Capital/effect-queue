import { describe, expect, it } from '@effect/vitest';
import { ADD, add, SETTLE_AND_CLAIM, settleAndClaim } from '../../src/backend/redis.lua.ts';
import type { ClaimArgs, SettlementArgs } from '../../src/backend/redis.lua.ts';
import { packStoredTags, retentionArgs } from '../../src/backend/redis/internal.redis.ts';
import { packJobOptions } from '../../src/job/job-options-codec.util.ts';
import { DEFAULT_JOB_OPTIONS } from '../../src/job/job.type.ts';
import type { Retention } from '../../src/job/job.type.ts';
import { hasOneRedis, hasSlots, REDIS_URL } from '../support/redis.util.ts';

/** Two logical databases that nothing else uses: the two versions of a script each work in one. */
const DATABASES = [11, 12];
const PREFIX = 'eq:{plain}:';
const START_MS = 1_800_000_000_000;
const SEEDS = Number(process.env['PLAIN_SEEDS'] ?? 40);
const FIRST_SEED = Number(process.env['PLAIN_FROM'] ?? 1);
const STEPS = 60;

/** Makes a script take the time from a key, so that both versions run at the same one. An expiry is always 7 ms away. */
function atFixedTime(lua: string): string {
  return (
    lua
      .replaceAll(/(?:redis\.)?call\('TIME'\)/g, "redis.call('HMGET', 'clock', 'seconds', 'micros')")
      .replaceAll(/redis\.call\('PTTL', key\('limiter'\)\)/g, '7')
      // The rates of lanes would otherwise expire by the time that really goes by.
      .replaceAll(/('PEXPIRE', (?:rates|ends)), int\(endsAt - now\)/g, '$1, 60000')
  );
}

const PLAIN_FIRST = { add: atFixedTime(add.lua), settle: atFixedTime(settleAndClaim.lua) };
/** The same scripts without what they do for plain jobs. */
const WHOLE = {
  add: atFixedTime(`local at, results, hasNew = 2, {}, false\n${ADD}`),
  settle: atFixedTime(`local at, settlements, result = 3, tonumber(ARGV[2]), {}\n${SETTLE_AND_CLAIM}`),
};

/** A small generator of numbers that are the same for a seed. */
function makeRandom(seed: number) {
  let state = seed * 2_654_435_761;
  const next = () => {
    state = (state + 0x6d2b79f5) | 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4_294_967_296;
  };
  return {
    below: (n: number) => Math.floor(next() * n),
    chance: (p: number) => next() < p,
    pick: <A>(values: ReadonlyArray<A>): A => values[Math.floor(next() * values.length)] as A,
  };
}

function connect(database: number): Bun.RedisClient {
  return new Bun.RedisClient(`${REDIS_URL.replace(/\/\d*$/, '')}/${database}`);
}

/**
 * All that is in a database, a line per key, without what differs from one run to the next: ids of stream entries and exact
 * expiries.
 */
const CONTENTS = `
local lines = {}
for _, key in ipairs(redis.call('KEYS', '*')) do
  local kind, parts = redis.call('TYPE', key).ok, {}
  if kind == 'string' then
    parts = { redis.call('GET', key) }
  elseif kind == 'list' then
    parts = redis.call('LRANGE', key, 0, -1)
  elseif kind == 'zset' then
    parts = redis.call('ZRANGE', key, 0, -1, 'WITHSCORES')
  elseif kind == 'set' then
    parts = redis.call('SMEMBERS', key)
    table.sort(parts)
  elseif kind == 'stream' then
    for i, entry in ipairs(redis.call('XRANGE', key, '-', '+')) do
      parts[i] = table.concat(entry[2], ' ')
    end
  else
    for i, field in ipairs(redis.call('HKEYS', key)) do
      parts[i] = field .. '=' .. redis.call('HGET', key, field)
    end
    table.sort(parts)
  end
  local expires = redis.call('PTTL', key) >= 0 and 'expires' or 'stays'
  lines[#lines + 1] = key .. ' (' .. kind .. ', ' .. expires .. '): ' .. table.concat(parts, ' | ')
end
table.sort(lines)
return lines`;

/** Numbers and the text of numbers are the same to whoever reads a reply. */
function normalized(reply: unknown): unknown {
  return Array.isArray(reply) ? reply.map(normalized) : String(reply);
}

type Held = { readonly id: string; readonly token: string };

/** Sends the same random calls to both versions, and compares what each answers and leaves behind. */
async function compare(seed: number): Promise<{ readonly claims: number }> {
  const random = makeRandom(seed);
  const [plain, whole] = DATABASES.map(connect) as [Bun.RedisClient, Bun.RedisClient];
  const clients = [plain, whole];
  let now = START_MS;
  let nextId = 0;
  let claims = 0;
  let held: Array<Held> = [];
  const seen: Array<string> = [];

  const both = async (command: string, ...args: ReadonlyArray<string | number>): Promise<ReadonlyArray<unknown>> =>
    await Promise.all(clients.map(async (client): Promise<unknown> => await client.send(command, args.map(String))));
  const setClock = async () =>
    await both('HSET', 'clock', 'seconds', Math.floor(now / 1000), 'micros', (now % 1000) * 1000);
  const run = async (name: 'add' | 'settle', args: ReadonlyArray<string | number>) => {
    const send = async (client: Bun.RedisClient, lua: string): Promise<unknown> =>
      await client.send('EVAL', [lua, '1', ...args.map(String)]);
    const [ours, reference] = await Promise.all([send(plain, PLAIN_FIRST[name]), send(whole, WHOLE[name])]);
    return { ours, reference };
  };

  /** What a seed's jobs are like: most of them plain, or anything. */
  const isMostlyPlain = random.chance(0.5);
  const odd = (p: number) => random.chance(isMostlyPlain ? p / 10 : p);
  const retention = random.pick<Retention>([
    { count: 3 },
    { count: 0 },
    { count: 5, age: 40 },
    { age: 25 },
    true,
    false,
  ]);

  const addSome = async () => {
    const jobs = Array.from({ length: 1 + random.below(5) }, () => {
      const isRepeated = seen.length > 0 && odd(0.2);
      const id = isRepeated ? random.pick(seen) : `job-${nextId++}`;
      seen.push(id);
      const tags = odd(0.15) ? packStoredTags({ metadata: { tenant: random.pick(['a', 'b']) }, name: undefined }) : '';
      const mode = odd(0.3) ? random.pick(['until-finished', 'throttle', 'debounce', 'keep-last']) : '';
      return [
        id,
        JSON.stringify({ id, pad: 'x'.repeat(random.below(80)) }),
        packJobOptions({ ...DEFAULT_JOB_OPTIONS, lane: odd(0.2) ? random.pick(['x', 'y;%']) : undefined }) + tags,
        odd(0.1) ? -1 - random.below(3) : odd(0.5) ? random.below(3) : 0,
        odd(0.2) ? random.below(30) : 0,
        odd(0.2) ? '00-trace' : '',
        mode === '' ? '' : random.pick(['k1', 'k2']),
        mode,
        mode === '' ? 0 : 20,
        mode !== '' && random.chance(0.3) ? 1 : 0,
      ];
    });
    const { ours, reference } = await run('add', add.params(PREFIX, jobs.flat()).map(String));
    const expanded = (ours as ReadonlyArray<unknown>).length === 0 ? jobs.flatMap(([id]) => [id, 0]) : ours;
    expect(normalized(expanded)).toEqual(normalized(reference));
  };

  const settleSome = async () => {
    const settled = held.splice(0, random.below(held.length + 1));
    if (settled.length > 0 && odd(0.1)) {
      settled.push(settled[0] as Held);
    }
    const settlements = settled.map(({ id, token }): SettlementArgs => {
      const usedToken = odd(0.1) ? 'someone-else' : token;
      const kept = retentionArgs(odd(0.1) ? { count: 1 } : retention);
      const note = odd(0.1) ? (['note', '{"worker":"w"}'] as const) : ([] as const);
      if (odd(0.2)) {
        return [...note, 'retry', id, usedToken, random.pick(['', 'failed']), random.pick([0, 0, 15]), 1, 0, 0];
      }
      return odd(0.1)
        ? [...note, 'fail', id, usedToken, 'broken', ...kept, '']
        : [...note, 'complete', id, usedToken, '"ok"', ...kept, ''];
    });
    const token = `token-${++claims}`;
    const claim: ClaimArgs | undefined =
      settlements.length === 0 || random.chance(0.8)
        ? [token, 30_000, odd(0.1) ? 2 : 0, 60_000, 1 + random.below(4)]
        : undefined;
    const { ours, reference } = await run('settle', settleAndClaim.params(PREFIX, settlements, claim).map(String));
    expect(normalized(ours)).toEqual(normalized(reference));
    const [tag, ...jobs] = claim === undefined ? [] : ((ours as ReadonlyArray<unknown>).at(-1) as Array<unknown>);
    if (tag === 'claimed') {
      for (const fields of jobs as ReadonlyArray<ReadonlyArray<string>>) {
        if (fields[0] !== 'schedule') {
          held.push({ id: fields[fields.lastIndexOf('id') + 1] as string, token });
        }
      }
    }
  };

  /** What other scripts change in between. */
  const disturb = async (): Promise<void> => {
    const meta = `${PREFIX}meta`;
    const job = held.length === 0 ? undefined : `${PREFIX}job:${random.pick(held).id}`;
    switch (random.below(9)) {
      case 0:
        await both('HSET', meta, 'paused', random.below(2));
        break;
      case 1:
        await both('HSET', meta, 'limits', random.pick(['3;;', '2;5;100']));
        break;
      case 2:
      case 3:
        await both('HDEL', meta, 'limits', 'paused');
        break;
      case 4:
        await both('HSET', meta, 'keepCounts', 3_600_000);
        break;
      case 5:
        await both('HSET', meta, 'scheduleDue', now + random.below(100) - 20);
        break;
      case 6:
        await both('DEL', `${PREFIX}limiter`);
        break;
      case 7:
        await both('HSET', meta, 'laneLimits', random.pick(['1;;', ';2;30', ';;']));
        break;
      default:
        if (job !== undefined) {
          await disturbJob(job);
        }
    }
  };

  /** The same for a job that is running: somebody waits for it, its lock lapses, or it is the child of another. */
  const disturbJob = async (job: string): Promise<void> => {
    switch (random.below(4)) {
      case 0:
        await both('HSETNX', job, 'awaited', `box:1:${START_MS}`);
        break;
      case 1:
        await both('DEL', job.replace(':job:', ':lock:'));
        break;
      case 2:
        await both('HSETNX', job, 'cancel', 'no longer needed');
        await both('SADD', `${PREFIX}cancels`, job.slice(`${PREFIX}job:`.length));
        await both('HSET', `${PREFIX}meta`, 'hasCancels', 1);
        break;
      default: {
        const sequence = 1_000_000 + nextId;
        const parent = `parent-${nextId++}`;
        const record = { count: 1, pending: 1, failed: 0, failures: 0 };
        const child = { 'q:0': 'plain', 'j:0': job.slice(`${PREFIX}job:`.length), 'p:0': 'fail', 's:0': 'pending' };
        const fields = {
          data: '{}',
          meta: `0;${sequence};${now};${packJobOptions(DEFAULT_JOB_OPTIONS)}`,
          state: 'waiting-children',
          releaseDelay: 0,
        };
        await both('HSET', `${PREFIX}children:${parent}`, ...Object.entries({ ...record, ...child }).flat());
        await both('HSET', `${PREFIX}job:${parent}`, ...Object.entries(fields).flat());
        await both('ZADD', `${PREFIX}waiting-children`, sequence, parent);
        await both('HSET', job, 'parentQueue', 'plain', 'parentId', parent, 'childPosition', 0);
      }
    }
  };

  try {
    await both('FLUSHDB');
    for (let step = 0; step < STEPS; step++) {
      now += random.below(12);
      await setClock();
      if (random.chance(0.4)) {
        // As a worker does that waits for work.
        await both('DEL', `${PREFIX}marker`);
      }
      await (odd(0.3) ? disturb() : random.chance(0.4) ? addSome() : settleSome());
      const [ours, reference] = await both('EVAL', CONTENTS, 0);
      expect(ours, `seed ${seed}, step ${step}`).toEqual(reference);
    }
    held = [];
    return { claims };
  } finally {
    await both('FLUSHDB');
    plain.close();
    whole.close();
  }
}

// It compares two numbered databases, and the scripts read a clock outside the keys of the queue.
describe.skipIf(!hasOneRedis || hasSlots)('redis scripts for plain jobs', () => {
  it('leaves the same behind as the whole scripts', { timeout: 30_000 + SEEDS * 200 }, async () => {
    let claims = 0;
    for (let seed = FIRST_SEED; seed < FIRST_SEED + SEEDS; seed++) {
      claims += (await compare(seed)).claims;
    }
    expect(claims).toBeGreaterThan(SEEDS * 5);
  });
});
