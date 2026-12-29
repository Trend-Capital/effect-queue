import { describe, expect, it } from '@effect/vitest';
import { Context, Effect, Layer } from 'effect';
import { Redis } from 'effect/persistence';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import { claim, complete, expectClaimed, LOCK_MS, newJob } from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { eventually } from '../support/job-test.util.ts';
import { REDIS_CLIENTS, redisBackend } from '../support/redis.util.ts';

/**
 * Refuses what a server refuses once it has more than its `maxmemory`: a script whose first write may take memory. The
 * setting itself is for a whole server, which other tests use.
 */
const FULL = `
local realRedis, hasWritten = redis, false
local taking = {}
for name in string.gmatch('SET INCRBY HSET HSETNX HINCRBY SADD ZADD RPUSH XADD', '%a+') do taking[name] = true end
local writing = {}
for name in string.gmatch('DEL UNLINK HDEL ZREM SREM LREM ZPOPMIN RPOP PEXPIRE LTRIM XTRIM XDEL', '%a+') do writing[name] = true end
local function check(command)
  if taking[command] and not hasWritten then
    return "OOM command not allowed when used memory > 'maxmemory'."
  end
  hasWritten = hasWritten or taking[command] or writing[command]
end
local redis = {
  call = function(command, ...)
    local refusal = check(command)
    if refusal then
      error(refusal)
    end
    return realRedis.call(command, ...)
  end,
  pcall = function(command, ...)
    local refusal = check(command)
    if refusal then
      return { err = refusal }
    end
    return realRedis.pcall(command, ...)
  end,
}
`;

/** The backend, and another one on the same store as if that were full. */
const makeBoth = Effect.gen(function* () {
  const redis = yield* Redis.Redis;
  const evaluate: typeof redis.eval = (script) =>
    redis.eval(
      Object.setPrototypeOf(
        { ...script, lua: FULL + script.lua },
        Object.getPrototypeOf(script) as object,
      ) as typeof script,
    );
  const full = Layer.succeed(Redis.Redis, { ...redis, eval: evaluate });
  const context = yield* Layer.build(redisBackend().pipe(Layer.provide(full)));
  return { roomy: yield* QueueBackend, full: Context.get(context, QueueBackend) };
});

describe.each(Object.entries(REDIS_CLIENTS))('a Redis without memory left, over %s', (_, makeClient) => {
  it.live('takes no job, and lets workers go on with those it has', () =>
    runTest(
      redisBackend().pipe(Layer.provideMerge(makeClient())),
      Effect.gen(function* () {
        const { full, roomy } = yield* makeBoth;
        const queue = uniqueQueueName('full');
        yield* roomy.add(queue, [newJob('stalled'), newJob('a'), newJob('b'), newJob('later', { delayMs: 60_000 })]);
        expectClaimed(yield* claim(queue, 'gone', 1));
        yield* Effect.sleep('10 millis');

        const refused = yield* Effect.flip(full.add(queue, [newJob('new')]));
        expect(String(refused.cause)).toContain('OOM');
        // A dispatch that is repeated has nothing to add.
        expect(yield* full.add(queue, [newJob('a'), newJob('b')])).toEqual([
          { id: 'a', isDuplicate: true },
          { id: 'b', isDuplicate: true },
        ]);

        const sweep = { maxStalledCount: 1, intervalMs: 1 };
        expect((yield* full.recoverStalled(queue, sweep)).requeued).toEqual(['stalled']);
        expect(expectClaimed(yield* full.claim(queue, { token: 't', lockMs: LOCK_MS })).id).toBe('stalled');
        yield* full.complete(queue, { id: 'stalled', token: 't', result: '1', retention: true });
        const limiter = { max: 5, durationMs: 1_000 };
        expect(expectClaimed(yield* full.claim(queue, { token: 't', lockMs: LOCK_MS, limiter })).id).toBe('a');
        expect(yield* full.cancel(queue, 'a', {})).toBe('requested');
        expect(yield* complete(queue, 'a', 't')).toBe(JobState.CANCELLED);
        yield* roomy.setLimits(queue, { concurrency: 5, rate: { max: 5, durationMs: 1_000 } });
        expect(expectClaimed(yield* full.claim(queue, { token: 't', lockMs: LOCK_MS })).id).toBe('b');
        yield* roomy.setLimits(queue, {});
        // Told when the next one is due.
        expect((yield* full.claim(queue, { token: 't', lockMs: LOCK_MS }))._tag).toBe('Empty');
        yield* full.obliterate(queue);
      }),
    ),
  );

  it.live('takes the results of plain jobs, and serves lanes', () =>
    runTest(
      redisBackend().pipe(Layer.provideMerge(makeClient())),
      Effect.gen(function* () {
        const { full, roomy } = yield* makeBoth;
        const queue = uniqueQueueName('full');
        const laned = (id: string, lane: string) => newJob(id, { options: { ...newJob(id).options, lane } });
        yield* roomy.add(queue, [newJob('a'), newJob('b')]);
        yield* roomy.claim(queue, { token: 't', lockMs: LOCK_MS, count: 2 });
        yield* Effect.forEach(
          ['a', 'b'],
          (id) => full.complete(queue, { id, token: 't', result: '1', retention: false }),
          { concurrency: 'unbounded' },
        );
        yield* roomy.setLimits(queue, { perLane: { concurrency: 1, rate: { max: 1, durationMs: 1 } } });
        yield* roomy.add(queue, [laned('x1', 'x'), laned('x2', 'x'), newJob('later', { delayMs: 60_000 })]);
        // Until the window of the lane's rate is over.
        const claimLane = eventually(
          full.claim(queue, { token: 't', lockMs: LOCK_MS }),
          ({ _tag }) => _tag === 'Claimed',
        );
        expect(expectClaimed(yield* claimLane).id).toBe('x1');
        yield* full.fail(queue, { id: 'x1', token: 't', reason: 'no', retention: false });
        expect(expectClaimed(yield* claimLane).id).toBe('x2');
        yield* full.retry(queue, { id: 'x2', token: 't', reason: 'no', delayMs: 0, isAttempt: true });
        expect(yield* roomy.getCounts(queue)).toMatchObject({ completed: 2, failed: 1, waiting: 1, delayed: 1 });
        yield* full.obliterate(queue);
      }),
    ),
  );
});
