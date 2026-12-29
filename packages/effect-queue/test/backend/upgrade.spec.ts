import { describe, expect, it } from '@effect/vitest';
import { Context, Effect, Layer } from 'effect';
import type { Scope } from 'effect';
import { Redis } from 'effect/persistence';
import { SqlClient } from 'effect/sql';
import { readFileSync } from 'node:fs';
import type { RecordSearch } from '../../src/backend/contract/search.type.ts';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { AttemptOutcome } from '../../src/job/job-history.type.ts';
import { JobState } from '../../src/job/job.type.ts';
import {
  claimIds,
  claimMany,
  complete,
  expectClaimedMany,
  getJobOrFail,
  idsIn,
  newJob,
  OPTIONS,
} from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { NO_JOBS } from '../support/job-test.util.ts';
import { POSTGRES_CLIENT, restoreFirstVersion } from '../support/postgres.util.ts';
import { keyPrefix, REDIS_CLIENTS, redisBackend } from '../support/redis.util.ts';
import { awaitingEnd } from '../support/results-test.util.ts';

// What a version from before 1.0 stored: the one before the first optional job option and cancelling. Every later version has to go on
// with a store that is in this state, so these fixtures are not to be made again with later code.

type RedisFixture = Record<
  string,
  {
    readonly hash?: Record<string, string>;
    readonly set?: ReadonlyArray<string>;
    readonly zset?: Record<string, string>;
  }
>;

function readFixture(file: string): string {
  return readFileSync(new URL(`../fixture/${file}`, import.meta.url), 'utf8');
}

function restoreRedis(queue: string) {
  return Effect.gen(function* () {
    const redis = yield* Redis.Redis;
    const fixture = readFixture('redis-pre-1.0.fixture.json').replaceAll('"legacy"', JSON.stringify(queue));
    for (const [name, { hash, set, zset }] of Object.entries(JSON.parse(fixture) as RedisFixture)) {
      const key = `${keyPrefix(queue)}${name}`;
      if (hash !== undefined) {
        yield* redis.send('HSET', key, ...Object.entries(hash).flat());
      } else if (set !== undefined) {
        yield* redis.send('SADD', key, ...set);
      } else {
        yield* redis.send('ZADD', key, ...Object.entries(zset ?? {}).flatMap(([member, score]) => [score, member]));
      }
    }
  });
}

/** Reads and goes on with the jobs of the fixtures, which are the same in both stores. */
function checkJobs(queue: string) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    expect(yield* backend.getCounts(queue)).toEqual({
      ...NO_JOBS,
      waiting: 5,
      delayed: 1,
      active: 2,
      completed: 1,
      failed: 1,
      'waiting-children': 1,
    });
    expect(yield* getJobOrFail(queue, 'plain')).toMatchObject({
      state: JobState.WAITING,
      options: OPTIONS,
      priority: 0,
    });
    expect(yield* getJobOrFail(queue, 'rich')).toMatchObject({
      priority: 7,
      traceContext: '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01',
      options: {
        attempts: 5,
        backoff: { type: 'exponential', delay: 100, maxDelay: 5_000, jitter: 0.5 },
        removeOnComplete: { age: 60_000, count: 10 },
        removeOnFail: { age: 60_000 },
      },
    });
    expect((yield* getJobOrFail(queue, 'removed-on-fail')).options.removeOnFail).toBe(true);
    expect(yield* getJobOrFail(queue, 'completed')).toMatchObject({ result: '"done"', attemptsMade: 1 });
    expect(yield* getJobOrFail(queue, 'failed')).toMatchObject({ failedReason: 'boom', attemptsMade: 1 });

    // Added before anyone could wait for them.
    const ends = yield* awaitingEnd(queue, ['plain', 'rich', 'held', 'parent']);

    // Its worker is gone. What keep-last set aside for it is added once it ends.
    expect(yield* backend.cancel(queue, 'held', { reason: 'upgraded' })).toBe('requested');
    const swept = yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 1 });
    expect(swept).toEqual({ requeued: ['active'], failed: [], cancelled: ['held'] });
    expect((yield* getJobOrFail(queue, 'next')).options.removeOnFail).toEqual({ count: 5 });

    // A job from before there was a history has one from now on.
    expect(yield* backend.getAttempts(queue, 'active')).toMatchObject([{ number: 1, outcome: AttemptOutcome.STALLED }]);
    expect(yield* backend.getAttempts(queue, 'failed')).toEqual([]);
    expect(yield* backend.getLogs(queue, 'active', { offset: 0, limit: 10 })).toEqual({
      lines: [],
      total: 0,
      dropped: 0,
    });

    expect(yield* backend.cancel(queue, 'rich', {})).toBe('cancelled');
    expect(yield* backend.cancel(queue, 'removed-on-fail', {})).toBe('cancelled');
    expect(yield* backend.cancel(queue, 'optional', {})).toBe('cancelled');
    expect(yield* idsIn(queue, JobState.CANCELLED)).toEqual(['optional', 'rich', 'held']);

    expect(yield* claimIds(queue, 2)).toEqual(['active', 'plain']);
    const lines = ['carried on'];
    yield* backend.appendLogs(queue, { id: 'active', token: 'order-0', lines, keep: 10, skipped: 0 });
    expect(yield* backend.getLogs(queue, 'active', { offset: 0, limit: 10 })).toMatchObject({
      lines: [{ text: 'carried on', attempt: 2 }],
      total: 1,
    });
    expect(yield* complete(queue, 'active', 'order-0')).toBe(JobState.COMPLETED);
    const rest = expectClaimedMany(yield* claimMany(queue, 't', 10)).map((job) => job.id);
    expect(rest).toEqual(['delayed', 'child', 'next']);
    yield* backend.fail(queue, { id: 'child', token: 't', reason: 'boom', error: '"typed"', retention: false });
    expect((yield* getJobOrFail(queue, 'child')).error).toBe('"typed"');
    expect(yield* backend.getChildren(queue, 'parent')).toMatchObject([
      { id: 'child', error: '"typed"' },
      { id: 'optional', error: undefined },
    ]);
    expect((yield* getJobOrFail(queue, 'parent')).failedReason).toBe(`child job child on ${queue} failed: boom`);
    yield* complete(queue, 'plain', 'order-1');
    expect(yield* ends).toEqual([
      { state: 'completed', result: 'null' },
      { state: 'cancelled', reason: undefined },
      { state: 'cancelled', reason: 'upgraded' },
      { state: 'failed', reason: `child job child on ${queue} failed: boom`, error: undefined },
    ]);
    expect(yield* backend.awaitResult(queue, 'completed')).toEqual({ state: 'completed', result: '"done"' });
    expect(yield* backend.retryJob(queue, 'failed')).toBe('retried');

    // Its jobs have no metadata, and are searched by their state. New ones can be indexed.
    const search = (options: Partial<RecordSearch>) =>
      Effect.map(backend.search(queue, { order: 'asc', limit: 10, ...options }), ({ jobs }) =>
        jobs.map(({ id }) => id),
      );
    expect((yield* getJobOrFail(queue, 'failed')).metadata).toBeUndefined();
    expect(yield* search({ state: JobState.WAITING })).toEqual(['failed']);
    yield* backend.add(queue, [newJob('new', { metadata: { tenant: 'acme' }, index: ['tenant'] })]);
    expect(yield* search({ metadata: { tenant: 'acme' } })).toEqual(['new']);
    // It had no schedules yet.
    const schedule = { id: 's', timing: { everyMs: 1_000 }, data: '{}', options: OPTIONS, priority: 0 };
    yield* backend.putSchedules(queue, [{ ...schedule, ifRevision: 0, dueAt: 'now', isPaused: false }]);
    const { schedules } = yield* backend.getDueSchedules(queue, { limit: 10, spread: 0 });
    const firings = schedules.map(({ dueAt, id, revision }) => ({ id, revision, dueAt, nextAt: undefined }));
    const fired = yield* backend.fireSchedules(
      queue,
      firings.map((firing) => ({ ...firing, isSkipped: false })),
    );
    expect(fired).toEqual({ outcomes: ['added'], nextInMs: undefined });
  });
}

/** Sets limits on the queue of the fixtures, which had no such thing. Two of its jobs are active, their workers gone. */
function checkLimits(queue: string) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    expect(yield* backend.getLimits(queue)).toEqual({});
    expect(yield* backend.getRateLimitDelay(queue)).toBe(0);
    yield* backend.setLimits(queue, { concurrency: 2 });
    expect((yield* claimMany(queue, 't', 10))._tag).toBe('AtCapacity');
    yield* backend.setLimits(queue, { concurrency: 3 });
    expect(expectClaimedMany(yield* claimMany(queue, 't', 10))).toHaveLength(1);
    yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 1 });
    expect(expectClaimedMany(yield* claimMany(queue, 't', 10))).toHaveLength(2);
    yield* backend.rateLimit(queue, 60_000);
    yield* backend.setLimits(queue, {});
    expect((yield* claimMany(queue, 't', 10))._tag).toBe('RateLimited');
    yield* backend.clearRateLimit(queue);
    expect((yield* claimMany(queue, 't', 10))._tag).toBe('Claimed');
  });
}

/** Adds jobs with a lane to the queue of the fixtures: those that wait there have none, and take their turn as one more. */
function checkLanes(queue: string) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    expect(yield* backend.listLanes(queue, { limit: 10 })).toEqual([]);
    const laned = (id: string, lane: string) => newJob(id, { options: { ...OPTIONS, lane } });
    yield* backend.add(queue, [laned('a1', 'a'), laned('a2', 'a'), laned('b1', 'b')]);
    yield* backend.setLimits(queue, { perLane: { concurrency: 1 } });
    const waiting = yield* idsIn(queue, JobState.WAITING);
    expect(waiting).toHaveLength(8);
    const claimed = expectClaimedMany(yield* claimMany(queue, 't', 3));
    expect(claimed.map(({ options }) => options.lane ?? '').sort()).toEqual(['', 'a', 'b']);
    const rest = expectClaimedMany(yield* claimMany(queue, 't', 10));
    expect(rest.map(({ id }) => id)).not.toContain('a2');
    yield* complete(queue, 'a1', 't');
    expect(expectClaimedMany(yield* claimMany(queue, 't', 10)).map(({ id }) => id)).toEqual(['a2']);
    expect(yield* backend.getLane(queue, 'a')).toMatchObject({ waiting: 0, active: 1 });
  });
}

/** Reads the parent of the fixtures, and has it wait again, for a child that its handler adds. */
function checkFlows(queue: string) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    const countsOf = Effect.map(backend.getChildPage(queue, 'parent', { from: 0, limit: 1 }), ({ counts }) => counts);
    const claimAll = Effect.map(claimMany(queue, 't', 10), expectClaimedMany);
    expect((yield* getJobOrFail(queue, 'parent')).waits).toBeUndefined();
    expect(yield* countsOf).toEqual({ pending: 2, completed: 0, failed: 0 });
    // Its failure is one that an older version did not count.
    expect(yield* backend.cancel(queue, 'optional', {})).toBe('cancelled');
    expect(yield* countsOf).toEqual({ pending: 1, completed: 0, failed: 1 });
    yield* claimAll;
    yield* complete(queue, 'child', 't');
    expect((yield* claimAll).map(({ id }) => id)).toContain('parent');

    const children = [{ queue, job: newJob('added'), onFailure: 'fail' as const, children: [] }];
    expect(yield* backend.suspend(queue, { id: 'parent', token: 't', key: 'more', children })).toEqual({
      _tag: 'Settled',
      state: JobState.WAITING_CHILDREN,
    });
    yield* claimAll;
    yield* complete(queue, 'added', 't');
    expect(yield* countsOf).toEqual({ pending: 0, completed: 2, failed: 1 });
    const parent = (yield* claimAll).find(({ id }) => id === 'parent');
    expect(parent?.waits).toEqual([{ key: 'more', from: 2, count: 1 }]);
    expect(yield* complete(queue, 'parent', 't')).toBe(JobState.COMPLETED);
  });
}

/** The operations of `control`, on those jobs. */
function controlJobs(queue: string) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    expect(yield* backend.changePriority(queue, 'rich', 0)).toBe('changed');
    expect(yield* backend.updatePayload(queue, 'plain', '"new"')).toBe('changed');
    expect((yield* getJobOrFail(queue, 'rich')).options.removeOnFail).toEqual({ age: 60_000 });
    expect(yield* backend.promoteAll(queue)).toBe(1);
    expect(yield* backend.retryJobs(queue, { state: JobState.COMPLETED })).toBe(1);
    expect(yield* backend.retryJobs(queue, { state: JobState.FAILED })).toBe(1);
    const waiting = yield* idsIn(queue, JobState.WAITING);
    expect(waiting).toHaveLength(8);
    expect(waiting).toEqual(expect.arrayContaining(['rich', 'delayed', 'completed', 'failed']));
    expect(yield* backend.changeDelay(queue, 'delayed', 60_000)).toBe('changed');
    expect(yield* backend.removeMany(queue, ['held', 'plain'])).toEqual(['active', 'removed']);
    expect(yield* backend.clean(queue, { state: JobState.DELAYED, olderThanMs: 0 })).toBe(1);
    expect(yield* backend.remove(queue, 'parent', { children: true })).toBe('removed');
    expect(yield* backend.drain(queue, {})).toBe(4);
    expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, active: 2 });
  });
}

for (const [client, makeClient] of Object.entries(REDIS_CLIENTS)) {
  describe(`a Redis store of pre-1.0 over ${client}`, () => {
    const layer = redisBackend().pipe(Layer.provideMerge(makeClient()));
    function test(title: string, body: (queue: string) => Effect.Effect<void, unknown, QueueBackend | Redis.Redis>) {
      it.live(title, () => runTest(layer, body(uniqueQueueName('upgrade'))));
    }

    test('goes on with its jobs', (queue) => Effect.andThen(restoreRedis(queue), checkJobs(queue)));
    test('changes and removes its jobs', (queue) => Effect.andThen(restoreRedis(queue), controlJobs(queue)));

    test('goes on with its flow', (queue) => Effect.andThen(restoreRedis(queue), checkFlows(queue)));

    test('takes limits', (queue) => Effect.andThen(restoreRedis(queue), checkLimits(queue)));

    test('takes jobs with lanes', (queue) => Effect.andThen(restoreRedis(queue), checkLanes(queue)));

    test('stores a job without optional options in the same bytes as before', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const redis = yield* Redis.Redis;
        yield* backend.add(queue, [{ id: 'plain', data: '{}', options: OPTIONS, priority: 0, delayMs: 0 }]);
        const [data, meta, ...rest] = yield* redis.send<ReadonlyArray<string>>('HVALS', `${keyPrefix(queue)}job:plain`);
        expect(data).toBe('{}');
        expect(meta).toMatch(/^0;1;\d{13};3;f10;;;0;0$/);
        expect(rest).toEqual([]);
      }));
  });
}

describe('a Postgres store of pre-1.0', () => {
  function test(title: string, body: Effect.Effect<void, unknown, SqlClient.SqlClient | Scope.Scope>) {
    it.live(title, () => runTest(POSTGRES_CLIENT, body), 30_000);
  }

  test(
    'is upgraded once, however many processes start together, and goes on with its jobs',
    Effect.gen(function* () {
      const prefix = `eq_upgrade_${crypto.randomUUID().slice(0, 8)}_`;
      yield* restoreFirstVersion(yield* SqlClient.SqlClient, prefix);
      const start = Effect.map(Layer.build(PostgresBackend.layer({ prefix })), Context.get(QueueBackend));
      const [backend] = yield* Effect.all([start, start, start], { concurrency: 'unbounded' });
      yield* checkJobs('legacy').pipe(Effect.provideService(QueueBackend, backend));
    }),
  );

  test(
    'goes on with its flow',
    Effect.gen(function* () {
      const prefix = `eq_upgrade_${crypto.randomUUID().slice(0, 8)}_`;
      yield* restoreFirstVersion(yield* SqlClient.SqlClient, prefix);
      yield* checkFlows('legacy').pipe(Effect.provide(PostgresBackend.layer({ prefix })));
    }),
  );

  test(
    'takes limits',
    Effect.gen(function* () {
      const prefix = `eq_upgrade_${crypto.randomUUID().slice(0, 8)}_`;
      yield* restoreFirstVersion(yield* SqlClient.SqlClient, prefix);
      yield* checkLimits('legacy').pipe(Effect.provide(PostgresBackend.layer({ prefix })));
    }),
  );

  test(
    'takes jobs with lanes',
    Effect.gen(function* () {
      const prefix = `eq_upgrade_${crypto.randomUUID().slice(0, 8)}_`;
      yield* restoreFirstVersion(yield* SqlClient.SqlClient, prefix);
      yield* checkLanes('legacy').pipe(Effect.provide(PostgresBackend.layer({ prefix })));
    }),
  );

  test(
    'has its jobs changed and removed',
    Effect.gen(function* () {
      const prefix = `eq_upgrade_${crypto.randomUUID().slice(0, 8)}_`;
      yield* restoreFirstVersion(yield* SqlClient.SqlClient, prefix);
      yield* controlJobs('legacy').pipe(Effect.provide(PostgresBackend.layer({ prefix })));
    }),
  );
});
