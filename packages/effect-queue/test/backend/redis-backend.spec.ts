import { describe, expect, it } from '@effect/vitest';
import { Effect, Fiber, Layer, Logger, Option, References, Schedule, Schema, Stream } from 'effect';
import type { Scope } from 'effect';
import { Redis } from 'effect/persistence';
import { TestClock } from 'effect/testing';
import type { RecordSearch } from '../../src/backend/contract/search.type.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { NewJob } from '../../src/backend/queue-backend.service.ts';
import * as RedisBackend from '../../src/backend/redis.backend.ts';
import * as Lua from '../../src/backend/redis.lua.ts';
import { JobState, QueueEventType } from '../../src/job/job.type.ts';
import type { QueueEvent, StoredJobOptions } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import { testQueueBackend } from '../../src/testing/conformance.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { awaitState, eventually, FAST } from '../support/job-test.util.ts';
import {
  hasOneRedis,
  keyPrefix,
  killRedisConnections,
  makeRedisProxy,
  REDIS_BACKENDS,
  REDIS_CLIENTS,
  REDIS_ISOLATED_DB,
  REDIS_ISOLATED_URL,
  redisBackend,
} from '../support/redis.util.ts';

for (const [client, layer] of Object.entries(REDIS_BACKENDS)) {
  testQueueBackend({ name: `redis over ${client}`, layer, runner: { describe, expect, it }, parts: ['core'] });
}

const OPTIONS: StoredJobOptions = {
  attempts: 3,
  backoff: { type: 'fixed', delay: 10 },
  removeOnComplete: false,
  removeOnFail: false,
};
const LOCK_MS = 5_000;

function newJob(id: string, overrides: Partial<NewJob> = {}): NewJob {
  return { id, data: JSON.stringify({ id }), options: OPTIONS, priority: 0, delayMs: 0, ...overrides };
}

/** The names of the keys under `prefix`, with the prefix cut off, sorted. */
function keysUnder(prefix: string) {
  return Effect.flatMap(Effect.service(Redis.Redis), (redis) =>
    redis.send<ReadonlyArray<string>>('KEYS', `${prefix.replace(/[*?[\]\\]/g, '\\$&')}*`),
  ).pipe(Effect.map((keys) => keys.map((key) => key.slice(prefix.length)).sort()));
}

function send<A>(command: string, ...args: ReadonlyArray<string>) {
  return Effect.flatMap(Effect.service(Redis.Redis), (redis) => redis.send<A>(command, ...args));
}

for (const [clientName, makeClient] of Object.entries(REDIS_CLIENTS)) {
  describe(`redis backend keys over ${clientName}`, () => {
    const layer = redisBackend().pipe(Layer.provideMerge(makeClient()));

    function test(
      title: string,
      body: (queue: string, prefix: string) => Effect.Effect<void, unknown, QueueBackend | Redis.Redis | Scope.Scope>,
      timeout = 15_000,
      run: typeof it.live = it.live,
    ) {
      run(
        title,
        () => {
          const queue = uniqueQueueName('redis-keys');
          return runTest(layer, body(queue, keyPrefix(queue)));
        },
        timeout,
      );
    }

    test('has keys for an index only once a job is indexed, and none after the last such job', (queue, prefix) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.add(queue, [newJob('a'), newJob('b', { metadata: { note: 'n' }, index: ['tenant'] })]);
        const plain = yield* keysUnder(prefix);
        expect(plain.filter((key) => key.startsWith('index:'))).toEqual([]);
        expect(yield* send('HGET', `${prefix}meta`, 'hasIndex')).toBeNull();
        const indexed = newJob('c', { metadata: { tenant: 'a:b,c' }, index: ['tenant'], name: 'mail' });
        yield* backend.add(queue, [indexed]);
        expect(yield* keysUnder(prefix)).toEqual([...plain, 'index::mail', 'index:tenant:a:b%2Cc', 'job:c'].toSorted());
        yield* backend.remove(queue, 'c');
        expect(yield* keysUnder(prefix)).toEqual(plain);
        yield* backend.add(queue, [indexed]);
        yield* backend.obliterate(queue);
        expect(yield* keysUnder(prefix)).toEqual([]);
      }));

    test('searches jobs with a sequence below zero, as a last-in, first-out one has', (queue, prefix) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* send('HSET', `${prefix}meta`, 'sequence', '-3', 'lifo', '-3');
        const tags = { metadata: { tenant: 'acme' }, index: ['tenant'] };
        yield* backend.add(queue, [
          ...['a', 'b', 'c', 'd'].map((id) => newJob(id, tags)),
          ...['e', 'f'].map((id) => newJob(id, { ...tags, priority: 1 })),
        ]);
        yield* send('HSET', `${prefix}meta`, 'sequence', '-3');
        yield* backend.add(queue, [newJob('g', { ...tags, priority: 1 })]);
        const find = (options: Pick<RecordSearch, 'state' | 'metadata'>, order: 'asc' | 'desc') =>
          Effect.gen(function* () {
            const found: Array<string> = [];
            let cursor: string | undefined;
            do {
              const page = yield* backend.search(queue, { ...options, order, limit: 1, cursor });
              found.push(...page.jobs.map((job) => job.id));
              cursor = page.next;
            } while (cursor !== undefined);
            return found;
          });
        const inLine = ['a', 'b', 'c', 'd', 'g', 'e', 'f'];
        expect((yield* find({ metadata: tags.metadata }, 'desc')).toSorted()).toEqual(inLine.toSorted());
        expect(yield* find({ state: JobState.WAITING }, 'asc')).toEqual(inLine);
        expect(yield* find({ state: JobState.WAITING }, 'desc')).toEqual(inLine.toReversed());
        expect(yield* backend.getCountsByPriority(queue)).toEqual([
          { priority: 0, count: 4 },
          { priority: 1, count: 3 },
        ]);
        yield* backend.claim(queue, { token: 't', lockMs: LOCK_MS, count: 7 });
        expect(yield* find({ state: JobState.ACTIVE }, 'asc')).toEqual(inLine);
      }));

    test('drops the index entries of jobs that a worker without indexes deleted', (queue, prefix) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const index = `${prefix}index:tenant:acme`;
        const by = { metadata: { tenant: 'acme' }, order: 'asc', limit: 10 } as const;
        const search = Effect.map(backend.search(queue, by), ({ jobs }) => jobs.map((job) => job.id));
        const jobs = ['a', 'b', 'c', 'd'].map((id) => newJob(id, { metadata: by.metadata, index: ['tenant'] }));
        yield* backend.add(queue, jobs);
        for (const id of ['b', 'c', 'd']) {
          yield* send('DEL', `${prefix}job:${id}`);
          yield* send('ZREM', `${prefix}ready`, id);
        }
        // Two of the ids are in use again: once for a job of another tenant, and once for the same.
        yield* backend.add(queue, [
          newJob('c', { metadata: { tenant: 'other' }, index: ['tenant'] }),
          newJob('d', { metadata: by.metadata, index: ['tenant'] }),
        ]);
        expect(yield* send('ZCARD', index)).toBe(5);
        expect(yield* search).toEqual(['a', 'd']);
        expect(yield* send('ZCARD', index)).toBe(2);
      }));

    test('keeps every key of a queue under its prefix, and leaves none after obliterate', (queue, prefix) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const limiter = { max: 10, durationMs: 60_000 };
        yield* backend.setLimits(queue, { concurrency: 10, rate: limiter });
        yield* backend.add(queue, [
          newJob('completed'),
          newJob('failed'),
          newJob('active'),
          newJob('waiting'),
          newJob('delayed', { delayMs: 60_000, deduplication: { id: 'key', mode: 'until-finished' } }),
        ]);
        yield* backend.claim(queue, { token: 't1', lockMs: LOCK_MS, limiter, count: 3 });
        const child = { queue, job: newJob('child'), children: [], onFailure: 'fail' } as const;
        yield* backend.addFlow({ queue, job: newJob('parent'), children: [child] });
        yield* backend.appendLogs(queue, { id: 'completed', token: 't1', lines: ['a line'], keep: 10 });
        yield* backend.complete(queue, { id: 'completed', token: 't1', result: 'null', retention: false });
        yield* backend.fail(queue, { id: 'failed', token: 't1', reason: 'boom', retention: false });
        yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 60_000 });
        yield* backend.pause(queue);
        yield* backend.putState(queue, 'group/one', {
          writes: [
            { key: 'a', value: '1' },
            { key: 'b', value: '2' },
          ],
        });
        expect(yield* keysUnder(prefix)).toEqual(
          [
            'active',
            'attempts:failed',
            'children:parent',
            'completed',
            'dedup:key',
            'dedups',
            'delayed',
            'events',
            'failed',
            'groups',
            'job:active',
            'job:child',
            'job:completed',
            'job:delayed',
            'job:failed',
            'job:parent',
            'job:waiting',
            'limiter',
            'lock:active',
            'logs:completed',
            'marker',
            'meta',
            'ready',
            'stalled-check',
            'state:group/one',
            'waiting-children',
          ].sort(),
        );

        yield* backend.obliterate(queue);
        expect(yield* keysUnder(prefix)).toEqual([]);
      }));

    test('leaves no key behind for a deduplication key that is free again', (queue, prefix) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const dedupKeys = Effect.map(keysUnder(prefix), (keys) => keys.filter((key) => key.startsWith('dedup')));
        const settle = { token: 't1', retention: true } as const;
        yield* backend.add(queue, [
          newJob('finished', { deduplication: { id: 'a', mode: 'until-finished' } }),
          newJob('failed', { deduplication: { id: 'b', mode: 'keep-last' } }),
          newJob('started', { deduplication: { id: 'c', mode: 'debounce' } }),
          newJob('removed', { delayMs: 60_000, deduplication: { id: 'd', mode: 'keep-last' } }),
          newJob('released', { delayMs: 60_000, deduplication: { id: 'e', mode: 'throttle', ttlMs: 60_000 } }),
          newJob('expired', { delayMs: 60_000, deduplication: { id: 'f', mode: 'throttle', ttlMs: 1 } }),
        ]);
        yield* backend.claim(queue, { token: 't1', lockMs: LOCK_MS, count: 3 });
        yield* backend.complete(queue, { ...settle, id: 'finished', result: 'null' });
        yield* backend.fail(queue, { ...settle, id: 'failed', reason: 'boom' });
        yield* backend.remove(queue, 'removed');
        yield* backend.releaseDeduplication(queue, 'e');
        yield* Effect.sleep('20 millis');
        // A key past its ttl goes with the next dispatch that uses one.
        yield* backend.add(queue, [newJob('last', { deduplication: { id: 'g', mode: 'until-finished' } })]);
        expect(yield* dedupKeys).toEqual(['dedup:g', 'dedups']);
        yield* backend.remove(queue, 'last');
        expect(yield* dedupKeys).toEqual([]);
        yield* backend.obliterate(queue);
      }));

    test('keeps a state group in one hash, a value and a version per key, and deletes it with the group', (queue, prefix) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.putState(queue, 'g', {
          writes: [
            { key: 'a', value: 'one' },
            { key: 'b', value: 'two' },
          ],
        });
        yield* backend.putState(queue, 'g', { writes: [{ key: 'a', value: 'three', ifVersion: 1 }] });
        expect(yield* keysUnder(prefix)).toEqual(['groups', 'state:g']);
        const fields = yield* send<ReadonlyArray<string | null>>(
          'HMGET',
          `${prefix}state:g`,
          'd:a',
          'v:a',
          'd:b',
          'v:b',
        );
        expect(fields.map(String)).toEqual(['three', '2', 'two', '1']);
        expect(Number(yield* send<number>('HLEN', `${prefix}state:g`))).toBe(4);

        // A failed conditional write leaves no trace, not even an empty hash.
        expect(yield* backend.putState(queue, 'other', { writes: [{ key: 'a', value: 'x', ifVersion: 3 }] })).toBe(
          false,
        );
        expect(yield* keysUnder(prefix)).toEqual(['groups', 'state:g']);

        yield* backend.removeState(queue, 'g');
        expect(yield* keysUnder(prefix)).toEqual([]);
      }));

    test('never puts a job back in line that the same obliterate script deletes', (queue, prefix) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const redis = yield* Redis.Redis;
        const other = `${queue}-other`;
        // Deleting `inner` fails `middle`, on the other queue, and that would let `root` run.
        yield* backend.addFlow({
          queue,
          job: newJob('root', { priority: 5 }),
          children: [
            {
              queue: other,
              job: newJob('middle'),
              onFailure: 'ignore',
              children: [
                {
                  queue,
                  job: newJob('inner'),
                  onFailure: 'fail',
                  children: [{ queue: other, job: newJob('leaf'), onFailure: 'fail', children: [] }],
                },
              ],
            },
          ],
        });
        // One script and not the method, which repeats it, as a worker can claim in between.
        yield* redis.eval(Lua.obliterate)(prefix, 500);
        expect((yield* backend.claim(queue, { token: 't', lockMs: LOCK_MS }))._tag).toBe('Empty');
        expect(yield* keysUnder(prefix)).toEqual([]);
        expect(Option.getOrThrow(yield* backend.getJob(other, 'middle')).state).toBe(JobState.FAILED);
        yield* backend.obliterate(other);
      }));

    test('obliterates a queue whose name has pattern characters without touching its neighbours', () =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const base = uniqueQueueName('redis-keys');
        const pattern = `${base}*[a]?`;
        // A name the pattern would match if obliterate did not escape it.
        const neighbour = `${base}xxaz`;
        yield* backend.add(pattern, [newJob('a')]);
        yield* backend.add(neighbour, [newJob('a')]);
        yield* backend.obliterate(pattern);
        expect(yield* keysUnder(`eq:{${pattern}}:`)).toEqual([]);
        expect((yield* backend.getCounts(neighbour)).waiting).toBe(1);
        yield* backend.obliterate(neighbour);
      }));

    test('deletes the lock when a job settles, and the job when it is removed or trimmed', (queue, prefix) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const stalledOptions = { ...OPTIONS, removeOnFail: true };
        yield* backend.add(queue, [
          newJob('kept'),
          newJob('retired'),
          newJob('trimmed'),
          newJob('retried'),
          newJob('stalled', { options: stalledOptions }),
          newJob('removed'),
        ]);
        yield* backend.claim(queue, { token: 't1', lockMs: LOCK_MS, count: 4 });
        expect(yield* send<string | null>('GET', `${prefix}lock:kept`)).toBe('t1');
        const ttl = yield* send<number>('PTTL', `${prefix}lock:kept`);
        expect(Number(ttl)).toBeGreaterThan(0);
        expect(Number(ttl)).toBeLessThanOrEqual(LOCK_MS);

        yield* backend.complete(queue, { id: 'kept', token: 't1', result: 'null', retention: false });
        yield* backend.complete(queue, { id: 'retired', token: 't1', result: 'null', retention: true });
        yield* backend.fail(queue, { id: 'trimmed', token: 't1', reason: 'boom', retention: { count: 0 } });
        yield* backend.retry(queue, { id: 'retried', token: 't1', delayMs: 60_000, reason: 'x', isAttempt: true });
        yield* backend.claim(queue, { token: 't2', lockMs: 50 });
        yield* Effect.sleep('100 millis');
        expect(yield* backend.recoverStalled(queue, { maxStalledCount: 0, intervalMs: 1 })).toEqual({
          requeued: [],
          failed: ['stalled'],
          cancelled: [],
        });
        expect(yield* backend.remove(queue, 'removed')).toBe('removed');

        const keys = yield* keysUnder(prefix);
        expect(keys.filter((key) => key.startsWith('lock:'))).toEqual([]);
        expect(keys.filter((key) => key.startsWith('job:'))).toEqual(['job:kept', 'job:retried']);
        expect(yield* send<number>('ZCARD', `${prefix}failed`)).toBe(0);
        expect(yield* send<number>('SCARD', `${prefix}active`)).toBe(0);
        yield* backend.obliterate(queue);
      }));

    test('keeps insertion order at the highest priority after four billion jobs', (queue, prefix) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        // The score is priority * 2^32 + sequence: the last sequences below 2^32 give the largest scores there are.
        yield* send('HSET', `${prefix}meta`, 'sequence', String(2 ** 32 - 4));
        const top = JobQueue.MAX_PRIORITY;
        // Ids sort opposite to insertion order, so scores that rounded to the same double would fall back to id order.
        yield* backend.add(queue, [
          newJob('zz', { priority: top }),
          newJob('mm', { priority: top }),
          newJob('aa', { priority: top }),
        ]);
        // Bun's client returns a number, node-redis a string.
        expect(Number(yield* send('ZSCORE', `${prefix}ready`, 'aa'))).toBe(Number.MAX_SAFE_INTEGER);
        const waiting = yield* backend.getJobs(queue, JobState.WAITING, { offset: 0, limit: 10 });
        expect(waiting.map((job) => job.id)).toEqual(['zz', 'mm', 'aa']);
      }));

    test('keeps the place in line of a replaced job after four billion jobs', (queue, prefix) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const debounced = { deduplication: { id: 'key', mode: 'debounce' } } as const;
        yield* send('HSET', `${prefix}meta`, 'sequence', String(2 ** 32));
        yield* backend.add(queue, [newJob('first'), newJob('second', debounced), newJob('third')]);
        yield* backend.add(queue, [newJob('replacement', debounced)]);
        const waiting = yield* backend.getJobs(queue, JobState.WAITING, { offset: 0, limit: 10 });
        expect(waiting.map((job) => job.id)).toEqual(['first', 'second', 'third']);
        yield* backend.obliterate(queue);
      }));

    test('leaves no wake-up token for a delayed job that an idle worker already waits for', (queue, prefix) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const waiter = yield* backend.waiter(queue);
        const markerLength = Effect.map(send<number>('LLEN', `${prefix}marker`), Number);
        yield* backend.add(queue, [newJob('later', { delayMs: 60_000 })]);
        yield* waiter.await(1_000);
        expect((yield* backend.claim(queue, { token: 't1', lockMs: LOCK_MS }))._tag).toBe('Empty');
        yield* backend.add(queue, [newJob('a')]);
        yield* waiter.await(1_000);
        expect((yield* backend.claim(queue, { token: 't2', lockMs: LOCK_MS }))._tag).toBe('Claimed');
        expect(yield* markerLength).toBe(0);
        yield* backend.obliterate(queue);
      }));

    test('never leaves more than one wake-up token on the marker', (queue, prefix) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const markerLength = Effect.map(send<number>('LLEN', `${prefix}marker`), Number);
        yield* backend.add(queue, [newJob('a'), newJob('b')]);
        yield* backend.add(queue, [newJob('c'), newJob('later', { delayMs: 60_000 })]);
        expect(yield* markerLength).toBe(1);
        yield* backend.claim(queue, { token: 't1', lockMs: LOCK_MS, count: 2 });
        yield* backend.retry(queue, { id: 'a', token: 't1', delayMs: 0, reason: undefined, isAttempt: false });
        yield* backend.fail(queue, { id: 'b', token: 't1', reason: 'boom', retention: false });
        yield* backend.retryJob(queue, 'b');
        yield* backend.pause(queue);
        yield* backend.resume(queue);
        yield* backend.resume(queue);
        expect(yield* markerLength).toBe(1);

        // A waiter takes the token; nothing puts a second one there while no work arrives.
        const waiter = yield* backend.waiter(queue);
        yield* waiter.await(1_000);
        expect(yield* markerLength).toBe(0);
        yield* backend.obliterate(queue);
      }));

    test(
      'caps the event stream near 10,000 entries',
      (queue, prefix) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          for (let batch = 0; batch < 4; batch++) {
            yield* backend.add(
              queue,
              Array.from({ length: 2_650 }, (_, i) => newJob(`job-${batch}-${i}`, { data: '0' })),
            );
          }
          const length = Number(yield* send<number>('XLEN', `${prefix}events`));
          // MAXLEN ~ trims whole stream nodes, so the length sits just above the cap.
          expect(length).toBeGreaterThanOrEqual(10_000);
          expect(length).toBeLessThan(10_300);
          expect((yield* backend.getCounts(queue)).waiting).toBe(10_600);
          yield* backend.obliterate(queue);
        }),
      30_000,
    );

    // Regression: finish scores used to take their tiebreak from a counter modulo 1000, so the job that finished as
    // the counter wrapped sorted as older than the 999 before it whenever they shared a millisecond.
    test(
      'keeps finish order across more than a thousand jobs finishing back to back',
      (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const ids = Array.from({ length: 1_100 }, (_, i) => `job-${i}`);
          // Jobs only share a millisecond by chance, so this repeats to give a wrong order every chance to show.
          for (let attempt = 0; attempt < 3; attempt++) {
            const name = `${queue}-${attempt}`;
            const keys = keyPrefix(name);
            yield* backend.add(
              name,
              ids.map((id) => newJob(id)),
            );
            yield* backend.claim(name, { token: 't1', lockMs: LOCK_MS, count: ids.length });
            yield* Effect.forEach(
              ids,
              (id) => backend.complete(name, { id, token: 't1', result: 'null', retention: false }),
              { concurrency: 'unbounded' },
            );
            // The event stream records the order the jobs really finished in.
            const entries = yield* send<ReadonlyArray<readonly [string, ReadonlyArray<string>]>>(
              'XRANGE',
              `${keys}events`,
              '-',
              '+',
            );
            const finished = entries
              .map(([, fields]) => fields)
              .filter((fields) => fields[fields.indexOf('type') + 1] === QueueEventType.COMPLETED)
              .map((fields) => fields[fields.indexOf('job') + 1] ?? '');
            const listed = yield* backend.getJobs(name, JobState.COMPLETED, { offset: 0, limit: ids.length });
            yield* backend.obliterate(name);
            expect(finished).toHaveLength(ids.length);
            expect(listed.map((job) => job.id)).toEqual(finished.toReversed());
          }
        }),
      30_000,
    );

    test('isolates backends with different prefixes on one Redis', (queue) =>
      Effect.gen(function* () {
        const suffix = crypto.randomUUID().slice(0, 8);
        const [left, right] = [`eq-left-${suffix}`, `eq-right-${suffix}`];
        const backendWith = (prefix: string) =>
          Effect.service(QueueBackend).pipe(Effect.provide(RedisBackend.layer({ prefix })));
        const first = yield* backendWith(left);
        const second = yield* backendWith(right);

        yield* first.add(queue, [newJob('a', { data: '"left"' }), newJob('b')]);
        yield* second.add(queue, [newJob('a', { data: '"right"' })]);
        yield* first.pause(queue);
        expect(Option.getOrThrow(yield* first.getJob(queue, 'a')).data).toBe('"left"');
        expect(Option.getOrThrow(yield* second.getJob(queue, 'a')).data).toBe('"right"');
        expect(yield* second.isPaused(queue)).toBe(false);
        expect((yield* second.getCounts(queue)).waiting).toBe(1);
        expect((yield* (yield* QueueBackend).getCounts(queue)).waiting).toBe(0);

        expect((yield* keysUnder(`${left}:{${queue}}:`)).length).toBeGreaterThan(0);
        expect((yield* keysUnder(`${right}:{${queue}}:`)).length).toBeGreaterThan(0);
        expect(yield* keysUnder(keyPrefix(queue))).toEqual([]);

        yield* first.obliterate(queue);
        expect(yield* keysUnder(`${left}:{${queue}}:`)).toEqual([]);
        expect((yield* second.claim(queue, { token: 't1', lockMs: LOCK_MS }))._tag).toBe('Claimed');
        yield* second.obliterate(queue);
      }));

    test('measures delays, locks and timestamps by the Redis clock while the client clock stands still', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const realSleep = (millis: number) => TestClock.withLive(Effect.sleep(`${millis} millis`));
        // Under the test clock the client believes it is 1970 and no time passes.
        expect(yield* Effect.clockWith((clock) => clock.currentTimeMillis)).toBe(0);
        const now = yield* backend.time(queue);
        expect(Math.abs(now - Date.now())).toBeLessThan(60_000);

        yield* backend.add(queue, [newJob('a', { delayMs: 150 })]);
        const added = Option.getOrThrow(yield* backend.getJob(queue, 'a'));
        expect(added.createdAt).toBeGreaterThanOrEqual(now);
        expect(added.processAt).toBe(added.createdAt + 150);
        expect((yield* backend.claim(queue, { token: 't1', lockMs: 100 }))._tag).toBe('Empty');
        yield* realSleep(200);
        const claimed = yield* backend.claim(queue, { token: 't1', lockMs: 100 });
        expect(claimed._tag).toBe('Claimed');
        expect(claimed._tag === 'Claimed' ? claimed.jobs[0].processedAt : 0).toBeGreaterThanOrEqual(
          added.createdAt + 150,
        );
        yield* realSleep(150);
        expect(yield* backend.recoverStalled(queue, { maxStalledCount: 1, intervalMs: 1 })).toEqual({
          requeued: ['a'],
          failed: [],
          cancelled: [],
        });
        yield* backend.obliterate(queue);
      }).pipe(Effect.provide(TestClock.layer())));
  });

  describe.skipIf(!hasOneRedis)(`redis backend over ${clientName} when its connections drop`, () => {
    // On its own logical database, so killing "every connection on that database" only hits this suite.
    const layer = redisBackend().pipe(Layer.provideMerge(makeClient(REDIS_ISOLATED_URL)));
    const Payload = Schema.Struct({ n: Schema.Number });

    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Redis.Redis | Scope.Scope>) {
      it.live(title, () => runTest(layer, body), 30_000);
    }

    test(
      'keeps a worker processing jobs dispatched after every connection was killed',
      Effect.gen(function* () {
        const queue = JobQueue.define({ name: uniqueQueueName('redis-drop'), payload: Payload, result: Schema.Number });
        yield* JobWorker.run(queue, ({ payload }) => Effect.succeed(payload.n * 2), FAST).pipe(Effect.forkScoped);
        const { id: before } = yield* queue.dispatch({ n: 1 });
        expect((yield* awaitState(queue, before, JobState.COMPLETED)).result).toBe(2);
        // The worker is idle, blocked on its reserved connection.
        yield* Effect.sleep('300 millis');

        expect(yield* Effect.promise(async () => await killRedisConnections(REDIS_ISOLATED_DB))).toBeGreaterThanOrEqual(
          2,
        );
        // A dispatch may fail while the client reconnects; the custom id makes retrying it safe.
        const { id: after } = yield* queue
          .dispatch({ n: 21 }, { jobId: 'after-the-drop' })
          .pipe(Effect.retry({ schedule: Schedule.spaced('100 millis'), times: 50 }));
        expect((yield* awaitState(queue, after, JobState.COMPLETED, '15 seconds')).result).toBe(42);
        yield* queue.obliterate();
      }),
    );

    // Regression: a killed connection used to fail the stream, leaving the consumer to resubscribe by hand.
    test(
      'keeps an event stream going after its connection was killed, without losing or repeating an event',
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const queue = uniqueQueueName('redis-drop');
        const seen: Array<QueueEvent> = [];
        const loggedQueues: Array<unknown> = [];
        const logger = Logger.make(({ fiber }) => {
          loggedQueues.push(fiber.getRef(References.CurrentLogAnnotations)['queue']);
        });
        const fiber = yield* Stream.unwrap(backend.subscribe(queue)).pipe(
          Stream.runForEach((event) => Effect.sync(() => seen.push(event))),
          Effect.provide(Logger.layer([logger])),
          Effect.forkChild,
        );
        yield* Effect.sleep('200 millis');
        yield* backend.add(queue, [newJob('a')]);
        yield* eventually(
          Effect.sync(() => seen.length),
          (count) => count === 1,
        );

        expect(yield* Effect.promise(async () => await killRedisConnections(REDIS_ISOLATED_DB))).toBeGreaterThanOrEqual(
          1,
        );
        // Emitted while the stream has no connection.
        yield* backend
          .add(queue, [newJob('b')])
          .pipe(Effect.retry({ schedule: Schedule.spaced('100 millis'), times: 50 }));
        yield* eventually(
          Effect.sync(() => seen.length),
          (count) => count >= 2,
          '10 seconds',
        );
        yield* backend.add(queue, [newJob('c')]);
        yield* eventually(
          Effect.sync(() => seen.length),
          (count) => count >= 3,
        );
        yield* Effect.sleep('200 millis');
        expect(seen.map((event) => [event.type, event.jobId])).toEqual([
          [QueueEventType.ADDED, 'a'],
          [QueueEventType.ADDED, 'b'],
          [QueueEventType.ADDED, 'c'],
        ]);
        expect(new Set(loggedQueues)).toEqual(new Set([queue]));
        expect(fiber.pollUnsafe()).toBeUndefined();
        yield* Fiber.interrupt(fiber);
        yield* backend.obliterate(queue);
      }),
    );

    it.live(
      'replaces the connections of an idle worker and an event stream that went silent without closing',
      () =>
        Effect.gen(function* () {
          const proxy = yield* makeRedisProxy;
          const queue = JobQueue.define({
            name: uniqueQueueName('redis-drop'),
            payload: Payload,
            result: Schema.Number,
          });
          const completed: Array<string | undefined> = [];
          yield* Effect.gen(function* () {
            yield* queue.events().pipe(
              Stream.filter((event) => event.type === QueueEventType.COMPLETED),
              Stream.runForEach((event) => Effect.sync(() => completed.push(event.jobId))),
              Effect.forkScoped,
            );
            yield* JobWorker.run(queue, ({ payload }) => Effect.succeed(payload.n), {
              ...FAST,
              blockTimeout: '1 second',
            }).pipe(Effect.forkScoped);
            yield* Effect.sleep('200 millis');
            yield* queue.dispatch({ n: 1 }, { jobId: 'before' });
            yield* eventually(Effect.succeed(completed), (ids) => ids.includes('before'));
            // The first connection is the shared one; the worker and the stream hold the other two.
            expect(proxy.silence(1)).toBe(2);
            yield* queue.dispatch({ n: 2 }, { jobId: 'after' });
            yield* awaitState(queue, 'after', JobState.COMPLETED, '15 seconds');
            yield* eventually(Effect.succeed(completed), (ids) => ids.includes('after'), '15 seconds');
            yield* queue.obliterate();
          }).pipe(Effect.scoped, Effect.provide(redisBackend().pipe(Layer.provideMerge(makeClient(proxy.url)))));
        }).pipe(Effect.scoped),
      40_000,
    );

    test(
      'keeps an event stream going through a second dropped connection',
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const queue = uniqueQueueName('redis-drop');
        const seen: Array<QueueEvent> = [];
        const fiber = yield* Stream.unwrap(backend.subscribe(queue)).pipe(
          Stream.runForEach((event) => Effect.sync(() => seen.push(event))),
          Effect.forkChild,
        );
        yield* Effect.sleep('200 millis');
        for (const id of ['a', 'b']) {
          yield* Effect.promise(async () => await killRedisConnections(REDIS_ISOLATED_DB));
          yield* backend
            .add(queue, [newJob(id)])
            .pipe(Effect.retry({ schedule: Schedule.spaced('100 millis'), times: 50 }));
          yield* eventually(
            Effect.sync(() => seen.map((event) => event.jobId)),
            (ids) => ids.includes(id),
            '10 seconds',
          );
        }
        expect(seen.map((event) => event.jobId)).toEqual(['a', 'b']);
        yield* Fiber.interrupt(fiber);
        yield* backend.obliterate(queue);
      }),
    );
  });
}
