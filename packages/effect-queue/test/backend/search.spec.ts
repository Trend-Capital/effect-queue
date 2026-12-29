import { describe, expect, it } from '@effect/vitest';
import { Effect, Layer, Random } from 'effect';
import { Redis } from 'effect/persistence';
import { SqlClient } from 'effect/sql';
import type { RecordSearch } from '../../src/backend/contract/search.type.ts';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { NewFlow, NewJob } from '../../src/backend/queue-backend.service.ts';
import * as RedisBackend from '../../src/backend/redis.backend.ts';
import { InvalidSearchError } from '../../src/backend/search.util.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { JobMetadata, JobRecord, Retention } from '../../src/job/job.type.ts';
import {
  claimMany,
  complete,
  expectClaimedMany,
  fail,
  finish,
  getJobOrFail,
  idsIn,
  newJob,
  OPTIONS,
} from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { POSTGRES_CLIENT } from '../support/postgres.util.ts';
import { REDIS_CLIENTS } from '../support/redis.util.ts';

type Store = {
  readonly layer: Layer.Layer<QueueBackend | Redis.Redis | SqlClient.SqlClient, unknown>;
  /** How many entries the store's own index has for a queue. */
  readonly countEntries: (queue: string) => Effect.Effect<number, unknown, Redis.Redis | SqlClient.SqlClient>;
};

// Each store with its client next to it, to look at what it stored. A test only asks for the client it has.
const STORES = {
  memory: { layer: MemoryBackend.layer, countEntries: undefined },
  ...Object.fromEntries(
    Object.entries(REDIS_CLIENTS).map(([name, makeClient]) => [
      name,
      { layer: RedisBackend.layer().pipe(Layer.provideMerge(makeClient())), countEntries: countRedisEntries },
    ]),
  ),
  postgres: {
    layer: PostgresBackend.layer().pipe(Layer.provideMerge(POSTGRES_CLIENT)),
    countEntries: countPostgresEntries,
  },
} as unknown as Record<string, Omit<Store, 'countEntries'> & Partial<Pick<Store, 'countEntries'>>>;

function indexKeys(queue: string) {
  return Effect.flatMap(Effect.service(Redis.Redis), (redis) =>
    redis.send<ReadonlyArray<string>>('KEYS', `eq:{${queue}}:index:*`),
  );
}

function countRedisEntries(queue: string) {
  return Effect.gen(function* () {
    const redis = yield* Redis.Redis;
    const sizes = yield* Effect.forEach(yield* indexKeys(queue), (key) => redis.send<number>('ZCARD', key));
    return sizes.reduce((sum, size) => sum + size, 0);
  });
}

function countPostgresEntries(queue: string) {
  return Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const [row] = yield* sql<{ readonly count: bigint }>`SELECT count(*) AS count FROM eq_index WHERE queue = ${queue}`;
    return Number(row?.count);
  });
}

const INDEX = ['tenant', 'kind'];

function tagged(id: string, metadata: JobMetadata, overrides: Partial<NewJob> = {}): NewJob {
  return newJob(id, { metadata, index: INDEX, ...overrides });
}

function search(queue: string, options: Partial<RecordSearch>) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) =>
    backend.search(queue, { order: 'asc', limit: 100, ...options }),
  );
}

/** Goes through every page, and returns the jobs of all. */
function searchAll(queue: string, options: Partial<RecordSearch>) {
  return Effect.gen(function* () {
    const jobs: Array<JobRecord> = [];
    let cursor: string | undefined;
    do {
      const page = yield* search(queue, { ...options, cursor });
      jobs.push(...page.jobs);
      cursor = page.next;
    } while (cursor !== undefined);
    return jobs;
  });
}

const idsOf = (jobs: ReadonlyArray<JobRecord>) => jobs.map((job) => job.id);

function findIds(queue: string, options: Partial<RecordSearch>) {
  return Effect.map(searchAll(queue, options), idsOf);
}

function add(queue: string, jobs: ReadonlyArray<NewJob>) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.add(queue, jobs));
}

/** Adds the jobs in several milliseconds, `size` in each. Returns when each group was created. */
function addOverTime(queue: string, jobs: ReadonlyArray<NewJob>, size: number) {
  return Effect.gen(function* () {
    const times: Array<number> = [];
    for (let i = 0; i < jobs.length; i += size) {
      yield* add(queue, jobs.slice(i, i + size));
      times.push((yield* getJobOrFail(queue, jobs[i]?.id ?? '')).createdAt);
      yield* Effect.sleep('3 millis');
    }
    return times;
  });
}

for (const [name, { countEntries, layer }] of Object.entries(STORES)) {
  describe(`searching on ${name}`, () => {
    function test(
      title: string,
      body: (queue: string) => Effect.Effect<void, unknown, QueueBackend | Redis.Redis | SqlClient.SqlClient>,
      timeout?: number,
    ) {
      it.live(title, () => runTest(layer, body(uniqueQueueName('search'))), timeout);
    }

    function expectEntries(queue: string, count: number) {
      return countEntries === undefined
        ? Effect.void
        : Effect.map(countEntries(queue), (entries) => expect(entries).toBe(count));
    }

    test('finds last-in, first-out jobs, page by page, and counts them with their priority', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const jobs = Array.from({ length: 12 }, (_, i) =>
          tagged(`j${i}`, { tenant: 'acme' }, { isLifo: i % 3 !== 0, priority: Math.floor(i / 6) }),
        );
        yield* addOverTime(queue, jobs, 1);
        yield* add(queue, [tagged('later', { tenant: 'acme' }, { isLifo: true, delayMs: 60_000 })]);
        const line = ['j5', 'j4', 'j2', 'j1', 'j0', 'j3', 'j11', 'j10', 'j8', 'j7', 'j6', 'j9'];
        const created = [...jobs.map((job) => job.id), 'later'];
        for (const limit of [1, 5, 100]) {
          const waiting = { state: JobState.WAITING, limit } as const;
          expect(yield* findIds(queue, waiting)).toEqual(line);
          expect(yield* findIds(queue, { ...waiting, order: 'desc' })).toEqual(line.toReversed());
          expect(yield* findIds(queue, { metadata: { tenant: 'acme' }, limit })).toEqual(created);
          expect(yield* findIds(queue, { metadata: { tenant: 'acme' }, limit, order: 'desc' })).toEqual(
            created.toReversed(),
          );
        }
        expect(yield* findIds(queue, { state: JobState.DELAYED })).toEqual(['later']);
        expect(yield* backend.getCountsByPriority(queue)).toEqual([
          { priority: 0, count: 6 },
          { priority: 1, count: 6 },
        ]);
      }));

    test('keeps up with jobs that are changed, retried and removed from outside', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const acme = { metadata: { tenant: 'acme' } };
        const ids = ['a', 'b', 'c', 'd', 'e', 'f'];
        yield* add(
          queue,
          ids.map((id, i) => tagged(id, { tenant: 'acme' }, { isLifo: i % 2 === 1 })),
        );
        yield* backend.changePriority(queue, 'a', 5);
        yield* backend.updatePayload(queue, 'b', '"new"');
        yield* backend.changeDelay(queue, 'c', 60_000);
        expect((yield* findIds(queue, acme)).toSorted()).toEqual(ids);
        expect(yield* backend.getCountsByPriority(queue)).toEqual([
          { priority: 0, count: 4 },
          { priority: 5, count: 1 },
        ]);
        yield* backend.remove(queue, 'a');
        yield* backend.removeMany(queue, ['b']);
        yield* expectEntries(queue, 4);
        expect(yield* backend.clean(queue, { state: JobState.DELAYED, olderThanMs: 0 })).toBe(1);
        yield* finish(queue, 'f', {});
        expect(yield* backend.retryJobs(queue, { state: JobState.COMPLETED })).toBe(1);
        yield* finish(queue, 'f', { isFailure: true });
        expect(yield* findIds(queue, { ...acme, state: JobState.FAILED })).toEqual(['f']);
        expect(yield* backend.clean(queue, { state: JobState.FAILED, olderThanMs: 0 })).toBe(1);
        yield* expectEntries(queue, 2);
        yield* backend.drain(queue, {});
        yield* expectEntries(queue, 0);
        expect(yield* findIds(queue, acme)).toEqual([]);
      }));

    test('stores metadata with a job and returns it with every read and claim', (queue) =>
      Effect.gen(function* () {
        const metadata = { tenant: 'acme', note: '50%, "a"; b=c\n:é😀', empty: '' };
        yield* add(queue, [tagged('a', metadata), newJob('plain')]);
        expect((yield* getJobOrFail(queue, 'a')).metadata).toEqual(metadata);
        expect((yield* getJobOrFail(queue, 'a')).options).toEqual(OPTIONS);
        expect((yield* getJobOrFail(queue, 'plain')).metadata).toBeUndefined();
        const claimed = expectClaimedMany(yield* claimMany(queue, 't', 2));
        expect(claimed.map((job) => job.metadata)).toEqual([metadata, undefined]);
        yield* expectEntries(queue, 1);
      }));

    test('finds jobs by one field, by several, by name, and by state with them', (queue) =>
      Effect.gen(function* () {
        yield* add(queue, [
          tagged('a', { tenant: 'acme', kind: 'x' }, { name: 'report' }),
          tagged('b', { tenant: 'acme', kind: 'y' }, { name: 'mail' }),
          tagged('c', { tenant: 'other', kind: 'x' }, { name: 'report', delayMs: 60_000 }),
          tagged('d', { tenant: 'acme', kind: 'x' }, { delayMs: 60_000 }),
          newJob('e'),
        ]);
        expect(yield* findIds(queue, { metadata: { tenant: 'acme' } })).toEqual(['a', 'b', 'd']);
        expect(yield* findIds(queue, { metadata: { tenant: 'acme' }, order: 'desc' })).toEqual(['d', 'b', 'a']);
        expect(yield* findIds(queue, { metadata: { tenant: 'acme', kind: 'x' } })).toEqual(['a', 'd']);
        expect(yield* findIds(queue, { name: 'report' })).toEqual(['a', 'c']);
        expect(yield* findIds(queue, { name: 'report', metadata: { tenant: 'other' } })).toEqual(['c']);
        expect(yield* findIds(queue, { metadata: { kind: 'x' }, state: JobState.DELAYED })).toEqual(['c', 'd']);
        expect(yield* findIds(queue, { metadata: { kind: 'x' }, state: JobState.ACTIVE })).toEqual([]);
        expect(yield* findIds(queue, { metadata: { tenant: 'none' } })).toEqual([]);
        expect(yield* findIds(uniqueQueueName('empty'), { metadata: { tenant: 'acme' } })).toEqual([]);
        yield* finish(queue, 'a', {});
        expect(yield* findIds(queue, { metadata: { kind: 'x' }, state: JobState.COMPLETED })).toEqual(['a']);
        expect(yield* findIds(queue, { metadata: { kind: 'x' } })).toEqual(['a', 'c', 'd']);
      }));

    test('keeps values that look alike apart, and does not find a field without an index', (queue) =>
      Effect.gen(function* () {
        const values = ['a', 'A', 'a ', 'a,b', 'a;b', 'a%2Cb', 'a:b', '', '+a', 'é', '😀', 'x'.repeat(512), '\n'];
        yield* add(
          queue,
          values.map((tenant, i) => tagged(`j${i}`, { tenant, note: tenant })),
        );
        for (const [i, tenant] of values.entries()) {
          expect(yield* findIds(queue, { metadata: { tenant } })).toEqual([`j${i}`]);
        }
        expect(yield* findIds(queue, { metadata: { note: 'a' } })).toEqual([]);
        yield* expectEntries(queue, values.length);
      }));

    test('finds jobs by when they were created, the start included and the end not', (queue) =>
      Effect.gen(function* () {
        const jobs = Array.from({ length: 12 }, (_, i) => tagged(`j${i}`, { tenant: 'acme' }));
        const [, second = 0, third = 0] = yield* addOverTime(queue, jobs, 4);
        for (const by of [{ metadata: { tenant: 'acme' } }, { state: JobState.WAITING }]) {
          for (const limit of [3, 100]) {
            const range = (createdAfter?: number, createdBefore?: number) =>
              Effect.map(findIds(queue, { ...by, createdAfter, createdBefore, limit }), (ids) => ids.join());
            expect(yield* range(second)).toBe('j4,j5,j6,j7,j8,j9,j10,j11');
            expect(yield* range(undefined, second)).toBe('j0,j1,j2,j3');
            expect(yield* range(second, third)).toBe('j4,j5,j6,j7');
            expect(yield* range(third + 1)).toBe('');
          }
        }
      }));

    test('pages through a state in the order of its list, in both directions', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* add(queue, [
          newJob('low', { priority: 9 }),
          ...['a', 'b', 'c', 'd', 'e'].map((id) => newJob(id)),
          newJob('high-delay', { delayMs: 90_000 }),
          ...['x', 'y', 'z'].map((id) => newJob(id, { delayMs: 60_000 })),
        ]);
        yield* backend.addFlow({
          queue,
          job: newJob('parent'),
          children: [{ queue, job: newJob('child', { priority: 10 }), children: [], onFailure: 'fail' }],
        });
        yield* finish(queue, 'a', {});
        yield* finish(queue, 'b', {});
        yield* finish(queue, 'c', { isFailure: true });
        yield* claimMany(queue, 't', 2);
        yield* backend.cancel(queue, 'z', {});
        for (const state of Object.values(JobState)) {
          const forwards = yield* findIds(queue, { state, limit: 1 });
          expect(forwards).toHaveLength((yield* backend.getCounts(queue))[state]);
          expect(yield* findIds(queue, { state, limit: 1, order: 'desc' })).toEqual(forwards.toReversed());
          expect(yield* findIds(queue, { state })).toEqual(forwards);
          const listed = yield* backend.getJobs(queue, state, { offset: 0, limit: 10, order: 'asc' });
          expect(forwards).toEqual(idsOf(listed));
        }
      }));

    test('lists a state in either direction, by offset', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const ids = ['a', 'b', 'c', 'd', 'e'];
        const list = (state: JobState, order: 'asc' | 'desc', offset = 0, limit = 100) =>
          Effect.map(backend.getJobs(queue, state, { offset, limit, order }), (jobs) => idsOf(jobs).join(''));
        yield* add(
          queue,
          ids.map((id) => newJob(id, { delayMs: 60_000 })),
        );
        for (const state of [JobState.DELAYED, JobState.WAITING, JobState.ACTIVE, JobState.COMPLETED]) {
          if (state === JobState.WAITING) {
            yield* Effect.forEach(ids, (id) => backend.remove(queue, id));
            yield* add(
              queue,
              ids.map((id) => newJob(id)),
            );
          } else if (state === JobState.ACTIVE) {
            yield* claimMany(queue, 't', 5);
          } else if (state === JobState.COMPLETED) {
            yield* Effect.forEach(ids, (id) => complete(queue, id, 't'));
          }
          expect(yield* list(state, 'asc')).toBe('abcde');
          expect(yield* list(state, 'desc')).toBe('edcba');
          expect(yield* list(state, 'desc', 1, 2)).toBe('dc');
          expect(yield* list(state, 'desc', 4, 2)).toBe('a');
          expect(yield* list(state, 'desc', 5, 2)).toBe('');
          expect(yield* list(state, 'desc', 0, Number.MAX_SAFE_INTEGER)).toBe('edcba');
        }
        expect(yield* idsIn(queue, JobState.COMPLETED)).toEqual(ids.toReversed());
      }));

    test(
      'neither skips nor repeats a job while others are added, finish and are removed between pages',
      (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const by = { metadata: { tenant: 'acme' } };
          const staying = Array.from({ length: 30 }, (_, i) => tagged(`stay-${i}`, by.metadata, { delayMs: 60_000 }));
          const going = Array.from({ length: 30 }, (_, i) => tagged(`go-${i}`, by.metadata));
          yield* add(
            queue,
            staying.flatMap((job, i) => [job, ...going.slice(i, i + 1)]),
          );
          for (const order of ['asc', 'desc'] as const) {
            const seen: Array<string> = [];
            let cursor: string | undefined;
            let turn = 0;
            do {
              const page: { readonly jobs: ReadonlyArray<JobRecord>; readonly next: string | undefined } =
                yield* search(queue, { ...by, order, limit: 4, cursor });
              seen.push(...idsOf(page.jobs));
              cursor = page.next;
              // The job that the cursor stands on may go as well.
              const last = page.jobs.at(-1)?.id ?? '';
              if (last.startsWith('go-')) {
                yield* backend.remove(queue, last);
              }
              yield* add(queue, [tagged(`new-${order}-${turn++}`, by.metadata)]);
              yield* backend.remove(queue, `go-${turn * 3 + (order === 'asc' ? 0 : 1)}`);
            } while (cursor !== undefined);
            expect(new Set(seen).size).toBe(seen.length);
            const expected = staying.map((job) => job.id);
            expect(seen.filter((id) => id.startsWith('stay-'))).toEqual(
              order === 'asc' ? expected : expected.toReversed(),
            );
            // Those that jobs were added for at the end, when going forwards, are part of the result.
            expect(turn).toBeLessThan(100);
          }
        }),
      30_000,
    );

    test(
      'pages through many jobs of one millisecond',
      (queue) =>
        Effect.gen(function* () {
          const jobs = Array.from({ length: 2_500 }, (_, i) =>
            tagged(`j${i}`, { tenant: 'acme', kind: i % 500 === 0 ? 'rare' : 'usual' }, { delayMs: 60_000 }),
          );
          yield* add(queue, jobs);
          const ids = jobs.map((job) => job.id);
          expect(yield* findIds(queue, { metadata: { tenant: 'acme' }, limit: 999 })).toEqual(ids);
          expect(yield* findIds(queue, { metadata: { tenant: 'acme' }, limit: 999, order: 'desc' })).toEqual(
            ids.toReversed(),
          );
          expect((yield* findIds(queue, { state: JobState.DELAYED, limit: 999 })).toSorted()).toEqual(ids.toSorted());
          // One call looks at a bounded number of jobs, so these may take several pages, some of them empty.
          const rare = ids.filter((_, i) => i % 500 === 0);
          expect(yield* findIds(queue, { metadata: { tenant: 'acme', kind: 'rare' }, limit: 2 })).toEqual(rare);
          expect(yield* findIds(queue, { metadata: { kind: 'usual' }, state: JobState.WAITING, limit: 2 })).toEqual([]);
        }),
      30_000,
    );

    test('refuses a cursor that is not one of the search, and a search by nothing', (queue) =>
      Effect.gen(function* () {
        const by = { metadata: { tenant: 'acme' } };
        yield* add(queue, [tagged('a', by.metadata), tagged('b', by.metadata)]);
        const refused = (options: Partial<RecordSearch>) =>
          Effect.map(Effect.flip(search(queue, options)), (error) => expect(error).toBeInstanceOf(InvalidSearchError));
        const { next = '' } = yield* search(queue, { ...by, limit: 1 });
        const { next: other = '' } = yield* search(queue, { state: JobState.WAITING, limit: 1 });
        expect([next, other]).not.toContain('');
        for (const cursor of [
          '',
          'x',
          'created',
          'created:',
          'created:1',
          'created:x:1',
          other,
          `${next.split(':')[0]}:1.5:1`,
        ]) {
          yield* refused({ ...by, cursor });
        }
        yield* refused({ state: JobState.WAITING, cursor: next });
        yield* refused({ state: JobState.DELAYED, cursor: other });
        yield* refused({});
        yield* refused({ metadata: {}, createdAfter: 1 });
      }));

    test('counts the waiting jobs of each priority', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        expect(yield* backend.getCountsByPriority(queue)).toEqual([]);
        const priorities = Array.from({ length: 1_200 }, (_, i) => i * 3);
        yield* add(queue, [
          ...priorities.map((priority) => newJob(`p${priority}`, { priority })),
          newJob('max', { priority: 2 ** 21 - 1 }),
          newJob('again', { priority: 3 }),
          newJob('delayed', { priority: 3, delayMs: 60_000 }),
        ]);
        expect(yield* backend.getCountsByPriority(queue)).toEqual([
          ...priorities.map((priority) => ({ priority, count: priority === 3 ? 2 : 1 })),
          { priority: 2 ** 21 - 1, count: 1 },
        ]);
      }));

    test('indexes a replaced job by its new metadata', (queue) =>
      Effect.gen(function* () {
        const deduplication = { id: 'key', mode: 'debounce' } as const;
        yield* add(queue, [tagged('a', { tenant: 'acme', kind: 'x' }, { deduplication, delayMs: 60_000 })]);
        yield* add(queue, [tagged('b', { tenant: 'other' }, { deduplication, delayMs: 60_000 })]);
        expect(yield* findIds(queue, { metadata: { tenant: 'acme' } })).toEqual([]);
        expect(yield* findIds(queue, { metadata: { kind: 'x' } })).toEqual([]);
        expect(yield* findIds(queue, { metadata: { tenant: 'other' } })).toEqual(['a']);
        expect((yield* getJobOrFail(queue, 'a')).metadata).toEqual({ tenant: 'other' });
        yield* expectEntries(queue, 1);
        yield* add(queue, [newJob('c', { deduplication, delayMs: 60_000 })]);
        expect((yield* getJobOrFail(queue, 'a')).metadata).toBeUndefined();
        yield* expectEntries(queue, 0);
      }));

    test('indexes a job by the tags that come with a new payload, and else by those it had', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* add(queue, [tagged('a', { tenant: 'acme', kind: 'x' }, { name: 'mail' })]);
        yield* finish(queue, 'a', {});
        yield* backend.updatePayload(queue, 'a', '1');
        yield* expectEntries(queue, 3);
        const metadata = { tenant: 'other', kind: 'x', note: 'n' };
        yield* backend.updatePayload(queue, 'a', '2', { metadata, index: INDEX });
        yield* expectEntries(queue, 2);
        expect(yield* findIds(queue, { metadata: { tenant: 'other', kind: 'x' } })).toEqual(['a']);
        expect(yield* getJobOrFail(queue, 'a')).toMatchObject({ data: '2', metadata, options: OPTIONS });
        yield* backend.updatePayload(queue, 'a', '3', {});
        yield* expectEntries(queue, 0);
        expect((yield* getJobOrFail(queue, 'a')).metadata).toBeUndefined();
      }));

    test(
      'has an index entry for each value of each job, and no other, whatever happens',
      (queue) =>
        Effect.gen(function* () {
          const seed = Math.floor(Math.random() * 2 ** 31);
          yield* Effect.annotateLogs(Effect.logDebug('model test'), { seed });
          yield* runModel(queue, expectEntries).pipe(
            Random.withSeed(seed),
            Effect.tapCause(() => Effect.logError(`failed with seed ${seed}`)),
          );
        }),
      60_000,
    );
  });
}

const RETENTIONS: ReadonlyArray<Retention> = [
  false,
  true,
  { count: 0 },
  { count: 2 },
  { age: 0 },
  { age: 5 },
  { count: 5 },
];

/** Random operations on one queue. Every few of them, what a search finds is compared to a scan of all its jobs. */
function runModel(
  queue: string,
  expectEntries: (queue: string, count: number) => Effect.Effect<void, unknown, Redis.Redis | SqlClient.SqlClient>,
) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    let made = 0;
    const held = new Map<string, string>();
    const upTo = (max: number) => Random.nextIntBetween(0, max, { halfOpen: true });
    const pick = <A>(values: ReadonlyArray<A>) => Effect.map(upTo(values.length), (i) => values[i] as A);

    const makeJob = Effect.gen(function* () {
      const tenant = yield* pick(['acme', 'other', 'a,b;c%', undefined]);
      const kind = yield* pick(['x', undefined]);
      const name = yield* pick(['report', 'mail', undefined]);
      const metadata = {
        note: 'n',
        ...(tenant === undefined ? {} : { tenant }),
        ...(kind === undefined ? {} : { kind }),
      };
      const key = yield* pick(['k1', 'k2', undefined, undefined, undefined]);
      const mode = yield* pick(['until-finished', 'debounce', 'keep-last', 'throttle'] as const);
      return newJob(`j${made++ % 60}`, {
        data: JSON.stringify({ name, index: INDEX }),
        ...((yield* upTo(5)) === 0 ? { data: '{}' } : { metadata, index: INDEX, name }),
        priority: yield* upTo(3),
        delayMs: yield* pick([0, 0, 0, 1, 60_000]),
        isLifo: yield* pick([true, false]),
        options: { ...OPTIONS, removeOnFail: yield* pick(RETENTIONS), removeOnCancel: yield* pick(RETENTIONS) },
        ...(key === undefined ? {} : { deduplication: { id: key, mode, ttlMs: 20 } }),
      });
    });
    const makeFlow = Effect.gen(function* () {
      const plain = Effect.map(makeJob, ({ deduplication: _, ...job }) => job);
      const leaf = Effect.map(plain, (job) => ({ queue, job, children: [], onFailure: 'fail' as const }));
      const flow: NewFlow = { queue, job: yield* plain, children: [yield* leaf, yield* leaf] };
      return flow;
    });
    const anyId = Effect.map(upTo(60), (i) => `j${i}`);
    const settle = Effect.gen(function* () {
      const [id, token] = (yield* pick([...held])) ?? ['', ''];
      held.delete(id);
      const retention = yield* pick(RETENTIONS);
      const settlement = yield* pick([
        complete(queue, id, token, retention),
        fail(queue, id, token, retention),
        backend.retry(queue, { id, token, delayMs: yield* pick([0, 1]), reason: 'again', isAttempt: true }),
      ]);
      yield* Effect.catchTag(settlement, 'LockLostError', () => Effect.void);
    });

    const operations: ReadonlyArray<Effect.Effect<unknown, unknown, QueueBackend>> = [
      Effect.flatMap(Effect.replicateEffect(makeJob, 6), (jobs) => backend.add(queue, jobs)),
      Effect.flatMap(Effect.replicateEffect(makeJob, 2), (jobs) =>
        backend.putState(queue, 'group', { writes: [], jobs }),
      ),
      Effect.flatMap(makeFlow, backend.addFlow),
      Effect.gen(function* () {
        const token = `t${made++}`;
        const lockMs = yield* pick([1, 60_000]);
        const result = yield* claimMany(queue, token, 1 + (yield* upTo(5)), lockMs);
        for (const { id } of result._tag === 'Claimed' ? result.jobs : []) {
          held.set(id, token);
        }
      }),
      settle,
      Effect.all([settle, settle, settle, settle], { concurrency: 'unbounded' }),
      Effect.flatMap(anyId, (id) => backend.remove(queue, id)),
      Effect.flatMap(anyId, (id) => backend.cancel(queue, id, { children: true })),
      Effect.flatMap(anyId, (id) => backend.retryJob(queue, id)),
      Effect.flatMap(Effect.replicateEffect(anyId, 2), ([id = '', newId = '']) => backend.copyJob(queue, id, newId)),
      Effect.gen(function* () {
        const { data, index, metadata, name } = yield* makeJob;
        yield* backend.updatePayload(queue, yield* anyId, data, { index, metadata, name });
      }),
      Effect.flatMap(anyId, (id) => backend.changePriority(queue, id, made % 3)),
      Effect.flatMap(anyId, (id) => backend.changeDelay(queue, id, (made % 2) * 60_000)),
      Effect.flatMap(anyId, (id) => backend.promote(queue, id)),
      Effect.flatMap(anyId, (id) => backend.remove(queue, id, { children: true })),
      Effect.flatMap(Effect.replicateEffect(anyId, 3), (ids) => backend.removeMany(queue, ids)),
      Effect.flatMap(pick([JobState.COMPLETED, JobState.FAILED, JobState.CANCELLED] as const), (state) =>
        backend.retryJobs(queue, { state, limit: 2 }),
      ),
      Effect.flatMap(
        pick([JobState.WAITING, JobState.DELAYED, JobState.FAILED, JobState.COMPLETED] as const),
        (state) => backend.clean(queue, { state, olderThanMs: 0, limit: 3 }),
      ),
      // Seldom, because it leaves little to compare.
      Effect.flatMap(upTo(6), (i) => (i === 0 ? backend.drain(queue, { delayed: true }) : Effect.void)),
      Effect.flatMap(pick(['k1', 'k2']), (key) => backend.releaseDeduplication(queue, key)),
      Effect.andThen(Effect.sleep('2 millis'), backend.recoverStalled(queue, { intervalMs: 1, maxStalledCount: 0 })),
    ];

    const check = Effect.gen(function* () {
      const scans = yield* Effect.forEach(Object.values(JobState), (state) =>
        backend.getJobs(queue, state, { offset: 0, limit: 1_000 }),
      );
      const all = scans.flat();
      const nameOf = (job: JobRecord) =>
        job.metadata === undefined ? undefined : (JSON.parse(job.data) as { readonly name?: string }).name;
      const entries = all
        .flatMap((job) => [job.metadata?.['tenant'], job.metadata?.['kind'], nameOf(job)])
        .filter((value) => value !== undefined).length;
      // Before any search, because one drops the entries of jobs that are gone.
      yield* expectEntries(queue, entries);
      const compare = (options: Partial<RecordSearch>, isExpected: (job: JobRecord) => boolean) =>
        Effect.gen(function* () {
          const expected = all.filter(isExpected);
          const forwards = yield* searchAll(queue, { ...options, limit: 7 });
          expect(idsOf(forwards).toSorted()).toEqual(idsOf(expected).toSorted());
          expect(forwards.map((job) => job.createdAt)).toEqual(expected.map((job) => job.createdAt).toSorted());
          const backwards = yield* searchAll(queue, { ...options, limit: 7, order: 'desc' });
          expect(idsOf(backwards).toReversed()).toEqual(idsOf(forwards));
        });
      for (const tenant of ['acme', 'other', 'a,b;c%']) {
        yield* compare({ metadata: { tenant } }, (job) => job.metadata?.['tenant'] === tenant);
        yield* compare(
          { metadata: { tenant, kind: 'x' }, state: JobState.WAITING },
          ({ metadata, state }) =>
            metadata?.['tenant'] === tenant && metadata['kind'] === 'x' && state === JobState.WAITING,
        );
      }
      yield* compare({ metadata: { kind: 'x' } }, (job) => job.metadata?.['kind'] === 'x');
      for (const jobName of ['report', 'mail']) {
        yield* compare({ name: jobName }, (job) => nameOf(job) === jobName);
      }
      return entries;
    });

    let most = 0;
    for (let round = 0; round < 40; round++) {
      yield* Effect.forEach(Array.from({ length: 6 }), () => Effect.flatten(pick(operations)));
      most = Math.max(most, yield* check);
    }
    // It did have something to compare.
    expect(most).toBeGreaterThan(20);
    yield* backend.obliterate(queue);
    yield* expectEntries(queue, 0);
  });
}
