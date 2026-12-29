import { describe, expect, it } from '@effect/vitest';
import { DateTime, Effect, Option, Schema } from 'effect';
import type { Scope } from 'effect';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { InvalidSearchError } from '../../src/backend/search.util.ts';
import * as JobFlow from '../../src/flow/job-flow.definition.ts';
import * as JobType from '../../src/job/job-type.definition.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { JobMetadata } from '../../src/job/job.type.ts';
import { InvalidJobOptionsError } from '../../src/queue/invalid-job-options.error.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually, FAST } from '../support/job-test.util.ts';

const Report = Schema.Struct({ tenantId: Schema.String, region: Schema.optional(Schema.String) });

function makeQueue(name = uniqueQueueName('report')) {
  return JobQueue.define({
    name,
    payload: Report,
    metadata: ({ region, tenantId }) => ({ tenant: tenantId, region, source: 'definition' }),
    index: ['tenant', 'region'],
  });
}

const Mail = JobType.define({
  name: 'mail',
  payload: Schema.Struct({ to: Schema.String }),
  metadata: ({ to }) => ({ to }),
});
const Tick = JobType.define({ name: 'tick', payload: Schema.Void });

function makeGroup() {
  return JobQueue.group({
    name: uniqueQueueName('work'),
    jobs: [Mail, Tick],
    index: ['to', 'tenant'],
    indexName: true,
  });
}

const isFound = (page: { readonly jobs: ReadonlyArray<unknown> }) => page.jobs.length > 0;

const idsOf = (page: { readonly jobs: ReadonlyArray<{ readonly id: string }> }) => page.jobs.map((job) => job.id);

describe('JobQueue.define', () => {
  it('refuses an index of a field that no metadata can have', () => {
    for (const field of ['', 'a b', 'a:b', 'x'.repeat(65), 1 as unknown as string]) {
      expect(() => JobQueue.define({ name: 'q', payload: Report, index: [field] })).toThrow(RangeError);
      expect(() => JobQueue.group({ name: 'q', jobs: [Mail], index: [field] })).toThrow(RangeError);
    }
    const many = Array.from({ length: 33 }, (_, i) => `f${i}`);
    expect(() => JobQueue.define({ name: 'q', payload: Report, index: many })).toThrow('at most 32 fields');
  });
});

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`metadata and search on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
      it.live(title, () => runTest(backendLayer, body), 15_000);
    }

    test(
      "gives a job the definition's metadata, and the dispatch's over it",
      Effect.gen(function* () {
        const queue = makeQueue();
        const metadataOf = (options?: { readonly metadata?: JobMetadata }) =>
          Effect.gen(function* () {
            const { id } = yield* queue.dispatch({ tenantId: 'acme' }, options);
            return Option.getOrThrow(yield* queue.getJob(id)).metadata;
          });
        expect(yield* metadataOf()).toEqual({ tenant: 'acme', source: 'definition' });
        expect(yield* metadataOf({ metadata: { source: 'import', note: 'n' } })).toEqual({
          tenant: 'acme',
          source: 'import',
          note: 'n',
        });

        const plain = JobQueue.define({ name: uniqueQueueName('plain'), payload: Report });
        const { id } = yield* plain.dispatch({ tenantId: 'a' });
        expect(Option.getOrThrow(yield* plain.getJob(id)).metadata).toBeUndefined();
        const own = yield* plain.dispatch({ tenantId: 'a' }, { metadata: { note: 'n' } });
        expect(Option.getOrThrow(yield* plain.getJob(own.id)).metadata).toEqual({ note: 'n' });
      }),
    );

    test(
      'refuses metadata that cannot be stored, and adds none of the batch',
      Effect.gen(function* () {
        const queue = makeQueue();
        const refused: ReadonlyArray<JobMetadata> = [
          { 'a b': 'x' },
          { 'a:b': 'x' },
          { '': 'x' },
          { note: 'x'.repeat(513) },
          { note: 'a\u0000b' },
          { note: '\uD800' },
          { note: 1 as unknown as string },
          Object.fromEntries(Array.from({ length: 33 }, (_, i) => [`f${i}`, 'x'])),
        ];
        for (const metadata of refused) {
          const error = yield* Effect.flip(
            queue.dispatchMany([{ payload: { tenantId: 'a' } }, { payload: { tenantId: 'a' }, options: { metadata } }]),
          );
          expect(error).toBeInstanceOf(InvalidJobOptionsError);
        }
        expect((yield* queue.getCounts()).waiting).toBe(0);
      }),
    );

    test(
      'finds decoded jobs by an indexed field, the newest first, a page at a time',
      Effect.gen(function* () {
        const queue = makeQueue();
        const added = yield* queue.dispatchMany(
          ['acme', 'other', 'acme', 'acme'].map((tenantId, i) => ({
            payload: { tenantId, ...(i === 3 ? { region: 'eu' } : {}) },
          })),
        );
        const [first, , second, third] = added.map(({ id }) => id);
        const page = yield* queue.search({ metadata: { tenant: 'acme' }, limit: 2 });
        expect(idsOf(page)).toEqual([third, second]);
        expect(page.jobs[0]?.payload).toEqual({ tenantId: 'acme', region: 'eu' });
        const rest = yield* queue.search({ metadata: { tenant: 'acme' }, limit: 2, after: page.next });
        expect(idsOf(rest)).toEqual([first]);
        expect(rest.next).toBeUndefined();
        expect(idsOf(yield* queue.search({ metadata: { tenant: 'acme', region: 'eu' } }))).toEqual([third]);
        expect(idsOf(yield* queue.search({ state: JobState.WAITING }))).toEqual(added.map(({ id }) => id));

        // Each way to write a time.
        const { createdAt } = Option.getOrThrow(yield* queue.getJob(first ?? ''));
        const time = DateTime.makeUnsafe(createdAt);
        for (const input of [time, new Date(createdAt), createdAt, DateTime.formatIso(time)]) {
          const by = { metadata: { tenant: 'acme' } };
          expect(idsOf(yield* queue.search({ ...by, createdAfter: input }))).toHaveLength(3);
          expect(idsOf(yield* queue.search({ ...by, createdBefore: input }))).toEqual([]);
        }
      }),
    );

    test(
      'has the jobs that it cannot decode in the page as well',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* queue.dispatch({ tenantId: 'acme' });
        const Other = Schema.Struct({ other: Schema.Number });
        const other = JobQueue.define({
          name: queue.name,
          payload: Other,
          index: ['tenant'],
          metadata: () => ({ tenant: 'acme' }),
        });
        yield* other.dispatch({ other: 1 });
        const page = yield* queue.search({ metadata: { tenant: 'acme' } });
        expect(page.jobs.map((job) => job.payload)).toEqual([{ tenantId: 'acme' }]);
        expect(page.unreadable.map(({ record }) => record.data)).toEqual(['{"other":1}']);
      }),
    );

    test(
      'finds the jobs of a group by the name of their type, and by metadata of any type',
      Effect.gen(function* () {
        const work = makeGroup();
        const mail = yield* work.dispatch(Mail, { to: 'a@x' }, { metadata: { tenant: 'acme' } });
        const tick = yield* work.dispatch(Tick, undefined, { metadata: { tenant: 'acme' } });
        const bare = yield* work.dispatch(Tick, undefined);
        expect(idsOf(yield* work.search({ name: 'mail' }))).toEqual([mail.id]);
        expect(idsOf(yield* work.search({ name: 'tick' }))).toEqual([bare.id, tick.id]);
        expect(idsOf(yield* work.search({ name: 'tick', metadata: { tenant: 'acme' } }))).toEqual([tick.id]);
        const page = yield* work.search({ metadata: { to: 'a@x' } });
        expect(page.jobs).toMatchObject([{ id: mail.id, name: 'mail', payload: { to: 'a@x' }, state: 'waiting' }]);
        expect(Option.getOrThrow(yield* work.getJob(bare.id)).metadata).toBeUndefined();
      }),
    );

    test(
      'finds a job by its new payload once that is updated, and keeps the metadata that came with its dispatch',
      Effect.gen(function* () {
        const queue = makeQueue();
        const payload = { tenantId: 'acme', region: 'eu' };
        const { id } = yield* queue.dispatch(payload, { metadata: { note: 'n' } });
        expect(yield* queue.updatePayload(id, { tenantId: 'other' })).toBe('changed');
        expect(Option.getOrThrow(yield* queue.getJob(id))).toMatchObject({
          payload: { tenantId: 'other' },
          metadata: { tenant: 'other', source: 'definition', note: 'n' },
        });
        expect(idsOf(yield* queue.search({ metadata: { tenant: 'other' } }))).toEqual([id]);
        expect(idsOf(yield* queue.search({ metadata: { tenant: 'acme' } }))).toEqual([]);
        expect(idsOf(yield* queue.search({ metadata: { region: 'eu' } }))).toEqual([]);
        expect(yield* queue.updatePayload('nobody', payload)).toBe('not-found');
        const tooLong = queue.updatePayload(id, { tenantId: 'x'.repeat(513) });
        expect(yield* Effect.flip(tooLong)).toBeInstanceOf(InvalidJobOptionsError);

        const work = makeGroup();
        const mail = yield* work.dispatch(Mail, { to: 'a@x' });
        expect(yield* work.updatePayload(Tick, mail.id, undefined)).toBe('changed');
        expect(idsOf(yield* work.search({ name: 'mail' }))).toEqual([]);
        expect(idsOf(yield* work.search({ name: 'tick' }))).toEqual([mail.id]);
      }),
    );

    test(
      'lets a worker run a group that indexes names and metadata',
      Effect.gen(function* () {
        const work = makeGroup();
        yield* JobWorker.runGroup(
          work,
          { mail: { handler: () => Effect.void }, tick: { handler: () => Effect.void } },
          FAST,
        ).pipe(Effect.forkScoped);
        const mail = yield* work.dispatch(Mail, { to: 'a@x' });
        const done = yield* eventually(work.search({ name: 'mail', state: JobState.COMPLETED }), isFound);
        expect(idsOf(done)).toEqual([mail.id]);
      }),
    );

    test(
      'refuses a search it cannot answer',
      Effect.gen(function* () {
        const queue = makeQueue();
        const work = makeGroup();
        const refused = (search: Effect.Effect<unknown, unknown, QueueBackend>) =>
          Effect.map(Effect.flip(search), (error) => expect(error).toBeInstanceOf(InvalidSearchError));
        const by = { metadata: { tenant: 'acme' } } as const;
        // @ts-expect-error -- not in the index
        yield* refused(queue.search({ metadata: { source: 'import' } }));
        // @ts-expect-error -- a queue of one type has no names
        yield* refused(queue.search({ name: 'mail' }));
        // @ts-expect-error -- not a type of the group
        yield* work.search({ name: 'none' });
        // @ts-expect-error -- without a state, a name or a field
        yield* refused(queue.search({ limit: 1 }));
        yield* refused(queue.search({ metadata: {} }));
        // @ts-expect-error -- undefined would otherwise find the jobs of every tenant
        yield* refused(queue.search({ metadata: { tenant: undefined } }));
        const unnamed = JobQueue.group({ name: work.name, jobs: [Mail, Tick], index: ['tenant'] });
        // @ts-expect-error -- names are not indexed
        yield* refused(unnamed.search({ name: 'mail' }));
        for (const limit of [0, -1, 1.5, 1_001, Number.NaN]) {
          yield* refused(queue.search({ ...by, limit }));
        }
        yield* refused(queue.search({ ...by, createdAfter: 'yesterday' }));
        yield* refused(queue.search({ ...by, after: 'x' }));
      }),
    );

    test(
      'lists the jobs of a state in either order, and counts the waiting ones by priority',
      Effect.gen(function* () {
        const queue = makeQueue();
        const dispatch = (priority: number) =>
          Effect.map(queue.dispatch({ tenantId: 'a' }, { priority }), ({ id }) => id);
        const [low, high] = [yield* dispatch(5), yield* dispatch(1)];
        expect(idsOf(yield* queue.getJobs(JobState.WAITING))).toEqual([high, low]);
        expect(idsOf(yield* queue.getJobs(JobState.WAITING, { order: 'desc' }))).toEqual([low, high]);
        expect(yield* queue.getCountsByPriority()).toEqual([
          { priority: 1, count: 1 },
          { priority: 5, count: 1 },
        ]);
      }),
    );

    test(
      'shows a handler the metadata, and finds the jobs of a flow and one that keep-last set aside',
      Effect.gen(function* () {
        const queue = makeQueue();
        const seen: Array<JobMetadata | undefined> = [];
        const deduplication = { id: 'k', mode: 'keep-last' } as const;
        yield* JobWorker.run(
          queue,
          (job) =>
            Effect.gen(function* () {
              seen.push(job.record.metadata);
              if (job.payload.tenantId === 'first') {
                yield* Effect.orDie(queue.dispatch({ tenantId: 'last' }, { deduplication }));
              }
            }),
          FAST,
        ).pipe(Effect.forkScoped);
        yield* queue.dispatch({ tenantId: 'first' }, { deduplication });
        const find = (tenant: string, state?: JobState) =>
          Effect.map(queue.search({ metadata: { tenant }, state }), ({ jobs }) => jobs.length);
        yield* eventually(find('last', JobState.COMPLETED), (found) => found === 1);
        expect(seen.map((metadata) => metadata?.['tenant'])).toEqual(['first', 'last']);

        yield* JobFlow.dispatch(
          JobFlow.job(queue, { tenantId: 'parent' }, { children: [JobFlow.job(queue, { tenantId: 'child' })] }),
        );
        yield* eventually(find('parent', JobState.COMPLETED), (found) => found === 1);
        expect(yield* find('child')).toBe(1);
      }),
    );
  });
}
