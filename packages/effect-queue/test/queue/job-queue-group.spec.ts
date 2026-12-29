import { describe, expect, it } from '@effect/vitest';
import { Effect, Option, Schema } from 'effect';
import type { Scope } from 'effect';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import * as JobType from '../../src/job/job-type.definition.ts';
import { JobState } from '../../src/job/job.type.ts';
import { InvalidJobOptionsError } from '../../src/queue/invalid-job-options.error.ts';
import { DEFAULT_JOB_OPTIONS } from '../../src/queue/job-queue.definition.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, NO_JOBS } from '../support/job-test.util.ts';

const LeadProcess = JobType.define({
  name: 'lead-process',
  payload: Schema.Struct({ leadId: Schema.Number, at: Schema.Date }),
  result: Schema.String,
  defaults: { attempts: 4, priority: 100, removeOnFail: true },
});
const ClickCheck = JobType.define({ name: 'click-check', payload: Schema.Struct({ clickId: Schema.String }) });
const Tick = JobType.define({ name: 'tick', payload: Schema.Void });

const AT = new Date('2026-12-22T00:00:00.000Z');

function makeGroup() {
  return JobQueue.group({
    name: uniqueQueueName('work'),
    jobs: [LeadProcess, ClickCheck, Tick],
    defaults: { attempts: 2, priority: 500 },
  });
}

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`JobQueue.group on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
      it.live(title, () => runTest(backendLayer, body), 15_000);
    }

    test(
      'returns each job with its type name and decoded payload',
      Effect.gen(function* () {
        const work = makeGroup();
        const lead = yield* work.dispatch(LeadProcess, { leadId: 1, at: AT });
        const click = yield* work.dispatch(ClickCheck, { clickId: 'c1' });
        const tick = yield* work.dispatch(Tick, undefined);

        const job = Option.getOrThrow(yield* work.getJob(lead.id));
        expect(job.name).toBe('lead-process');
        expect(job.payload).toEqual({ leadId: 1, at: AT });
        expect(job.result).toBeUndefined();
        expect(Option.getOrThrow(yield* work.getJob(click.id)).payload).toEqual({ clickId: 'c1' });
        expect(Option.getOrThrow(yield* work.getJob(tick.id)).name).toBe('tick');
        expect(Option.isNone(yield* work.getJob('nobody'))).toBe(true);
        expect(yield* work.getCounts()).toEqual({ ...NO_JOBS, waiting: 3 });
      }),
    );

    test(
      "takes each option from the dispatch, then the type, then the group, then the library's defaults",
      Effect.gen(function* () {
        const work = makeGroup();
        const read = (id: string) => Effect.map(work.getJob(id), Option.getOrThrow);
        const lead = { leadId: 1, at: AT };

        const typed = yield* read((yield* work.dispatch(LeadProcess, lead)).id);
        expect(typed.priority).toBe(100);
        expect(typed.options).toEqual({ ...DEFAULT_JOB_OPTIONS, attempts: 4, removeOnFail: true });

        const grouped = yield* read((yield* work.dispatch(ClickCheck, { clickId: 'c' })).id);
        expect(grouped.priority).toBe(500);
        expect(grouped.options).toEqual({ ...DEFAULT_JOB_OPTIONS, attempts: 2 });

        const options = { attempts: 9, priority: 0, removeOnFail: undefined };
        const own = yield* read((yield* work.dispatch(LeadProcess, lead, options)).id);
        expect(own.priority).toBe(0);
        expect(own.options).toEqual({ ...DEFAULT_JOB_OPTIONS, attempts: 9, removeOnFail: true });
      }),
    );

    test(
      'orders all types together by priority, and adds a mixed batch in one call',
      Effect.gen(function* () {
        const work = makeGroup();
        const results = yield* work.dispatchMany([
          { type: ClickCheck, payload: { clickId: 'last' }, options: { jobId: 'click', priority: 2_000_000 } },
          { type: Tick, payload: undefined, options: { jobId: 'tick' } },
          { type: LeadProcess, payload: { leadId: 1, at: AT }, options: { jobId: 'lead' } },
          { type: Tick, payload: undefined, options: { jobId: 'tick' } },
        ]);
        expect(results.map((result) => result.isDuplicate)).toEqual([false, false, false, true]);
        const { jobs: waiting } = yield* work.getJobs(JobState.WAITING);
        expect(waiting.map((job) => [job.id, job.name])).toEqual([
          ['lead', 'lead-process'],
          ['tick', 'tick'],
          ['click', 'click-check'],
        ]);
      }),
    );

    test(
      'lists the jobs it can read next to the stored records of the ones it cannot, page by page',
      Effect.gen(function* () {
        const work = makeGroup();
        // The group as it was before a deploy: it had one more job type, and clicks had a numeric id.
        const Legacy = JobType.define({ name: 'legacy', payload: Schema.String });
        const OldClick = JobType.define({ name: 'click-check', payload: Schema.Struct({ clickId: Schema.Number }) });
        const old = JobQueue.group({ name: work.name, jobs: [Legacy, OldClick] });
        yield* work.dispatch(Tick, undefined, { jobId: '1', priority: 0 });
        yield* old.dispatch(Legacy, 'gone', { jobId: '2', priority: 0 });
        yield* work.dispatch(ClickCheck, { clickId: 'c' }, { jobId: '3', priority: 0 });
        yield* old.dispatch(OldClick, { clickId: 7 }, { jobId: '4', priority: 0 });
        yield* work.dispatch(Tick, undefined, { jobId: '5', priority: 0 });

        const all = yield* work.getJobs(JobState.WAITING);
        expect(all.jobs.map((job) => [job.id, job.name])).toEqual([
          ['1', 'tick'],
          ['3', 'click-check'],
          ['5', 'tick'],
        ]);
        expect(all.unreadable.map(({ record }) => [record.id, record.data])).toEqual([
          ['2', '{"name":"legacy","payload":"gone"}'],
          ['4', '{"name":"click-check","payload":{"clickId":7}}'],
        ]);
        expect(all.unreadable.map(({ error }) => error._tag)).toEqual(['SchemaError', 'SchemaError']);

        const pages = yield* Effect.forEach([0, 2, 4, 6], (offset) =>
          Effect.map(work.getJobs(JobState.WAITING, { offset, limit: 2 }), ({ jobs, unreadable }) => [
            jobs.map((job) => job.id),
            unreadable.map(({ record }) => record.id),
          ]),
        );
        expect(pages).toEqual([
          [['1'], ['2']],
          [['3'], ['4']],
          [['5'], []],
          [[], []],
        ]);
        expect((yield* Effect.flip(work.getJob('2')))._tag).toBe('SchemaError');
      }),
    );

    test(
      'lists every job for an infinite limit',
      Effect.gen(function* () {
        const work = makeGroup();
        yield* work.dispatchMany(Array.from({ length: 105 }, () => ({ type: Tick, payload: undefined })));
        expect((yield* work.getJobs(JobState.WAITING, { limit: Infinity })).jobs).toHaveLength(105);
        expect((yield* work.getJobs(JobState.WAITING, { offset: 100, limit: Infinity })).jobs).toHaveLength(5);
      }),
    );

    test(
      'fails a dispatch with a payload its type rejects or an invalid option, storing nothing',
      Effect.gen(function* () {
        const work = makeGroup();
        const schema = yield* Effect.flip(work.dispatch(ClickCheck, { clickId: 5 as never }));
        expect(schema._tag).toBe('SchemaError');
        const option = yield* Effect.flip(work.dispatch(ClickCheck, { clickId: 'c' }, { priority: -1 }));
        expect(option).toBeInstanceOf(InvalidJobOptionsError);
        const other = JobType.define({ name: 'other', payload: Schema.Void });
        // @ts-expect-error -- `other` is not one of the group's job types
        expect((yield* Effect.flip(work.dispatch(other, undefined)))._tag).toBe('SchemaError');
        expect((yield* work.getCounts()).waiting).toBe(0);
      }),
    );
  });
}

describe('JobQueue.group', () => {
  it('rejects an invalid name, defaults, no job types and duplicate job types with a RangeError', () => {
    const again = JobType.define({ name: 'tick', payload: Schema.String });
    expect(() => JobQueue.group({ name: '', jobs: [Tick] })).toThrow(RangeError);
    expect(() => JobQueue.group({ name: 'work', jobs: [] })).toThrow(/at least one/);
    expect(() => JobQueue.group({ name: 'work', jobs: [Tick, again] })).toThrow(/same name/);
    expect(() => JobQueue.group({ name: 'work', jobs: [Tick], defaults: { attempts: 0 } })).toThrow(/attempts/);
    expect(() => JobQueue.group({ name: 'work', jobs: [Tick], defaults: { priority: 1.5 } })).toThrow(/priority/);
  });
});
