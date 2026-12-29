import { describe, expect, it } from '@effect/vitest';
import { Context, Data, Effect, ErrorReporter, Fiber, Metric, Option, References, Schema } from 'effect';
import type { Scope, Tracer } from 'effect';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import * as JobType from '../../src/job/job-type.definition.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobScheduler from '../../src/scheduler/job.scheduler.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually, FAST } from '../support/job-test.util.ts';
import { wrapBackend } from '../support/worker-test.util.ts';

const LeadProcess = JobType.define({
  name: 'lead-process',
  payload: Schema.Struct({ leadId: Schema.Number }),
  result: Schema.Struct({ soldAt: Schema.Date }),
  defaults: { attempts: 3, backoff: { type: 'fixed', delay: 20 } },
});
const ClickCheck = JobType.define({
  name: 'click-check',
  payload: Schema.Struct({ clickId: Schema.String }),
  defaults: { attempts: 3, backoff: { type: 'fixed', delay: 20 } },
});

const SOLD_AT = new Date('2026-12-22T00:00:00.000Z');

class LeadRejectedError extends Data.TaggedError('LeadRejectedError')<{ readonly message: string }> {}
class Buyer extends Context.Service<Buyer, { readonly soldAt: Date }>()('test/Buyer') {}

function makeGroup() {
  return JobQueue.group({ name: uniqueQueueName('work'), jobs: [LeadProcess, ClickCheck] });
}

const sell = { handler: () => Effect.succeed({ soldAt: SOLD_AT }) };
const check = { handler: () => Effect.void };

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`JobWorker.runGroup on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
      it.live(title, () => runTest(backendLayer, body), 15_000);
    }

    function awaitJob(work: ReturnType<typeof makeGroup>, id: string, state: JobState) {
      return eventually(Effect.map(work.getJob(id), Option.getOrUndefined), (job) => job?.state === state).pipe(
        Effect.map((job) => {
          if (job === undefined) {
            throw new Error(`job ${id} does not exist`);
          }
          return job;
        }),
      );
    }

    test(
      'gives each job to the handler for its type and stores that type of result',
      Effect.gen(function* () {
        const work = makeGroup();
        const seen: Array<unknown> = [];
        yield* JobWorker.runGroup(
          work,
          {
            'lead-process': {
              handler: ({ name, payload, attempt }) =>
                Effect.gen(function* () {
                  seen.push([name, payload.leadId, attempt]);
                  return { soldAt: (yield* Buyer).soldAt };
                }),
            },
            'click-check': {
              handler: ({ name, payload }) => Effect.sync(() => void seen.push([name, payload.clickId])),
            },
          },
          FAST,
        ).pipe(Effect.provideService(Buyer, { soldAt: SOLD_AT }), Effect.forkScoped);
        const lead = yield* work.dispatch(LeadProcess, { leadId: 7 });
        const click = yield* work.dispatch(ClickCheck, { clickId: 'c1' });
        const sold = yield* awaitJob(work, lead.id, JobState.COMPLETED);
        const checked = yield* awaitJob(work, click.id, JobState.COMPLETED);
        expect(sold.name === 'lead-process' ? sold.result?.soldAt : undefined).toEqual(SOLD_AT);
        expect(checked.result).toBeUndefined();
        expect(seen).toEqual([
          ['lead-process', 7, 1],
          ['click-check', 'c1'],
        ]);
      }),
    );

    test(
      "shares one concurrency limit across types, and retries each type by its own backoff function or the job's",
      Effect.gen(function* () {
        const work = makeGroup();
        const delays = new Map<string, Array<number>>();
        const backend = yield* wrapBackend((real) => ({
          retry: (queue, retry) => {
            delays.set(retry.id, [...(delays.get(retry.id) ?? []), retry.delayMs]);
            return real.retry(queue, retry);
          },
        }));
        let running = 0;
        let peak = 0;
        const track = Effect.acquireUseRelease(
          Effect.sync(() => {
            peak = Math.max(peak, ++running);
          }),
          () => Effect.sleep('10 millis'),
          () =>
            Effect.sync(() => {
              running--;
            }),
        );
        const errors: Array<unknown> = [];
        yield* JobWorker.runGroup(
          work,
          {
            'lead-process': {
              handler: () => track.pipe(Effect.andThen(Effect.fail(new LeadRejectedError({ message: 'no' })))),
              backoff: ({ attempt, payload }, error) => {
                errors.push(error);
                return payload.leadId * 4 ** attempt;
              },
            },
            'click-check': { handler: () => track.pipe(Effect.andThen(Effect.fail(new Error('down')))) },
          },
          { ...FAST, concurrency: 2 },
        ).pipe(Effect.provideService(QueueBackend, backend), Effect.forkScoped);
        const [lead, click] = yield* work.dispatchMany([
          { type: LeadProcess, payload: { leadId: 2 } },
          { type: ClickCheck, payload: { clickId: 'a' } },
          { type: ClickCheck, payload: { clickId: 'b' } },
          { type: LeadProcess, payload: { leadId: 1 } },
        ]);
        yield* eventually(work.getCounts(), (counts) => counts.failed === 4);
        expect(delays.get(lead?.id ?? '')).toEqual([8, 32]);
        expect(delays.get(click?.id ?? '')).toEqual([20, 20]);
        expect(errors).toHaveLength(4);
        expect(errors[0]).toBeInstanceOf(LeadRejectedError);
        expect(peak).toBe(2);
      }),
    );

    test(
      'puts a job of an unknown type back without counting an attempt, until a worker that knows it runs',
      Effect.gen(function* () {
        const name = uniqueQueueName('work');
        const older = JobQueue.group({ name, jobs: [ClickCheck] });
        const newer = JobQueue.group({ name, jobs: [LeadProcess, ClickCheck] });
        const oldWorker = yield* JobWorker.runGroup(older, { 'click-check': check }, FAST).pipe(Effect.forkScoped);
        const { id } = yield* newer.dispatch(LeadProcess, { leadId: 1 }, { attempts: 1 });
        const { id: known } = yield* newer.dispatch(ClickCheck, { clickId: 'c' });
        yield* awaitJob(newer, known, JobState.COMPLETED);
        const released = yield* awaitJob(newer, id, JobState.DELAYED);
        expect(released.attemptsMade).toBe(0);
        expect(released.failedReason).toContain('lead-process');
        yield* Fiber.interrupt(oldWorker);

        yield* JobWorker.runGroup(newer, { 'lead-process': sell, 'click-check': check }, FAST).pipe(Effect.forkScoped);
        const job = yield* eventually(
          Effect.map(newer.getJob(id), Option.getOrThrow),
          ({ state }) => state === JobState.COMPLETED,
          '10 seconds',
        );
        expect(job.attemptsMade).toBe(1);
      }),
    );

    test(
      'fails a job at once when it is not a group job, or its type rejects the payload',
      Effect.gen(function* () {
        const work = makeGroup();
        const plain = JobQueue.define({ name: work.name, payload: Schema.Unknown });
        const ids = yield* plain.dispatchMany([
          { payload: { leadId: 1 } },
          { payload: { name: 'lead-process' } },
          { payload: { name: 'lead-process', payload: { leadId: 'one' } } },
        ]);
        yield* JobWorker.runGroup(work, { 'lead-process': sell, 'click-check': check }, FAST).pipe(Effect.forkScoped);
        yield* eventually(work.getCounts(), (counts) => counts.failed === 3);
        for (const { id } of ids) {
          const job = Option.getOrThrow(yield* plain.getJob(id));
          expect(job.failedReason).toContain('invalid payload');
          expect(job.attemptsStarted).toBe(1);
        }
      }),
    );

    test(
      'schedules one job type of a group',
      Effect.gen(function* () {
        const work = makeGroup();
        yield* JobScheduler.run(work.producer(ClickCheck), {
          id: 'clicks',
          every: '100 millis',
          payload: { clickId: 'cron' },
          options: { attempts: 5 },
        }).pipe(Effect.forkScoped);
        yield* JobWorker.runGroup(work, { 'lead-process': sell, 'click-check': check }, FAST).pipe(Effect.forkScoped);
        const { jobs } = yield* eventually(work.getJobs(JobState.COMPLETED), (page) => page.jobs.length >= 2);
        const [job] = jobs;
        expect(job?.name).toBe('click-check');
        expect(job?.payload).toEqual({ clickId: 'cron' });
        expect(job?.options.attempts).toBe(5);
      }),
    );

    test(
      "puts the job type's name on metrics and spans",
      Effect.gen(function* () {
        const work = makeGroup();
        const spans: Array<Tracer.Span> = [];
        const spy = Effect.tap(Effect.currentSpan, (span) => Effect.sync(() => spans.push(span)));
        yield* JobWorker.runGroup(
          work,
          { 'lead-process': sell, 'click-check': { handler: () => Effect.asVoid(spy) } },
          FAST,
        ).pipe(Effect.forkScoped);
        yield* work.dispatchMany([
          { type: LeadProcess, payload: { leadId: 1 } },
          { type: ClickCheck, payload: { clickId: 'a' } },
          { type: ClickCheck, payload: { clickId: 'b' } },
        ]);
        yield* eventually(work.getCounts(), (counts) => counts.completed === 3);
        const total = (id: string, job: string) =>
          Effect.map(Metric.snapshot, (snapshots) =>
            snapshots
              .filter(
                (snapshot) =>
                  snapshot.id === id &&
                  snapshot.attributes?.['queue'] === work.name &&
                  snapshot.attributes['job'] === job,
              )
              .reduce((sum, snapshot) => sum + Number((snapshot.state as { count: number | bigint }).count), 0),
          );
        for (const id of [
          'effect_queue_jobs_dispatched_total',
          'effect_queue_jobs_settled_total',
          'effect_queue_job_duration_seconds',
          'effect_queue_job_wait_seconds',
        ]) {
          // A worker counts a job once the store has said that it is done.
          const totals = Effect.all([total(id, 'lead-process'), total(id, 'click-check')]);
          expect([id, ...(yield* eventually(totals, ([lead, click]) => lead + click >= 3))]).toEqual([id, 1, 2]);
        }
        expect(spans.map((span) => span.attributes.get('effect_queue.job.name'))).toEqual([
          'click-check',
          'click-check',
        ]);
      }).pipe(Effect.provideService(Metric.MetricRegistry, new Map())),
    );

    test(
      "puts the job type's name on the metrics and the report of a job it does not run",
      Effect.gen(function* () {
        const work = makeGroup();
        const reported: Array<unknown> = [];
        const reporter = ErrorReporter.make(({ fiber }) => {
          reported.push(fiber.getRef(References.CurrentLogAnnotations)['jobName']);
        });
        yield* JobQueue.define({ name: work.name, payload: Schema.Unknown }).dispatchMany([
          { payload: { name: 'lead-process', payload: { leadId: 'one' } } },
          { payload: { name: 'lead-export', payload: {} } },
        ]);
        yield* JobWorker.runGroup(work, { 'lead-process': sell, 'click-check': check }, FAST).pipe(
          Effect.provide(ErrorReporter.layer([reporter])),
          Effect.forkScoped,
        );
        const settled = yield* eventually(
          Effect.map(Metric.snapshot, (snapshots) =>
            snapshots
              .filter(({ id }) => id === 'effect_queue_jobs_settled_total' || id === 'effect_queue_job_wait_seconds')
              .map(({ attributes }) => `${attributes?.['job']} ${attributes?.['outcome'] ?? 'waited'}`)
              .sort(),
          ),
          (found) => found.length === 4 && reported.length === 1,
        );
        expect(settled).toEqual([
          'lead-export released',
          'lead-export waited',
          'lead-process failed',
          'lead-process waited',
        ]);
        expect(reported).toEqual(['lead-process']);
      }).pipe(Effect.provideService(Metric.MetricRegistry, new Map())),
    );
  });
}

describe('JobWorker.runGroup', () => {
  const work = makeGroup();

  it('rejects a missing or an extra handler, by type and with a RangeError before it starts', () => {
    // @ts-expect-error -- no handler for click-check
    expect(() => JobWorker.runGroup(work, { 'lead-process': sell })).toThrow(/no handler for click-check/);
    const extra = { 'lead-process': sell, 'click-check': check, 'click-chekc': check };
    // @ts-expect-error -- click-chekc is not a job type of the group
    expect(() => JobWorker.runGroup(work, extra)).toThrow(/click-chekc is not one of its job types/);
    // @ts-expect-error -- no handler for click-check
    expect(() => JobWorker.layerGroup(work, { 'lead-process': sell })).toThrow(RangeError);
    expect(() => JobWorker.runGroup(work, { 'lead-process': sell, 'click-check': check }, { concurrency: 0 })).toThrow(
      RangeError,
    );
  });

  it('types each handler by its job type, and asks for the services the handlers need', () => {
    const wrongResult = { handler: () => Effect.succeed('sold') };
    // @ts-expect-error -- lead-process results in { soldAt }
    void JobWorker.runGroup(work, { 'lead-process': wrongResult, 'click-check': check });
    void JobWorker.runGroup(work, {
      'lead-process': sell,
      // @ts-expect-error -- a click has no leadId
      'click-check': { handler: ({ payload }) => Effect.log(payload.leadId) },
    });
    const needsBuyer = { handler: () => Effect.map(Effect.service(Buyer), ({ soldAt }) => ({ soldAt })) };
    const worker = JobWorker.runGroup(work, { 'lead-process': needsBuyer, 'click-check': check });
    // @ts-expect-error -- Buyer is still needed
    // oxlint-disable-next-line effecttsgo/missing-effect-context -- the same error, from Effect's side
    const incomplete: Effect.Effect<never, never, QueueBackend> = worker;
    const complete: Effect.Effect<never, never, QueueBackend | Buyer> = worker;
    expect(incomplete).toBe(complete);
  });
});
