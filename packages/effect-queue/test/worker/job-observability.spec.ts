import { describe, expect, it } from '@effect/vitest';
import {
  Effect,
  ErrorReporter,
  Exit,
  Layer,
  Logger,
  Metric,
  Option,
  References,
  Schedule,
  Schema,
  Tracer,
} from 'effect';
import type { Duration, Scope } from 'effect';
import { PrometheusMetrics } from 'effect/observability';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import * as JobFlow from '../../src/flow/job-flow.definition.ts';
import { RetryLaterError, UnrecoverableError } from '../../src/job/job.error.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { JobDefaults } from '../../src/job/job.type.ts';
import { fromTraceContext, toTraceContext } from '../../src/job/trace-context.util.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import type { JobWorkerOptions } from '../../src/worker/job.worker.ts';
import { runTest, tracerLayer, uniqueQueueName } from '../support/effect-test.util.ts';
import { eventually, NO_JOBS } from '../support/job-test.util.ts';
import { POSTGRES_BACKENDS } from '../support/postgres.util.ts';
import { REDIS_BACKENDS } from '../support/redis.util.ts';
import { wrapBackend } from '../support/worker-test.util.ts';

const BACKENDS: Record<string, Layer.Layer<QueueBackend, unknown>> = {
  memory: MemoryBackend.layer,
  BunRedis: REDIS_BACKENDS.BunRedis,
  ...POSTGRES_BACKENDS,
};

const FAST: JobWorkerOptions = { blockTimeout: '200 millis', stalledInterval: '100 millis' };

type Report = { readonly message: string; readonly annotations: Readonly<Record<string, unknown>> };

function makeQueue(defaults: JobDefaults = {}) {
  return JobQueue.define({
    name: uniqueQueueName('report-build'),
    payload: Schema.Struct({ kind: Schema.String }),
    result: Schema.String,
    defaults: { attempts: 2, backoff: { type: 'fixed', delay: 10 }, ...defaults },
  });
}

type ReportQueue = ReturnType<typeof makeQueue>;

function awaitState(queue: ReportQueue, id: string, state: JobState, timeout: Duration.Input = '5 seconds') {
  return queue
    .getJob(id)
    .pipe(
      Effect.map(Option.getOrUndefined),
      Effect.repeat({ schedule: Schedule.spaced('20 millis'), until: (job) => job?.state === state }),
      Effect.timeout(timeout),
    );
}

/** A handler whose behaviour depends on the job's `kind`. `later` asks to be retried later, once. */
function makeHandler() {
  let isLaterReleased = false;
  return ({ attempt, payload }: { readonly attempt: number; readonly payload: { readonly kind: string } }) => {
    switch (payload.kind) {
      case 'flaky':
        return attempt === 1 ? Effect.fail(new Error('flaky')) : Effect.succeed('ok');
      case 'broken':
        return Effect.fail(new UnrecoverableError({ message: 'broken for good' }));
      case 'exhausted':
        return Effect.fail(new Error(`still failing on attempt ${attempt}`));
      case 'later':
        if (isLaterReleased) {
          return Effect.succeed('ok');
        }
        isLaterReleased = true;
        return Effect.fail(new RetryLaterError({ delay: '10 millis', reason: 'not yet' }));
      default:
        return Effect.succeed('ok');
    }
  };
}

function counterValue(snapshots: ReadonlyArray<Metric.Metric.Snapshot>, id: string, attributes: object): number {
  const matches = snapshots.filter(
    (snapshot) =>
      snapshot.id === id &&
      Object.entries(attributes).every(([key, value]) => snapshot.attributes?.[key] === value) &&
      snapshot.type === 'Counter',
  );
  return matches.reduce((sum, snapshot) => sum + Number((snapshot.state as { count: number }).count), 0);
}

function histogramCount(snapshots: ReadonlyArray<Metric.Metric.Snapshot>, id: string, queue: string): number {
  const match = snapshots.find((snapshot) => snapshot.id === id && snapshot.attributes?.['queue'] === queue);
  return match?.type === 'Histogram' ? match.state.count : 0;
}

function histogramSum(snapshots: ReadonlyArray<Metric.Metric.Snapshot>, id: string, queue: string): number {
  const match = snapshots.find((snapshot) => snapshot.id === id && snapshot.attributes?.['queue'] === queue);
  return match?.type === 'Histogram' ? match.state.sum : 0;
}

for (const [backendName, backendLayer] of Object.entries(BACKENDS)) {
  describe(`JobWorker observability on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>, timeout = 15_000) {
      it.live(title, () => runTest(Layer.merge(backendLayer, tracerLayer), body), timeout);
    }

    function processSpanOf(options: JobWorkerOptions) {
      return Effect.gen(function* () {
        const queue = makeQueue();
        const spans: Array<Tracer.Span> = [];
        yield* JobWorker.run(
          queue,
          () =>
            Effect.currentSpan.pipe(
              Effect.tap((span) => Effect.sync(() => spans.push(span))),
              Effect.as('ok'),
            ),
          { ...FAST, ...options },
        ).pipe(Effect.forkScoped);
        const request = yield* Effect.currentSpan.pipe(Effect.withSpan('http.request'));
        const { id } = yield* queue.dispatch({ kind: 'ok' }).pipe(Effect.withParentSpan(request));
        yield* awaitState(queue, id, JobState.COMPLETED);
        const job = Option.getOrThrow(yield* queue.getJob(id));
        const dispatcher = Option.getOrThrow(fromTraceContext(job.traceContext));
        const [span] = spans;
        if (span === undefined) {
          throw new Error('the handler never ran');
        }
        return { request, dispatcher, span };
      });
    }

    test(
      'links each attempt span to the span that dispatched the job',
      Effect.gen(function* () {
        const { dispatcher, request, span } = yield* processSpanOf({});
        expect(dispatcher.traceId).toBe(request.traceId);
        expect(dispatcher.spanId).not.toBe(request.spanId); // the dispatch's own span, a child of the request
        expect(span.name).toMatch(/^process report-build-/);
        expect(span.kind).toBe('consumer');
        expect(span.traceId).not.toBe(request.traceId);
        expect(span.links.map((link) => link.span.spanId)).toEqual([dispatcher.spanId]);
      }),
    );

    test(
      'starts a new trace per attempt when the worker itself runs in a span',
      Effect.gen(function* () {
        const queue = makeQueue();
        const spans: Array<Tracer.Span> = [];
        const app = yield* Effect.currentSpan.pipe(Effect.withSpan('app'));
        yield* JobWorker.run(
          queue,
          () =>
            Effect.currentSpan.pipe(
              Effect.tap((span) => Effect.sync(() => spans.push(span))),
              Effect.as('ok'),
            ),
          FAST,
        ).pipe(Effect.withParentSpan(app), Effect.forkScoped);
        const dispatched = yield* queue.dispatchMany([{ payload: { kind: 'ok' } }, { payload: { kind: 'ok' } }]);
        for (const { id } of dispatched) {
          yield* awaitState(queue, id, JobState.COMPLETED);
        }
        expect(spans).toHaveLength(2);
        expect(spans.map((span) => span.links.length)).toEqual([1, 1]);
        expect(spans.map((span) => Option.isNone(span.parent))).toEqual([true, true]);
        expect(new Set([app.traceId, ...spans.map((span) => span.traceId)]).size).toBe(3);
      }),
    );

    it.live('stores no trace context on a job when no tracer is installed', () =>
      runTest(
        backendLayer,
        Effect.gen(function* () {
          const queue = makeQueue();
          const { id } = yield* queue.dispatch({ kind: 'ok' }).pipe(Effect.withSpan('http.request'));
          expect(Option.getOrThrow(yield* queue.getJob(id)).traceContext).toBeUndefined();
        }),
      ),
    );

    test(
      'continues the dispatching trace when trace is parent',
      Effect.gen(function* () {
        const { dispatcher, request, span } = yield* processSpanOf({ trace: 'parent' });
        expect(span.traceId).toBe(request.traceId);
        expect(Option.getOrUndefined(span.parent)?.spanId).toBe(dispatcher.spanId);
        expect(span.links).toEqual([]);
      }),
    );

    test(
      'records dispatches, settlements and timings as metrics',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* JobWorker.run(queue, makeHandler(), FAST).pipe(Effect.forkScoped);
        const kinds = ['ok', 'flaky', 'broken', 'later'];
        const results = yield* queue.dispatchMany(
          kinds.map((kind) => ({ payload: { kind }, options: { jobId: kind } })),
        );
        yield* queue.dispatch({ kind: 'ok' }, { jobId: 'ok' }); // a duplicate, not counted
        for (const { id } of results) {
          yield* awaitState(queue, id, id === 'broken' ? JobState.FAILED : JobState.COMPLETED);
        }

        // A worker counts a run once the store has said that it is over.
        const snapshots = yield* eventually(
          Metric.snapshot,
          (latest) => histogramCount(latest, 'effect_queue_job_duration_seconds', queue.name) >= 6,
        );
        const settled = (outcome: string) =>
          counterValue(snapshots, 'effect_queue_jobs_settled_total', { queue: queue.name, outcome });
        expect(counterValue(snapshots, 'effect_queue_jobs_dispatched_total', { queue: queue.name })).toBe(4);
        expect(settled('completed')).toBe(3);
        expect(settled('retried')).toBe(1);
        expect(settled('released')).toBe(1);
        expect(settled('failed')).toBe(1);
        // One run per attempt: ok, flaky twice, broken, later twice.
        expect(histogramCount(snapshots, 'effect_queue_job_duration_seconds', queue.name)).toBe(6);
        expect(histogramCount(snapshots, 'effect_queue_job_wait_seconds', queue.name)).toBe(4);
      }).pipe(Effect.provideService(Metric.MetricRegistry, new Map())),
    );

    test(
      "counts the wait of a flow's parent from the end of its last child",
      Effect.gen(function* () {
        const parent = makeQueue();
        const child = makeQueue();
        const work = (queue: ReportQueue, delay: Duration.Input) =>
          JobWorker.run(queue, () => Effect.as(Effect.sleep(delay), 'ok'), FAST).pipe(Effect.forkScoped);
        yield* work(parent, 0);
        yield* work(child, '300 millis');
        const options = { jobId: 'job' };
        yield* JobFlow.dispatch(
          JobFlow.job(parent, { kind: 'ok' }, { options, children: [JobFlow.job(child, { kind: 'ok' }, { options })] }),
        );
        const last = yield* awaitState(child, 'job', JobState.COMPLETED);
        const built = yield* awaitState(parent, 'job', JobState.COMPLETED);
        expect(histogramSum(yield* Metric.snapshot, 'effect_queue_job_wait_seconds', parent.name)).toBe(
          ((built?.processedAt ?? 0) - (last?.finishedAt ?? 0)) / 1000,
        );
      }).pipe(Effect.provideService(Metric.MetricRegistry, new Map())),
    );

    test(
      'reports the cause of each job that fails for good, once, with the job in the annotations',
      Effect.gen(function* () {
        const reports: Array<Report> = [];
        const reporter = ErrorReporter.make(({ error, fiber }) => {
          reports.push({ message: error.message, annotations: fiber.getRef(References.CurrentLogAnnotations) });
        });
        const queue = makeQueue();
        yield* JobWorker.run(queue, makeHandler(), FAST).pipe(
          Effect.provide(ErrorReporter.layer([reporter])),
          Effect.forkScoped,
        );
        const kinds = ['flaky', 'later', 'broken', 'exhausted'];
        yield* queue.dispatchMany(kinds.map((kind) => ({ payload: { kind }, options: { jobId: kind } })));
        yield* awaitState(queue, 'flaky', JobState.COMPLETED);
        yield* awaitState(queue, 'later', JobState.COMPLETED);
        yield* awaitState(queue, 'broken', JobState.FAILED);
        yield* awaitState(queue, 'exhausted', JobState.FAILED);

        const byJob = Object.fromEntries(reports.map((report) => [String(report.annotations['jobId']), report]));
        expect(reports).toHaveLength(2);
        expect(byJob['broken']?.message).toBe('broken for good');
        expect(byJob['broken']?.annotations['queue']).toBe(queue.name);
        expect(byJob['exhausted']?.message).toBe('still failing on attempt 2');
      }),
    );

    test(
      'reports a job the stalled sweep fails',
      Effect.gen(function* () {
        const reports: Array<Report> = [];
        const reporter = ErrorReporter.make(({ error, fiber }) => {
          reports.push({ message: error.message, annotations: fiber.getRef(References.CurrentLogAnnotations) });
        });
        const queue = makeQueue();
        const backend = yield* QueueBackend;
        const { id } = yield* queue.dispatch({ kind: 'ok' });
        yield* backend.claim(queue.name, { token: 'crashed', lockMs: 50 });
        yield* JobWorker.run(queue, makeHandler(), { ...FAST, maxStalledCount: 0 }).pipe(
          Effect.provide(ErrorReporter.layer([reporter])),
          Effect.forkScoped,
        );
        yield* awaitState(queue, id, JobState.FAILED);
        yield* Effect.sleep('50 millis').pipe(Effect.repeat({ until: () => reports.length > 0, times: 40 }));
        expect(reports).toHaveLength(1);
        expect(reports[0]?.annotations['jobId']).toBe(id);
        expect(reports[0]?.message).toContain('stalled');
      }),
    );

    test(
      'runs each dispatch in one producer span carrying the queue and job count, and stores it on every job',
      Effect.gen(function* () {
        const queue = makeQueue();
        const spans: Array<Tracer.Span> = [];
        // `add` runs inside the dispatch span, so the span can be captured there.
        const recording = yield* wrapBackend((backend) => ({
          add: (name, jobs) =>
            Effect.option(Effect.currentSpan).pipe(
              Effect.tap((span) => Effect.sync(() => spans.push(...Option.toArray(span)))),
              Effect.andThen(backend.add(name, jobs)),
            ),
        }));
        // Dispatched outside any span of the caller's: the job still gets a trace context.
        const single = yield* queue.dispatch({ kind: 'ok' }).pipe(Effect.provideService(QueueBackend, recording));
        const batch = yield* queue
          .dispatchMany([{ payload: { kind: 'ok' } }, { payload: { kind: 'ok' } }, { payload: { kind: 'ok' } }])
          .pipe(Effect.provideService(QueueBackend, recording));

        expect(spans).toHaveLength(2);
        const [singleSpan, batchSpan] = spans;
        if (singleSpan === undefined || batchSpan === undefined) {
          throw new Error('dispatch ran outside a span');
        }
        for (const span of spans) {
          expect(span.name).toBe(`send ${queue.name}`);
          expect(span.kind).toBe('producer');
          expect(Object.fromEntries(span.attributes)).toMatchObject({
            'messaging.system.name': 'effect_queue',
            'messaging.operation.name': 'send',
            'messaging.operation.type': 'send',
            'messaging.destination.name': queue.name,
          });
          expect(span.status._tag).toBe('Ended');
          expect(span.status._tag === 'Ended' && Exit.isSuccess(span.status.exit)).toBe(true);
        }
        // One message has its id and no batch size, and a batch the other way round.
        expect(singleSpan.attributes.get('messaging.message.id')).toBe(single.id);
        expect(singleSpan.attributes.has('messaging.batch.message_count')).toBe(false);
        expect(batchSpan.attributes.get('messaging.batch.message_count')).toBe(3);
        expect(batchSpan.attributes.has('messaging.message.id')).toBe(false);
        expect(batchSpan.traceId).not.toBe(singleSpan.traceId);

        const stored = Option.getOrThrow(yield* queue.getJob(single.id)).traceContext;
        expect(stored).toMatch(/^00-[0-9a-f]{32}-[0-9a-f]{16}-0[01]$/);
        expect(stored).toBe(toTraceContext(singleSpan));
        for (const { id } of batch) {
          expect(Option.getOrThrow(yield* queue.getJob(id)).traceContext).toBe(toTraceContext(batchSpan));
        }
      }),
    );

    test(
      "dispatches a flow in one producer span, named after its root's queue",
      Effect.gen(function* () {
        const parent = makeQueue();
        const child = makeQueue();
        const recorded: Array<Tracer.Span> = [];
        const recordingTracer = Tracer.make({
          span: (options) => {
            const span = Tracer.nativeTracer.span(options);
            recorded.push(span);
            return span;
          },
        });
        const { id } = yield* JobFlow.dispatch(
          JobFlow.job(parent, { kind: 'ok' }, { children: [JobFlow.job(child, { kind: 'ok' })] }),
        ).pipe(Effect.provideService(Tracer.Tracer, recordingTracer));
        const sends = recorded.filter(({ kind }) => kind === 'producer'); // the others are Postgres's own
        const [span] = sends;
        expect(sends).toHaveLength(1);
        expect(span?.name).toBe(`send ${parent.name}`);
        expect(span?.attributes.get('messaging.destination.name')).toBe(parent.name);
        expect(span?.attributes.get('messaging.batch.message_count')).toBe(2);
        expect(Option.getOrThrow(yield* parent.getJob(id)).traceContext).toBe(span && toTraceContext(span));
      }),
    );

    test(
      'exports times in seconds, with the unit where each exporter looks for it',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* JobWorker.run(queue, () => Effect.succeed('ok'), FAST).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch({ kind: 'ok' });
        yield* awaitState(queue, id, JobState.COMPLETED);
        yield* eventually(PrometheusMetrics.format(), (text) =>
          text.includes(`effect_queue_job_duration_seconds_count{queue="${queue.name}"} 1`),
        );
        const duration = (yield* Metric.snapshot).find(({ id: name }) => name === 'effect_queue_job_duration_seconds');
        expect(duration?.attributes?.['unit']).toBe('seconds');
      }).pipe(Effect.provideService(Metric.MetricRegistry, new Map())),
    );

    test(
      'runs every attempt in its own consumer span with the queue, job id and attempt, ended with the outcome',
      Effect.gen(function* () {
        const queue = makeQueue();
        const spans: Array<Tracer.Span> = [];
        yield* JobWorker.run(
          queue,
          ({ attempt }) =>
            Effect.currentSpan.pipe(
              Effect.tap((span) => Effect.sync(() => spans.push(span))),
              Effect.andThen(attempt === 1 ? Effect.fail(new Error('first try')) : Effect.succeed('ok')),
            ),
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch({ kind: 'flaky' });
        yield* awaitState(queue, id, JobState.COMPLETED);
        const job = Option.getOrThrow(yield* queue.getJob(id));
        const dispatcher = Option.getOrThrow(fromTraceContext(job.traceContext));

        expect(spans).toHaveLength(2);
        const [failed, succeeded] = spans;
        if (failed === undefined || succeeded === undefined) {
          throw new Error('the handler did not run twice');
        }
        expect(failed.spanId).not.toBe(succeeded.spanId);
        expect(spans.map((span) => span.attributes.get('effect_queue.job.attempt'))).toEqual([1, 2]);
        for (const span of spans) {
          expect(span.name).toBe(`process ${queue.name}`);
          expect(span.kind).toBe('consumer');
          expect(Object.fromEntries(span.attributes)).toMatchObject({
            'messaging.system.name': 'effect_queue',
            'messaging.operation.name': 'process',
            'messaging.operation.type': 'process',
            'messaging.destination.name': queue.name,
            'messaging.message.id': id,
          });
          expect(span.links.map((link) => link.span.spanId)).toEqual([dispatcher.spanId]);
          expect(span.status._tag).toBe('Ended');
        }
        expect(failed.status._tag === 'Ended' && Exit.isFailure(failed.status.exit)).toBe(true);
        expect(succeeded.status._tag === 'Ended' && Exit.isSuccess(succeeded.status.exit)).toBe(true);
      }),
    );

    test(
      'counts the jobs the stalled sweep requeues and the ones it fails',
      Effect.gen(function* () {
        const queue = makeQueue();
        const backend = yield* QueueBackend;
        const abandon = (count: number) =>
          backend
            .claim(queue.name, { token: `crashed-${crypto.randomUUID()}`, lockMs: 50, count })
            .pipe(Effect.andThen(Effect.sleep('80 millis')));
        // One job stalls for the second time and is failed; the other stalls for the first time and is requeued.
        const { id: twice } = yield* queue.dispatch({ kind: 'ok' });
        yield* abandon(1);
        yield* backend.recoverStalled(queue.name, { maxStalledCount: 1, intervalMs: 1 });
        const { id: once } = yield* queue.dispatch({ kind: 'ok' });
        yield* abandon(2);
        yield* JobWorker.run(queue, makeHandler(), FAST).pipe(Effect.forkScoped);
        yield* awaitState(queue, twice, JobState.FAILED);
        yield* awaitState(queue, once, JobState.COMPLETED);

        const stalled = (snapshots: ReadonlyArray<Metric.Metric.Snapshot>, outcome: string) =>
          counterValue(snapshots, 'effect_queue_jobs_stalled_total', { queue: queue.name, outcome });
        const settled = (snapshots: ReadonlyArray<Metric.Metric.Snapshot>, outcome: string) =>
          counterValue(snapshots, 'effect_queue_jobs_settled_total', { queue: queue.name, outcome });
        const snapshots = yield* eventually(
          Metric.snapshot,
          (latest) => stalled(latest, 'failed') === 1 && settled(latest, 'completed') === 1,
        );
        expect(stalled(snapshots, 'requeued')).toBe(1);
        expect(stalled(snapshots, 'failed')).toBe(1);
        expect(settled(snapshots, 'completed')).toBe(1);
        // The sweep failed the job; no worker settled it.
        expect(settled(snapshots, 'failed')).toBe(0);
        // Only the recovered job ran, and neither was claimed for the first time by this worker.
        expect(histogramCount(snapshots, 'effect_queue_job_duration_seconds', queue.name)).toBe(1);
        expect(histogramCount(snapshots, 'effect_queue_job_wait_seconds', queue.name)).toBe(0);
      }).pipe(Effect.provideService(Metric.MetricRegistry, new Map())),
    );

    test(
      'reports a payload that does not decode and a result that does not encode, once each',
      Effect.gen(function* () {
        const reports: Array<Report> = [];
        const reporter = ErrorReporter.make(({ error, fiber }) => {
          reports.push({ message: error.message, annotations: fiber.getRef(References.CurrentLogAnnotations) });
        });
        const queue = makeQueue();
        const backend = yield* QueueBackend;
        yield* backend.add(queue.name, [
          { id: 'bad-payload', data: '{"kind":42}', options: queue.defaults, priority: 0, delayMs: 0 },
        ]);
        yield* queue.dispatch({ kind: 'bad-result' }, { jobId: 'bad-result' });
        yield* JobWorker.run(queue, () => Effect.succeed(42 as never), FAST).pipe(
          Effect.provide(ErrorReporter.layer([reporter])),
          Effect.forkScoped,
        );
        for (const id of ['bad-payload', 'bad-result']) {
          const record = yield* eventually(backend.getJob(queue.name, id), (job) =>
            Option.exists(job, (found) => found.state === JobState.FAILED),
          );
          // Neither is worth retrying, though the queue allows two attempts.
          expect(Option.getOrThrow(record).attemptsMade).toBe(1);
        }
        yield* eventually(
          Effect.sync(() => reports.length),
          (count) => count >= 2,
        );
        yield* Effect.sleep('100 millis');
        expect(reports.map((report) => report.annotations['jobId']).sort()).toEqual(['bad-payload', 'bad-result']);
        for (const report of reports) {
          expect(report.annotations['queue']).toBe(queue.name);
          expect(report.message.length).toBeGreaterThan(0);
        }
      }),
    );

    test(
      'reports nothing when a job is given up because its lock was lost',
      Effect.gen(function* () {
        const reports: Array<Report> = [];
        const reporter = ErrorReporter.make(({ error, fiber }) => {
          reports.push({ message: error.message, annotations: fiber.getRef(References.CurrentLogAnnotations) });
        });
        // One worker is told its lock is lost; the other never renews, so its completion is rejected.
        const lossy = yield* wrapBackend(() => ({
          extendLocks: (_name, locks) => Effect.succeed(locks.map((lock) => lock.id)),
        }));
        const forgetful = yield* wrapBackend(() => ({ extendLocks: () => Effect.succeed([]) }));
        const interrupted = makeQueue();
        const rejected = makeQueue();
        let isInterrupted = false;
        yield* JobWorker.run(
          interrupted,
          () =>
            Effect.never.pipe(
              Effect.onInterrupt(() =>
                Effect.sync(() => {
                  isInterrupted = true;
                }),
              ),
            ),
          { ...FAST, lockRenewInterval: '50 millis' },
        ).pipe(
          Effect.provideService(QueueBackend, lossy),
          Effect.provide(ErrorReporter.layer([reporter])),
          Effect.forkScoped,
        );
        yield* JobWorker.run(
          rejected,
          ({ record }) =>
            record.attemptsStarted > 1 ? Effect.succeed('ok') : Effect.as(Effect.sleep('300 millis'), 'late'),
          { ...FAST, lockDuration: '100 millis' },
        ).pipe(
          Effect.provideService(QueueBackend, forgetful),
          Effect.provide(ErrorReporter.layer([reporter])),
          Effect.forkScoped,
        );
        yield* interrupted.dispatch({ kind: 'ok' });
        const { id } = yield* rejected.dispatch({ kind: 'ok' });
        const job = yield* awaitState(rejected, id, JobState.COMPLETED);
        expect(job?.result).toBe('ok');
        expect(job?.stalledCount).toBe(1);
        yield* eventually(
          Effect.sync(() => isInterrupted),
          (done) => done,
        );
        yield* Effect.sleep('100 millis');
        expect(reports).toEqual([]);
      }),
    );

    for (const [what, isRemoved] of [
      ['keeps', false],
      ['deletes', true],
    ] as const) {
      test(
        `counts and reports a settlement whose answer did not arrive, of a job that the store then ${what}`,
        Effect.gen(function* () {
          const reports: Array<Report> = [];
          const reporter = ErrorReporter.make(({ error, fiber }) => {
            reports.push({ message: error.message, annotations: fiber.getRef(References.CurrentLogAnnotations) });
          });
          const queue = makeQueue({ removeOnComplete: isRemoved, removeOnFail: isRemoved });
          const states: Array<string> = [];
          const unanswered = new Set<string>();
          /** Applies the first settlement of each kind and loses its answer. */
          const loseAnswer = <E>(kind: string, settlement: Effect.Effect<JobState, E>) =>
            Effect.suspend(() => {
              if (unanswered.has(kind)) {
                return settlement;
              }
              unanswered.add(kind);
              return Effect.andThen(settlement, Effect.fail(new QueueBackendError({ message: 'connection reset' })));
            });
          const flaky = yield* wrapBackend((backend) => ({
            complete: (name, options) => loseAnswer('complete', backend.complete(name, options)),
            retry: (name, options) => loseAnswer(options.isAttempt ? 'retry' : 'release', backend.retry(name, options)),
            fail: (name, options) => loseAnswer('fail', backend.fail(name, options)),
          }));
          const later = () => new RetryLaterError({ delay: '1 minute' });
          const again = () => new Error('try again');
          yield* JobWorker.run(
            queue,
            ({ payload }) => {
              switch (payload.kind) {
                case 'broken':
                  return Effect.fail(new UnrecoverableError({ message: 'broken for good' }));
                case 'later':
                  return Effect.fail(later());
                case 'again':
                  return Effect.fail(again());
                default:
                  return Effect.succeed('ok');
              }
            },
            {
              ...FAST,
              backoff: () => '1 minute',
              onSettled: ({ payload }, state) => states.push(`${payload.kind} ${state}`),
            },
          ).pipe(
            Effect.provideService(QueueBackend, flaky),
            Effect.provide(ErrorReporter.layer([reporter])),
            Effect.forkScoped,
          );
          yield* queue.dispatchMany(['ok', 'broken', 'later', 'again'].map((kind) => ({ payload: { kind } })));
          const settled = Effect.map(Metric.snapshot, (snapshots) =>
            ['completed', 'failed', 'released', 'retried'].map((outcome) =>
              counterValue(snapshots, 'effect_queue_jobs_settled_total', { queue: queue.name, outcome }),
            ),
          );
          expect(yield* eventually(settled, (counts) => counts.every((count) => count > 0))).toEqual([1, 1, 1, 1]);
          yield* eventually(
            Effect.sync(() => reports.length),
            (count) => count > 0,
          );
          expect(reports.map((report) => report.message)).toEqual(['broken for good']);
          const finished = isRemoved ? 0 : 1;
          expect(yield* queue.getCounts()).toEqual({ ...NO_JOBS, completed: finished, failed: finished, delayed: 2 });
          expect(states.toSorted()).toEqual(['again delayed', 'broken failed', 'later delayed', 'ok completed']);
        }).pipe(Effect.provideService(Metric.MetricRegistry, new Map())),
      );
    }

    test(
      'counts nothing when another worker settled the job while this one could not reach the store',
      Effect.gen(function* () {
        const queue = makeQueue();
        let tries = 0;
        let isTakenOver = false;
        const cutOff = yield* wrapBackend((backend) => ({
          // Not told that its renewals come to nothing, so that it goes on trying to settle the job.
          extendLocks: () => Effect.succeed([]),
          claim: (name, options) =>
            tries > 0 ? Effect.succeed({ _tag: 'Paused' as const }) : backend.claim(name, options),
          recoverStalled: () => Effect.succeed({ requeued: [], failed: [], cancelled: [] }),
          complete: (name, options) =>
            Effect.suspend(() => {
              tries++;
              return isTakenOver
                ? backend.complete(name, options)
                : Effect.fail(new QueueBackendError({ message: 'connection refused' }));
            }),
        }));
        const messages: Array<string> = [];
        yield* JobWorker.run(queue, () => Effect.succeed('cut off'), { ...FAST, lockDuration: '100 millis' }).pipe(
          Effect.provideService(QueueBackend, cutOff),
          Effect.provide(Logger.layer([Logger.make(({ message }) => messages.push(String(message)))])),
          Effect.forkScoped,
        );
        const { id } = yield* queue.dispatch({ kind: 'ok' });
        yield* eventually(
          Effect.sync(() => tries),
          (count) => count > 0,
        );
        // Not counted either: this worker has a registry of its own.
        yield* JobWorker.run(queue, () => Effect.succeed('taken over'), FAST).pipe(
          Effect.provideService(Metric.MetricRegistry, new Map()),
          Effect.forkScoped,
        );
        yield* awaitState(queue, id, JobState.COMPLETED);
        isTakenOver = true;
        yield* eventually(
          Effect.sync(() => messages.some((message) => message.includes('its lock was lost'))),
          (isLost) => isLost,
        );
        expect(Option.getOrThrow(yield* queue.getJob(id)).result).toBe('taken over');
        expect(counterValue(yield* Metric.snapshot, 'effect_queue_jobs_settled_total', { queue: queue.name })).toBe(0);
      }).pipe(Effect.provideService(Metric.MetricRegistry, new Map())),
    );
  });
}
