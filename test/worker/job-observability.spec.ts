import { describe, expect, it } from 'bun:test';
import { Effect, ErrorReporter, Metric, Option, References, Schedule, Schema } from 'effect';
import type { Duration, Layer, Scope, Tracer } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { RetryLaterError, UnrecoverableError } from '../../src/job/job.error.ts';
import { JobState } from '../../src/job/job.type.ts';
import { fromTraceContext } from '../../src/job/trace-context.util.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import type { JobWorkerOptions } from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { REDIS_BACKENDS } from '../support/redis.util.ts';

const BACKENDS: Record<string, Layer.Layer<QueueBackend, unknown>> = {
  memory: MemoryBackend.layer,
  BunRedis: REDIS_BACKENDS.BunRedis,
};

const FAST: JobWorkerOptions = { blockTimeout: '200 millis', stalledInterval: '100 millis' };

type Report = { readonly message: string; readonly annotations: Readonly<Record<string, unknown>> };

function makeQueue() {
  return JobQueue.define({
    name: uniqueQueueName('report-build'),
    payload: Schema.Struct({ kind: Schema.String }),
    result: Schema.String,
    defaults: { attempts: 2, backoff: { type: 'fixed', delay: 10 } },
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

for (const [backendName, backendLayer] of Object.entries(BACKENDS)) {
  describe(`JobWorker observability on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>, timeout = 15_000) {
      it(title, async () => await runTest(backendLayer, body), timeout);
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
        expect(dispatcher.spanId).not.toBe(request.spanId); // the effect-queue.dispatch span, a child of the request
        expect(span.name).toBe('effect-queue.process');
        expect(span.kind).toBe('consumer');
        expect(span.traceId).not.toBe(request.traceId);
        expect(span.links.map((link) => link.span.spanId)).toEqual([dispatcher.spanId]);
      }),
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

        const snapshots = yield* Metric.snapshot;
        const settled = (outcome: string) =>
          counterValue(snapshots, 'effect_queue_jobs_settled_total', { queue: queue.name, outcome });
        expect(counterValue(snapshots, 'effect_queue_jobs_dispatched_total', { queue: queue.name })).toBe(4);
        expect(settled('completed')).toBe(3);
        expect(settled('retried')).toBe(1);
        expect(settled('released')).toBe(1);
        expect(settled('failed')).toBe(1);
        // One run per attempt: ok, flaky twice, broken, later twice.
        expect(histogramCount(snapshots, 'effect_queue_job_duration_ms', queue.name)).toBe(6);
        expect(histogramCount(snapshots, 'effect_queue_job_wait_ms', queue.name)).toBe(4);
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

        const byJob = Object.fromEntries(reports.map((report) => [report.annotations['jobId'], report]));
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
  });
}
