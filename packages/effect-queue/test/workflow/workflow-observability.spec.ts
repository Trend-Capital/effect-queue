import { describe, expect, it } from '@effect/vitest';
import { Duration, Effect, Exit, Layer, Metric, Option, References, Schema } from 'effect';
import type { Scope, Tracer } from 'effect';
import { Activity, DurableClock, DurableDeferred, Workflow } from 'effect/workflow';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import { fromTraceContext } from '../../src/job/trace-context.util.ts';
import { runTest, tracerLayer, uniqueQueueName } from '../support/effect-test.util.ts';
import { eventually, NO_JOBS } from '../support/job-test.util.ts';
import { POSTGRES_BACKENDS } from '../support/postgres.util.ts';
import { REDIS_BACKENDS } from '../support/redis.util.ts';
import { awaitResult, countsOf, engineLayer, startProcess } from './workflow-test.util.ts';

/** The backends the queue's own observability tests run on. */
const BACKENDS: Record<string, Layer.Layer<QueueBackend, unknown>> = {
  memory: MemoryBackend.layer,
  BunRedis: REDIS_BACKENDS.BunRedis,
  ...POSTGRES_BACKENDS,
};

const Order = Workflow.make('Order', {
  payload: { id: Schema.String },
  success: Schema.String,
  error: Schema.String,
  idempotencyKey: ({ id }) => id,
});

const Shipment = Workflow.make('Shipment', {
  payload: { id: Schema.String },
  success: Schema.String,
  idempotencyKey: ({ id }) => id,
});

const Approved = DurableDeferred.make('approved', { success: Schema.String });

/** A sleep that always goes through the engine, however short. */
function durableSleep(name: string, duration: Duration.Input) {
  return DurableClock.sleep({ name, duration, inMemoryThreshold: Duration.zero });
}

/** The log annotations a log line written here would carry. */
const logAnnotations = Effect.withFiber((fiber) => Effect.succeed(fiber.getRef(References.CurrentLogAnnotations)));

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

/** The span and its ancestors that are spans of this process, nearest first. */
function ancestry(span: Tracer.Span): ReadonlyArray<Tracer.Span> {
  const parent = Option.getOrUndefined(span.parent);
  return parent?._tag === 'Span' ? [span, ...ancestry(parent)] : [span];
}

for (const [backendName, backendLayer] of Object.entries(BACKENDS)) {
  describe(`QueueWorkflowEngine observability on ${backendName}`, () => {
    function test(
      title: string,
      body: (engine: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
      timeout = 20_000,
    ) {
      it.live(title, () => runTest(Layer.merge(backendLayer, tracerLayer), body(uniqueQueueName('workflow'))), timeout);
    }

    test('annotates the logs of a run and of its activities with the workflow, the execution and the job', (engine) =>
      Effect.gen(function* () {
        const seen: Array<readonly [string, Readonly<Record<string, unknown>>]> = [];
        const note = (where: string) =>
          Effect.map(logAnnotations, (annotations) => {
            seen.push([where, annotations]);
          });
        const app = yield* startProcess(
          engineLayer(
            engine,
            Order.toLayer(() =>
              Effect.gen(function* () {
                yield* note('body');
                yield* Activity.make({ name: 'charge', execute: note('activity') });
                yield* durableSleep('pause', '100 millis');
                yield* note('replay');
                return 'done';
              }),
            ),
          ),
        );
        const executionId = yield* app.run(Order.executionId({ id: 'a' }));
        expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('done');

        const first = { workflow: 'Order', executionId, queue: engine, jobId: `run/0/Order/${executionId}` };
        const second = { ...first, jobId: `run/1/Order/${executionId}` };
        expect(seen.map(([where]) => where)).toEqual(['body', 'activity', 'body', 'replay']);
        expect(seen[0]?.[1]).toMatchObject(first);
        expect(seen[1]?.[1]).toMatchObject(first);
        expect(seen[2]?.[1]).toMatchObject(second);
        expect(seen[3]?.[1]).toMatchObject(second);
        expect(typeof seen[0]?.[1]['workerId']).toBe('string');
      }));

    test("runs each run inside its job's consumer span, with the queue, the run job and the attempt", (engine) =>
      Effect.gen(function* () {
        const spans: Array<Tracer.Span> = [];
        const app = yield* startProcess(
          engineLayer(
            engine,
            Order.toLayer(() =>
              Effect.gen(function* () {
                yield* Activity.make({
                  name: 'charge',
                  execute: Effect.currentSpan.pipe(
                    Effect.map((span) => {
                      spans.push(span);
                    }),
                    Effect.orDie,
                  ),
                });
                yield* durableSleep('pause', '100 millis');
                return 'done';
              }),
            ),
          ),
        );
        const executionId = yield* app.run(Order.executionId({ id: 'a' }));
        expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('done');

        expect(spans).toHaveLength(1);
        const process = spans.flatMap(ancestry).find((span) => span.name === `process ${engine}`);
        expect(process?.kind).toBe('consumer');
        expect(process?.attributes.get('messaging.destination.name')).toBe(engine);
        expect(process?.attributes.get('messaging.message.id')).toBe(`run/0/Order/${executionId}`);
        expect(process?.attributes.get('effect_queue.job.attempt')).toBe(1);
        expect(process?.status._tag).toBe('Ended');
        expect(process?.status._tag === 'Ended' && Exit.isSuccess(process.status.exit)).toBe(true);
      }));

    test('stores on each job it adds the trace context of what added it: a start, a completed deferred, a run that sleeps', (engine) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const traceIdsOf = (state: JobState) =>
          Effect.map(backend.getJobs(engine, state, { offset: 0, limit: 10 }), (jobs) =>
            jobs.map((job) => Option.getOrUndefined(fromTraceContext(job.traceContext))?.traceId),
          );
        let runTraceId: string | undefined;
        const workflows = Order.toLayer(() =>
          Effect.gen(function* () {
            const by = yield* DurableDeferred.await(Approved);
            runTraceId = (yield* Effect.orDie(Effect.currentSpan)).traceId;
            yield* durableSleep('pause', '1 minute');
            return by;
          }),
        );
        // No workflow is registered while the test reads a job, so the job stays where it was added.
        const client = yield* startProcess(engineLayer(engine));
        const request = yield* Effect.currentSpan.pipe(Effect.withSpan('http.request'));
        const executionId = yield* client
          .run(Order.execute({ id: 'a' }, { discard: true }))
          .pipe(Effect.withParentSpan(request));
        expect(yield* traceIdsOf(JobState.WAITING)).toEqual([request.traceId]);

        const one = yield* startProcess(engineLayer(engine, workflows));
        yield* awaitResult(client.run(Order.poll(executionId)), 'Suspended');
        yield* one.stop;
        const webhook = yield* Effect.currentSpan.pipe(Effect.withSpan('webhook'));
        yield* client
          .run(
            DurableDeferred.succeed(Approved, {
              token: DurableDeferred.tokenFromExecutionId(Approved, { workflow: Order, executionId }),
              value: 'grace',
            }),
          )
          .pipe(Effect.withParentSpan(webhook));
        expect(webhook.traceId).not.toBe(request.traceId);
        expect(yield* traceIdsOf(JobState.WAITING)).toEqual([webhook.traceId]);

        // The timer's job is added inside the run, whose trace is its own (linked to the webhook's, not part of it).
        yield* startProcess(engineLayer(engine, workflows));
        yield* awaitResult(client.run(Order.poll(executionId)), 'Suspended');
        expect(runTraceId).toBeDefined();
        expect(runTraceId).not.toBe(webhook.traceId);
        expect(yield* traceIdsOf(JobState.DELAYED)).toEqual([runTraceId]);
      }));

    test('counts the jobs of an execution as they settle, with their run and wait times', (engine) =>
      Effect.gen(function* () {
        const app = yield* startProcess(
          engineLayer(
            engine,
            Order.toLayer(() =>
              Effect.gen(function* () {
                yield* durableSleep('pause', '100 millis');
                return 'done';
              }),
            ),
          ),
        );
        expect(yield* app.run(Order.execute({ id: 'a' }))).toBe('done');
        expect(yield* eventually(countsOf(engine), (counts) => counts.active === 0)).toEqual(NO_JOBS);

        // The run that suspends, the timer, and the run that completes.
        const settled = (snapshots: ReadonlyArray<Metric.Metric.Snapshot>, outcome: string) =>
          counterValue(snapshots, 'effect_queue_jobs_settled_total', { queue: engine, outcome });
        const snapshots = yield* eventually(Metric.snapshot, (latest) => settled(latest, 'completed') === 3);
        expect(settled(snapshots, 'completed')).toBe(3);
        expect(settled(snapshots, 'retried')).toBe(0);
        expect(settled(snapshots, 'released')).toBe(0);
        expect(settled(snapshots, 'failed')).toBe(0);
        expect(histogramCount(snapshots, 'effect_queue_job_duration_seconds', engine)).toBe(3);
        expect(histogramCount(snapshots, 'effect_queue_job_wait_seconds', engine)).toBe(3);
        // The engine adds its jobs with its state writes, not through `dispatch`, which is what this counts.
        expect(counterValue(snapshots, 'effect_queue_jobs_dispatched_total', { queue: engine })).toBe(0);
      }).pipe(Effect.provideService(Metric.MetricRegistry, new Map())));

    test('counts a run that dies as retried, a run put back as released, and a crashed run as stalled', (engine) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const Fragile = Order.annotate(Workflow.CaptureDefects, false);
        let runs = 0;
        // Shipments are registered nowhere yet: a process that has orders only puts their runs back.
        const app = yield* startProcess(
          engineLayer(
            engine,
            Fragile.toLayer(() =>
              Effect.suspend(() => (++runs === 1 ? Effect.die(new Error('bug')) : Effect.succeed('recovered'))),
            ),
            { defectAttempts: 2 },
          ),
        );
        expect(yield* app.run(Fragile.execute({ id: 'a' }))).toBe('recovered');

        const shipmentId = yield* app.run(Shipment.execute({ id: 'a' }, { discard: true }));
        const settled = (snapshots: ReadonlyArray<Metric.Metric.Snapshot>, outcome: string) =>
          counterValue(snapshots, 'effect_queue_jobs_settled_total', { queue: engine, outcome });
        yield* eventually(Metric.snapshot, (latest) => settled(latest, 'released') >= 1);
        yield* app.stop;

        // A worker that claims the shipment's run and is never heard from again.
        yield* eventually(countsOf(engine), (counts) => counts.delayed === 1 || counts.waiting === 1);
        yield* eventually(
          backend.claim(engine, { token: 'crashed', lockMs: 100 }),
          (claimed) => claimed._tag === 'Claimed',
        );
        const shipments = yield* startProcess(
          engineLayer(
            engine,
            Shipment.toLayer(() => Effect.succeed('shipped')),
          ),
        );
        yield* awaitResult(shipments.run(Shipment.poll(shipmentId)), 'Complete');

        const snapshots = yield* eventually(Metric.snapshot, (latest) => settled(latest, 'completed') === 2);
        expect(settled(snapshots, 'retried')).toBe(1);
        expect(settled(snapshots, 'released')).toBeGreaterThanOrEqual(1);
        expect(settled(snapshots, 'failed')).toBe(0);
        expect(counterValue(snapshots, 'effect_queue_jobs_stalled_total', { queue: engine, outcome: 'requeued' })).toBe(
          1,
        );
        expect(counterValue(snapshots, 'effect_queue_jobs_stalled_total', { queue: engine, outcome: 'failed' })).toBe(
          0,
        );
      }).pipe(Effect.provideService(Metric.MetricRegistry, new Map())));

    test('keeps the annotations of a run apart from those of another run in progress beside it', (engine) =>
      Effect.gen(function* () {
        const seen = new Map<string, Readonly<Record<string, unknown>>>();
        const app = yield* startProcess(
          engineLayer(
            engine,
            Order.toLayer(({ id }) =>
              Effect.gen(function* () {
                yield* DurableDeferred.await(Approved);
                yield* Activity.make({
                  name: 'note',
                  execute: Effect.gen(function* () {
                    yield* Effect.sleep('100 millis');
                    seen.set(id, yield* logAnnotations);
                  }),
                });
                return id;
              }),
            ),
          ),
        );
        const ids = ['a', 'b', 'c'];
        const executionIds = yield* Effect.forEach(ids, (id) => app.run(Order.execute({ id }, { discard: true })));
        yield* Effect.forEach(executionIds, (executionId) =>
          awaitResult(app.run(Order.poll(executionId)), 'Suspended'),
        );
        // All three run again at once.
        yield* Effect.forEach(
          executionIds,
          (executionId) =>
            app.run(
              DurableDeferred.succeed(Approved, {
                token: DurableDeferred.tokenFromExecutionId(Approved, { workflow: Order, executionId }),
                value: 'grace',
              }),
            ),
          { concurrency: 'unbounded' },
        );
        yield* Effect.forEach(executionIds, (executionId) => awaitResult(app.run(Order.poll(executionId)), 'Complete'));
        for (const [index, id] of ids.entries()) {
          expect(seen.get(id)).toMatchObject({ workflow: 'Order', executionId: executionIds[index] });
        }
      }));
  });
}
