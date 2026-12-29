import { describe, expect, it } from '@effect/vitest';
import { Effect, Metric, Schema } from 'effect';
import { PrometheusMetrics } from 'effect/observability';
import * as QueueMonitor from '../../src/monitor/queue-monitor.definition.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually, NO_JOBS } from '../support/job-test.util.ts';
import { collectEvents } from '../support/worker-test.util.ts';

function makeQueue() {
  return JobQueue.define({ name: uniqueQueueName(), payload: Schema.String, result: Schema.Void });
}

/** The lines of a Prometheus text that start a family. */
function familiesOf(text: string): ReadonlyArray<string> {
  return Array.from(text.matchAll(/^# TYPE (\S+)/gm), ([, name = '']) => name);
}

for (const [name, layer] of Object.entries(ALL_BACKENDS)) {
  describe(`QueueMonitor on ${name}`, () => {
    it.live('reads the queues that are named, and lists those in the store', () =>
      runTest(
        layer,
        Effect.gen(function* () {
          const busy = makeQueue();
          const idle = makeQueue();
          yield* busy.keepMinuteCounts('1 hour');
          yield* idle.setLimits({ concurrency: 2, rate: { max: 5, duration: '1 second' } });
          yield* idle.pause();
          yield* idle.dispatch('waits');
          yield* busy.dispatch('runs');
          const worker = yield* JobWorker.make(busy, () => Effect.void, { blockTimeout: '100 millis' });
          yield* eventually(busy.getCounts(), (counts) => counts.completed === 1);
          yield* eventually(busy.getWorkers(), (workers) => workers.length === 1);

          const queues = [busy.name, idle.name];
          expect(yield* QueueMonitor.queues).toEqual(expect.arrayContaining(queues));
          const [first, second] = yield* QueueMonitor.overviews({ queues });
          expect(first).toMatchObject({
            queue: busy.name,
            counts: { ...NO_JOBS, completed: 1 },
            isPaused: false,
            limits: {},
            oldestWaitingMs: 0,
            ended: { keepFor: 3_600_000, total: { completed: 1, failed: 0, cancelled: 0 } },
          });
          expect(second).toMatchObject({
            queue: idle.name,
            counts: { ...NO_JOBS, waiting: 1 },
            isPaused: true,
            limits: { concurrency: 2, rate: { max: 5, duration: 1_000 } },
            ended: undefined,
          });
          expect(yield* busy.getOverview()).toEqual(first);
          expect((yield* QueueMonitor.workers({ queues })).map(({ id, queue }) => [queue, id])).toEqual([
            [busy.name, worker.id],
          ]);
          expect((yield* QueueMonitor.minuteCounts(busy.name))?.total.completed).toBe(1);

          const text = yield* QueueMonitor.prometheus({ queues: [...queues, busy.name] });
          expect(text.match(/^effect_queue_workers\{.*$/gm)).toEqual([
            `effect_queue_workers{queue="${busy.name}"} 1`,
            `effect_queue_workers{queue="${idle.name}"} 0`,
          ]);
          expect(text).toContain(`effect_queue_finished_jobs_total{queue="${busy.name}",outcome="completed"} 1\n`);
          // In one response with the metrics of this process, no family may be there twice.
          const families = familiesOf((yield* PrometheusMetrics.format()) + text);
          expect(families).toContain('effect_queue_jobs_settled_total');
          expect(new Set(families).size).toBe(families.length);

          const own = yield* Effect.andThen(QueueMonitor.record({ queues }), PrometheusMetrics.format()).pipe(
            Effect.provideService(Metric.MetricRegistry, new Map()),
          );
          expect(own).toContain(`effect_queue_stored_jobs{queue="${idle.name}",state="waiting"} 1\n`);
          expect(own).toContain(`effect_queue_paused{queue="${idle.name}"} 1\n`);
          expect(own).toContain(`effect_queue_workers{queue="${busy.name}"} 1\n`);
        }),
      ),
    );

    it.live('has the events that an application publishes among the others', () =>
      runTest(
        layer,
        Effect.gen(function* () {
          const queue = makeQueue();
          const events = yield* collectEvents(queue);
          const { id } = yield* queue.dispatch('a');
          yield* queue.publishEvent('{"imported":3}');
          yield* queue.publishEvent('seen', { jobId: id });
          yield* eventually(
            Effect.sync(() => events.length),
            (length) => length === 3,
          );
          expect(events.map(({ detail, jobId, type }) => ({ detail, jobId, type }))).toEqual([
            { type: 'added', detail: undefined, jobId: id },
            { type: 'custom', detail: '{"imported":3}', jobId: undefined },
            { type: 'custom', detail: 'seen', jobId: id },
          ]);
        }),
      ),
    );
  });
}
