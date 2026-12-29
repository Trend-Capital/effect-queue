import { Effect, Metric } from 'effect';
import type { LiveWorker } from '../backend/contract/workers.type.ts';
import { QueueBackend } from '../backend/queue-backend.service.ts';
import type { QueueBackendError } from '../backend/queue-backend.service.ts';
import { countMethods } from '../queue/counts.queue.ts';
import type { CountMethods } from '../queue/counts.queue.ts';
import { toQueueOverview } from '../queue/overview.queue.ts';
import type { QueueOverview } from '../queue/overview.queue.ts';
import { gaugesOf } from './gauge.util.ts';
import { toPrometheusText } from './prometheus.util.ts';

/** What to send as the `content-type` of `prometheus`. */
export const PROMETHEUS_CONTENT_TYPE = 'text/plain; version=0.0.4; charset=utf-8';

/** Which queues to read, by name. Every queue in the store if left out. */
export type QueueSelection = { readonly queues?: ReadonlyArray<string> | undefined };

/**
 * The names of the queues in the store, sorted. A queue is in it once it has had a job, a worker, a schedule or a setting, and
 * until `obliterate`.
 */
export const queues: Effect.Effect<ReadonlyArray<string>, QueueBackendError, QueueBackend> = Effect.flatMap(
  Effect.service(QueueBackend),
  (backend) => backend.getQueues,
);

/** `getOverview` of many queues, in the order given. A queue that does not exist is empty. */
export function overviews(
  selection: QueueSelection = {},
): Effect.Effect<ReadonlyArray<QueueOverview>, QueueBackendError, QueueBackend> {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    const stored = yield* backend.getOverviews(yield* select(selection));
    return stored.map(toQueueOverview);
  });
}

/** `getWorkers` of many queues, queue by queue. */
export function workers(
  selection: QueueSelection = {},
): Effect.Effect<ReadonlyArray<LiveWorker>, QueueBackendError, QueueBackend> {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    return yield* backend.getWorkers(yield* select(selection));
  });
}

/** `getMinuteCounts` of a queue by its name, for a dashboard that has no definition of it. */
export function minuteCounts(
  queue: string,
  options?: Parameters<CountMethods['getMinuteCounts']>[0],
): ReturnType<CountMethods['getMinuteCounts']> {
  return countMethods({ name: queue, store: QueueBackend }).getMinuteCounts(options);
}

/**
 * What the store says of the queues as text for Prometheus, to serve from a route of your own as `PROMETHEUS_CONTENT_TYPE`.
 *
 * These are facts about the store, so every process gives the same: scrape one, or take the `max` over all, not the `sum`.
 * The other metrics in `JobMetric` are about one process. Their names differ, so both texts can go in one response, unless
 * this process also uses `record`.
 */
export function prometheus(selection: QueueSelection = {}): Effect.Effect<string, QueueBackendError, QueueBackend> {
  return Effect.map(readAll(selection), ({ stored, workerCounts }) => toPrometheusText(stored, workerCounts));
}

/**
 * Sets the gauges of the queues (`storedJobs`, `oldestWaitingJobAge`, `queuePaused` and `liveWorkers` of `JobMetric`) in this
 * process, once, for any exporter that Effect has. Repeat it in one process, with a schedule of your own.
 */
export function record(selection: QueueSelection = {}): Effect.Effect<void, QueueBackendError, QueueBackend> {
  return Effect.gen(function* () {
    const { stored, workerCounts } = yield* readAll(selection);
    for (const { metric, samples } of gaugesOf(stored, workerCounts)) {
      for (const { labels, value } of samples) {
        yield* Metric.update(Metric.withAttributes(metric, labels), value);
      }
    }
  });
}

/** The overview of each queue and the number of its workers. */
function readAll(selection: QueueSelection) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    // A metric may have each of its series once.
    const names = [...new Set(yield* select(selection))];
    const [stored, alive] = yield* Effect.all([backend.getOverviews(names), backend.getWorkers(names)], {
      concurrency: 2,
    });
    const workerCounts = new Map<string, number>();
    for (const { queue } of alive) {
      workerCounts.set(queue, (workerCounts.get(queue) ?? 0) + 1);
    }
    return { stored: stored.map(toQueueOverview), workerCounts };
  });
}

function select({ queues: names }: QueueSelection) {
  return names === undefined ? queues : Effect.succeed(names);
}
