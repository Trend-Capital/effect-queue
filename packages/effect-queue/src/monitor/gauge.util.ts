import type { Metric } from 'effect';
import { liveWorkers, oldestWaitingJobAge, queuePaused, storedJobs } from '../job/job.metric.ts';
import type { QueueOverview } from '../queue/overview.queue.ts';

export type Sample = { readonly labels: Readonly<Record<string, string>>; readonly value: number };

/** The gauges of these queues, given how many workers each has. */
export function gaugesOf(
  overviews: ReadonlyArray<QueueOverview>,
  workers: ReadonlyMap<string, number>,
): ReadonlyArray<{ readonly metric: Metric.Gauge<number>; readonly samples: ReadonlyArray<Sample> }> {
  const perQueue = (valueOf: (overview: QueueOverview) => number) =>
    overviews.map((overview) => ({ labels: { queue: overview.queue }, value: valueOf(overview) }));
  return [
    {
      metric: storedJobs,
      samples: overviews.flatMap(({ counts, queue }) =>
        Object.entries(counts).map(([state, value]) => ({ labels: { queue, state }, value })),
      ),
    },
    { metric: oldestWaitingJobAge, samples: perQueue(({ oldestWaitingMs }) => oldestWaitingMs / 1_000) },
    { metric: queuePaused, samples: perQueue(({ isPaused }) => (isPaused ? 1 : 0)) },
    { metric: liveWorkers, samples: perQueue(({ queue }) => workers.get(queue) ?? 0) },
  ];
}
