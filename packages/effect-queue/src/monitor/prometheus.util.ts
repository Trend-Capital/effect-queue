import type { Metric } from 'effect';
import type { QueueOverview } from '../queue/overview.queue.ts';
import { gaugesOf } from './gauge.util.ts';
import type { Sample } from './gauge.util.ts';

/** The Prometheus text format, version 0.0.4, of what the store says of these queues and of how many workers each has. */
export function toPrometheusText(
  overviews: ReadonlyArray<QueueOverview>,
  workers: ReadonlyMap<string, number>,
): string {
  const finished = overviews.flatMap(({ ended, queue }) =>
    ended === undefined
      ? []
      : Object.entries(ended.total).map(([outcome, value]) => ({ labels: { queue, outcome }, value })),
  );
  return [
    ...gaugesOf(overviews, workers).map(({ metric, samples }) => toFamily(metric, 'gauge', samples)),
    toFamily(
      {
        id: 'effect_queue_finished_jobs_total',
        description: 'Jobs that ended in any process since the queue counts them, by outcome',
      },
      'counter',
      finished,
    ),
  ].join('');
}

function toFamily(
  { description, id }: Pick<Metric.Metric<never, unknown>, 'id' | 'description'>,
  type: 'counter' | 'gauge',
  samples: ReadonlyArray<Sample>,
): string {
  return samples.length === 0
    ? ''
    : [
        `# HELP ${id} ${description ?? ''}\n`,
        `# TYPE ${id} ${type}\n`,
        ...samples.map(({ labels, value }) => `${id}{${toLabels(labels)}} ${value}\n`),
      ].join('');
}

function toLabels(labels: Sample['labels']): string {
  return Object.entries(labels)
    .map(([name, value]) => `${name}="${escapeLabel(value)}"`)
    .join(',');
}

function escapeLabel(value: string): string {
  return value
    .replaceAll('\\', String.raw`\\`)
    .replaceAll('"', String.raw`\"`)
    .replaceAll('\n', String.raw`\n`);
}
