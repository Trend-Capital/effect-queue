import { expect, it } from '@effect/vitest';
import { JobState } from '../job/job.type.ts';
import type { QueueOverview } from '../queue/overview.queue.ts';
import { toPrometheusText } from './prometheus.util.ts';

const EMPTY: QueueOverview = {
  queue: 'email-send',
  counts: {
    [JobState.WAITING]: 0,
    [JobState.DELAYED]: 0,
    [JobState.ACTIVE]: 0,
    [JobState.COMPLETED]: 0,
    [JobState.FAILED]: 0,
    [JobState.WAITING_CHILDREN]: 0,
    [JobState.CANCELLED]: 0,
  },
  isPaused: false,
  limits: {},
  oldestWaitingMs: 0,
  ended: undefined,
  version: undefined,
};

it('has every queue under each metric, and the finished jobs of those that count them', () => {
  const counting: QueueOverview = {
    ...EMPTY,
    queue: 'a',
    counts: { ...EMPTY.counts, waiting: 2 },
    isPaused: true,
    oldestWaitingMs: 1_234,
    ended: { since: 1, keepFor: 60_000, total: { completed: 5, failed: 1, cancelled: 0 } },
  };
  const text = toPrometheusText([counting, EMPTY], new Map([['a', 3]]));
  expect(text.endsWith('\n')).toBe(true);
  expect(text.split('\n').filter((line) => !line.startsWith('effect_queue_stored_jobs'))).toEqual([
    '# HELP effect_queue_stored_jobs Jobs in the store, by state',
    '# TYPE effect_queue_stored_jobs gauge',
    '# HELP effect_queue_oldest_waiting_job_age_seconds How long the job has waited that has done so the longest, 0 if none waits',
    '# TYPE effect_queue_oldest_waiting_job_age_seconds gauge',
    'effect_queue_oldest_waiting_job_age_seconds{queue="a"} 1.234',
    'effect_queue_oldest_waiting_job_age_seconds{queue="email-send"} 0',
    '# HELP effect_queue_paused Whether the queue is paused, 1 or 0',
    '# TYPE effect_queue_paused gauge',
    'effect_queue_paused{queue="a"} 1',
    'effect_queue_paused{queue="email-send"} 0',
    '# HELP effect_queue_workers Workers that are alive, in every process',
    '# TYPE effect_queue_workers gauge',
    'effect_queue_workers{queue="a"} 3',
    'effect_queue_workers{queue="email-send"} 0',
    '# HELP effect_queue_finished_jobs_total Jobs that ended in any process since the queue counts them, by outcome',
    '# TYPE effect_queue_finished_jobs_total counter',
    'effect_queue_finished_jobs_total{queue="a",outcome="completed"} 5',
    'effect_queue_finished_jobs_total{queue="a",outcome="failed"} 1',
    'effect_queue_finished_jobs_total{queue="a",outcome="cancelled"} 0',
    '',
  ]);
  expect(text).toContain('effect_queue_stored_jobs{queue="a",state="waiting"} 2\n');
  expect(text.match(/^effect_queue_stored_jobs\{/gm)).toHaveLength(14);
});

it('is empty without queues', () => {
  expect(toPrometheusText([], new Map())).toBe('');
});

it('escapes what a label may not have as it is', () => {
  const text = toPrometheusText([{ ...EMPTY, queue: 'a"b\\c\nd' }], new Map());
  expect(text).toContain(String.raw`effect_queue_paused{queue="a\"b\\c\nd"} 0`);
});
