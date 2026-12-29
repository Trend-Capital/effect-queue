import { JobState } from '@trendcapital/effect-queue';
import { Effect, Schedule } from 'effect';
import assert from 'node:assert/strict';
import { TaskQueue } from './task.queue.ts';

/** Dispatches 21 jobs, one of which must fail, and checks what is stored of them in the end. */
export function checkTasks(isThread: boolean) {
  return Effect.gen(function* () {
    const values = Array.from({ length: 21 }, (_, index) => index - 1);
    yield* TaskQueue.dispatchMany(values.map((value) => ({ payload: { value } })));
    yield* TaskQueue.getCounts().pipe(
      Effect.repeat({
        schedule: Schedule.spaced('20 millis'),
        until: (counts) => counts[JobState.COMPLETED] + counts[JobState.FAILED] === values.length,
      }),
      Effect.timeout('20 seconds'),
    );
    const { jobs } = yield* TaskQueue.getJobs(JobState.COMPLETED, { limit: 50 });
    assert.deepEqual(
      jobs.map(({ payload, result }) => [payload.value, result]).sort(([a], [b]) => Number(a) - Number(b)),
      values.filter((value) => value >= 0).map((value) => [value, { double: value * 2, thread: isThread }]),
    );
    const failed = yield* TaskQueue.getJobs(JobState.FAILED);
    assert.deepEqual(
      failed.jobs.map(({ failedReason }) => failedReason),
      ['UnrecoverableError: below zero: -1'],
    );
  });
}
