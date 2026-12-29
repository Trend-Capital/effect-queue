import { TestQueue } from '@trendcapital/effect-queue/testing';
// A test of an application as it would write one, on Node's test runner, which Bun has too. No store is needed.
import { Effect } from 'effect';
import assert from 'node:assert/strict';
import { it } from 'node:test';

process.env['RUN'] ??= 'test';
const { double, TaskQueue } = await import('./task.queue.ts');

await it('doubles the numbers it is given, tomorrow', async () => {
  const program = Effect.gen(function* () {
    yield* TaskQueue.dispatch({ value: 1 }, { delay: '1 day' });
    yield* TaskQueue.dispatch({ value: -1 });
    const dispatched = yield* TestQueue.dispatched(TaskQueue);
    assert.deepEqual(
      dispatched.map(({ delayMs, options, payload }) => [payload.value, delayMs, options.attempts]),
      [
        [1, 86_400_000, 2],
        [-1, 0, 2],
      ],
    );
    const jobs = yield* TestQueue.run(TaskQueue, double(false));
    assert.deepEqual(
      jobs.map((job) => [job.state, job.result?.double ?? job.failedReason, job.attemptsMade, job.finishedAt]),
      [
        ['failed', 'UnrecoverableError: below zero: -1', 1, 0],
        ['completed', 2, 2, 86_400_010],
      ],
    );
  });
  await Effect.runPromise(program.pipe(Effect.provide(TestQueue.layer)));
});
