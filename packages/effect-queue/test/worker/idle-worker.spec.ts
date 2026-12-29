import { describe, expect, it } from '@effect/vitest';
import { Effect, Schema } from 'effect';
import { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, awaitState } from '../support/job-test.util.ts';
import { timed } from '../support/worker-test.util.ts';

const WORKERS = 25;

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`Many idle workers on one ${backendName}`, () => {
    it.live(
      'all hear of their jobs, whatever the number of connections',
      () =>
        runTest(
          backendLayer,
          Effect.gen(function* () {
            const queues = Array.from({ length: WORKERS }, () =>
              JobQueue.define({ name: uniqueQueueName('idle'), payload: Schema.Number, result: Schema.Number }),
            );
            for (const queue of queues) {
              yield* JobWorker.make(queue, ({ payload }) => Effect.succeed(payload), { blockTimeout: '30 seconds' });
            }
            yield* Effect.sleep('300 millis');
            for (let round = 0; round < 3; round++) {
              for (const queue of queues) {
                const { id } = yield* queue.dispatch(round);
                const [elapsed] = yield* timed(awaitState(queue, id, JobState.COMPLETED));
                expect(elapsed).toBeLessThan(1_000);
              }
            }
          }),
        ),
      30_000,
    );
  });
}
