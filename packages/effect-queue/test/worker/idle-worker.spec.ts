import { describe, expect, it } from '@effect/vitest';
import { Effect, Schema } from 'effect';
import { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, awaitState, eventually } from '../support/job-test.util.ts';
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

    // Which of the two hears of the delayed job, and which takes the other one, is up to the store.
    it.live(
      'run a delayed job in time though the worker that waited for it took another',
      () =>
        runTest(
          backendLayer,
          Effect.forEach(
            Array.from({ length: 6 }, () =>
              JobQueue.define({ name: uniqueQueueName('due'), payload: Schema.String, result: Schema.Number }),
            ),
            (queue) =>
              Effect.gen(function* () {
                const started = new Map<string, number>();
                const handle = ({ payload }: { readonly payload: string }) =>
                  Effect.gen(function* () {
                    started.set(payload, performance.now());
                    yield* Effect.sleep(payload === 'long' ? '3 seconds' : 0);
                    return 0;
                  });
                for (let i = 0; i < 2; i++) {
                  yield* JobWorker.make(queue, handle, { blockTimeout: '5 seconds' });
                }
                yield* Effect.sleep('300 millis');
                const dispatched = performance.now();
                yield* queue.dispatch('delayed', { delay: '1 second' });
                yield* Effect.sleep('300 millis');
                yield* queue.dispatch('long');
                yield* eventually(
                  Effect.sync(() => started.get('delayed')),
                  (at) => at !== undefined,
                  '8 seconds',
                );
                expect((started.get('delayed') ?? 0) - dispatched).toBeLessThan(1_900);
              }),
            { concurrency: 'unbounded', discard: true },
          ),
        ),
      30_000,
    );
  });
}
