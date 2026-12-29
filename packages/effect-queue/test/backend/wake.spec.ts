import { describe, expect, it } from '@effect/vitest';
import { Effect } from 'effect';
import type { Scope } from 'effect';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { claim, drain, newJob, timeWait } from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS } from '../support/job-test.util.ts';

for (const [backendName, layer] of Object.entries(ALL_BACKENDS)) {
  describe(`passing on a wake-up, on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
      it.live(title, () => runTest(layer, body), 15_000);
    }

    for (const [kind, delayMs] of [
      ['ready', 0],
      ['delayed', 60_000],
    ] as const) {
      test(
        `another waiter hears of a ${kind} job when the one that was woken passes it on`,
        Effect.gen(function* () {
          const queue = uniqueQueueName('wake');
          const backend = yield* QueueBackend;
          const first = yield* backend.waiter(queue);
          const second = yield* backend.waiter(queue);
          yield* drain(first);
          yield* drain(second);
          yield* backend.add(queue, [newJob('a', { delayMs })]);
          yield* first.await(1_000);
          expect(yield* timeWait(second, 5_000, backend.wake(queue))).toBeLessThan(2_500);
        }),
      );
    }

    test(
      'wakes nobody for an empty queue',
      Effect.gen(function* () {
        const queue = uniqueQueueName('wake');
        const backend = yield* QueueBackend;
        const waiter = yield* backend.waiter(queue);
        yield* drain(waiter);
        expect(yield* timeWait(waiter, 400, backend.wake(queue))).toBeGreaterThanOrEqual(395);
      }),
    );

    test(
      'wakes nobody while the queue is paused',
      Effect.gen(function* () {
        const queue = uniqueQueueName('wake');
        const backend = yield* QueueBackend;
        const waiter = yield* backend.waiter(queue);
        yield* backend.pause(queue);
        yield* backend.add(queue, [newJob('a')]);
        yield* drain(waiter);
        expect(yield* timeWait(waiter, 400, backend.wake(queue))).toBeGreaterThanOrEqual(395);
        expect((yield* claim(queue, 'token'))._tag).toBe('Paused');
      }),
    );
  });
}
