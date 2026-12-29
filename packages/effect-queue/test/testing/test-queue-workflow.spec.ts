import { describe, expect, it } from '@effect/vitest';
import { Clock, Duration, Effect, Fiber, Layer, Schema } from 'effect';
import { Activity, DurableClock, DurableDeferred, Workflow } from 'effect/workflow';
import { TestQueue } from '../../src/testing.ts';
import { QueueWorkflowEngine } from '../../src/workflow.ts';

const DAY = 24 * 3_600_000;

const Trial = Workflow.make('Trial', {
  payload: { user: Schema.String },
  success: Schema.Array(Schema.Tuple([Schema.String, Schema.Number])),
  idempotencyKey: ({ user }) => user,
});
const Paid = DurableDeferred.make('paid', { success: Schema.String });

const step = (name: string) =>
  Activity.make({
    name,
    success: Schema.Tuple([Schema.String, Schema.Number]),
    execute: Effect.map(Clock.currentTimeMillis, (at) => [name, at] as const),
  });

const App = Trial.toLayer(
  Effect.fnUntraced(function* () {
    const started = yield* step('start');
    yield* DurableClock.sleep({ name: 'trial', duration: '14 days', inMemoryThreshold: Duration.zero });
    const ended = yield* step('end');
    const card = yield* DurableDeferred.await(Paid);
    return [started, ended, yield* step(card)];
  }),
).pipe(Layer.provideMerge(QueueWorkflowEngine.layer()), Layer.provideMerge(TestQueue.layer));

const pay = (executionId: string) =>
  DurableDeferred.succeed(Paid, {
    token: DurableDeferred.tokenFromExecutionId(Paid, { workflow: Trial, executionId }),
    value: 'visa',
  });

describe('TestQueue with workflows', () => {
  it.effect('lets the days of an execution pass, up to where it waits for the outside', () =>
    Effect.gen(function* () {
      const executionId = yield* Trial.execute({ user: 'ada' }, { discard: true });
      yield* TestQueue.awaitIdle;
      expect(yield* Clock.currentTimeMillis).toBe(14 * DAY);
      yield* TestQueue.advance('1 day');
      yield* pay(executionId);
      const result = yield* TestQueue.fastForward(Trial.execute({ user: 'ada' }));
      expect(result).toEqual([
        ['start', 0],
        ['end', 14 * DAY],
        ['visa', 15 * DAY],
      ]);
    }).pipe(Effect.provide(App)),
  );

  it.effect('runs an execution that is awaited to its end', () =>
    Effect.gen(function* () {
      // `awaitIdle` waits for jobs, not for a fiber that has yet to start the execution.
      const executionId = yield* Trial.execute({ user: 'bob' }, { discard: true });
      const execution = yield* Effect.forkChild(Trial.execute({ user: 'bob' }));
      yield* TestQueue.awaitIdle;
      yield* pay(executionId);
      yield* TestQueue.awaitIdle;
      expect(yield* Fiber.join(execution)).toMatchObject([
        ['start', 0],
        ['end', 14 * DAY],
        ['visa', 14 * DAY],
      ]);
    }).pipe(Effect.provide(App)),
  );
});
