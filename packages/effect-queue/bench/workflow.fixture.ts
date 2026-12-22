import { Effect, Schema } from 'effect';
import { Activity, DurableClock, DurableDeferred, Workflow } from 'effect/workflow';

/** One workflow covers every scenario: its payload says how many activities it runs and what it waits for. */
export const BenchWorkflow = Workflow.make('Bench', {
  payload: {
    id: Schema.String,
    /** Activities run one after another, before any wait. */
    steps: Schema.Finite,
    /** A durable sleep after them, or 0 for none. */
    sleepMs: Schema.Finite,
    /** Whether it then waits for `Signal`. */
    hasSignal: Schema.Boolean,
  },
  success: Schema.Struct({ values: Schema.Array(Schema.String), finishedAt: Schema.Finite }),
  idempotencyKey: ({ id }) => id,
});

export const Signal = DurableDeferred.make('signal', { success: Schema.Finite });

/** Called inside every activity, with the value the activity is about to return. */
export type RecordActivity = (entry: {
  readonly id: string;
  readonly activity: string;
  readonly value: string;
}) => Effect.Effect<void>;

export function benchWorkflowLayer(record: RecordActivity) {
  return BenchWorkflow.toLayer(({ hasSignal, id, sleepMs, steps }) =>
    Effect.gen(function* () {
      const activity = (name: string, makeValue: () => string) =>
        Activity.make({
          name,
          success: Schema.String,
          execute: Effect.suspend(() => {
            const value = makeValue();
            return Effect.as(record({ id, activity: name, value }), value);
          }),
        });
      const values: Array<string> = [];
      for (let step = 0; step < steps; step++) {
        // A new value on every call, so a step that ran twice can be told from one that was replayed.
        values.push(yield* activity(`step-${step}`, () => crypto.randomUUID().slice(0, 8)));
      }
      if (sleepMs > 0) {
        yield* DurableClock.sleep({ name: 'nap', duration: sleepMs, inMemoryThreshold: 0 });
      }
      if (hasSignal) {
        yield* DurableDeferred.await(Signal);
      }
      if (sleepMs > 0 || hasSignal) {
        // Records what this run read back for the earlier steps, after the wait.
        yield* activity('last', () => values.join(','));
      }
      return { values, finishedAt: Date.now() };
    }),
  );
}
