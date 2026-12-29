import { QueueWorkflowEngine } from '@trendcapital/effect-queue/workflow';
import { Effect, Layer, Schema } from 'effect';
import { Activity, DurableClock, Workflow } from 'effect/workflow';
import assert from 'node:assert/strict';
import { env } from './env.ts';
import { platform } from './platform.ts';
import { Store } from './store.ts';

const Order = Workflow.make('Order', {
  payload: { orderId: Schema.String },
  success: Schema.String,
  idempotencyKey: ({ orderId }) => orderId,
});

let charges = 0;
const OrderLive = Order.toLayer(({ orderId }) =>
  Effect.gen(function* () {
    const charge = yield* Activity.make({
      name: 'charge',
      success: Schema.String,
      execute: Effect.sync(() => `${orderId} charged ${++charges} time`),
    });
    // A timer in the store: the run ends here and another one goes on after it.
    yield* DurableClock.sleep({ name: 'cooling off', duration: '100 millis', inMemoryThreshold: 0 });
    return charge;
  }),
);

const Engine = QueueWorkflowEngine.layer({ name: `consumer-workflow-${env('RUN')}` });

Order.execute({ orderId: 'o-1' }).pipe(
  Effect.timeout('20 seconds'),
  Effect.tap((result) => Effect.sync(() => assert.equal(result, 'o-1 charged 1 time'))),
  Effect.provide(OrderLive.pipe(Layer.provideMerge(Engine), Layer.provide(Store))),
  platform.runMain,
);
