import { Duration, Effect, Schema } from 'effect';
import { Activity, DurableClock, DurableDeferred, Workflow } from 'effect/workflow';
import { JobStep, JobStepError } from '../../src/workflow.ts';
import { EmailQueue } from '../email/email.queue.ts';

export class PaymentDeclined extends Schema.TaggedError<PaymentDeclined, { readonly brand: unique symbol }>()(
  'PaymentDeclined',
  {
    reason: Schema.String,
  },
) {}

/** The workflow's name, payload, result and error. Anything that starts or reads an order needs only this. */
export const OrderWorkflow = Workflow.make('Order', {
  payload: { orderId: Schema.String, email: Schema.String, amount: Schema.Finite },
  success: Schema.Struct({ trackingCode: Schema.String }),
  error: Schema.Union([PaymentDeclined, JobStepError]),
  // Executing the same order twice is one execution: the second call gets the first one's result.
  idempotencyKey: ({ orderId }) => orderId,
});

/** Completed from outside the workflow, by whoever packs the parcel. */
export const Packed = DurableDeferred.make('packed', { success: Schema.Struct({ weightGrams: Schema.Finite }) });

/**
 * The workflow itself, as a layer for the processes that run orders. It runs from the top every time the execution
 * wakes up, and each activity that already finished returns its stored result instead of running again.
 */
export const OrderWorkflowLive = OrderWorkflow.toLayer(({ amount, email, orderId }) =>
  Effect.gen(function* () {
    const chargeId = yield* Activity.make({
      name: 'charge',
      success: Schema.String,
      error: PaymentDeclined,
      execute: Effect.gen(function* () {
        yield* Effect.log(`Charging ${email} ${amount}`);
        if (amount > 1_000) {
          return yield* new PaymentDeclined({ reason: 'over the card limit' });
        }
        return `ch_${orderId}`;
      }),
    }).pipe(
      // Runs if the workflow fails or is interrupted after the charge went through.
      OrderWorkflow.withCompensation((charged) => Effect.log(`Refunding ${charged}`)),
    );

    // A delayed job, not a sleeping fiber: the execution holds no worker while it waits, and any process can
    // pick it up when the time comes.
    yield* DurableClock.sleep({ name: 'cooling off', duration: '2 seconds', inMemoryThreshold: Duration.zero });

    // Suspends until someone completes the deferred, however long that takes.
    const { weightGrams } = yield* DurableDeferred.await(Packed);

    const trackingCode = yield* Activity.make({
      name: 'ship',
      success: Schema.String,
      execute: Effect.gen(function* () {
        yield* Effect.log(`Shipping ${weightGrams} g for ${chargeId}`);
        return `track_${orderId}`;
      }),
    });

    // A job on the queue that sends every email of the app, with that queue's workers, rate limit and retries.
    yield* JobStep.run(EmailQueue, {
      name: 'confirmation',
      payload: { to: email, subject: `Your parcel is on its way: ${trackingCode}` },
    });
    return { trackingCode };
  }),
);
