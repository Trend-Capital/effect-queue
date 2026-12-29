import { Context, Effect, Layer } from 'effect';
import type { QueueBackendShape } from '../backend/queue-backend.service.ts';
import { nameOf } from '../backend/queue-store.definition.ts';
import type { QueueStore } from '../backend/queue-store.definition.ts';
import { deliverFlows } from './delivery.link.ts';

export type StoreLinkShape = {
  /** The names of the stores that flows may go across. */
  readonly stores: ReadonlySet<string>;
  /** Those of them that this program can reach itself. */
  readonly backends: ReadonlyMap<string, QueueBackendShape>;
};

/**
 * Lets a flow have children in another store than their parent:
 *
 * ```ts
 * const program = JobFlow.dispatch(
 *   JobFlow.job(OrderQueue, order, { children: [JobFlow.job(EmailQueue, email)] }), // EmailQueue is in the store Emails
 * );
 *
 * program.pipe(Effect.provide(StoreLink.layer([QueueBackend, Emails])), Effect.provide(stores));
 * ```
 *
 * A dispatch is still one atomic step, in the store of the root. What the other store is to know of it is stored in that
 * step, and `StoreLink.layer` takes it there, and the outcome back. Every program that has this layer does so for all of
 * them, so any number may, and one has to run.
 */
export class StoreLink extends Context.Service<StoreLink, StoreLinkShape>()('effect-queue/StoreLink') {
  /** Links the stores, each with each, for as long as the layer is there. It does not fail while one of them is down. */
  public static layer<const Stores extends ReadonlyArray<QueueStore<unknown>>>(
    stores: Stores,
  ): Layer.Layer<StoreLink, never, Stores[number]['Identifier']> {
    return Layer.effect(
      StoreLink,
      Effect.gen(function* () {
        const backends = new Map<string, QueueBackendShape>();
        for (const store of stores as ReadonlyArray<QueueStore<Stores[number]['Identifier']>>) {
          backends.set(nameOf(store), yield* Effect.service(store));
        }
        yield* deliverFlows(backends);
        return { stores: new Set(backends.keys()), backends };
      }),
    );
  }

  /**
   * For a program that only adds such flows, and may not even reach the other stores. Another one has to run
   * `StoreLink.layer` for them.
   */
  public static layerDispatchOnly(stores: ReadonlyArray<QueueStore<unknown>>): Layer.Layer<StoreLink> {
    return Layer.succeed(StoreLink, { stores: new Set(stores.map(nameOf)), backends: new Map() });
  }
}
