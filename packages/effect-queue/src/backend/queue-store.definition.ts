import { Context, Effect, Layer } from 'effect';
import { DEFAULT_STORE } from './link.util.ts';
import { QueueBackend } from './queue-backend.service.ts';
import type { QueueBackendShape } from './queue-backend.service.ts';

const NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;
const KEY_PREFIX = 'effect-queue/QueueStore/';

/** What an Effect requires to reach the store with this name. Only a type: there is no such value. */
export type Named<out Name extends string> = { readonly '~effect-queue/QueueStore': Name };

/** A store that queues can be bound to: `QueueBackend`, which is the default, or one made with `named`. */
export type QueueStore<Id> = Context.Key<Id, QueueBackendShape>;

/** What names a queue and where it is stored. A plain object without a `store` means the default one. */
export type QueueAddress<Id = QueueBackend> = {
  readonly name: string;
  readonly store?: QueueStore<Id> | undefined;
};

/**
 * A store next to the default one, for a program that keeps some queues elsewhere:
 *
 * ```ts
 * const Emails = QueueStore.named('emails');
 * const EmailQueue = JobQueue.define({ name: 'email-send', payload: Email, store: Emails });
 *
 * program.pipe(
 *   Effect.provide(PostgresBackend.layer()),
 *   Effect.provide(QueueStore.layer(Emails, RedisBackend.layer())),
 * );
 * ```
 *
 * Whatever uses the queue then requires `Emails` in place of `QueueBackend`, so forgetting its layer is a type error. The
 * name identifies the store, so two calls with one name give the same store, and every program that uses the store
 * has to call it the same.
 *
 * Throws a RangeError for a name that is `default`, or not 1 to 64 letters, digits, dots, dashes and underscores.
 */
export function named<const Name extends string>(name: Name): Context.Service<Named<Name>, QueueBackendShape> {
  if (!NAME.test(name) || name === DEFAULT_STORE) {
    throw new RangeError(
      `QueueStore.named: a name must have 1 to 64 letters, digits, dots, dashes or underscores, and not be ${DEFAULT_STORE}, got ${JSON.stringify(name)}`,
    );
  }
  return Context.Service<Named<Name>, QueueBackendShape>(KEY_PREFIX + name);
}

/** Has a backend, as its own layer makes it, serve as the store. */
export function layer<Id, E, R>(
  store: QueueStore<Id>,
  backend: Layer.Layer<QueueBackend, E, R>,
): Layer.Layer<Id, E, R> {
  // Fresh, because layers are shared by reference: `MemoryBackend.layer` for two stores is meant to be two stores.
  return Layer.effect(store, Effect.service(QueueBackend)).pipe(Layer.provide(Layer.fresh(backend)));
}

/** The name of a store: `default`, or what it was given. */
export function nameOf(store: Pick<QueueStore<unknown>, 'key'>): string {
  return store.key.startsWith(KEY_PREFIX) ? store.key.slice(KEY_PREFIX.length) : DEFAULT_STORE;
}

/** The store of a queue: `QueueBackend` if it does not say. */
export function storeOf<Id>(address: Pick<QueueAddress<Id>, 'store'>): QueueStore<Id>;
export function storeOf({
  store,
}: Pick<QueueAddress<unknown>, 'store'>): QueueStore<unknown> | QueueStore<QueueBackend> {
  return store ?? QueueBackend;
}
