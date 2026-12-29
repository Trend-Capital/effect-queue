import { Cause, Deferred, Effect, Exit, Queue, RcRef } from 'effect';
import type { Result, Schema, Scope } from 'effect';
import { isReadonlyArrayNonEmpty } from 'effect/Array';
import type { NonEmptyReadonlyArray } from 'effect/Array';
import { makeRelayBuffer } from './relay-buffer.util.ts';
import type { RelayBuffer, Taken } from './relay-buffer.util.ts';
import { RelayError } from './relay-store.service.ts';
import type {
  RelayChange,
  RelayConnection,
  RelayInbound,
  RelayRecord,
  RelayStoreShape,
} from './relay-store.service.ts';
import { INTERNAL, patternOfShape, shapeOf } from './topic.util.ts';

/** Changes of subscriptions sent to the store in one step. */
const CHANGE_BATCH = 500;
/** After this long without an answer the store is asked again. */
const CHANGE_TIMEOUT = '10 seconds';
const RETRY_DELAY = '1 second';
/** How long the connection outlives the last subscription, for the next one to use. */
const IDLE_TIME = '10 seconds';

/** A message on its way to the subscribers of this process, who share what decoding it gave. */
export type Incoming = RelayRecord & {
  decoded?: { readonly schema: unknown; readonly result: Result.Result<unknown, Schema.SchemaError> };
};

export type HubOptions = { readonly name: string | undefined; readonly resumeMs: number };

/** What the subscriber takes next: it waits until there is something, and ends with `Done` once the relay closes. */
export type Take = Effect.Effect<NonEmptyReadonlyArray<Taken<Incoming>>, Cause.Done>;

type Subscription = {
  readonly pattern: string;
  readonly buffer: RelayBuffer<Incoming>;
  /** Ends when the store has answered for the first time. */
  readonly ready: Deferred.Deferred<void, RelayError>;
  readonly waiting: Set<() => void>;
  /** The request to the store that is not answered yet. */
  token: number | undefined;
  isLive: boolean;
  isClosed: boolean;
};

type Request =
  | { readonly type: 'subscribe'; readonly subscription: Subscription; readonly token: number }
  | { readonly type: 'unsubscribe'; readonly pattern: string };

/**
 * The subscriptions of this process on its one connection to the store. The store knows each pattern once, however many
 * subscribers it has here.
 */
export function makeHub(
  store: RelayStoreShape,
  namespace: string,
  options: HubOptions,
): Effect.Effect<
  (pattern: string, bufferSize: number) => Effect.Effect<Take, RelayError, Scope.Scope>,
  never,
  Scope.Scope
> {
  return Effect.gen(function* () {
    const shared = yield* RcRef.make({
      acquire: openConnection(store, namespace, options),
      idleTimeToLive: IDLE_TIME,
    });
    return (pattern, bufferSize) =>
      Effect.flatMap(RcRef.get(shared), (connection) => connection.subscribe(pattern, bufferSize));
  });
}

function openConnection(store: RelayStoreShape, namespace: string, { name, resumeMs }: HubOptions) {
  return Effect.gen(function* () {
    const byPattern = new Map<string, Set<Subscription>>();
    const byToken = new Map<number, Subscription>();
    /** How many patterns there are of each shape. */
    const shapes = new Map<string, number>();
    const requests = yield* Queue.unbounded<Request>();
    let lastToken = 0;

    function ask(subscription: Subscription): void {
      if (subscription.token !== undefined) {
        byToken.delete(subscription.token);
      }
      lastToken++;
      subscription.token = lastToken;
      byToken.set(lastToken, subscription);
      Queue.offerUnsafe(requests, { type: 'subscribe', subscription, token: lastToken });
    }

    function wake({ waiting }: Subscription): void {
      const wakeUps = [...waiting];
      waiting.clear();
      for (const wakeUp of wakeUps) {
        wakeUp();
      }
    }

    function deliver(pattern: string, message: Incoming): void {
      const subscriptions = byPattern.get(pattern);
      if (subscriptions === undefined) {
        return;
      }
      for (const subscription of subscriptions) {
        subscription.buffer.offer(message);
        if (subscription.waiting.size > 0) {
          wake(subscription);
        }
      }
    }

    function onEvent(event: RelayInbound): void {
      switch (event._tag) {
        case 'Message': {
          const { topic } = event.record;
          deliver(topic, event.record);
          if (shapes.size > 0 && !topic.startsWith(INTERNAL)) {
            const segments = topic.split('.');
            for (const shape of shapes.keys()) {
              const pattern = patternOfShape(shape, segments);
              if (pattern !== undefined) {
                deliver(pattern, event.record);
              }
            }
          }
          return;
        }
        case 'Subscribed': {
          const subscription = byToken.get(event.token);
          if (subscription === undefined) {
            return;
          }
          byToken.delete(event.token);
          subscription.token = undefined;
          // One that has been live has the messages that replaced these values. A new one gets the values first.
          const retained = subscription.isLive
            ? event.retained.filter(({ id, topic }) => (event.replaced?.get(topic) ?? 0) <= id)
            : event.retained;
          subscription.isLive = true;
          subscription.buffer.subscribed(event.asOf, retained);
          Deferred.doneUnsafe(subscription.ready, Exit.void);
          wake(subscription);
          askAgain(subscription);
          return;
        }
        case 'Lost': {
          for (const subscriptions of byPattern.values()) {
            for (const subscription of subscriptions) {
              subscription.buffer.lost();
              ask(subscription);
              wake(subscription);
            }
          }
        }
      }
    }

    function askAgain(subscription: Subscription): void {
      if (subscription.token === undefined && !subscription.isClosed && subscription.buffer.needsRetained()) {
        ask(subscription);
      }
    }

    /** What the store still has to do, now that some time has passed since it was asked for. */
    function changeOf(request: Request): ReadonlyArray<RelayChange> {
      if (request.type === 'unsubscribe') {
        return byPattern.has(request.pattern) ? [] : [request];
      }
      const { subscription, token } = request;
      return subscription.token === token ? [{ type: 'subscribe', pattern: subscription.pattern, token }] : [];
    }

    const connection: RelayConnection = yield* store.connect(namespace, { name, resumeMs, onEvent });

    const sendRequests = Effect.gen(function* () {
      const batch = yield* Queue.takeBetween(requests, 1, CHANGE_BATCH);
      const changes = batch.flatMap(changeOf);
      if (changes.length === 0) {
        return;
      }
      const exit = yield* Effect.exit(Effect.timeout(connection.change(changes), CHANGE_TIMEOUT));
      if (Exit.isSuccess(exit)) {
        return;
      }
      yield* Effect.logWarning('The relay failed to change its subscriptions', exit.cause);
      for (const request of batch) {
        if (request.type === 'subscribe' && !request.subscription.isLive) {
          // Its caller is still there to hear of it.
          Deferred.doneUnsafe(
            request.subscription.ready,
            Exit.fail(new RelayError({ message: 'The relay failed to subscribe', cause: exit.cause })),
          );
        } else {
          Queue.offerUnsafe(requests, request);
        }
      }
      yield* Effect.sleep(RETRY_DELAY);
    });
    yield* Effect.forkScoped(Effect.forever(sendRequests));

    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        for (const subscription of [...byPattern.values()].flatMap((subscriptions) => [...subscriptions])) {
          close(subscription);
        }
      }),
    );

    function add(subscription: Subscription): void {
      const others = byPattern.get(subscription.pattern);
      if (others !== undefined) {
        others.add(subscription);
      } else {
        byPattern.set(subscription.pattern, new Set([subscription]));
        const shape = shapeOf(subscription.pattern);
        if (shape !== undefined) {
          shapes.set(shape, (shapes.get(shape) ?? 0) + 1);
        }
      }
      ask(subscription);
    }

    function close(subscription: Subscription): void {
      const { pattern, token } = subscription;
      if (subscription.isClosed) {
        return;
      }
      subscription.isClosed = true;
      if (token !== undefined) {
        byToken.delete(token);
        subscription.token = undefined;
      }
      Deferred.doneUnsafe(subscription.ready, Exit.fail(new RelayError({ message: 'The relay is closed' })));
      const others = byPattern.get(pattern);
      others?.delete(subscription);
      if (others?.size === 0) {
        byPattern.delete(pattern);
        const shape = shapeOf(pattern);
        if (shape !== undefined) {
          const left = (shapes.get(shape) ?? 1) - 1;
          if (left === 0) {
            shapes.delete(shape);
          } else {
            shapes.set(shape, left);
          }
        }
        Queue.offerUnsafe(requests, { type: 'unsubscribe', pattern });
      }
      wake(subscription);
    }

    function takeFrom(subscription: Subscription): Take {
      const take: Take = Effect.suspend(() => {
        const taken = subscription.buffer.take();
        askAgain(subscription);
        if (isReadonlyArrayNonEmpty(taken)) {
          return Effect.succeed(taken);
        }
        if (subscription.isClosed) {
          return Cause.done();
        }
        return Effect.callback((resume) => {
          const wakeUp = () => {
            resume(take);
          };
          subscription.waiting.add(wakeUp);
          return Effect.sync(() => {
            subscription.waiting.delete(wakeUp);
          });
        });
      });
      return take;
    }

    return {
      subscribe: (pattern: string, bufferSize: number): Effect.Effect<Take, RelayError, Scope.Scope> =>
        Effect.acquireRelease(
          Effect.sync((): Subscription => {
            const created: Subscription = {
              pattern,
              buffer: makeRelayBuffer(bufferSize),
              ready: Deferred.makeUnsafe(),
              waiting: new Set(),
              token: undefined,
              isLive: false,
              isClosed: false,
            };
            add(created);
            return created;
          }),
          (created) =>
            Effect.sync(() => {
              close(created);
            }),
        ).pipe(
          Effect.tap(({ ready }) => Deferred.await(ready)),
          Effect.map(takeFrom),
        ),
    };
  });
}
