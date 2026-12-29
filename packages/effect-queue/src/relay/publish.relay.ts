import { Effect, Exit, Option, Scope } from 'effect';
import type { Fiber } from 'effect';
import { RelayError } from './relay-store.service.ts';
import type { NewRelayMessage, RelayStoreShape } from './relay-store.service.ts';

/** What one step of the store publishes at most, so that it never holds up its other clients for long. */
const BATCH_MESSAGES = 500;
const BATCH_BYTES = 1_000_000;
/** The next batch waits for this one, so a store that does not answer must not hold them up for ever. */
const PUBLISH_TIMEOUT = '10 seconds';

type Pending = {
  readonly message: NewRelayMessage;
  readonly resume: (result: Effect.Effect<number, RelayError>) => void;
};

/**
 * Publishes the messages of all fibers in the order in which they came, together with what came while the last batch was on
 * its way. One batch at a time: it keeps the order whatever connections the client has, and under load it makes one step of
 * the store out of hundreds.
 */
export function makePublisher(store: RelayStoreShape, namespace: string, maxBacklog: number) {
  return Effect.gen(function* () {
    const scope = yield* Effect.scope;
    let queue: Array<Pending> = [];
    let isSending = false;
    let isClosed = false;

    function nextBatch(): ReadonlyArray<Pending> {
      let bytes = 0;
      let size = 0;
      for (const { message } of queue) {
        bytes += message.bytes;
        if (size > 0 && (size === BATCH_MESSAGES || bytes > BATCH_BYTES)) {
          break;
        }
        size++;
      }
      const batch = queue.slice(0, size);
      queue = queue.slice(size);
      return batch;
    }

    const send = Effect.gen(function* () {
      for (let batch = nextBatch(); batch.length > 0; batch = nextBatch()) {
        const messages = batch.map(({ message }) => message);
        // Whatever goes wrong, even a defect: a publisher without an answer would wait for ever.
        yield* store.publish(namespace, messages, maxBacklog).pipe(
          Effect.timeoutOrElse({
            duration: PUBLISH_TIMEOUT,
            orElse: () => Effect.fail(new RelayError({ message: 'The store did not answer in time to a publish' })),
          }),
          Effect.onExit((exit) =>
            Effect.sync(() => {
              batch.forEach(({ resume }, i) => {
                resume(Exit.isSuccess(exit) ? Effect.succeed(exit.value[i] ?? 0) : failed(exit));
              });
            }),
          ),
          Effect.ignoreCause,
        );
      }
      isSending = false;
    });

    yield* Scope.addFinalizer(
      scope,
      Effect.sync(() => {
        isClosed = true;
        for (const { resume } of queue) {
          resume(Effect.fail(closedError()));
        }
        queue = [];
      }),
    );
    const context = yield* Effect.context<never>();

    function start(fiber: Fiber.Fiber<unknown, unknown>): void {
      isSending = true;
      // The fibers that are ready go first, so that what they publish at the same time goes out together.
      fiber.currentDispatcher.scheduleTask(() => {
        // In the relay's own context: a publisher may be inside a transaction, which the messages of others are no part of.
        Effect.runForkWith(context)(Effect.forkIn(send, scope));
      }, 0);
    }

    return (message: NewRelayMessage): Effect.Effect<number, RelayError> =>
      Effect.withFiber((fiber) =>
        Effect.callback<number, RelayError>((resume) => {
          if (isClosed) {
            resume(Effect.fail(closedError()));
            return undefined;
          }
          const pending = { message, resume };
          queue.push(pending);
          if (!isSending) {
            start(fiber);
          }
          return Effect.sync(() => {
            queue = queue.filter((other) => other !== pending);
          });
        }),
      );
  });
}

function closedError(): RelayError {
  return new RelayError({ message: 'The relay is closed' });
}

function failed(exit: Exit.Failure<unknown, RelayError>): Effect.Effect<never, RelayError> {
  return Effect.fail(
    Option.getOrElse(
      Exit.findErrorOption(exit),
      () => new RelayError({ message: 'The relay stopped while it published a message', cause: exit.cause }),
    ),
  );
}
