import { Clock, Deferred, Effect, Exit } from 'effect';
import { flattenFlow } from '../backend.util.ts';
import type { NewFlow, QueueBackendError, QueueBackendShape } from '../queue-backend.service.ts';
import type { RedisInternals } from './internal.redis.ts';

/** How often a process says that a queue is there that it uses, in case another one has obliterated it in the meantime. */
const REGISTERED_FOR_MS = 60_000;

/**
 * Adds queues to the list of those in the store, on a cluster. Everywhere else the scripts do that when they store the first
 * thing of a queue, but the list is in a slot of its own.
 */
export function registerQueues(backend: QueueBackendShape, internals: RedisInternals): QueueBackendShape {
  if (!internals.isCluster) {
    return backend;
  }
  const { redis, rootPrefix } = internals;
  const listKey = `${rootPrefix}:queues`;
  /** The queues that this process has added, when, and whether that is done. */
  const registered = new Map<string, { readonly at: number; readonly done: Deferred.Deferred<void> }>();

  /** Not worth failing for: it is tried again with whatever comes next. Calls that come together share one command. */
  const register = (queues: Iterable<string>): Effect.Effect<void> =>
    Effect.gen(function* () {
      const at = yield* Clock.currentTimeMillis;
      const names = [...new Set(queues)];
      const added = names.filter((queue) => at - (registered.get(queue)?.at ?? -Infinity) >= REGISTERED_FOR_MS);
      if (added.length > 0) {
        const entry = { at, done: Deferred.makeUnsafe<void>() };
        added.forEach((queue) => registered.set(queue, entry));
        // In a fiber of its own, so that whoever came first goes on first too, and may be interrupted.
        yield* redis.send('SADD', listKey, ...added).pipe(
          Effect.onExit((exit) => {
            if (!Exit.isSuccess(exit)) {
              added.filter((queue) => registered.get(queue) === entry).forEach((queue) => registered.delete(queue));
            }
            return Deferred.succeed(entry.done, undefined);
          }),
          Effect.ignore,
          Effect.forkDetach,
        );
      }
      for (const queue of names) {
        const entry = registered.get(queue);
        if (entry !== undefined && !Deferred.isDoneUnsafe(entry.done)) {
          yield* Deferred.await(entry.done);
        }
      }
    });

  const registering =
    <Args extends ReadonlyArray<unknown>, A, E, R>(
      operation: (queue: string, ...args: Args) => Effect.Effect<A, E, R>,
    ) =>
    (queue: string, ...args: Args): Effect.Effect<A, E, R> =>
      Effect.andThen(register([queue]), operation(queue, ...args));

  return {
    ...backend,
    add: registering(backend.add),
    addAwaited: registering(backend.addAwaited),
    addFlow: (flow) => Effect.andThen(register(queuesOf([flow])), backend.addFlow(flow)),
    addFlows: (flows, options) => Effect.andThen(register(queuesOf(flows)), backend.addFlows(flows, options)),
    suspend: (queue, options) =>
      Effect.andThen(register([queue, ...queuesOf(options.children)]), backend.suspend(queue, options)),
    putState: registering(backend.putState),
    putSchedules: registering(backend.putSchedules),
    setLimits: registering(backend.setLimits),
    setLaneLimits: registering(backend.setLaneLimits),
    pauseLane: registering(backend.pauseLane),
    rateLimitLane: registering(backend.rateLimitLane),
    keepMinuteCounts: registering(backend.keepMinuteCounts),
    pause: registering(backend.pause),
    resume: registering(backend.resume),
    publishEvent: registering(backend.publishEvent),
    reportWorker: registering(backend.reportWorker),
    obliterate: (queue) =>
      backend.obliterate(queue).pipe(
        Effect.andThen(
          Effect.suspend(() => {
            registered.delete(queue);
            return internals.run(Effect.asVoid(redis.send('SREM', listKey, queue)), 'obliterate the queue');
          }),
        ),
      ) satisfies Effect.Effect<void, QueueBackendError>,
  };
}

function queuesOf(flows: ReadonlyArray<NewFlow>): ReadonlyArray<string> {
  return flows.flatMap(flattenFlow).map(({ queue }) => queue);
}
