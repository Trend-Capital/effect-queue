import { Effect, Stream } from 'effect';
import type { Schema, Scope } from 'effect';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { QueueBackendError, QueueBackendShape } from '../../src/backend/queue-backend.service.ts';
import type { QueueEvent } from '../../src/job/job.type.ts';
import type { JobQueue } from '../../src/queue/job-queue.definition.ts';

/**
 * The backend in context with some methods replaced, to observe or break what a worker does to it. Give it to one
 * worker with `Effect.provideService(QueueBackend, wrapped)`; the test body and other workers keep the real one.
 */
export function wrapBackend(
  overrides: (backend: QueueBackendShape) => Partial<QueueBackendShape>,
): Effect.Effect<QueueBackendShape, never, QueueBackend> {
  return Effect.map(Effect.service(QueueBackend), (backend) => ({ ...backend, ...overrides(backend) }));
}

/**
 * Collects the queue's events from now on into the returned array, until the scope closes. Returns once it has
 * subscribed, so events emitted after it are not missed.
 */
export function collectEvents<P extends Schema.Constraint, R extends Schema.Constraint, E extends Schema.Constraint>(
  queue: JobQueue<P, R, E>,
): Effect.Effect<ReadonlyArray<QueueEvent>, QueueBackendError, QueueBackend | Scope.Scope> {
  return Effect.gen(function* () {
    const events: Array<QueueEvent> = [];
    const stream = yield* queue.subscribe();
    yield* stream.pipe(
      Stream.runForEach((event) => Effect.sync(() => events.push(event))),
      Effect.forkScoped,
    );
    return events;
  });
}

/** Wall-clock milliseconds `effect` took, with its result. */
export function timed<A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<readonly [number, A], E, R> {
  return Effect.suspend(() => {
    const started = Date.now();
    return Effect.map(effect, (value) => [Date.now() - started, value] as const);
  });
}
