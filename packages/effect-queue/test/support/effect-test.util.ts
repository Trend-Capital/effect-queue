import { Effect, Layer, Tracer } from 'effect';
import type { Scope } from 'effect';

/**
 * An Effect test body with `layer` built fresh for that test and torn down after it, for `it.live` or `it.effect`.
 * The body's own scope closes first, so whatever it forked stops while the layer's services are still there.
 */
export function runTest<R, E>(
  layer: Layer.Layer<R, unknown>,
  body: Effect.Effect<void, E, R | Scope.Scope>,
): Effect.Effect<void, unknown> {
  return body.pipe(Effect.scoped, Effect.provide(layer)) as Effect.Effect<void, unknown>;
}

export function uniqueQueueName(prefix = 'test'): string {
  return `${prefix}-${crypto.randomUUID()}`;
}

/** What an app that exports its traces has installed. It makes the same spans as Effect does without one. */
export const tracerLayer = Layer.succeed(
  Tracer.Tracer,
  Tracer.make({ span: (options) => Tracer.nativeTracer.span(options) }),
);
