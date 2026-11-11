import { Effect } from 'effect';
import type { Scope, Layer } from 'effect';

/** Runs an Effect test body with `layer` built fresh for that test and torn down after it. */
export async function runTest<R, E>(
  layer: Layer.Layer<R, unknown>,
  body: Effect.Effect<void, E, R | Scope.Scope>,
): Promise<void> {
  return await Effect.runPromise(body.pipe(Effect.scoped, Effect.provide(layer)) as Effect.Effect<void, unknown>);
}

export function uniqueQueueName(prefix = 'test'): string {
  return `${prefix}-${crypto.randomUUID()}`;
}
