import { Effect } from 'effect';
import type { WakeOperations } from '../contract/wake.type.ts';

/** Every waiter hears of new work here, by its own `LISTEN` or by polling, so there is nothing to pass on. */
export function wakeOperations(): WakeOperations {
  return { wake: () => Effect.void };
}
