import type { WakeOperations } from '../contract/wake.type.ts';
import { isReady, nextDueOf, wake } from './internal.memory.ts';
import type { MemoryInternals } from './internal.memory.ts';

export function wakeOperations({ withQueue }: MemoryInternals): WakeOperations {
  return {
    wake: (name) =>
      withQueue(name, (state) => {
        if (isReady(state) || nextDueOf(state) !== undefined) {
          wake(state);
        }
      }),
  };
}
