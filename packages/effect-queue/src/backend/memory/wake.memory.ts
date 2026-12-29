import type { WakeOperations } from '../contract/wake.type.ts';
import { wake } from './internal.memory.ts';
import type { MemoryInternals } from './internal.memory.ts';

export function wakeOperations({ withQueue }: MemoryInternals): WakeOperations {
  return {
    wake: (name) =>
      withQueue(name, (state) => {
        if (state.ready.length + state.delayed.length > 0) {
          wake(state);
        }
      }),
  };
}
