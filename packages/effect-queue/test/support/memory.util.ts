import * as MemoryBackend from '../../src/backend/memory.backend.ts';

export const MEMORY_BACKENDS = {
  memory: MemoryBackend.layer,
} as const;
