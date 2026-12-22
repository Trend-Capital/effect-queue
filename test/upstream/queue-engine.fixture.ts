import { Layer } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import * as QueueWorkflowEngine from '../../src/workflow/queue-workflow.engine.ts';

/**
 * What Effect's engine tests get in place of `WorkflowEngine.layerMemory`: this engine over a fresh memory backend.
 * The tests run on `TestClock`, where a worker's wait for running jobs at shutdown would never end, so it does not
 * wait.
 */
export const layerMemory = QueueWorkflowEngine.layer({ worker: { blockTimeout: '1 second', shutdownTimeout: 0 } }).pipe(
  Layer.provide(MemoryBackend.layer),
);
