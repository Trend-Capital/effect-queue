/** The sandbox of the processes of a chaos run. */
import { NodeRuntime, NodeWorkerRunner } from '@effect/platform-node';
import { Layer } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import * as Sandbox from '../../src/sandbox/job.sandbox.ts';
import { chaosQueues, handleTask, makeJournal } from './chaos.fixture.ts';
import type { ChaosConfig } from './chaos.fixture.ts';

const config = JSON.parse(process.env['CHAOS'] ?? '') as ChaosConfig;
const queues = chaosQueues(config.run);

// The type of the handler asks for a store. Only a job with children uses it, and none of those comes here.
NodeRuntime.runMain(
  Layer.launch(
    Sandbox.serve(queues.box, handleTask(makeJournal(config), queues)).pipe(
      Layer.provide([NodeWorkerRunner.layer, MemoryBackend.layer]),
    ),
  ),
);
