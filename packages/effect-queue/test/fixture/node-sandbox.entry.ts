import { NodeRuntime, NodeWorkerRunner } from '@effect/platform-node';
import { Layer } from 'effect';
import * as Sandbox from '../../src/sandbox/job.sandbox.ts';
import { handleTask, SANDBOX_QUEUE } from './sandbox.fixture.ts';

NodeRuntime.runMain(
  Sandbox.serve(SANDBOX_QUEUE, handleTask, { captureLogs: true }).pipe(
    Layer.provide(NodeWorkerRunner.layer),
    Layer.launch,
  ),
);
