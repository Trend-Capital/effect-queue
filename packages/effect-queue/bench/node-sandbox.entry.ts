import { NodeRuntime, NodeWorkerRunner } from '@effect/platform-node';
import { Layer } from 'effect';
import { handleStress, STRESS_QUEUE } from './stress.fixture.ts';
import * as Sandbox from '../src/sandbox/job.sandbox.ts';

NodeRuntime.runMain(
  Sandbox.serve(STRESS_QUEUE, handleStress).pipe(Layer.provide(NodeWorkerRunner.layer), Layer.launch),
);
