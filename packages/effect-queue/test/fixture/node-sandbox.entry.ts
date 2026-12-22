import { NodeRuntime, NodeWorkerRunner } from '@effect/platform-node';
import { Layer } from 'effect';
import { handleTask, SANDBOX_QUEUE } from './sandbox.fixture.ts';
import * as Sandbox from '../../src/sandbox/job.sandbox.ts';

NodeRuntime.runMain(Sandbox.serve(SANDBOX_QUEUE, handleTask).pipe(Layer.provide(NodeWorkerRunner.layer), Layer.launch));
