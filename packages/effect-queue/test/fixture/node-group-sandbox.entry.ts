import { NodeRuntime, NodeWorkerRunner } from '@effect/platform-node';
import { Layer } from 'effect';
import * as Sandbox from '../../src/sandbox/job.sandbox.ts';
import { handlers, SANDBOX_GROUP } from './group-sandbox.fixture.ts';

NodeRuntime.runMain(
  Sandbox.serveGroup(SANDBOX_GROUP, handlers).pipe(Layer.provide(NodeWorkerRunner.layer), Layer.launch),
);
