/** The sandbox of the chaos tests, on every platform. */
import { BunRuntime, BunWorkerRunner } from '@effect/platform-bun';
import { NodeRuntime, NodeWorkerRunner } from '@effect/platform-node';
import { Layer } from 'effect';
import * as Sandbox from '../../src/sandbox/job.sandbox.ts';
import { chaosQueue, handleChaos } from './chaos-sandbox.fixture.ts';

const serving = Sandbox.serve(chaosQueue(process.env['CHAOS_QUEUE'] ?? ''), handleChaos);

if (process.env['CHAOS_PLATFORM'] === 'web-worker') {
  BunRuntime.runMain(Layer.launch(serving.pipe(Layer.provide(BunWorkerRunner.layer))));
} else {
  NodeRuntime.runMain(Layer.launch(serving.pipe(Layer.provide(NodeWorkerRunner.layer))));
}
