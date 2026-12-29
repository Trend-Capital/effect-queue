import { BunRuntime, BunWorkerRunner } from '@effect/platform-bun';
import { Layer } from 'effect';
import * as Sandbox from '../../src/sandbox/job.sandbox.ts';
import { handleTask, SANDBOX_QUEUE } from './sandbox.fixture.ts';

BunRuntime.runMain(
  Sandbox.serve(SANDBOX_QUEUE, handleTask, { captureLogs: true }).pipe(
    Layer.provide(BunWorkerRunner.layer),
    Layer.launch,
  ),
);
