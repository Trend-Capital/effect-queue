import { BunRuntime, BunWorkerRunner } from '@effect/platform-bun';
import { Layer } from 'effect';
import { handleTask, SANDBOX_QUEUE } from './sandbox.fixture.ts';
import * as Sandbox from '../../src/sandbox/job.sandbox.ts';

BunRuntime.runMain(Sandbox.serve(SANDBOX_QUEUE, handleTask).pipe(Layer.provide(BunWorkerRunner.layer), Layer.launch));
