import { BunRuntime, BunWorkerRunner } from '@effect/platform-bun';
import { Layer } from 'effect';
import { handleStress, STRESS_QUEUE } from './stress.fixture.ts';
import * as Sandbox from '../src/sandbox/job.sandbox.ts';

BunRuntime.runMain(Sandbox.serve(STRESS_QUEUE, handleStress).pipe(Layer.provide(BunWorkerRunner.layer), Layer.launch));
