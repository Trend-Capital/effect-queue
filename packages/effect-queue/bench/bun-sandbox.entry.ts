import { BunRuntime, BunWorkerRunner } from '@effect/platform-bun';
import { Layer } from 'effect';
import * as Sandbox from '../src/sandbox/job.sandbox.ts';
import { handleStress, STRESS_QUEUE } from './stress.fixture.ts';

BunRuntime.runMain(Sandbox.serve(STRESS_QUEUE, handleStress).pipe(Layer.provide(BunWorkerRunner.layer), Layer.launch));
