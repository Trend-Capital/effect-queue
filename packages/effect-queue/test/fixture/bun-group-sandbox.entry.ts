import { BunRuntime, BunWorkerRunner } from '@effect/platform-bun';
import { Layer } from 'effect';
import * as Sandbox from '../../src/sandbox/job.sandbox.ts';
import { handlers, SANDBOX_GROUP } from './group-sandbox.fixture.ts';

BunRuntime.runMain(
  Sandbox.serveGroup(SANDBOX_GROUP, handlers).pipe(Layer.provide(BunWorkerRunner.layer), Layer.launch),
);
