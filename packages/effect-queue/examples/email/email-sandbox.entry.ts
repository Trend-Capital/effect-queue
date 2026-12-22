// Entry file for a sandbox thread: serves the email handler over Effect RPC.
import { BunRuntime, BunWorkerRunner } from '@effect/platform-bun';
import { Layer } from 'effect';
import { Sandbox } from '../../src/sandbox.ts';
import { EmailQueue, sendEmail } from './email.queue.ts';

BunRuntime.runMain(Sandbox.serve(EmailQueue, sendEmail).pipe(Layer.provide(BunWorkerRunner.layer), Layer.launch));
