// Entry file for a sandbox thread: serves the email handler over Effect RPC.
import { BunRuntime, BunWorkerRunner } from '@effect/platform-bun';
import { Layer } from 'effect';
import { EmailQueue, sendEmail } from './email.queue.ts';
import { Sandbox } from '../../src/sandbox.ts';

BunRuntime.runMain(Sandbox.serve(EmailQueue, sendEmail).pipe(Layer.provide(BunWorkerRunner.layer), Layer.launch));
