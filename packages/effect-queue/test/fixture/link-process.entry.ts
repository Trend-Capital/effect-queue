// A process that only links two stores, for the tests that kill it or stop it for a while.
import { Context, Effect, Layer, Logger } from 'effect';
import fs from 'node:fs';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { deliverFlows } from '../../src/link/delivery.link.ts';
import { ownStore } from '../support/link-test.util.ts';
import type { StoreKind } from '../support/link-test.util.ts';
import { TIMING } from '../support/link-world.util.ts';

const [parents, parentPrefix = '', children, childPrefix = '', childStore = ''] = process.argv.slice(2);

const storeOf = (kind: string | undefined, prefix: string) =>
  Effect.map(Layer.build(ownStore(kind as StoreKind, { prefix, isShared: true })), Context.get(QueueBackend));

const program = Effect.gen(function* () {
  const stores = new Map([
    ['default', yield* storeOf(parents, parentPrefix)],
    [childStore, yield* storeOf(children, childPrefix)],
  ]);
  yield* deliverFlows(stores, TIMING);
  fs.writeSync(1, '["linked"]\n');
  return yield* Effect.never;
});

// Its log would be mistaken for what it has to say.
await Effect.runPromise(program.pipe(Effect.scoped, Effect.provide(Logger.layer([]))));
