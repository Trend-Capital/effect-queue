// A process of its own for the relay's tests, which kill it or stop it for a while. It writes one JSON value per line.
import { Effect, Stream } from 'effect';
import fs from 'node:fs';
import { ALL_RELAY_STORES, makeRelay, Status } from '../support/relay-test.util.ts';

const [store = '', namespace = '', role = '', ttl = '1000'] = process.argv.slice(2);

function say(value: unknown) {
  return Effect.sync(() => {
    fs.writeSync(1, `${JSON.stringify(value)}\n`);
  });
}

const program = Effect.gen(function* () {
  const relay = yield* makeRelay({ namespace, name: role, resumeWindow: '1 second' });
  if (role === 'holder') {
    yield* relay
      .withLease('leader', { ttl: Number(ttl) }, (lease) => Effect.andThen(say(['held', lease.token]), Effect.never))
      .pipe(Effect.catch((error) => say(['error', error._tag])));
    return;
  }
  const stream = yield* relay.subscribe(Status);
  yield* say(['subscribed']);
  yield* Stream.runForEach(stream, (event) =>
    say(event._tag === 'Message' ? [event.isRetained ? 'retained' : 'live', event.payload] : [event._tag]),
  );
});

const layer = ALL_RELAY_STORES[store];
if (layer === undefined) {
  throw new Error(`There is no store ${store}`);
}
await Effect.runPromise(program.pipe(Effect.scoped, Effect.provide(layer)));
