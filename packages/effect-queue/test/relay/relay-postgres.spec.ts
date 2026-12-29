import { describe, expect, it } from '@effect/vitest';
import { Effect, Layer, Scope, Stream } from 'effect';
import { SqlClient } from 'effect/sql';
import * as PostgresRelay from '../../src/relay/relay-store.postgres.ts';
import { runTest } from '../support/effect-test.util.ts';
import { eventually } from '../support/job-test.util.ts';
import { POSTGRES_CLIENT } from '../support/postgres.util.ts';
import { collect, makeRelay, Progress, Status, uniqueNamespace } from '../support/relay-test.util.ts';

/** The generic service alone: without the `listen` of `PgClient`. */
const withoutListen = Layer.effect(
  SqlClient.SqlClient,
  Effect.map(
    SqlClient.SqlClient,
    (client) =>
      new Proxy(client, {
        get: (target, key) => (key === 'listen' ? undefined : (Reflect.get(target, key) as unknown)),
      }),
  ),
).pipe(Layer.provide(POSTGRES_CLIENT));

describe('PostgresRelay', () => {
  it.live('delivers to a client that cannot listen, by polling', () =>
    runTest(
      PostgresRelay.layer({ pollInterval: '20 millis' }).pipe(Layer.provide(withoutListen)),
      Effect.gen(function* () {
        const relay = yield* makeRelay({ namespace: uniqueNamespace() });
        yield* relay.publish(Status.with({ id: 1 }), 'up');
        const events = yield* collect(yield* relay.subscribe(Status));
        for (let i = 0; i < 300; i++) {
          yield* relay.publish(Status.with({ id: 1 }), `${i}`);
        }
        yield* eventually(
          Effect.sync(() => events.length),
          (length) => length >= 301,
        );
        expect(events).toEqual(['up', ...Array.from({ length: 300 }, (_, i) => `${i}`)]);
      }),
    ),
  );

  it.live('takes no part in a transaction of the caller', () =>
    runTest(
      Layer.provideMerge(PostgresRelay.layer(), POSTGRES_CLIENT),
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const relay = yield* makeRelay({ namespace: uniqueNamespace() });
        const stream = yield* relay.subscribe(Status);
        const scope = yield* Effect.scope;
        const exit = yield* Effect.flip(
          sql.withTransaction(
            Effect.gen(function* () {
              yield* relay.publish(Status.with({ id: 1 }), 'sent');
              yield* Scope.provide(relay.lease('a'), scope);
              expect(yield* Stream.runHead(stream)).toMatchObject({ value: { payload: 'sent' } });
              return yield* Effect.fail('rolled back');
            }),
          ),
        );
        expect(exit).toBe('rolled back');
        expect(yield* relay.leases).toMatchObject([{ name: 'a' }]);
        expect(yield* relay.getRetained(Status)).toMatchObject([{ payload: 'sent' }]);
      }),
    ),
  );

  it.live('keeps relays apart that have another prefix', () =>
    runTest(
      POSTGRES_CLIENT,
      Effect.gen(function* () {
        const namespace = uniqueNamespace();
        const a = yield* Effect.provide(makeRelay({ namespace }), PostgresRelay.layer());
        const b = yield* Effect.provide(makeRelay({ namespace }), PostgresRelay.layer({ prefix: 'relay test-' }));
        const events = yield* collect(yield* b.subscribe(Progress));
        yield* a.publish(Progress.with({ id: 1 }), 1);
        yield* b.publish(Progress.with({ id: 1 }), 2);
        yield* eventually(
          Effect.sync(() => events.length),
          (length) => length >= 1,
        );
        expect(events).toEqual([2]);
      }),
    ),
  );

  it('refuses a poll interval that makes no sense', () => {
    expect(() => PostgresRelay.layer({ pollInterval: 0 })).toThrow('pollInterval must be');
  });
});
