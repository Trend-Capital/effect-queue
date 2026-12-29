import { PgClient } from '@effect/sql-pg';
import { describe, expect, it } from '@effect/vitest';
import { Effect, Layer, Queue, Scope, Stream } from 'effect';
import { SqlClient } from 'effect/sql';
import * as PostgresRelay from '../../src/relay/relay-store.postgres.ts';
import { runTest } from '../support/effect-test.util.ts';
import { eventually } from '../support/job-test.util.ts';
import { POSTGRES_CLIENT } from '../support/postgres.util.ts';
import { slowSubscribers } from '../support/relay-load.util.ts';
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

const jitter = Effect.suspend(() => Effect.sleep(Math.random() * 10));

/** A client on which notifications come late, and so do the answers about retained values, each on its own. */
const outOfStep = Layer.effect(
  SqlClient.SqlClient,
  Effect.map(PgClient.PgClient, (client) => {
    const lateAnswers = (sql: SqlClient.SqlClient) =>
      new Proxy(sql, {
        apply: (target, self, args: ReadonlyArray<unknown>) => {
          const statement = Reflect.apply(target as never, self, args) as Effect.Effect<unknown>;
          const [strings] = args;
          return Array.isArray(strings) && strings.join('').includes('LATERAL')
            ? Effect.tap(statement, jitter)
            : statement;
        },
      });
    const listen = (channel: string) =>
      Effect.gen(function* () {
        const notifications = yield* client.listen(channel);
        const late = yield* Queue.unbounded<unknown>();
        yield* Effect.forkScoped(
          Effect.forever(
            Effect.flatMap(Queue.takeAll(notifications), (batch) =>
              Effect.andThen(
                jitter,
                Effect.sync(() => Queue.offerAllUnsafe(late, batch)),
              ),
            ),
          ),
        );
        return late;
      });
    return new Proxy<SqlClient.SqlClient>(client, {
      get: (target, key) =>
        key === 'listen'
          ? listen
          : key === 'withoutTransforms'
            ? () => lateAnswers(client.withoutTransforms())
            : (Reflect.get(target, key) as unknown),
    });
  }),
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

  it.live(
    'gives the retained value first, also when a newer message came before the answer',
    () =>
      runTest(
        PostgresRelay.layer().pipe(Layer.provide(outOfStep)),
        Effect.gen(function* () {
          const namespace = uniqueNamespace();
          const a = yield* makeRelay({ namespace });
          const b = yield* makeRelay({ namespace });
          const topic = Status.with({ id: 1 });
          yield* a.publish(topic, 'first');
          yield* Effect.forkScoped(Effect.forever(a.publish(topic, 'later')));
          for (let round = 0; round < 40; round++) {
            const [event] = yield* b.stream(topic).pipe(Stream.take(1), Stream.runCollect);
            expect(event).toMatchObject({ _tag: 'Message', isRetained: true });
          }
        }),
      ),
    30_000,
  );

  it.live(
    'keeps its promises when messages and answers overtake each other',
    () =>
      runTest(
        PostgresRelay.layer().pipe(Layer.provide(outOfStep)),
        Effect.gen(function* () {
          const namespace = uniqueNamespace();
          yield* slowSubscribers(yield* makeRelay({ namespace }), yield* makeRelay({ namespace }));
        }),
      ),
    30_000,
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
