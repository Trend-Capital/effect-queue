import { PgClient } from '@effect/sql-pg';
import { describe, expect, it } from '@effect/vitest';
import { Context, Effect, Exit, Layer, Logger, Queue, Redacted, Schema, Scope } from 'effect';
import { SqlClient } from 'effect/sql';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';
import { makeListen } from '../../src/backend/postgres/listen.postgres.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { awaitState, eventually } from '../support/job-test.util.ts';
import { POSTGRES_URL } from '../support/postgres.util.ts';

function clientWith(maxConnections: number, applicationName = 'eq-listen-test') {
  return PgClient.layer({ url: Redacted.make(POSTGRES_URL), maxConnections, applicationName });
}

function test(
  title: string,
  client: ReturnType<typeof clientWith>,
  body: Effect.Effect<void, unknown, PgClient.PgClient | SqlClient.SqlClient | Scope.Scope>,
) {
  it.live(title, () => runTest(client, body), 30_000);
}

/** The payloads that came to a channel so far. */
function payloads(queue: Queue.Dequeue<unknown, unknown> | undefined) {
  return queue === undefined
    ? Effect.succeed([])
    : Effect.map(Queue.clear(queue), (all) => all.map((each) => (each as { readonly payload: string }).payload));
}

describe('postgres listening connection', () => {
  test(
    'is one for all channels, for as long as any is listened to',
    clientWith(5),
    Effect.gen(function* () {
      const client = yield* PgClient.PgClient;
      const listen = yield* makeListen(client);
      expect(yield* makeListen(client)).toBe(listen);
      const inUse = Effect.map(client.poolStats, (stats) => stats.used);
      const names = Array.from({ length: 8 }, (_, i) => `eq_test_${i}_${crypto.randomUUID()}`);
      const scopes = yield* Effect.forEach(names, () => Scope.make());
      const queues = yield* Effect.forEach(
        names,
        (name, i) => listen(name).pipe(Scope.provide(scopes[i] ?? Scope.makeUnsafe())),
        { concurrency: 'unbounded' },
      );
      expect(yield* inUse).toBe(1);

      yield* Effect.forEach(names, (name, i) => client.notify(name, String(i)), { discard: true });
      yield* eventually(payloads(queues[7]), (found) => found.length > 0);
      expect(yield* payloads(queues[0])).toEqual(['0']);
      expect(yield* payloads(queues[3])).toEqual(['3']);

      yield* Effect.forEach(scopes.slice(1), (scope) => Scope.close(scope, Exit.void));
      yield* client.notify(names[0] ?? '', 'still');
      yield* eventually(payloads(queues[0]), (found) => found.includes('still'));
      yield* Scope.close(scopes[0] ?? Scope.makeUnsafe(), Exit.void);
      expect(yield* inUse).toBe(0);
    }),
  );

  test(
    'goes to another one when it is lost, and tells those who listened',
    clientWith(5, 'eq-listen-lost'),
    Effect.gen(function* () {
      const client = yield* PgClient.PgClient;
      const listen = yield* makeListen(client);
      const channel = `eq_test_${crypto.randomUUID()}`;
      const first = yield* listen(channel);
      // From a client of its own, as it may take any idle one of this pool as well.
      const other = Context.get(yield* Layer.build(clientWith(1)), SqlClient.SqlClient);
      yield* other`SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'eq-listen-lost'`;
      expect(Exit.isFailure(yield* Effect.exit(Queue.take(first ?? (yield* Queue.unbounded()))))).toBe(true);
      const second = yield* listen(channel).pipe(Effect.retry({ times: 3 }));
      yield* other`SELECT pg_notify(${channel}, 'again')`;
      yield* eventually(payloads(second), (found) => found.includes('again'));
    }),
  );

  for (const [connections, how] of [
    [1, 'one connection, which poll'],
    [2, 'two, of which one listens'],
  ] as const) {
    test(
      `leaves room for the jobs of more queues than the pool has connections: ${how}`,
      clientWith(connections),
      Effect.gen(function* () {
        const queues = Array.from({ length: 6 }, () =>
          JobQueue.define({ name: uniqueQueueName('listen'), payload: Schema.Number, result: Schema.Number }),
        );
        yield* Effect.gen(function* () {
          yield* Effect.forEach(
            queues,
            (queue) => Effect.forkScoped(JobWorker.run(queue, (job) => Effect.succeed(job.payload + 1))),
            { discard: true },
          );
          yield* Effect.sleep('500 millis');
          const ids = yield* Effect.forEach(queues, (queue) => queue.dispatch(1));
          yield* Effect.forEach(queues, (queue, i) => awaitState(queue, ids[i]?.id ?? '', JobState.COMPLETED));
          const results = yield* Effect.forEach(queues, (queue) => queue.execute(2), { concurrency: 'unbounded' }).pipe(
            Effect.timeout('10 seconds'),
          );
          expect(results).toEqual(queues.map(() => 3));
        }).pipe(Effect.provide(PostgresBackend.layer()));
      }),
    );
  }

  test(
    'is all that idle workers hold, however many there are on one layer',
    PgClient.layer({ url: Redacted.make(POSTGRES_URL) }),
    Effect.gen(function* () {
      const client = yield* PgClient.PgClient;
      const queues = Array.from({ length: 5 }, () =>
        JobQueue.define({ name: uniqueQueueName('listen'), payload: Schema.Number, result: Schema.Number }),
      );
      yield* Effect.gen(function* () {
        // Several on each queue, and more of them than the ten connections of a pool by default.
        yield* Effect.forEach(
          Array.from({ length: 30 }, (_, i) => queues[i % queues.length] ?? queues[0]),
          (queue) =>
            queue === undefined
              ? Effect.void
              : Effect.forkScoped(JobWorker.run(queue, (job) => Effect.succeed(job.payload + 1))),
          { discard: true },
        );
        yield* Effect.sleep('1 second');
        yield* eventually(client.poolStats, (stats) => stats.used === 1 && stats.pending === 0);
        const results = yield* Effect.forEach(queues, (queue) => queue.execute(1), { concurrency: 'unbounded' }).pipe(
          Effect.timeout('5 seconds'),
        );
        expect(results).toEqual(queues.map(() => 2));
      }).pipe(Effect.provide(PostgresBackend.layer()));
    }),
  );

  test(
    'gives way to polling, with a warning, when notifications do not arrive',
    clientWith(5),
    Effect.gen(function* () {
      const client = yield* PgClient.PgClient;
      const messages: Array<string> = [];
      // What a pooler makes of it that has given the connection to another by the time of the notification.
      const deaf = new Proxy(client, {
        get: (target, property, receiver) =>
          property === 'reserve'
            ? Effect.succeed({ connection: { listen: () => Queue.unbounded() } })
            : (Reflect.get(target, property, receiver) as unknown),
      });
      const queue = JobQueue.define({ name: uniqueQueueName('listen'), payload: Schema.Number, result: Schema.Number });
      yield* Effect.gen(function* () {
        yield* Effect.forkScoped(JobWorker.run(queue, (job) => Effect.succeed(job.payload + 1)));
        yield* eventually(
          Effect.sync(() => messages.some((message) => message.includes('PgBouncer'))),
          (isWarned) => isWarned,
        );
        expect(yield* queue.execute(1).pipe(Effect.timeout('3 seconds'))).toBe(2);
        expect(messages).toHaveLength(1);
      }).pipe(
        Effect.provide(
          PostgresBackend.layer({ pollInterval: '100 millis' }).pipe(
            Layer.provide(Layer.succeed(SqlClient.SqlClient, deaf)),
            Layer.merge(Logger.layer([Logger.make(({ message }) => messages.push(String(message)))])),
          ),
        ),
      );
    }),
  );
});
