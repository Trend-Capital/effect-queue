import { BunRedis } from '@effect/platform-bun';
import { describe, expect, it } from '@effect/vitest';
import { Clock, Context, Effect, Exit, Layer, Schedule, Scope } from 'effect';
import { Redis } from 'effect/persistence';
import { SqlClient } from 'effect/sql';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { QueueBackendShape } from '../../src/backend/queue-backend.service.ts';
import * as RedisBackend from '../../src/backend/redis.backend.ts';
import { claimMany, expectClaimedMany, finish, newJob } from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { eventually } from '../support/job-test.util.ts';
import { namedPostgresClient, POSTGRES_CLIENT, POSTGRES_URL } from '../support/postgres.util.ts';
import { hasOneRedis, killRedisConnections, REDIS_CLIENTS, REDIS_URL } from '../support/redis.util.ts';
import { awaitingEnd } from '../support/results-test.util.ts';
import { silentProxy } from '../support/silent-proxy.util.ts';

const NULL_RESULT = { state: 'completed', result: 'null' } as const;
const PREFIX = 'results_test_';
/** What the connections of the waiting process are told apart by. */
const WAITING_APP = 'results-waiting';
/** One that nothing else uses, so that every connection to it is of these tests. */
const REDIS_DB = 9;
const REDIS_DB_URL = `${REDIS_URL.replace(/\/\d*$/, '')}/${REDIS_DB}`;

/** What the tests need of a store besides the backend. */
type Store = {
  readonly url: string;
  /** The backend of the process that waits. */
  readonly connect: (url: string) => Layer.Layer<QueueBackend, unknown>;
  /** The backend of another process. */
  readonly other: Layer.Layer<QueueBackend, unknown>;
  /** Drops the connections of the process that waits. Returns how many. */
  readonly kill: Effect.Effect<number, unknown>;
  readonly countConnections: Effect.Effect<number, unknown>;
  /** What is there for those who wait for a job of the queue, and every mailbox. */
  readonly findTraces: (queue: string) => Effect.Effect<ReadonlyArray<string>, unknown>;
  /** Makes the store forget that anyone waits for a job. */
  readonly forget: (queue: string, id: string) => Effect.Effect<unknown, unknown>;
  /** Deletes a job as if it had never been there. */
  readonly erase: (queue: string, id: string) => Effect.Effect<unknown, unknown>;
};

const onRedis = <A, E>(f: (redis: Redis.Redis['Service']) => Effect.Effect<A, E>) =>
  Effect.flatMap(Effect.service(Redis.Redis), f).pipe(Effect.provide(BunRedis.layer({ url: REDIS_DB_URL })));

const onPostgres = <A, E>(f: (sql: SqlClient.SqlClient) => Effect.Effect<A, E>) =>
  Effect.flatMap(Effect.service(SqlClient.SqlClient), f).pipe(Effect.provide(POSTGRES_CLIENT));

const jobKey = (queue: string, id: string) => `${PREFIX}:{${queue}}:job:${id}`;

const redisStore = (client: (url?: string) => Layer.Layer<Redis.Redis, unknown>): Store => ({
  url: REDIS_DB_URL,
  connect: (url) => RedisBackend.layer({ prefix: PREFIX }).pipe(Layer.provide(client(url))),
  other: RedisBackend.layer({ prefix: PREFIX }).pipe(Layer.provide(client(REDIS_DB_URL))),
  kill: Effect.promise(async () => await killRedisConnections(REDIS_DB)),
  countConnections: onRedis((redis) =>
    Effect.map(
      redis.send<string>('CLIENT', 'LIST'),
      // One is of this call.
      (clients) =>
        String(clients)
          .split('\n')
          .filter((line) => line.includes(` db=${REDIS_DB} `)).length - 1,
    ),
  ),
  findTraces: (queue) =>
    onRedis((redis) =>
      Effect.gen(function* () {
        const keys = yield* redis.send<ReadonlyArray<string>>('KEYS', `${PREFIX}*`);
        const marked = yield* Effect.filter(
          keys.filter((key) => key.includes(`{${queue}}:job:`)),
          (key) => Effect.map(redis.send<number>('HEXISTS', key, 'awaited'), (count) => Number(count) === 1),
        );
        return [...marked, ...keys.filter((key) => key.includes('mailbox') || key.endsWith(`{${queue}}:kept`))];
      }),
    ),
  forget: (queue, id) => onRedis((redis) => redis.send('HDEL', jobKey(queue, id), 'awaited')),
  erase: (queue, id) => onRedis((redis) => redis.send('DEL', jobKey(queue, id))),
});

const STORES: Record<string, Store> = {
  ...Object.fromEntries(Object.entries(REDIS_CLIENTS).map(([name, client]) => [name, redisStore(client)])),
  postgres: {
    url: POSTGRES_URL,
    connect: (url) =>
      PostgresBackend.layer({ prefix: PREFIX }).pipe(Layer.provide(namedPostgresClient(WAITING_APP, url))),
    other: PostgresBackend.layer({ prefix: PREFIX }).pipe(Layer.provide(POSTGRES_CLIENT)),
    kill: onPostgres((sql) =>
      Effect.map(
        sql`SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = ${WAITING_APP}`,
        (rows) => rows.length,
      ),
    ),
    countConnections: onPostgres((sql) =>
      Effect.map(sql`SELECT pid FROM pg_stat_activity WHERE application_name = ${WAITING_APP}`, (rows) => rows.length),
    ),
    findTraces: (queue) =>
      onPostgres((sql) =>
        Effect.map(
          sql<{ readonly trace: string }>`
            SELECT mailbox || ' ' || job_id AS trace FROM ${sql(`${PREFIX}wait`)} WHERE queue = ${queue}
            UNION ALL SELECT id FROM ${sql(`${PREFIX}mailbox`)}
          `,
          (rows) => rows.map((row) => row.trace),
        ),
      ),
    forget: (queue, id) =>
      onPostgres((sql) =>
        Effect.all([
          sql`DELETE FROM ${sql(`${PREFIX}wait`)} WHERE queue = ${queue} AND job_id = ${id}`,
          sql`UPDATE ${sql(`${PREFIX}job`)} SET is_awaited = NULL WHERE queue = ${queue} AND id = ${id}`,
        ]),
      ),
    erase: (queue, id) =>
      onPostgres((sql) => sql`DELETE FROM ${sql(`${PREFIX}job`)} WHERE queue = ${queue} AND id = ${id}`),
  },
};

/** Tries again while a client is still getting over its lost connections. */
const persist = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  Effect.retry(effect, { schedule: Schedule.spaced('100 millis'), times: 50 });

/** A clock that can be put forward. */
function movableClock() {
  let offsetMs = 0;
  return Effect.map(Effect.service(Clock.Clock), (clock) => ({
    layer: Layer.succeed(Clock.Clock, {
      sleep: (duration) => clock.sleep(duration),
      currentTimeNanosUnsafe: () => clock.currentTimeNanosUnsafe(),
      currentTimeNanos: clock.currentTimeNanos,
      monotonicTimeNanosUnsafe: () => clock.monotonicTimeNanosUnsafe(),
      monotonicTimeNanos: clock.monotonicTimeNanos,
      currentTimeMillisUnsafe: () => clock.currentTimeMillisUnsafe() + offsetMs,
      currentTimeMillis: Effect.map(clock.currentTimeMillis, (now) => now + offsetMs),
    }),
    advance: (ms: number) =>
      Effect.sync(() => {
        offsetMs += ms;
      }),
  }));
}

for (const [name, store] of Object.entries(STORES)) {
  // They go through a proxy to one server.
  describe.skipIf(!hasOneRedis && name !== 'postgres')(`waiting for results over ${name}`, () => {
    /** The process that waits has a backend of its own; `inOther` runs something in another process. */
    const inTwoProcesses = (
      layer: Layer.Layer<QueueBackend, unknown>,
      body: (
        queue: string,
        inOther: <A, E, R>(effect: Effect.Effect<A, E, R>) => Effect.Effect<A, E, Exclude<R, QueueBackend>>,
      ) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
    ) =>
      Effect.gen(function* () {
        const other = yield* buildBackend(store.other);
        yield* runTest(
          layer,
          body(uniqueQueueName('results'), (effect) => Effect.provideService(effect, QueueBackend, other)),
        );
      }).pipe(Effect.scoped);

    function test(title: string, body: Parameters<typeof inTwoProcesses>[1]) {
      it.live(title, () => inTwoProcesses(store.connect(store.url), body), 30_000);
    }

    test('answers one process for what ends in another', (queue, inOther) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* inOther(addAll(queue, ['a', 'b']));
        const ends = yield* awaitingEnd(queue, ['a', 'b']);
        const both = yield* inOther(awaitingEnd(queue, ['a']));
        yield* inOther(finish(queue, 'a', { retention: true }));
        yield* inOther(Effect.flatMap(Effect.service(QueueBackend), (other) => other.remove(queue, 'b')));
        expect(yield* ends).toEqual([NULL_RESULT, { state: 'removed' }]);
        expect(yield* both).toEqual([NULL_RESULT]);
        yield* backend.obliterate(queue);
      }));

    test('misses nothing that ends while every connection is lost', (queue, inOther) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const ids = Array.from({ length: 10 }, (_, i) => `job-${i}`);
        yield* backend.add(
          queue,
          ids.map((id) => newJob(id)),
        );
        const ends = yield* awaitingEnd(queue, ids, '60 seconds');
        expect(yield* store.countConnections).toBeGreaterThanOrEqual(2);
        let killed = 0;
        for (const id of ids) {
          killed += yield* store.kill;
          yield* persist(inOther(finish(queue, id, { retention: true })));
        }
        expect(yield* ends).toEqual(ids.map(() => NULL_RESULT));
        expect(killed).toBeGreaterThanOrEqual(2);
        // It listens again, and does not only poll.
        yield* Effect.sleep('1500 millis');
        yield* persist(backend.add(queue, [newJob('later')]));
        const later = yield* awaitingEnd(queue, ['later']);
        yield* persist(inOther(finish(queue, 'later', { retention: true })));
        expect(yield* later).toEqual([NULL_RESULT]);
      }));

    it.live(
      'misses nothing that ends while the network drops every packet',
      () =>
        Effect.gen(function* () {
          const proxy = yield* silentProxy(store.url);
          yield* inTwoProcesses(store.connect(proxy.url), (queue, inOther) =>
            Effect.gen(function* () {
              yield* inOther(addAll(queue, ['a', 'b']));
              const ends = yield* awaitingEnd(queue, ['a', 'b'], '20 seconds');
              proxy.silence();
              yield* inOther(finish(queue, 'a', { retention: true }));
              yield* inOther(finish(queue, 'b', { retention: true }));
              yield* Effect.sleep('300 millis');
              proxy.restore();
              expect(yield* ends).toEqual([NULL_RESULT, NULL_RESULT]);
            }),
          );
        }).pipe(Effect.scoped),
      30_000,
    );

    it.live(
      'finds out about ends that the store did not announce, and about jobs that vanished',
      () =>
        Effect.gen(function* () {
          const clock = yield* movableClock();
          yield* runTest(
            store.connect(store.url).pipe(Layer.provide(clock.layer)),
            Effect.gen(function* () {
              const backend = yield* QueueBackend;
              const queue = uniqueQueueName('results');
              yield* addAll(queue, ['ended', 'open', 'vanished']);
              const waits = yield* Effect.forEach(['ended', 'open', 'vanished'], (id) =>
                awaitingEnd(queue, [id], '20 seconds'),
              );
              yield* store.forget(queue, 'ended');
              yield* store.forget(queue, 'open');
              yield* finish(queue, 'ended', {});
              yield* store.erase(queue, 'vanished');
              yield* clock.advance(31_000);
              const [ended, open, vanished] = waits;
              expect(yield* ended ?? Effect.void).toEqual([NULL_RESULT]);
              expect(yield* vanished ?? Effect.void).toEqual([{ state: 'not-found' }]);
              // Registered again, so that this one is announced.
              yield* finish(queue, 'open', { retention: true });
              expect(yield* open ?? Effect.void).toEqual([NULL_RESULT]);
              yield* backend.obliterate(queue);
            }),
          );
        }),
      30_000,
    );

    it.live('leaves nothing behind once nobody waits', () =>
      Effect.gen(function* () {
        const queue = uniqueQueueName('results');
        // Of a process that was killed, which are there for some minutes.
        const before = new Set(yield* store.findTraces(queue));
        const findNew = Effect.map(store.findTraces(queue), (traces) => traces.filter((trace) => !before.has(trace)));
        const scope = yield* Scope.make();
        const backend = yield* Effect.provideService(buildBackend(store.connect(store.url)), Scope.Scope, scope);
        yield* Effect.gen(function* () {
          yield* addAll(queue, ['kept', 'deleted', 'stopped']);
          const ends = yield* awaitingEnd(queue, ['kept', 'deleted']);
          const stopped = yield* awaitingEnd(queue, ['stopped'], '100 millis');
          expect(yield* findNew).not.toEqual([]);
          yield* finish(queue, 'kept', {});
          yield* finish(queue, 'deleted', { retention: true });
          yield* ends;
          yield* Effect.flip(stopped);
          yield* finish(queue, 'stopped', {});
        }).pipe(Effect.scoped, Effect.provideService(QueueBackend, backend));
        yield* Scope.close(scope, Exit.void);
        expect(yield* findNew).toEqual([]);
      }),
    );

    test('lets 5,000 wait at once over a few connections', (queue, inOther) =>
      Effect.gen(function* () {
        const ids = Array.from({ length: 5_000 }, (_, i) => `job-${i}`);
        yield* inOther(addAll(queue, ids));
        const idle = yield* store.countConnections;
        const ends = yield* awaitingEnd(queue, ids, '60 seconds');
        // One to listen on, and those that the calls go over.
        expect((yield* store.countConnections) - idle).toBeLessThanOrEqual(10);
        const [finished, removed] = [ids.slice(0, 500), ids.slice(500)];
        yield* inOther(
          Effect.gen(function* () {
            const other = yield* QueueBackend;
            const jobs = expectClaimedMany(yield* claimMany(queue, 't', finished.length, 60_000));
            yield* Effect.forEach(
              jobs,
              (job) => other.complete(queue, { id: job.id, token: 't', result: `"${job.id}"`, retention: true }),
              { concurrency: 'unbounded' },
            );
            // In few transactions: on Postgres those with an answer commit one after the other.
            yield* other.removeMany(queue, removed);
          }),
        );
        expect(yield* ends).toEqual([
          ...finished.map((id) => ({ state: 'completed', result: `"${id}"` })),
          ...removed.map(() => ({ state: 'removed' })),
        ]);
      }));
  });
}

function buildBackend(
  layer: Layer.Layer<QueueBackend, unknown>,
): Effect.Effect<QueueBackendShape, unknown, Scope.Scope> {
  return Effect.map(Layer.build(layer), (context) => Context.get(context, QueueBackend));
}

function addAll(queue: string, ids: ReadonlyArray<string>) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) =>
    backend.add(
      queue,
      ids.map((id) => newJob(id)),
    ),
  );
}

describe.skipIf(!hasOneRedis)('the mailboxes on Redis', () => {
  it.live('deliver an answer although the connection breaks between its deletion and the reply', () =>
    Effect.gen(function* () {
      const queue = uniqueQueueName('results');
      let broken = 0;
      const breaking = Layer.effect(
        Redis.Redis,
        Effect.map(Effect.service(Redis.Redis), (redis) => ({
          ...redis,
          send: <A>(command: string, ...args: ReadonlyArray<string>) =>
            Effect.filterOrFail(
              redis.send<A>(command, ...args),
              () => command !== 'XDEL' || broken++ > 0,
              () => new Redis.RedisError({ cause: new Error('the socket was closed') }),
            ),
        })),
      ).pipe(Layer.provide(REDIS_CLIENTS['BunRedis']!(REDIS_DB_URL)));
      const backend = RedisBackend.layer({ prefix: PREFIX }).pipe(Layer.provide(breaking));
      yield* runTest(
        backend,
        Effect.gen(function* () {
          yield* addAll(queue, ['a']);
          const ends = yield* awaitingEnd(queue, ['a']);
          // The job goes when it ends, so nothing else can tell how it did.
          yield* finish(queue, 'a', { retention: true });
          expect(yield* ends).toEqual([NULL_RESULT]);
          yield* eventually(
            Effect.sync(() => broken),
            (count) => count > 0,
          );
        }),
      );
    }),
  );
});

describe('the mailboxes on Postgres', () => {
  it.live('leave no wait behind that was being answered when its process stopped', () =>
    Effect.gen(function* () {
      const queue = uniqueQueueName('results');
      const waits = (sql: SqlClient.SqlClient) =>
        sql`SELECT job_id FROM ${sql(`${PREFIX}wait`)} WHERE queue = ${queue}`;
      const layer = PostgresBackend.layer({ prefix: PREFIX }).pipe(Layer.provide(POSTGRES_CLIENT));
      const wait = (id: string) =>
        Effect.gen(function* () {
          yield* addAll(queue, [id]);
          // It is not waited for here: the process stops first.
          return yield* Effect.asVoid(awaitingEnd(queue, [id]));
        });
      const scope = yield* Scope.make();
      const stopping = yield* Effect.provideService(buildBackend(layer), Scope.Scope, scope);
      yield* wait('answering').pipe(Effect.provideService(QueueBackend, stopping), Scope.provide(scope));
      yield* onPostgres((sql) =>
        sql.withTransaction(
          Effect.gen(function* () {
            // As a settlement does while it answers.
            expect(yield* sql`${waits(sql)} FOR UPDATE`).toHaveLength(1);
            yield* Scope.close(scope, Exit.void);
          }),
        ),
      );
      expect(yield* onPostgres(waits)).toHaveLength(1);

      yield* wait('next').pipe(Effect.scoped, Effect.provide(layer));
      expect(yield* onPostgres(waits)).toEqual([]);
    }),
  );
});

describe('waiting for results inside a Postgres transaction', () => {
  it.live('is refused, because the job would not be there for anyone before it is committed', () =>
    runTest(
      PostgresBackend.layer({ prefix: PREFIX }).pipe(Layer.provideMerge(POSTGRES_CLIENT)),
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const sql = yield* SqlClient.SqlClient;
        const queue = uniqueQueueName('results');
        const calls = [
          backend.awaitResult(queue, 'a'),
          Effect.scoped(Effect.flatMap(backend.addAwaited(queue, newJob('a')), ({ end }) => end)),
        ];
        for (const call of calls) {
          const error = yield* Effect.flip(sql.withTransaction(Effect.timeout(call, '3 seconds')));
          expect(String(error)).toContain('inside a transaction');
        }
      }),
    ),
  );
});
