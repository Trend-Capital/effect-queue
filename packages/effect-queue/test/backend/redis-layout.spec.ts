import { describe, expect, it } from '@effect/vitest';
import { Effect, Layer, Schema } from 'effect';
import type { Scope } from 'effect';
import { Redis } from 'effect/persistence';
import { QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import * as RedisBackend from '../../src/backend/redis.backend.ts';
import type { RedisBackendOptions } from '../../src/backend/redis.backend.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import { slotOf } from '../../src/redis/hash-slot.util.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { newJob } from '../support/backend-test.util.ts';
import { runTest } from '../support/effect-test.util.ts';
import { eventually, FAST } from '../support/job-test.util.ts';
import { probedRedis, REDIS_CLIENTS } from '../support/redis.util.ts';

type Names = { readonly root: string; readonly orders: string; readonly mails: string };

/** Runs on keys that begin with something new, so that what is in the store is of this test alone. */
function test(
  title: string,
  options: (names: Names) => RedisBackendOptions,
  body: (names: Names) => Effect.Effect<void, unknown, QueueBackend | Redis.Redis | Scope.Scope>,
) {
  for (const [client, makeClient] of Object.entries(REDIS_CLIENTS)) {
    it.live(`${title} (${client})`, () => {
      const root = `t${crypto.randomUUID().slice(0, 13)}`;
      const names = { root, orders: `${root}-orders`, mails: `${root}-mails` };
      const layer = RedisBackend.layer(options(names)).pipe(Layer.provideMerge(makeClient()));
      return runTest(layer, body(names));
    });
  }
}

const keysOf = (root: string) =>
  Effect.flatMap(Redis.Redis, (redis) => redis.send<ReadonlyArray<string>>('KEYS', `*${root}*`)).pipe(
    Effect.map((keys) => keys.toSorted()),
  );

/** A parent on one queue with a child on the other, run by workers, with a child that is added later from another handler. */
const runFlow = ({ mails, orders }: Names) =>
  Effect.gen(function* () {
    const order = JobQueue.define({ name: orders, payload: Schema.Number, result: Schema.Number });
    const mail = JobQueue.define({ name: mails, payload: Schema.Number, result: Schema.Number });
    yield* JobWorker.run(mail, ({ payload }) => Effect.succeed(payload * 2), FAST).pipe(Effect.forkScoped);
    yield* JobWorker.run(order, ({ payload }) => Effect.succeed(payload), FAST).pipe(Effect.forkScoped);
    const backend = yield* QueueBackend;
    yield* backend.addFlow({
      queue: orders,
      job: newJob('parent', { data: '1' }),
      children: [{ queue: mails, job: newJob('child', { data: '1' }), onFailure: 'fail' as const, children: [] }],
    });
    yield* eventually(order.getCounts(), ({ completed }) => completed === 1);
    expect((yield* mail.getCounts()).completed).toBe(1);
  });

describe('the keys of the Redis backend', () => {
  test(
    'puts queues with one tag in one slot, and runs a flow over them',
    ({ root }) => ({ prefix: root, isCluster: true, hashTag: () => 'shop' }),
    (names) =>
      Effect.gen(function* () {
        yield* runFlow(names);
        const keys = yield* keysOf(names.root);
        const ofQueues = keys.filter((key) => key !== `${names.root}:queues`);
        expect(ofQueues.length).toBeGreaterThan(4);
        expect(new Set(ofQueues.map(slotOf))).toEqual(new Set([slotOf('shop')]));
        expect(ofQueues.every((key) => key.startsWith(`${names.root}:{shop}{${names.root}-`))).toBe(true);
      }),
  );

  test(
    'puts every key in one slot with a hash tag in the prefix',
    ({ root }) => ({ prefix: `{${root}}`, isCluster: true }),
    (names) =>
      Effect.gen(function* () {
        yield* runFlow(names);
        const keys = yield* keysOf(names.root);
        expect(keys).toContain(`{${names.root}}:queues`);
        expect(new Set(keys.map(slotOf))).toEqual(new Set([slotOf(names.root)]));
      }),
  );

  test(
    'refuses a flow over two slots of a cluster before it writes anything',
    ({ root }) => ({ prefix: root, isCluster: true }),
    ({ mails, orders, root }) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const child = { queue: mails, job: newJob('child'), onFailure: 'fail' as const, children: [] };
        const refused = yield* Effect.flip(
          backend.addFlow({ queue: orders, job: newJob('parent'), children: [child] }),
        );
        expect(refused).toBeInstanceOf(QueueBackendError);
        expect(refused.message).toContain(`"${orders}" and "${mails}" are in different hash slots`);
        expect(refused.message).toContain('`hashTag`');
        expect((yield* keysOf(root)).filter((key) => key !== `${root}:queues`)).toEqual([]);

        yield* backend.add(orders, [newJob('running')]);
        yield* backend.claim(orders, { token: 't', lockMs: 10_000 });
        const suspend = yield* Effect.flip(
          backend.suspend(orders, { id: 'running', token: 't', key: '', children: [child] }),
        );
        expect(suspend.message).toContain('are in different hash slots');
        expect((yield* backend.getCounts(orders)).active).toBe(1);
        // One queue is one slot.
        yield* backend.addFlow({
          queue: orders,
          job: newJob('parent'),
          children: [{ queue: orders, job: newJob('child'), onFailure: 'fail' as const, children: [] }],
        });
      }),
  );

  test(
    'lists the queues of a cluster, where a script cannot reach the list',
    ({ root }) => ({ prefix: root, isCluster: true }),
    ({ mails, orders }) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.add(orders, [newJob('a')]);
        yield* backend.pause(mails);
        expect(yield* backend.getQueues).toEqual([mails, orders]);
        yield* backend.obliterate(mails);
        expect(yield* backend.getQueues).toEqual([orders]);
        // It is there again as soon as it is used.
        yield* backend.add(mails, [newJob('b')]);
        expect(yield* backend.getQueues).toEqual([mails, orders]);
      }),
  );

  test(
    'does not take a tag that would not be one',
    ({ root }) => ({ prefix: root, hashTag: () => '{x}' }),
    ({ orders }) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const exit = yield* Effect.exit(Effect.suspend(() => backend.add(orders, [newJob('a')])));
        expect(String(exit)).toContain('is empty or has a brace');
      }),
  );

  it.live('adds a queue to the list of a cluster once for many calls, which stay one batch', () => {
    const sent: Array<string> = [];
    const root = `t${crypto.randomUUID().slice(0, 13)}`;
    const counted = Layer.effect(
      Redis.Redis,
      Effect.map(Effect.service(Redis.Redis), (redis) => ({
        ...redis,
        send: <A>(command: string, ...args: ReadonlyArray<string>) => {
          sent.push(command);
          return redis.send<A>(command, ...args);
        },
      })),
    );
    const probe = { scripts: 0, before: Effect.void };
    const layer = RedisBackend.layer({ prefix: root, isCluster: true }).pipe(
      Layer.provide(probedRedis(probe)),
      Layer.provide(counted),
      Layer.provide(REDIS_CLIENTS['BunRedis']!()),
    );
    return runTest(
      layer,
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const ids = Array.from({ length: 50 }, (_, i) => `job-${i}`);
        yield* Effect.forEach(ids, (id) => backend.add('orders', [newJob(id)]), { concurrency: 'unbounded' });
        expect(sent).toEqual(['SADD']);
        expect(probe.scripts).toBe(1);
        expect(yield* backend.getQueues).toEqual(['orders']);
        const waiting = yield* backend.getJobs('orders', JobState.WAITING, { offset: 0, limit: 100 });
        expect(waiting.map(({ id }) => id)).toEqual(ids);
      }),
    );
  });
});
