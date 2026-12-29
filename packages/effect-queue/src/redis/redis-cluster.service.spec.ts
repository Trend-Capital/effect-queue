import { describe, expect, it } from '@effect/vitest';
import { Effect, Exit, Fiber, Queue } from 'effect';
import { Redis } from 'effect/persistence';
import { TestClock } from 'effect/testing';
import { fakeRedis } from '../../test/support/fake-redis.util.ts';
import type { FakeReply } from '../../test/support/fake-redis.util.ts';
import { slotOf } from './hash-slot.util.ts';
import * as RedisCluster from './redis-cluster.service.ts';

const HALF = 8_192;
/** `foo` is in slot 12182, so on the second server, and `bar` in 5061, on the first. */
const [ON_FIRST, ON_SECOND] = ['bar', 'foo'];

/** Two servers with half of the slots each, on ports 1 and 2, and one without any on port 3. */
function makeCluster() {
  const state = {
    epoch: 1,
    isOk: true,
    slots: [
      [0, HALF - 1, ['', 1, 'id']],
      [HALF, 16_383, ['', 2, 'id'], ['', 4, 'id']],
    ] as ReadonlyArray<unknown>,
    /** What servers answer to commands that are not about the cluster. */
    answers: {} as Record<number, (command: string, ...args: ReadonlyArray<string>) => FakeReply>,
  };
  const server =
    (port: number) =>
    (command: string, ...args: ReadonlyArray<string>) => {
      if (command === 'CLUSTER') {
        return args[0] === 'INFO'
          ? `cluster_state:${state.isOk ? 'ok' : 'fail'}\r\ncluster_current_epoch:${state.epoch}\r\n`
          : state.slots;
      }
      return state.answers[port]?.(command, ...args) ?? `from ${port}`;
    };
  const servers = { 'a:1': server(1), 'a:2': server(2), 'a:3': server(3) };
  const fake = fakeRedis(servers);
  /** What was sent, apart from questions about the cluster and its servers. */
  const sent = () => fake.log.filter((line) => !/^\d (CLUSTER |PING$)/.test(line));
  return { state, fake, sent, layer: RedisCluster.layer({ nodes: ['a:9', 'a:1'], connect: fake.connect }) };
}

const reply = (text: string) => new Error(text);

function test(
  title: string,
  body: (cluster: ReturnType<typeof makeCluster>, redis: Redis.Redis['Service']) => Effect.Effect<void, unknown>,
) {
  it.effect(title, () => {
    const cluster = makeCluster();
    return Effect.flatMap(Redis.Redis, (redis) => body(cluster, redis)).pipe(Effect.provide(cluster.layer));
  });
}

describe('RedisCluster', () => {
  test('sends a command to the server that has its key, and connects to no other', (cluster, redis) =>
    Effect.gen(function* () {
      expect(yield* redis.send('GET', ON_FIRST)).toBe('from 1');
      expect(yield* redis.send('GET', ON_SECOND)).toBe('from 2');
      expect(yield* redis.send('XREAD', 'BLOCK', '1', 'STREAMS', ON_SECOND, '0-0')).toBe('from 2');
      expect(yield* redis.send('XGROUP', 'CREATE', ON_SECOND, 'group', '$')).toBe('from 2');
      expect(yield* redis.send('TIME')).toBe('from 1');
      // The seed that is not there, and the two primaries.
      expect(cluster.fake.opened()).toBe(3);
    }));

  test('sends a script to the server that has its first declared key', (cluster, redis) =>
    Effect.gen(function* () {
      const script = Redis.script((key: string, value: string) => [key, value], { lua: 'return 1', numberOfKeys: 1 });
      const keyless = Redis.script((value: string) => [value], { lua: 'return 2', numberOfKeys: 0 });
      yield* redis.eval(script)(ON_SECOND, 'x');
      yield* redis.eval(keyless)(ON_SECOND);
      expect(cluster.sent()).toEqual([`2 EVAL return 1 ${ON_SECOND} x`, `1 EVAL return 2 ${ON_SECOND}`]);
    }));

  test('follows MOVED at once, and remembers it', (cluster, redis) =>
    Effect.gen(function* () {
      cluster.state.answers[1] = () => reply(`MOVED ${slotOf(ON_FIRST)} a:3`);
      cluster.state.slots = [
        [0, HALF - 1, ['', 3, 'id']],
        [HALF, 16_383, ['', 2, 'id']],
      ];
      expect(yield* redis.send('GET', ON_FIRST)).toBe('from 3');
      expect(yield* redis.send('GET', ON_FIRST)).toBe('from 3');
      expect(cluster.sent()).toEqual([`1 GET ${ON_FIRST}`, `3 GET ${ON_FIRST}`, `3 GET ${ON_FIRST}`]);
    }));

  test('asks the other server for one key of a slot that is being moved', (cluster, redis) =>
    Effect.gen(function* () {
      cluster.state.answers[1] = () => reply(`ASK ${slotOf(ON_FIRST)} a:3`);
      expect(yield* redis.send('GET', ON_FIRST)).toBe('from 3');
      expect(cluster.sent()).toEqual([`1 GET ${ON_FIRST}`, '3 ASKING', `3 GET ${ON_FIRST}`]);
    }));

  for (const refusal of [`ASK ${slotOf(ON_FIRST)} a:3`, 'TRYAGAIN Multiple keys request during rehashing of slot']) {
    test(`does not run a script on a part of its slot: ${refusal.split(' ')[0]}`, (cluster, redis) =>
      Effect.gen(function* () {
        const script = Redis.script((key: string) => [key], { lua: 'return 1', numberOfKeys: 1 });
        cluster.state.answers[1] = () => reply(refusal);
        const running = yield* Effect.forkChild(redis.eval(script)(ON_FIRST));
        yield* TestClock.adjust('3 seconds');
        expect(running.pollUnsafe()).toBeUndefined();
        expect(cluster.sent().every((line) => line.startsWith('1 EVAL'))).toBe(true);
        delete cluster.state.answers[1];
        yield* TestClock.adjust('1 second');
        expect(yield* Fiber.join(running)).toBe('from 1');

        cluster.state.answers[1] = () => reply(refusal);
        const hopeless = yield* Effect.forkChild(Effect.exit(redis.eval(script)(ON_FIRST)));
        yield* TestClock.adjust('11 seconds');
        expect(Exit.isFailure(yield* Fiber.join(hopeless))).toBe(true);
      }));
  }

  test('sends nothing again that may have been carried out', (cluster, redis) =>
    Effect.gen(function* () {
      cluster.state.answers[1] = (command) => (command === 'PING' ? 'PONG' : reply('Connection closed'));
      yield* Effect.flip(redis.send('INCR', ON_FIRST));
      yield* TestClock.adjust('2 seconds');
      expect(cluster.sent().filter((line) => line.includes('INCR'))).toHaveLength(1);
    }));

  test('goes over to a new primary, and fails what the old one never answered', (cluster, redis) =>
    Effect.gen(function* () {
      cluster.state.answers[2] = () => 'never';
      const stuck = yield* Effect.forkChild(Effect.exit(redis.send('GET', ON_SECOND)));
      const connection = yield* redis.reserve;
      const blocked = yield* Effect.forkChild(Effect.exit(connection.send('BLPOP', ON_SECOND, '0')));
      yield* TestClock.adjust('10 millis');
      const messages = yield* redis.subscribe(ON_SECOND);
      Queue.offerUnsafe(cluster.fake.subscribers.get('a:2')!, { channel: 'c', message: 'm' });
      expect(yield* Queue.take(messages)).toEqual({ channel: 'c', message: 'm' });

      cluster.state.slots = [
        [0, HALF - 1, ['', 1, 'id']],
        [HALF, 16_383, ['', 3, 'id']],
      ];
      cluster.state.epoch++;
      yield* TestClock.adjust('3 seconds');
      expect(Exit.isFailure(yield* Fiber.join(stuck))).toBe(true);
      expect(Exit.isFailure(yield* Fiber.join(blocked))).toBe(true);
      expect(String(yield* Effect.flip(Queue.take(messages)))).toContain('RedisError');
      expect(yield* redis.send('GET', ON_SECOND)).toBe('from 3');
      expect(yield* connection.send('GET', ON_SECOND)).toBe('from 3');
    }).pipe(Effect.scoped));

  test('reads the slots again only once the cluster has changed', (cluster) =>
    Effect.gen(function* () {
      const reads = () => cluster.fake.log.filter((line) => line.endsWith('CLUSTER SLOTS')).length;
      yield* TestClock.adjust('10 seconds');
      expect(cluster.fake.log.length).toBeGreaterThan(5);
      expect(reads()).toBe(1);
      cluster.state.epoch++;
      yield* TestClock.adjust('5 seconds');
      expect(reads()).toBe(2);
    }));

  test('goes through the keys of every primary', (cluster, redis) =>
    Effect.gen(function* () {
      cluster.state.answers[1] = (command, cursor) =>
        command === 'KEYS' ? ['a'] : cursor === '0' ? ['7', ['a']] : ['0', ['b']];
      cluster.state.answers[2] = (command) => (command === 'KEYS' ? ['c'] : ['0', ['c']]);
      expect(yield* redis.send('KEYS', '*')).toEqual(['a', 'c']);
      const found: Array<string> = [];
      let cursor = '0';
      do {
        const [next, keys] = yield* redis.send<readonly [string, ReadonlyArray<string>]>('SCAN', cursor, 'MATCH', '*');
        found.push(...keys);
        cursor = next;
      } while (cursor !== '0');
      expect(found).toEqual(['a', 'b', 'c']);
    }));

  it.effect('does not start with a server that is cut off from its cluster', () =>
    Effect.gen(function* () {
      const cluster = makeCluster();
      cluster.state.isOk = false;
      const error = yield* Effect.flip(Effect.provide(Redis.Redis, cluster.layer));
      expect(String(error.cause)).toContain('No server of the Redis cluster answered');
    }),
  );
});
