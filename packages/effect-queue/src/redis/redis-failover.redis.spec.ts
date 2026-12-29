import { describe, expect, it } from '@effect/vitest';
import { Effect, Exit, Fiber, Layer } from 'effect';
import { Redis } from 'effect/persistence';
import { TestClock } from 'effect/testing';
import { fakeRedis } from '../../test/support/fake-redis.util.ts';
import { makeNodes } from './node.redis.ts';
import * as RedisEndpoint from './redis-endpoint.service.ts';
import * as RedisSentinel from './redis-sentinel.service.ts';

function makeSentinels() {
  const state = { primary: 1, isFirstSentinelUp: true };
  const sentinel = (_command: string, _question?: string, name?: string) =>
    name === 'main' ? ['a', String(state.primary)] : null;
  const fake = fakeRedis({
    's:1': (command, ...args) => (state.isFirstSentinelUp ? sentinel(command, ...args) : 'never'),
    's:2': sentinel,
    'a:1': (command) =>
      command === 'BLPOP'
        ? 'never'
        : state.primary === 1
          ? 'from 1'
          : new Error('READONLY You are talking to a replica'),
    'a:2': () => 'from 2',
  });
  const layer = (name: string) =>
    RedisSentinel.layer({ sentinels: ['s:0', 's:1', 's:2'], name, connect: fake.connect });
  return { state, fake, layer };
}

describe('RedisSentinel', () => {
  it.effect('talks to the primary that a sentinel names, and to another one after a failover', () => {
    const { layer, state } = makeSentinels();
    return Effect.gen(function* () {
      const redis = yield* Redis.Redis;
      expect(yield* redis.send('GET', 'x')).toBe('from 1');
      const blocked = yield* Effect.forkChild(Effect.exit(redis.send('BLPOP', 'x', '0')));
      yield* TestClock.adjust('100 millis');
      state.isFirstSentinelUp = false;
      state.primary = 2;
      const write = yield* Effect.forkChild(redis.send('SET', 'x', '1'));
      yield* TestClock.adjust('5 seconds');
      expect(yield* Fiber.join(write)).toBe('from 2');
      expect(Exit.isFailure(yield* Fiber.join(blocked))).toBe(true);
    }).pipe(Effect.provide(layer('main')));
  });

  it.effect('replaces a connection to a sentinel that has gone silent', () => {
    const state = { primary: 1, opened: 0, isSilent: false };
    const fake = fakeRedis({
      's:1': () => (state.isSilent && state.opened === 1 ? 'never' : ['a', String(state.primary)]),
      'a:1': () => (state.primary === 1 ? 'from 1' : new Error('READONLY You are talking to a replica')),
      'a:2': () => 'from 2',
    });
    const layer = RedisSentinel.layer({
      sentinels: ['s:1'],
      name: 'main',
      connect: fake.connect,
      connectSentinel: (address) =>
        Layer.unwrap(
          Effect.sync(() => {
            state.opened++;
            return fake.connect(address);
          }),
        ),
    });
    return Effect.gen(function* () {
      const redis = yield* Redis.Redis;
      state.isSilent = true;
      yield* TestClock.adjust('10 seconds');
      state.primary = 2;
      const write = yield* Effect.forkChild(redis.send('SET', 'x', '1'));
      yield* TestClock.adjust('5 seconds');
      expect(yield* Fiber.join(write)).toBe('from 2');
    }).pipe(Effect.provide(layer));
  });

  it.effect('fails to start if no sentinel knows the primary', () =>
    Effect.gen(function* () {
      const error = yield* Effect.flip(Effect.provide(Redis.Redis, makeSentinels().layer('other')));
      const { cause } = error.cause as Error;
      expect(String((cause as Redis.RedisError).cause)).toContain('knows no primary named "other"');
    }),
  );
});

describe('RedisEndpoint', () => {
  /** An endpoint whose first connection comes to behave as `first` says, once `state.isBroken`. */
  function makeEndpoint(first: Error) {
    const state = { connections: 0, isBroken: false };
    const fake = fakeRedis({ 'a:1': () => (state.isBroken && state.connections === 1 ? first : 'OK') });
    const count = Effect.sync(() => {
      state.connections++;
    });
    const connect = Layer.unwrap(Effect.as(count, fake.connect({ host: 'a', port: 1 })));
    return { state, layer: RedisEndpoint.layer({ connect }) };
  }

  it.effect('connects anew and sends a write again that a former primary has refused', () => {
    const { layer, state } = makeEndpoint(new Error('READONLY You are talking to a replica'));
    return Effect.gen(function* () {
      const redis = yield* Redis.Redis;
      expect(yield* redis.send('SET', 'x', '1')).toBe('OK');
      state.isBroken = true;
      const write = yield* Effect.forkChild(redis.send('SET', 'x', '2'));
      yield* TestClock.adjust('1 second');
      expect(yield* Fiber.join(write)).toBe('OK');
      expect(state.connections).toBe(2);
    }).pipe(Effect.provide(layer));
  });

  it.effect('connects anew when its client has given up, without sending the command again', () => {
    const { layer, state } = makeEndpoint(new Error('Connection has failed'));
    return Effect.gen(function* () {
      const redis = yield* Redis.Redis;
      state.isBroken = true;
      yield* Effect.flip(redis.send('INCR', 'x'));
      yield* TestClock.adjust('1 second');
      expect(yield* redis.send('INCR', 'x')).toBe('OK');
      expect(state.connections).toBe(2);
    }).pipe(Effect.provide(layer));
  });

  it.effect('connects anew when its connection has gone silent, but not when the server only takes long', () => {
    const state = { connections: 0, silentFrom: Infinity };
    const fake = fakeRedis({ 'a:1': () => (state.connections >= state.silentFrom ? 'never' : 'OK') });
    const connect = Layer.unwrap(
      Effect.sync(() => {
        state.connections++;
        return fake.connect({ host: 'a', port: 1 });
      }),
    );
    return Effect.gen(function* () {
      const redis = yield* Redis.Redis;
      yield* TestClock.adjust('10 minutes');
      expect(state.connections).toBe(1);
      state.silentFrom = 1;
      const waiting = yield* Effect.forkChild(Effect.flip(redis.send('INCR', 'x')));
      yield* TestClock.adjust('38 seconds');
      expect(state.connections).toBe(1);
      state.silentFrom = Infinity;
      yield* TestClock.adjust('5 seconds');
      expect(String((yield* Fiber.join(waiting)).cause)).toContain('was given up before it answered');
      expect(yield* redis.send('INCR', 'x')).toBe('OK');
      expect(state.connections).toBe(2);
    }).pipe(Effect.provide(RedisEndpoint.layer({ connect })));
  });

  it.effect('fails when a server takes the connection and says nothing, and tries again for the next command', () => {
    let connections = 0;
    const fake = fakeRedis({ 'a:1': () => 'OK' });
    const connect = Layer.unwrap(
      Effect.suspend(() => (connections++ === 1 ? Effect.never : Effect.succeed(fake.connect({ host: 'a', port: 1 })))),
    );
    return Effect.gen(function* () {
      const nodes = makeNodes(() => connect, yield* Effect.scope);
      const address = { host: 'a', port: 1 };
      yield* nodes.drop(yield* nodes.get(address));
      const silent = yield* Effect.forkChild(Effect.flip(nodes.get(address)));
      yield* TestClock.adjust('11 seconds');
      expect(String((yield* Fiber.join(silent)).cause)).toContain('No connection to a:1');
      const { redis } = yield* nodes.get(address);
      expect(yield* redis.send('PING')).toBe('OK');
    }).pipe(Effect.scoped);
  });
});
