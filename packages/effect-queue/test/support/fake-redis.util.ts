import { Effect, Layer, Queue } from 'effect';
import { Redis } from 'effect/persistence';
import type { ConnectRedis, RedisAddress } from '../../src/redis/node.redis.ts';

/** What a fake server answers: a value, `never`, or an `Error` with the text of an error reply. */
export type FakeReply = unknown;

/** Servers that are functions, by `host:port`. One that is not there refuses connections. */
export function fakeRedis(servers: Record<string, (command: string, ...args: ReadonlyArray<string>) => FakeReply>) {
  /** Every command, as `<port> <command> <args>`. */
  const log: Array<string> = [];
  const subscribers = new Map<string, Queue.Queue<Redis.RedisMessage, Redis.RedisError>>();
  let opened = 0;

  const connect: ConnectRedis = ({ host, port }: RedisAddress) =>
    Layer.effect(
      Redis.Redis,
      Effect.sync(() => {
        opened++;
        const send = <A>(command: string, ...args: ReadonlyArray<string>) =>
          Effect.suspend((): Effect.Effect<A, Redis.RedisError> => {
            const server = servers[`${host}:${port}`];
            if (server === undefined) {
              return new Redis.RedisError({ cause: new Error('Connection refused') });
            }
            log.push([port, command, ...args].join(' '));
            const reply = server(command, ...args);
            if (reply === 'never') {
              return Effect.never;
            }
            return reply instanceof Error ? new Redis.RedisError({ cause: reply }) : Effect.succeed(reply as A);
          });
        const connection = {
          send,
          eval: ((script: Redis.Script<{ readonly params: ReadonlyArray<unknown>; readonly result: unknown }>) =>
            (...params: ReadonlyArray<unknown>) =>
              send('EVAL', script.lua, ...script.params(...params).map(String))) as Redis.Redis['Service']['eval'],
        };
        return Redis.Redis.of({
          ...connection,
          reserve: Effect.succeed(connection),
          subscribe: () =>
            Effect.gen(function* () {
              const queue = yield* Queue.unbounded<Redis.RedisMessage, Redis.RedisError>();
              subscribers.set(`${host}:${port}`, queue);
              return queue;
            }),
        });
      }),
    );

  return { connect, log, subscribers, opened: () => opened };
}
