import { Effect, Option } from 'effect';
import type { Redis } from 'effect/persistence';
import {
  makeNodes,
  makeRefresher,
  makeRoutedRedis,
  nameOf,
  redisError,
  replyOf,
  runOn,
  withPatience,
} from './node.redis.ts';
import type { ConnectRedis, RedisAddress, RedisNode, Router } from './node.redis.ts';

type FailoverOptions = {
  readonly connect: ConnectRedis;
  /** Where the primary is now. */
  readonly locate: Effect.Effect<RedisAddress, Redis.RedisError>;
  /** How often to ask, apart from when a command fails. */
  readonly intervalMs: number;
};

/** A `Redis` service on one primary, which can be another server from one moment to the next. */
export function makeFailover({ connect, intervalMs, locate }: FailoverOptions) {
  return Effect.gen(function* () {
    const scope = yield* Effect.scope;
    const nodes = makeNodes(connect, scope);
    let primary = yield* locate;
    /** Those on which a command has failed. */
    const suspects = new Set<RedisNode>();

    const refresh = Effect.gen(function* () {
      const checked = [...suspects];
      suspects.clear();
      yield* nodes.check(checked);
      yield* nodes.dropSilent;
      const found = yield* locate;
      primary = found;
      yield* Effect.forEach(
        nodes.all().filter(({ address }) => nameOf(address) !== nameOf(found)),
        nodes.drop,
        { discard: true },
      );
    }).pipe(Effect.catch((error) => Effect.logWarning('Could not find out which Redis server is the primary', error)));
    const refresher = yield* makeRefresher(refresh, intervalMs, scope);

    const nodeOf: Router['nodeOf'] = () =>
      Effect.tapError(
        Effect.suspend(() => nodes.get(primary)),
        () => refresher.now,
      );

    const perform: Router['perform'] = (_key, run) =>
      withPatience((retry) =>
        Effect.flatMap(nodeOf(undefined), (node) =>
          Effect.catch(runOn(node, run), (error) => {
            switch (replyOf(error).split(' ', 1)[0]) {
              case 'READONLY':
                // It was the primary. A new connection to the same address may lead to the one that is now.
                return nodes.drop(node).pipe(Effect.andThen(refresher.now), Effect.andThen(retry(error)));
              case 'LOADING':
              case 'MASTERDOWN':
                return Effect.andThen(refresher.now, retry(error));
              default:
                suspects.add(node);
                return Effect.andThen(refresher.now, Effect.fail(error));
            }
          }),
        ),
      );

    // Fails here if nothing is there, as a client that connects at once does.
    yield* nodeOf(undefined);
    return makeRoutedRedis(
      {
        nodeOf,
        perform,
        evaluate: (script, params, on) =>
          perform(undefined, (node) => Effect.flatMap(on(node), (redis) => redis.eval(script)(...params))),
      },
      () => undefined,
    );
  });
}

/** Asks one after the other, the one that answered last first. */
export function firstToAnswer<A, B>(
  candidates: Array<A>,
  ask: (candidate: A) => Effect.Effect<B, Redis.RedisError>,
  timeout: `${number} seconds`,
  message: string,
): Effect.Effect<B, Redis.RedisError> {
  return Effect.gen(function* () {
    let last: Redis.RedisError | undefined;
    for (const candidate of [...candidates]) {
      const answer = yield* ask(candidate).pipe(
        Effect.timeoutOption(timeout),
        Effect.catch((error) => {
          last = error;
          return Effect.succeedNone;
        }),
      );
      if (Option.isSome(answer)) {
        candidates.splice(candidates.indexOf(candidate), 1);
        candidates.unshift(candidate);
        return answer.value;
      }
    }
    return yield* redisError(message, last);
  });
}
