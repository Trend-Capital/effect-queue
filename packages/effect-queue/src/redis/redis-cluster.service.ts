import { Context, Effect, Layer, Option } from 'effect';
import { Redis } from 'effect/persistence';
import { IsRedisCluster } from './cluster-mode.service.ts';
import { SLOT_COUNT, slotOf } from './hash-slot.util.ts';
import {
  ANSWER_TIMEOUT,
  makeNodes,
  makeRefresher,
  makeRoutedRedis,
  nameOf,
  parseAddress,
  redisError,
  replyOf,
  runOn,
  withPatience,
} from './node.redis.ts';
import type { AnyScript, ConnectRedis, RedisAddress, RedisNode, Router } from './node.redis.ts';

/** How often the cluster is asked whether something has changed, apart from when a command fails. */
const REFRESH_MS = 1_000;

export type RedisClusterOptions = {
  /** Some of the cluster's servers as `host:port`. The others are found through any one that answers. */
  readonly nodes: ReadonlyArray<string>;
  /**
   * The client for one server, with the address that the cluster announces for it. Each primary gets its own, with its own
   * `maxConnections`.
   */
  readonly connect: ConnectRedis;
};

/**
 * Effect's `Redis` service on a Redis Cluster, made of one ordinary client per primary. It follows failovers and slots that
 * move. A command goes to the server that has its first key, so all keys of a command or script have to be in one slot.
 *
 * While a slot is being moved key by key, a script whose declared keys are not all on one server is sent again for up to ten
 * seconds. One that also uses keys it does not declare has to declare a key that never exists, as ours do. Otherwise it
 * would run on a server that has only some of them.
 */
export function layer(options: RedisClusterOptions): Layer.Layer<Redis.Redis, Redis.RedisError> {
  return Layer.effectContext(
    Effect.map(make(options), (redis) => Context.make(Redis.Redis, redis).pipe(Context.add(IsRedisCluster, true))),
  );
}

function make({ connect, nodes: given }: RedisClusterOptions) {
  return Effect.gen(function* () {
    const scope = yield* Effect.scope;
    const nodes = makeNodes(connect, scope);
    const seeds = given.map((node) => parseAddress(node));
    /** The primary of each slot. */
    let slots: Array<RedisAddress | undefined> = [];
    let primaries: ReadonlyArray<RedisAddress> = [];
    let replicas: ReadonlyArray<RedisAddress> = [];
    /** The cluster's count of its changes, at the time when `slots` was read. */
    let epoch = '';
    /** Those on which a command has failed. */
    const suspects = new Set<RedisNode>();

    const apply = (topology: Topology) =>
      Effect.suspend(() => {
        ({ epoch, primaries, replicas, slots } = topology);
        const names = new Set(primaries.map(nameOf));
        return Effect.forEach(
          nodes.all().filter(({ address }) => !names.has(nameOf(address))),
          nodes.drop,
          { discard: true },
        );
      });

    /** Asks one server after the other. One that is cut off from the others does not count, as what it knows is old. */
    const load = Effect.gen(function* () {
      const checked = [...suspects];
      suspects.clear();
      yield* nodes.check(checked);
      yield* nodes.dropSilent;
      let last: Redis.RedisError | undefined;
      const asked = new Set<string>();
      for (const address of [...primaries, ...seeds, ...replicas]) {
        if (asked.has(nameOf(address))) {
          continue;
        }
        asked.add(nameOf(address));
        const answer = yield* readTopology(nodes.get(address), epoch).pipe(
          Effect.timeoutOption(ANSWER_TIMEOUT),
          Effect.catch((error) => {
            last = error;
            return Effect.succeedNone;
          }),
        );
        if (Option.isSome(answer)) {
          if (answer.value !== undefined) {
            yield* apply(answer.value);
          }
          return;
        }
      }
      return yield* redisError('No server of the Redis cluster answered', last);
    });

    yield* load;
    const refresher = yield* makeRefresher(
      Effect.catch(load, (error) => Effect.logWarning('Could not read the state of the Redis cluster', error)),
      REFRESH_MS,
      scope,
    );

    const nodeOf: Router['nodeOf'] = (key) =>
      Effect.suspend(() => {
        const find = () => (key === undefined ? primaries[0] : slots[slotOf(key)]);
        const address = find();
        if (address !== undefined) {
          return nodes.get(address);
        }
        return Effect.flatMap(refresher.next, () => {
          const found = find();
          return found === undefined
            ? Effect.fail(redisError(`CLUSTERDOWN No server has the hash slot of ${key}`))
            : nodes.get(found);
        });
      }).pipe(Effect.tapError(() => refresher.now));

    const perform: Router['perform'] = (key, run, ask) =>
      withPatience((retry) =>
        Effect.flatMap(nodeOf(key), (node) => {
          const recover = (error: Redis.RedisError): ReturnType<typeof run> => {
            const [code, slot, target = ''] = replyOf(error).split(' ');
            switch (code) {
              case 'MOVED':
                slots[Number(slot)] = parseAddress(target, node.address.host);
                epoch = '';
                return Effect.andThen(refresher.now, retry(error, true));
              case 'ASK':
                return ask === undefined
                  ? retry(error)
                  : nodes.get(parseAddress(target, node.address.host)).pipe(
                      Effect.flatMap((target) => runOn(target, ask)),
                      Effect.catch((again) =>
                        /^(ASK|MOVED|TRYAGAIN) /.test(replyOf(again)) ? retry(again) : recover(again),
                      ),
                    );
              case 'TRYAGAIN':
              case 'LOADING':
              case 'MASTERDOWN':
                return retry(error);
              case 'CLUSTERDOWN':
                return Effect.andThen(refresher.now, retry(error));
              default:
                suspects.add(node);
                return Effect.andThen(refresher.now, Effect.fail(error));
            }
          };
          return Effect.catch(runOn(node, run), recover);
        }),
      );

    const evaluate: Router['evaluate'] = <A>(
      script: AnyScript,
      params: ReadonlyArray<unknown>,
      on: Parameters<Router['evaluate']>[2],
    ) => {
      const key = script.numberOfKeys(...params) === 0 ? undefined : String(script.params(...params)[0]);
      return perform(key, (node) =>
        Effect.flatMap(on(node), (redis) => redis.eval(script)(...params) as Effect.Effect<A, Redis.RedisError>),
      );
    };

    const redis = makeRoutedRedis({ nodeOf, perform, evaluate }, keyOf);

    /** Goes through the primaries in turn. The cursor says which one it is at. */
    const scan = (cursor: string, args: ReadonlyArray<string>) => {
      const names = primaries.map(nameOf).sort();
      const [name = '', at = '0'] = cursor === '0' ? [names[0]] : cursor.split('|');
      return nodes.get(parseAddress(name)).pipe(
        Effect.flatMap((node) =>
          node.redis.send<readonly [string | number, ReadonlyArray<string>]>('SCAN', at, ...args),
        ),
        Effect.map(([next, keys]) => {
          const following = names.find((other) => other > name);
          return [
            String(next) === '0' ? (following === undefined ? '0' : `${following}|0`) : `${name}|${next}`,
            keys,
          ] as const;
        }),
      );
    };

    return {
      ...redis,
      send: <A>(command: string, ...args: ReadonlyArray<string>) => {
        switch (command) {
          case 'SCAN':
            return scan(args[0] ?? '0', args.slice(1)) as Effect.Effect<A, Redis.RedisError>;
          case 'KEYS':
            return Effect.map(
              Effect.forEach(primaries, (address) =>
                Effect.flatMap(nodes.get(address), (node) => node.redis.send<ReadonlyArray<string>>(command, ...args)),
              ),
              (keys) => keys.flat(),
            ) as Effect.Effect<A, Redis.RedisError>;
          default:
            return redis.send<A>(command, ...args);
        }
      },
    } satisfies Redis.Redis['Service'];
  });
}

/** The first key of a command, or undefined if any server can answer it. */
function keyOf(command: string, args: ReadonlyArray<string>): string | undefined {
  switch (command) {
    case 'TIME':
    case 'PING':
    case 'PUBLISH':
    case 'SCRIPT':
    case 'INFO':
    case 'CONFIG':
    case 'CLUSTER':
    case 'CLIENT':
    case 'DBSIZE':
      return undefined;
    case 'EVAL':
    case 'EVALSHA':
      return args[1] === '0' ? undefined : args[2];
    case 'XREAD':
    case 'XREADGROUP':
      return args[args.indexOf('STREAMS') + 1];
    case 'XGROUP':
    case 'XINFO':
    case 'OBJECT':
    case 'MEMORY':
      return args[1];
    default:
      return args[0];
  }
}

type Topology = {
  readonly epoch: string;
  readonly slots: Array<RedisAddress | undefined>;
  readonly primaries: ReadonlyArray<RedisAddress>;
  readonly replicas: ReadonlyArray<RedisAddress>;
};

type SlotRange = readonly [
  first: number,
  last: number,
  ...nodes: ReadonlyArray<readonly [host: string | null, port: number]>,
];

/** Reads which server has which slots, or answers undefined if that is as it was at `knownEpoch`. */
function readTopology(
  opening: Effect.Effect<RedisNode, Redis.RedisError>,
  knownEpoch: string,
): Effect.Effect<Topology | undefined, Redis.RedisError> {
  return Effect.gen(function* () {
    const { address, redis } = yield* opening;
    const info = String(yield* redis.send('CLUSTER', 'INFO'));
    if (!info.includes('cluster_state:ok')) {
      return yield* redisError(`${nameOf(address)} is cut off from its Redis cluster, or the cluster is down`);
    }
    // It grows with every failover and every slot that has moved.
    const epoch = /cluster_current_epoch:(\d+)/.exec(info)?.[1] ?? '';
    if (epoch !== '' && epoch === knownEpoch) {
      return undefined;
    }
    const ranges = yield* redis.send<ReadonlyArray<SlotRange>>('CLUSTER', 'SLOTS');
    const slots = Array.from<RedisAddress | undefined>({ length: SLOT_COUNT });
    const primaries = new Map<string, RedisAddress>();
    const replicas = new Map<string, RedisAddress>();
    for (const [first, last, ...servers] of ranges) {
      servers.forEach(([host, port], i) => {
        const server = parseAddress(`${host ?? ''}:${port}`, address.host);
        (i === 0 ? primaries : replicas).set(nameOf(server), server);
        if (i === 0) {
          slots.fill(server, Number(first), Number(last) + 1);
        }
      });
    }
    return { epoch, slots, primaries: [...primaries.values()], replicas: [...replicas.values()] };
  });
}
