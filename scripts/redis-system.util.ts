import { $ } from 'bun';

/** A Redis-like system to run the tests on, in one container. */
export type RedisSystem = {
  readonly image: string;
  /**
   * `cluster`: three primaries with a replica each, and two more servers without slots. `sentinel`: a primary with two
   * replicas, and three sentinels.
   */
  readonly topology: 'single' | 'cluster' | 'sentinel';
  /** The command that starts a server, and what its commands begin with: `redis` for `redis-server` and `redis-cli`. */
  readonly family: 'redis' | 'valkey' | 'dragonfly';
  /** Command-line options of the server. */
  readonly options?: ReadonlyArray<string>;
  /** Commands for the server once it is up. */
  readonly setup?: ReadonlyArray<ReadonlyArray<string>>;
  /** The user that the specs log in as, as `name:password`. */
  readonly user?: string;
  /** Whether a script can only use keys of one slot, though it is a single server. */
  readonly hasSlots?: boolean;
  /** Specs, below `packages/effect-queue/test`, that this system does not pass, with the reason in `docs/redis.md`. */
  readonly skips?: ReadonlyArray<string>;
};

/** What `docs/redis.md` names as enough for the queue and the relay, but for the names of the keys. */
const LEAST_PERMISSIONS = '-@all +@read +@write +@blocking +@pubsub +@connection +@scripting +time -@dangerous'.split(
  ' ',
);
/** What the specs do themselves. */
const TEST_PERMISSIONS = ['~*', '&*', '+keys', '+client|list', '+client|kill'];

const single = (image: string, family: RedisSystem['family'] = 'redis'): RedisSystem => ({
  image,
  family,
  topology: 'single',
});

export const REDIS_SYSTEMS: Record<string, RedisSystem> = {
  'redis-6.2': { ...single('redis:6.2-alpine'), skips: ['relay'] },
  'redis-7.4': single('redis:7.4-alpine'),
  'redis-8': single('redis:8-alpine'),
  /** A user that may do as little as possible, on a server without `CONFIG`, as managed services have them. */
  'redis-7-restricted': {
    ...single('redis:7-alpine'),
    options: ['--rename-command CONFIG ""'],
    setup: [['ACL', 'SETUSER', 'queue', 'on', '>secret', ...LEAST_PERMISSIONS, ...TEST_PERMISSIONS]],
    user: 'queue:secret',
  },
  'valkey-8': single('valkey/valkey:8-alpine', 'valkey'),
  'valkey-9': single('valkey/valkey:9-alpine', 'valkey'),
  dragonfly: {
    ...single('docker.dragonflydb.io/dragonflydb/dragonfly:latest', 'dragonfly'),
    // It decides on its memory by what is free, and does not start with less than 256 MB per thread.
    options: ['--proactor_threads=4', '--maxmemory=2gb', '--lock_on_hashtags'],
    hasSlots: true,
  },
  'redis-7-cluster': { image: 'redis:7-alpine', family: 'redis', topology: 'cluster' },
  'redis-8-cluster': {
    image: 'redis:8-alpine',
    family: 'redis',
    topology: 'cluster',
    // Redis 8 does not start without TLS between the servers, or this. Those ports are not published.
    options: ['--cluster-bus-port-protected-mode no'],
  },
  'valkey-9-cluster': { image: 'valkey/valkey:9-alpine', family: 'valkey', topology: 'cluster' },
  'redis-7-sentinel': { image: 'redis:7-alpine', family: 'redis', topology: 'sentinel' },
  'valkey-9-sentinel': { image: 'valkey/valkey:9-alpine', family: 'valkey', topology: 'sentinel' },
};

export type RunningSystem = {
  readonly container: string;
  readonly version: string;
  /** What the specs read. */
  readonly env: Record<string, string>;
  readonly stop: () => Promise<void>;
};

const PORTS = 8;

/** Starts a system with its servers on `port` and the seven after it. */
export async function startRedisSystem(name: string, port: number, prefix: string): Promise<RunningSystem> {
  const system = REDIS_SYSTEMS[name];
  if (system === undefined) {
    throw new Error(`No Redis system named ${name}. There are ${Object.keys(REDIS_SYSTEMS).join(', ')}`);
  }
  const container = `${prefix}-${name}`;
  await $`docker rm -f ${container}`.quiet().nothrow();
  const ports = `${port}-${port + PORTS - 1}`;
  const cli = system.family === 'valkey' ? 'valkey-cli' : 'redis-cli';
  const stop = async () => {
    await $`docker rm -f ${container}`.quiet().nothrow();
  };
  try {
    await $`docker run -d --name ${container} -p 127.0.0.1:${ports}:${ports} --entrypoint sh ${system.image} -c ${startScript(system, port)}`.quiet();
    await until(async () => (await $`docker exec ${container} test -f /tmp/ready`.quiet().nothrow()).exitCode === 0);
    for (const command of system.setup ?? []) {
      await $`docker exec ${container} ${cli} -p ${port} ${command}`.quiet();
    }
    const info = await $`docker exec ${container} ${cli} -p ${port} INFO server`.quiet().text();
    const versionOf = (field: string) => new RegExp(`^${field}:(?:df-)?v?(\\S+)`, 'm').exec(info)?.[1];
    return {
      container,
      version: versionOf('dragonfly_version') ?? versionOf('valkey_version') ?? versionOf('redis_version') ?? '?',
      env: {
        // The specs talk to a sentinel, if there are any.
        REDIS_URL: `redis://${system.user === undefined ? '' : `${system.user}@`}127.0.0.1:${system.topology === 'sentinel' ? port + 5 : port}`,
        REDIS_TOPOLOGY: system.topology,
        REDIS_SYSTEM: name,
        REDIS_SYSTEM_CONTAINER: container,
        REDIS_SYSTEM_CLI: cli,
        REDIS_SYSTEM_PORT: String(port),
        ...(system.hasSlots === true ? { REDIS_HAS_SLOTS: '1' } : {}),
      },
      stop,
    };
  } catch (error) {
    const logs = await $`docker logs ${container} 2>&1`.quiet().nothrow().text();
    await stop();
    throw new Error(`${name} did not start\n${logs}`, { cause: error });
  }
}

/** The addresses that servers announce are of this machine, so the clients reach them at the same ports as they each other. */
function startScript({ family, options = [], topology }: RedisSystem, port: number): string {
  const server = family === 'dragonfly' ? 'dragonfly' : `${family}-server`;
  const cli = family === 'valkey' ? 'valkey-cli' : 'redis-cli';
  // Kept in a file, for the specs to start a server again that they have killed.
  const start = (at: number, extra: string) =>
    `mkdir -p /tmp/${at}; echo '${server} --port ${at} --dir /tmp/${at} --protected-mode no --save "" --appendonly no ` +
    `--pidfile /tmp/${at}/pid --daemonize yes --logfile /tmp/${at}/log ${options.join(' ')} ${extra}' ` +
    `> /tmp/${at}/start; sh /tmp/${at}/start`;
  const range = (from: number, count: number) => Array.from({ length: count }, (_, i) => port + from + i);
  const isUp = (at: number) => `until ${cli} -p ${at} PING | grep -q PONG; do sleep 0.1; done`;
  const end = 'touch /tmp/ready; tail -f /dev/null';

  switch (topology) {
    case 'single':
      return family === 'dragonfly'
        ? `${server} --port ${port} --logtostderr ${options.join(' ')} & ${isUp(port)}; ${end}`
        : [start(port, ''), isUp(port), end].join('\n');
    case 'cluster':
      return [
        ...range(0, PORTS).map((at) =>
          start(at, '--cluster-enabled yes --cluster-node-timeout 2000 --cluster-announce-ip 127.0.0.1'),
        ),
        ...range(0, PORTS).map(isUp),
        `${cli} --cluster create ${range(0, 6)
          .map((at) => `127.0.0.1:${at}`)
          .join(' ')} --cluster-replicas 1 --cluster-yes`,
        `until ${cli} -p ${port} CLUSTER INFO | grep -q cluster_state:ok; do sleep 0.1; done`,
        // A replica is only promoted once it has its first copy.
        `until [ "$(for p in ${range(3, 3).join(' ')}; do ${cli} -p $p INFO replication; done | grep -c master_link_status:up)" = 3 ]; do sleep 0.1; done`,
        end,
      ].join('\n');
    case 'sentinel':
      return [
        ...range(0, 3).map((at) =>
          start(
            at,
            `--replica-announce-ip 127.0.0.1 --repl-diskless-sync-delay 0 ${at === port ? '' : `--replicaof 127.0.0.1 ${port}`}`,
          ),
        ),
        ...range(0, 3).map(isUp),
        `until ${cli} -p ${port} INFO replication | grep -q connected_slaves:2; do sleep 0.1; done`,
        ...range(5, 3).map((at) => {
          const config = [
            `port ${at}`,
            `dir /tmp`,
            'protected-mode no',
            'sentinel announce-ip 127.0.0.1',
            `sentinel monitor main 127.0.0.1 ${port} 2`,
            'sentinel down-after-milliseconds main 1000',
            'sentinel failover-timeout main 5000',
          ].join('\\n');
          return `printf '${config}\\n' > /tmp/${at}.conf; ${server} /tmp/${at}.conf --sentinel --daemonize yes --logfile /tmp/${at}.log`;
        }),
        `until ${cli} -p ${port + 5} SENTINEL CKQUORUM main | grep -q 'OK 3'; do sleep 0.1; done`,
        `until ${cli} -p ${port + 5} SENTINEL REPLICAS main | grep -c 'slave-repl-offset' | grep -q 2; do sleep 0.1; done`,
        end,
      ].join('\n');
  }
}

async function until(isDone: () => Promise<boolean>): Promise<void> {
  for (let i = 0; i < 300; i++) {
    if (await isDone()) {
      return;
    }
    await Bun.sleep(100);
  }
  throw new Error('Not ready after 30 seconds');
}
