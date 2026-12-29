import { Duration, Effect, Schedule } from 'effect';
import { connect, createServer } from 'node:net';
import type { AddressInfo } from 'node:net';
import { hashedPart, slotOf } from '../../src/redis/hash-slot.util.ts';
import { isCluster, keyPrefix } from './redis.util.ts';

const CONTAINER = process.env['REDIS_SYSTEM_CONTAINER'] ?? '';
const CLI = process.env['REDIS_SYSTEM_CLI'] ?? 'redis-cli';
const FIRST_PORT = Number(process.env['REDIS_SYSTEM_PORT']);
/** The data servers: three primaries with a replica each, or one primary with two. */
const PORTS = Array.from({ length: isCluster ? 6 : 3 }, (_, i) => FIRST_PORT + i);
const SENTINEL = FIRST_PORT + 5;

async function execute(command: string): Promise<string> {
  const child = Bun.spawn(['docker', 'exec', CONTAINER, 'sh', '-c', command], { stdout: 'pipe', stderr: 'pipe' });
  const [out, err] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text()]);
  if ((await child.exited) !== 0) {
    throw new Error(`${command}\n${out}${err}`);
  }
  return out.trim();
}

/** Runs a command where the servers are. */
const sh = (command: string) => Effect.promise(async () => await execute(command));

/** Sends a command to one server, not through the client that is tested. */
export const cli = (port: number, command: string) => sh(`timeout 5 ${CLI} -p ${port} ${command}`);

const signal = (port: number, name: string) => sh(`kill -${name} $(cat /tmp/${port}/pid)`);

/** Starts a server that was killed, and waits for it. */
export const restart = (port: number) => {
  const isUp = `timeout 2 ${CLI} -p ${port} PING | grep -q PONG`;
  return sh(`${isUp} || { sh /tmp/${port}/start; until ${isUp}; do sleep 0.1; done; }`);
};

/** Ends a server at once. It is there again after the test. */
export const kill = (port: number) => Effect.acquireRelease(signal(port, 'KILL'), () => restart(port));

export const thaw = (port: number) => signal(port, 'CONT');

/** Makes a server silent, with its connections still open, until `thaw` or the end of the test. */
export const freeze = (port: number) => Effect.acquireRelease(signal(port, 'STOP'), () => thaw(port));

type Server = { readonly port: number; readonly isPrimary: boolean; readonly hasReplica: boolean };

const look = Effect.promise(async (): Promise<ReadonlyArray<Server>> => {
  const text = await execute(
    PORTS.map((port) => `echo "port:${port}"; timeout 1 ${CLI} -p ${port} INFO replication || true`).join('; '),
  );
  return text
    .split(/^port:/m)
    .slice(1)
    .map((part) => ({
      port: Number.parseInt(part, 10),
      isPrimary: part.includes('role:master'),
      hasReplica: part.includes('state=online'),
    }));
});

/** The port of the primary that has a queue, or else the namespace of a relay, by the prefix of its keys. */
export const primaryOf = (prefix: string) =>
  Effect.gen(function* () {
    if (!isCluster) {
      const [, port] = (yield* cli(SENTINEL, '--raw SENTINEL GET-MASTER-ADDR-BY-NAME main')).split('\n');
      return Number(port);
    }
    const slot = slotOf(prefix);
    const servers = yield* look;
    // `<id> <address> <flags> <primary> <ping> <pong> <epoch> <state> <slots...>`
    const nodes = yield* cli(servers.find(({ isPrimary }) => isPrimary)!.port, 'CLUSTER NODES');
    for (const line of nodes.split('\n')) {
      const [, address = '', flags = '', , , , , , ...ranges] = line.split(' ');
      const hasSlot = ranges.some((range) => {
        const [first, last = first] = range.split('-').map(Number);
        return slot >= first! && slot <= last!;
      });
      if (hasSlot && flags.includes('master') && !flags.includes('fail')) {
        return Number(/:(\d+)@/.exec(address)?.[1]);
      }
    }
    return 0;
  });

export const primaryOfQueue = (queue: string) => primaryOf(keyPrefix(queue));

/** Waits until every server is there, and every primary has a replica that is up to date. */
export const healthy = Effect.gen(function* () {
  yield* look.pipe(
    Effect.repeat({
      schedule: Schedule.spaced('200 millis'),
      until: (servers) =>
        servers.filter(({ isPrimary }) => isPrimary).length === (isCluster ? 3 : 1) &&
        servers.every(({ hasReplica, isPrimary }) => !isPrimary || hasReplica),
    }),
    Effect.timeout('60 seconds'),
  );
  yield* isCluster
    ? eventuallySays(FIRST_PORT, 'CLUSTER INFO', 'cluster_state:ok')
    : eventuallySays(SENTINEL, 'SENTINEL CKQUORUM main', 'OK');
});

const eventuallySays = (port: number, command: string, text: string) =>
  cli(port, command).pipe(
    Effect.repeat({ schedule: Schedule.spaced('200 millis'), until: (reply) => reply.includes(text) }),
    Effect.timeout('30 seconds'),
  );

/** Waits until another server than `port` is the primary. Returns its port and how long that took. */
export const promoted = (prefix: string, port: number) =>
  primaryOf(prefix).pipe(
    Effect.repeat({ schedule: Schedule.spaced('50 millis'), until: (now) => now !== 0 && now !== port }),
    Effect.timeout('40 seconds'),
    Effect.timed,
    Effect.map(([took, now]) => ({ port: now, ms: Duration.toMillis(took) })),
  );

/** The replicas of the primary at `port`. */
export const replicasOf = (port: number) =>
  Effect.map(cli(port, 'INFO replication'), (info) =>
    [...info.matchAll(/port=(\d+),state=online/g)].map(([, at]) => Number(at)),
  );

/** Hands the primary's role to its replica, with both of them alive. */
export const failOver = (port: number) =>
  Effect.gen(function* () {
    if (!isCluster) {
      // Or else the old primary goes on taking writes that the new one never gets, for a second or two.
      yield* cli(port, 'CLIENT PAUSE 5000 WRITE');
      yield* cli(SENTINEL, 'SENTINEL FAILOVER main');
      return;
    }
    const id = yield* cli(port, 'CLUSTER MYID');
    const replicas = yield* cli(port, `CLUSTER REPLICAS ${id}`);
    const replica = /:(\d+)@\S* slave /.exec(replicas)?.[1];
    yield* cli(Number(replica), 'CLUSTER FAILOVER');
  });

/** Moves the slot of a key to another primary, key by key as before Redis 8.4, and rests in the middle. */
export const moveSlot = (key: string, rest: Duration.Input) =>
  Effect.gen(function* () {
    const slot = slotOf(key);
    const from = yield* primaryOf(key);
    const to = (yield* look).find(({ isPrimary, port }) => isPrimary && port !== from)!.port;
    const [fromId, toId] = yield* Effect.all([cli(from, 'CLUSTER MYID'), cli(to, 'CLUSTER MYID')]);
    yield* cli(to, `CLUSTER SETSLOT ${slot} IMPORTING ${fromId}`);
    yield* cli(from, `CLUSTER SETSLOT ${slot} MIGRATING ${toId}`);
    const move = (count: number) =>
      Effect.gen(function* () {
        const keys = (yield* cli(from, `--raw CLUSTER GETKEYSINSLOT ${slot} ${count}`)).split('\n').filter(Boolean);
        if (keys.length > 0) {
          const quoted = keys.map((name) => `'${name}'`).join(' ');
          yield* cli(from, `MIGRATE 127.0.0.1 ${to} '' 0 5000 KEYS ${quoted}`);
        }
        return keys.length;
      });
    const half = Math.ceil(Number(yield* cli(from, `CLUSTER COUNTKEYSINSLOT ${slot}`)) / 2);
    yield* move(half);
    yield* Effect.sleep(rest);
    yield* Effect.repeat(move(100), { until: (count) => count === 0 });
    yield* cli(to, `CLUSTER SETSLOT ${slot} NODE ${toId}`);
    yield* cli(from, `CLUSTER SETSLOT ${slot} NODE ${toId}`);
    return { from, to, tag: hashedPart(key) };
  });

/**
 * Waits until a replica has everything that the primary has at this moment. `WAIT` is about the writes of its own
 * connection, and replicas get all writes in order, so one more write stands for those before it.
 */
export const replicated = (port: number, key: string) =>
  sh(`printf 'SET ${key} 1 PX 60000\\nWAIT 1 1000\\n' | timeout 5 ${CLI} -p ${port}`).pipe(
    Effect.map((reply) => Number(reply.split('\n').at(-1)?.replace(/\D/g, '')) > 0),
  );

const SERVER = CLI.replace(/cli$/, 'server');

/**
 * A pair of servers that no sentinel looks after, behind one address, as a managed service has them. `failOver` swaps their
 * roles, and leaves the connections to the old primary open.
 */
export const managedPair = Effect.gen(function* () {
  const [first, second] = [FIRST_PORT + 3, FIRST_PORT + 4];
  yield* Effect.acquireRelease(
    sh(
      [first, second]
        .map(
          (port) =>
            `mkdir -p /tmp/${port}; ${SERVER} --port ${port} --dir /tmp/${port} --protected-mode no --save '' ` +
            `--daemonize yes; until ${CLI} -p ${port} PING; do sleep 0.1; done`,
        )
        .join('; '),
    ),
    () => sh([first, second].map((port) => `${CLI} -p ${port} SHUTDOWN NOSAVE || true`).join('; ')),
  );
  const joined = (port: number) =>
    Effect.repeat(cli(port, 'INFO replication'), {
      schedule: Schedule.spaced('50 millis'),
      until: (info) => info.includes('state=online'),
    });
  yield* cli(second, `REPLICAOF 127.0.0.1 ${first}`);
  yield* joined(first);

  let target = first;
  const proxy = yield* Effect.acquireRelease(
    Effect.promise(async () => {
      const server = createServer((client) => {
        const redis = connect(target, '127.0.0.1');
        client.pipe(redis);
        redis.pipe(client);
        client.on('error', () => redis.destroy());
        redis.on('error', () => client.destroy());
      });
      await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
      return server;
    }),
    (server) => Effect.sync(() => server.close()),
  );
  return {
    url: `redis://127.0.0.1:${(proxy.address() as AddressInfo).port}`,
    primary: first,
    failOver: Effect.gen(function* () {
      target = second;
      yield* cli(second, 'REPLICAOF NO ONE');
      yield* cli(first, `REPLICAOF 127.0.0.1 ${second}`);
      yield* joined(second);
    }),
  };
});
