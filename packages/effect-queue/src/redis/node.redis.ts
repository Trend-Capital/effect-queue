import { Deferred, Effect, Exit, Layer, Queue, Scope, Semaphore } from 'effect';
import { Redis } from 'effect/persistence';

export type RedisAddress = { readonly host: string; readonly port: number };

/** Makes the client for one server: `BunRedis.layer` or `NodeRedis.layer`, with its credentials, TLS and pool. */
export type ConnectRedis = (address: RedisAddress) => Layer.Layer<Redis.Redis, unknown>;

type RedisShape = Redis.Redis['Service'];

/** A server, with a client of its own. */
export type RedisNode = {
  readonly address: RedisAddress;
  readonly redis: RedisShape;
  /** Done once the node is given up. */
  readonly closed: Deferred.Deferred<void>;
  readonly close: Effect.Effect<void>;
};

/** How long commands under way may take on a node that is given up. */
const CLOSE_DELAY = '1 second';
/** How long a server may take to let us in. One that is frozen still takes connections, and says nothing on them. */
const CONNECT_TIMEOUT = '10 seconds';
/** How long a server may take to answer a question about itself. */
export const ANSWER_TIMEOUT = '2 seconds';
/** After how long without an answer a connection counts as dead. Long enough for a server that is held up by a slow script. */
const SILENCE_TIMEOUT = '10 seconds';
/** For how long a command is sent again when a server refuses it for now. */
const PATIENCE_MS = 10_000;
const LONGEST_DELAY_MS = 250;

export function nameOf({ host, port }: RedisAddress): string {
  return `${host}:${port}`;
}

/** Reads `host:port`, also with an IPv6 host. `fallbackHost` stands for one that the server does not know. */
export function parseAddress(text: string, fallbackHost = ''): RedisAddress {
  const colon = text.lastIndexOf(':');
  const host = text.slice(0, colon).replace(/^\[(.*)\]$/, '$1');
  return { host: host === '' || host === '?' ? fallbackHost : host, port: Number(text.slice(colon + 1)) };
}

export function redisError(message: string, cause?: unknown): Redis.RedisError {
  return new Redis.RedisError({ cause: new Error(message, { cause }) });
}

/** What the server said, if the error is a reply of it: `MOVED 42 10.0.0.1:6379`. */
export function replyOf({ cause }: Redis.RedisError): string {
  return cause instanceof Error ? cause.message : String(cause);
}

export type RedisNodes = ReturnType<typeof makeNodes>;

/** The servers that are connected to, each opened when it is first asked for and closed with the scope. */
export function makeNodes(connect: ConnectRedis, scope: Scope.Scope) {
  type Entry = { node?: RedisNode; readonly opening: Deferred.Deferred<RedisNode, Redis.RedisError> };
  const entries = new Map<string, Entry>();
  const listenedTo = new Set<RedisNode>();

  const open = (address: RedisAddress) =>
    Effect.gen(function* () {
      const own = yield* Scope.fork(scope);
      const closed = yield* Deferred.make<void>();
      const redis = yield* Layer.buildWithMemoMap(connect(address), Layer.makeMemoMapUnsafe(), own).pipe(
        Effect.flatMap((context) => Effect.provide(Redis.Redis, context)),
        Effect.timeout(CONNECT_TIMEOUT),
        Effect.mapError((cause) =>
          cause instanceof Redis.RedisError ? cause : redisError(`No connection to ${nameOf(address)}`, cause),
        ),
        Effect.onError(() => Scope.close(own, Exit.void)),
      );
      const close = Effect.andThen(Deferred.succeed(closed, undefined), Scope.close(own, Exit.void));
      return { address, redis, closed, close };
    });

  /** The node at an address. One that cannot be connected to is tried again the next time. */
  const get = (address: RedisAddress): Effect.Effect<RedisNode, Redis.RedisError> =>
    Effect.suspend(() => {
      const name = nameOf(address);
      const known = entries.get(name);
      if (known !== undefined) {
        return known.node === undefined ? Deferred.await(known.opening) : Effect.succeed(known.node);
      }
      const entry: Entry = { opening: Deferred.makeUnsafe() };
      entries.set(name, entry);
      return open(address).pipe(
        Effect.onExit((exit) => {
          if (Exit.isSuccess(exit)) {
            entry.node = exit.value;
          } else if (entries.get(name) === entry) {
            entries.delete(name);
          }
          return Deferred.done(entry.opening, exit);
        }),
        // Whoever asked first may be interrupted, and others wait for it by then.
        Effect.forkIn(scope),
        Effect.andThen(Deferred.await(entry.opening)),
      );
    });

  /** Gives a node up. What waits on it fails, and the next to ask for its address gets a new connection. */
  const drop = (node: RedisNode): Effect.Effect<void> =>
    Effect.suspend(() => {
      const name = nameOf(node.address);
      if (entries.get(name)?.node !== node) {
        return Effect.void;
      }
      entries.delete(name);
      return Effect.sleep(CLOSE_DELAY).pipe(Effect.andThen(node.close), Effect.forkIn(scope), Effect.asVoid);
    });

  const all = () => [...entries.values()].flatMap(({ node }) => (node === undefined ? [] : [node]));

  /** Gives a node up if it stays silent, and waits for that without holding up the caller. */
  const listenTo = (node: RedisNode) =>
    Effect.suspend(() => {
      if (listenedTo.has(node)) {
        return Effect.void;
      }
      listenedTo.add(node);
      return node.redis.send('PING').pipe(
        // An error is an answer, such as that a script keeps the server busy.
        Effect.ignore,
        Effect.timeoutOrElse({ duration: SILENCE_TIMEOUT, orElse: () => drop(node) }),
        Effect.ensuring(Effect.sync(() => listenedTo.delete(node))),
        Effect.forkIn(scope),
      );
    });

  return {
    get,
    drop,
    all,

    /**
     * Gives up nodes that have gone silent. A network can lose a connection without a word to either side, and a client then
     * waits on it for as long as the operating system does, which can be a quarter of an hour.
     */
    dropSilent: Effect.suspend(() => Effect.forEach(all(), listenTo, { discard: true })),

    /** Gives up nodes whose connection has failed for good. One that only takes long is left alone. */
    check: (nodes: Iterable<RedisNode>) =>
      Effect.forEach(
        nodes,
        (node) =>
          node.redis.send('PING').pipe(
            Effect.timeoutOption(ANSWER_TIMEOUT),
            Effect.catch(() => drop(node)),
          ),
        { concurrency: 'unbounded', discard: true },
      ),
  };
}

/**
 * Something to do every `intervalMs`, and as soon as `now` is called, but not all the time. `next` waits for a run that began
 * after it was called.
 */
export function makeRefresher(run: Effect.Effect<void>, intervalMs: number, scope: Scope.Scope) {
  const PAUSE = '200 millis';
  return Effect.gen(function* () {
    const requests = yield* Queue.sliding<void>(1);
    let done = Deferred.makeUnsafe<void>();
    yield* Queue.take(requests).pipe(
      Effect.timeoutOption(intervalMs),
      Effect.andThen(
        Effect.suspend(() => {
          const finished = done;
          done = Deferred.makeUnsafe();
          return Effect.ensuring(run, Deferred.succeed(finished, undefined));
        }),
      ),
      Effect.andThen(Effect.sleep(PAUSE)),
      Effect.forever,
      Effect.forkIn(scope),
    );
    const now = Effect.sync(() => void Queue.offerUnsafe(requests, undefined));
    return { now, next: Effect.suspend(() => Effect.andThen(now, Deferred.await(done))) };
  });
}

/**
 * Runs `attempt` again when it says so, sooner at first and later less often, for ten seconds at most. For a reply that says
 * that the command was not carried out; anything else must not be repeated.
 */
export function withPatience<A>(
  attempt: (
    retry: (error: Redis.RedisError, isAtOnce?: boolean) => Effect.Effect<A, Redis.RedisError>,
  ) => Effect.Effect<A, Redis.RedisError>,
): Effect.Effect<A, Redis.RedisError> {
  return Effect.suspend(() => {
    let retries = 0;
    let waitedMs = 0;
    const retry = (error: Redis.RedisError, isAtOnce = false): Effect.Effect<A, Redis.RedisError> => {
      const delayMs = isAtOnce && retries === 0 ? 0 : Math.min(10 * 2 ** retries, LONGEST_DELAY_MS);
      retries++;
      waitedMs += delayMs;
      if (waitedMs > PATIENCE_MS) {
        return Effect.fail(error);
      }
      return delayMs === 0
        ? attempt(retry)
        : Effect.andThen(
            Effect.sleep(delayMs),
            Effect.suspend(() => attempt(retry)),
          );
    };
    return attempt(retry);
  });
}

/**
 * Runs a command on a node, and fails if the node is given up before it answers. A client that is closed does not always
 * fail the commands that wait for their replies.
 */
export function runOn<A>(
  node: RedisNode,
  run: (node: RedisNode) => Effect.Effect<A, Redis.RedisError>,
): Effect.Effect<A, Redis.RedisError> {
  return Effect.raceFirst(run(node), givenUp(node));
}

const givenUp = (node: RedisNode) =>
  Effect.andThen(
    Deferred.await(node.closed),
    Effect.failSync(() => redisError(`${nameOf(node.address)} was given up before it answered`)),
  );

/** Finds the server for a command and deals with the replies that send it elsewhere. */
export type Router = {
  readonly nodeOf: (key: string | undefined) => Effect.Effect<RedisNode, Redis.RedisError>;
  /** `ask` sends the command to a server that has only been given a part of the key's slot. Without it, that is waited for. */
  readonly perform: <A>(
    key: string | undefined,
    run: (node: RedisNode) => Effect.Effect<A, Redis.RedisError>,
    ask?: (node: RedisNode) => Effect.Effect<A, Redis.RedisError>,
  ) => Effect.Effect<A, Redis.RedisError>;
  readonly evaluate: <A>(
    script: AnyScript,
    params: ReadonlyArray<unknown>,
    on: (node: RedisNode) => Effect.Effect<Pick<Redis.Connection, 'eval'>, Redis.RedisError>,
  ) => Effect.Effect<A, Redis.RedisError>;
};

// oxlint-disable-next-line typescript/no-explicit-any -- as Effect types a script of which nothing is known
export type AnyScript = Redis.Script<any>;

/** A `Redis` service over servers that change. */
export function makeRoutedRedis(
  router: Router,
  keyOf: (command: string, args: ReadonlyArray<string>) => string | undefined,
) {
  const evalOn = (on: Parameters<Router['evaluate']>[2]): RedisShape['eval'] =>
    ((script: AnyScript) =>
      (...params: ReadonlyArray<unknown>) =>
        router.evaluate(script, params, on)) as RedisShape['eval'];

  /** Connections are of one server. So this holds one of the server that the last command went to. */
  const reserve: RedisShape['reserve'] = Effect.gen(function* () {
    const scope = yield* Effect.scope;
    const turns = Semaphore.makeUnsafe(1);
    let current:
      | { readonly node: RedisNode; readonly connection: Redis.Connection; readonly scope: Scope.Closeable }
      | undefined;
    const on = (node: RedisNode): Effect.Effect<Redis.Connection, Redis.RedisError> =>
      turns.withPermit(
        Effect.gen(function* () {
          if (current?.node === node) {
            return current.connection;
          }
          if (current !== undefined) {
            const old = current;
            current = undefined;
            yield* Scope.close(old.scope, Exit.void);
          }
          const own = yield* Scope.fork(scope);
          const connection = yield* node.redis.reserve.pipe(
            Scope.provide(own),
            Effect.onError(() => Scope.close(own, Exit.void)),
          );
          current = { node, connection, scope: own };
          return connection;
        }),
      );
    return {
      send: <A>(command: string, ...args: ReadonlyArray<string>) =>
        router.perform<A>(
          keyOf(command, args),
          (node) => Effect.flatMap(on(node), (connection) => connection.send<A>(command, ...args)),
          (node) =>
            Effect.flatMap(on(node), (connection) =>
              Effect.andThen(connection.send('ASKING'), connection.send<A>(command, ...args)),
            ),
        ),
      eval: evalOn(on),
    };
  });

  const service: RedisShape = {
    send: <A>(command: string, ...args: ReadonlyArray<string>) =>
      router.perform<A>(
        keyOf(command, args),
        (node) => node.redis.send<A>(command, ...args),
        (node) =>
          node.redis.reserve.pipe(
            Effect.flatMap((connection) =>
              Effect.andThen(connection.send('ASKING'), connection.send<A>(command, ...args)),
            ),
            Effect.scoped,
          ),
      ),
    eval: evalOn((node) => Effect.succeed(node.redis)),
    reserve,
    subscribe: (channel) =>
      Effect.gen(function* () {
        const messages = yield* Queue.unbounded<Redis.RedisMessage, Redis.RedisError>();
        yield* Effect.addFinalizer(() => Queue.shutdown(messages));
        yield* router.nodeOf(channel).pipe(
          Effect.flatMap((node) =>
            Effect.map(node.redis.subscribe(channel), (received) =>
              Effect.raceFirst(
                Effect.forever(Effect.flatMap(Queue.takeAll(received), (batch) => Queue.offerAll(messages, batch))),
                givenUp(node),
              ),
            ),
          ),
          Effect.flatMap((forward) =>
            Effect.forkScoped(Effect.catchCause(forward, (cause) => Queue.failCause(messages, cause))),
          ),
          Effect.catchCause((cause) => Queue.failCause(messages, cause)),
        );
        return messages;
      }),
  };
  return service;
}
