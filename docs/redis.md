# Redis

`RedisBackend.layer()` needs a `Redis.Redis`: `NodeRedis.layer` or `BunRedis.layer` for one server, or one of the
[layers below](#clusters-failover-and-other-systems) for more.

## The server

- Redis 6.2 or later, or another of the [systems it was tested on](#systems-it-was-tested-on).
- Turn on persistence: `appendonly yes`. Without it a restart of the server loses what is not in its last snapshot.
- Set `maxmemory-policy noeviction`. Any other policy makes Redis delete parts of a queue when its memory is full. With it,
  adding a job fails instead, and nothing is half done: a script gets that answer at its first write. Workers go on claiming,
  settling and recovering jobs, so a full store empties itself as far as jobs are removed when they end.
- An ACL user needs `~eq:* &eq:* -@all +@read +@write +@blocking +@pubsub +@connection +@scripting +time -@dangerous`, and
  neither `CONFIG` nor `KEYS`. A cluster takes `+cluster|info +cluster|slots` on top, and the user of a sentinel
  `+sentinel|get-master-addr-by-name`.
- TLS is up to the client: `BunRedis.layer({ url: 'rediss://…', tls: { ca } })`, or `NodeRedis.layer({ url: 'rediss://…',
  socket: { tls: true, ca } })`.
- Keys live under `eq:{<queue>}:`; change the root with `RedisBackend.layer({ prefix })`. Every transition is a single
  Lua script. A state group is one hash, `eq:{<queue>}:state:<group>`.
- The event stream is capped at about 10,000 entries per queue. It is a live feed, not an audit log.

## Connections

- Idle workers wait on connections from `Redis.reserve`, so that they never block other commands: up to four, which the
  workers of a client share. Each `events()` stream has one of its own. Size the client's `maxConnections` (default 10) to
  cover them. Workers that get no connection say so in the log, and look for jobs once a second.
- A process that waits for results has one more connection, for `SUBSCRIBE`, which `maxConnections` does not count.
- With `BunRedis`, set `maxRetries: 2 ** 32 - 1`. By default Bun's client gives up after 20 attempts to
  reconnect, about 30 seconds, and from then on every command fails until the process restarts, even with Redis back.
  That is the most it takes. `NodeRedis` keeps trying by default.
- On Node, `import * as NodeRedis from '@effect/platform-node/NodeRedis'` takes almost 40 MB less memory than importing it from
  `@effect/platform-node`, which brings the HTTP server along.
- node-redis starts a timer for each command, so that one that could not be sent for 5 seconds fails.
  `NodeRedis.layer({ commandOptions: { timeout: 0 } })` saves that, some microseconds per command. Without it, a dispatch waits for as long as Redis is
  away.

## What costs more

- A `dispatchMany` is one script, however many jobs it has, and Redis does nothing else meanwhile: about 60 ms for 10,000 jobs
  and 800 ms for 100,000. Send a large import in calls of a thousand or so unless it has to be all or nothing.
- Plain jobs take a shorter way through the scripts, which saves Redis about a third of the time at a `concurrency` of 1. Jobs with a
  deduplication key, in a flow or with a result that somebody awaits take the longer one, and so do all jobs of a queue with
  an `index` or limits. A delay, metadata and `lifo` only make the dispatch longer.
- A claim from a queue with [lanes](limits-and-lanes.md#lanes-fair-shares-for-tenants) took Redis 1.2 to 1.3 ms, with 10 lanes as with 100,000, and 0.2 ms from one
  without. A queue whose last laned job has ended is as fast as before.

## The relay

- It needs Redis 7. Its keys are under `eq:relay:{<namespace>}:`, and go when nobody uses them. A process with
  subscriptions holds one connection from `Redis.reserve` and has a stream there with what it has yet to read, of at most
  about `maxBacklog` entries. A message goes only to the processes that listen to its topic.

## Clusters, failover and other systems

The clients of `@effect/platform-bun` and `@effect/platform-node` talk to one server. Three layers make a client for more out
of them, one connection pool per server. Each is an ordinary `Redis.Redis`, for the queues, the relay and your own code:

```ts
import { BunRedis } from '@effect/platform-bun';
import { RedisBackend, RedisCluster, RedisEndpoint, RedisSentinel } from '@trendcapital/effect-queue/redis';

// The client for one server. With NodeRedis it is the same.
const connect = ({ host, port }: { host: string; port: number }) => BunRedis.layer({ url: `redis://${host}:${port}` });

// Redis Cluster. Any of its servers will do to find the others.
const Cluster = RedisCluster.layer({ nodes: ['10.0.0.1:6379', '10.0.0.2:6379'], connect });

// Sentinel. `connectSentinel` is there for sentinels with a password of their own.
const Sentinel = RedisSentinel.layer({ sentinels: ['10.0.0.1:26379', '10.0.0.2:26379'], name: 'main', connect });

// One address that leads to another server after a failover, as managed services and proxies have it.
const Managed = RedisEndpoint.layer({ connect: BunRedis.layer({ url: 'rediss://my-redis.example.com' }) });

const Backend = RedisBackend.layer().pipe(Layer.provide(Cluster));
```

Workers were back at work about three seconds after the servers had agreed on a new primary, at most. Workers, waits for
results, event streams, relay subscriptions and leases go on by themselves. A command that was under way fails, since it may
have been carried out: `dispatch` fails then, and is safe to repeat with the same `jobId`. What the server refused, with
`READONLY` for instance, is sent again for up to ten seconds. Without `RedisEndpoint`, a client can stay connected to the
former primary, and every job fails with `READONLY` until the process restarts.

These three also notice a connection that has gone silent, when a firewall or a network has lost it without telling either
side, and connect anew after 40 seconds at most. The plain clients don't: they wait until the operating system gives the
connection up, which can take a quarter of an hour, and the worker does nothing all that time.

**On a cluster, a flow needs its queues in one hash slot.** A queue has all its keys in one slot, so it is on one server, and
different queues are spread over the servers. A flow over queues in different slots fails with a `QueueBackendError` that names
two of them, before anything is written. Give queues that belong together the same tag, in every process:

```ts
RedisBackend.layer({ hashTag: (queue) => (queue.startsWith('order-') ? 'orders' : undefined) });
```

A queue that gets a tag has new keys, so it starts out empty: let it run dry before. `RedisBackend.layer({ prefix: '{eq}' })`
puts all queues in one slot, which leaves the other servers without work. The queue of a workflow engine needs the tag of
the queues that its `JobStep`s use.

**A flow over several slots is a [flow over several stores](several-stores.md#flows-over-several-stores)**, on one cluster:

<!-- check
const Cluster = RedisCluster.layer({
  nodes: ['10.0.0.1:6379'],
  connect: ({ host, port }) => NodeRedis.layer({ url: `redis://${host}:${port}` }),
});
-->

```ts
const Emails = QueueStore.named('emails'); // the store of EmailQueue
const Stores = Layer.merge(
  RedisBackend.layer({ prefix: '{orders}' }),
  QueueStore.layer(Emails, RedisBackend.layer({ prefix: '{emails}' })),
).pipe(Layer.provide(Cluster));
const Backend = StoreLink.layer([QueueBackend, Emails]).pipe(Layer.provideMerge(Stores));
```

In a linked store, the queues of such flows share a slot with those of the link, whose names begin with `~`. A `prefix` with
braces does that for the whole store, and `hashTag` for some of its queues. If they do not, the dispatch fails, or the child
does, with an error that says so.

- While a slot is moved key by key, its queue stands still, for up to ten seconds. After that its commands fail until the slot
  has moved, and workers go on then. No job is lost. Redis 8.4 and Valkey 9 have a way to move a slot at once, which we have not tried.
- `maxConnections` is per server. Queues in different slots cannot share a connection to wait on, so size it for all queues with
  a worker, and all event streams, that may be on one.
- Time comes from the server that has the queue. If the clocks of two servers differ, delays and locks shift by that much when
  one takes over from the other. Run NTP on them.

## What a failover can lose

Redis replicates after it has answered. **The jobs that the primary took last, and that no replica has yet, are lost with it**,
also when `dispatch` has succeeded. The same goes for the last results and settlements: such a job runs again. Usually that is
the last moment before the crash; with a replica that lags, or a primary that is cut off and goes on alone, it is as long as
that lasts. To put a limit to it:

```
min-replicas-to-write 1
min-replicas-max-lag 10
```

A primary that has had no sign of a replica for ten seconds then refuses writes. `dispatch` fails with `NOREPLICAS`, and workers
wait until a replica is back. This narrows the gap and does not close it. To know that a job is safe, send a write to a
key of its slot and then `WAIT 1 1000` on one connection of `Redis.reserve`, after the dispatch: replicas get writes in order. A
job that must not be lost at all belongs in Postgres, or is dispatched again with the same `jobId` until its effect shows.

A planned failover needs no loss. `CLUSTER FAILOVER` hands over without any. `SENTINEL FAILOVER` does not: the old primary takes
writes for another second or two, and in our runs up to 586 jobs were lost that way, also with `min-replicas-to-write`. Send
the primary `CLIENT PAUSE 5000 WRITE` before it, and none is lost. Workers stand still for up to four seconds then.

## Systems it was tested on

`bun run test:redis-systems` runs the specs of the backend, the relay, the queue, workers, flows, schedules and workflows on each,
with both clients, about 2,700 tests. On those with several servers, primaries are also killed, frozen and replaced under load.

| System                                     | Version        | Works                                      | Does not                                                              |
| ------------------------------------------ | -------------- | ------------------------------------------ | --------------------------------------------------------------------- |
| Redis                                      | 7.4.12, 8.12.2 | everything                                 |                                                                       |
| Redis                                      | 6.2.24         | everything but the relay                   | the relay, which needs Redis 7                                        |
| Redis, a restricted user, without `CONFIG` | 7.4.11         | everything                                 |                                                                       |
| Redis Cluster, 3 primaries, 3 replicas     | 7.4.11, 8.12.2 | everything, with failovers and moved slots | flows over queues without a common tag, in one store                  |
| Redis with 3 sentinels, 2 replicas         | 7.4.11         | everything, with failovers                 |                                                                       |
| Valkey                                     | 8.1.13, 9.2.2  | everything                                 |                                                                       |
| Valkey cluster, the same                   | 9.2.2          | everything, with failovers and moved slots | flows over queues without a common tag, in one store                  |
| Valkey with 3 sentinels                    | 9.2.2          | everything, with failovers                 |                                                                       |
| Dragonfly, with `--lock_on_hashtags`       | 2.2.1          | everything, with `isCluster: true`         | flows over queues without a common tag, in one store                  |
| KeyDB                                      | 6.3.4          |                                            | the server itself hung during the specs, and answered no `PING` after |

Dragonfly refuses scripts that touch keys which they do not declare, unless it runs with `--lock_on_hashtags` as above, and
`RedisBackend.layer({ isCluster: true, hashTag })`. With `--default_lua_flags=allow-undeclared-keys` flows need no tag, and adding
jobs is 15 to 20 times slower. TLS was tried on one Redis 7 with both clients. **Not tried**: any managed service (ElastiCache,
MemoryDB, Upstash, Redis Cloud and others), Redis Cluster over TLS, moving a slot at once, and failovers of Dragonfly. Those that
offer the cluster protocol need `RedisCluster`, and their user the permissions above.
