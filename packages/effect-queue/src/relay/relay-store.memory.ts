import { Clock, Effect, Layer } from 'effect';
import { RelayStore } from './relay-store.service.ts';
import type {
  LeaseAnswer,
  RelayConnectOptions,
  RelayLeaseRecord,
  RelayRecord,
  RelayStoreShape,
} from './relay-store.service.ts';
import { patternRegex } from './topic.util.ts';

/** How many steps on a namespace there are between two looks for values that expired and that nobody asks for. */
const EXPIRE_EVERY = 1_000;

type Node = RelayConnectOptions & { readonly id: string; readonly connectedAt: number; readonly patterns: Set<string> };
type Lease = Omit<RelayLeaseRecord, 'expiresAt'> & { readonly owner: string; expiresAt: number };

type Namespace = {
  steps: number;
  lastId: number;
  readonly nodes: Set<Node>;
  readonly retained: Map<string, { readonly record: RelayRecord; readonly expiresAt: number }>;
  readonly leases: Map<string, Lease>;
};

/** A `RelayStore` in this process, for tests and for programs of one process. All relays built on one layer share it. */
export const layer: Layer.Layer<RelayStore> = Layer.sync(RelayStore, makeMemoryStore);

function makeMemoryStore(): RelayStoreShape {
  const namespaces = new Map<string, Namespace>();

  /** Runs `step` at once, with nothing in between, on the namespace and the time. */
  function atomically<A>(name: string, step: (namespace: Namespace, now: number) => A): Effect.Effect<A> {
    return Effect.map(Clock.currentTimeMillis, (now) => {
      let namespace = namespaces.get(name);
      if (namespace === undefined) {
        namespace = { steps: 0, lastId: 0, nodes: new Set(), retained: new Map(), leases: new Map() };
        namespaces.set(name, namespace);
      }
      namespace.steps++;
      if (namespace.steps % EXPIRE_EVERY === 0) {
        expire(namespace.retained, now);
        expire(namespace.leases, now);
      }
      return step(namespace, now);
    });
  }

  function nextId(namespace: Namespace): number {
    namespace.lastId++;
    return namespace.lastId;
  }

  function matching({ retained }: Namespace, pattern: string, now: number): ReadonlyArray<RelayRecord> {
    expire(retained, now);
    const regex = new RegExp(patternRegex(pattern));
    return [...retained.values()]
      .filter(({ record }) => regex.test(record.topic))
      .map(({ record }) => record)
      .toSorted((a, b) => (a.topic < b.topic ? -1 : 1));
  }

  return {
    publish: (name, messages) =>
      atomically(name, (namespace, now) =>
        messages.map(({ data, retainMs, topic }) => {
          const record: RelayRecord = { id: nextId(namespace), at: now, topic, data, isRetained: retainMs > 0 };
          if (retainMs > 0) {
            namespace.retained.set(topic, { record, expiresAt: now + retainMs });
          }
          for (const node of namespace.nodes) {
            // A copy, because each process keeps what it decoded with the message.
            node.onEvent({ _tag: 'Message', record: { ...record } });
          }
          return record.id;
        }),
      ),

    connect: (name, options) =>
      Effect.gen(function* () {
        const node = yield* Effect.acquireRelease(
          atomically(name, (namespace, now) => {
            const created: Node = { ...options, id: crypto.randomUUID(), connectedAt: now, patterns: new Set() };
            namespace.nodes.add(created);
            return created;
          }),
          (created) =>
            atomically(name, ({ nodes }) => {
              nodes.delete(created);
            }),
        );
        return {
          change: (changes) =>
            atomically(name, (namespace, now) => {
              for (const change of changes) {
                if (change.type === 'unsubscribe') {
                  node.patterns.delete(change.pattern);
                  continue;
                }
                node.patterns.add(change.pattern);
                node.onEvent({
                  _tag: 'Subscribed',
                  token: change.token,
                  asOf: namespace.lastId,
                  retained: matching(namespace, change.pattern, now),
                });
              }
            }),
        };
      }),

    getRetained: (name, pattern) => atomically(name, (namespace, now) => matching(namespace, pattern, now)),
    deleteRetained: (name, topic) =>
      atomically(name, ({ retained }, now) => {
        expire(retained, now);
        return retained.delete(topic);
      }),
    getNodes: (name) =>
      atomically(name, ({ nodes }) =>
        [...nodes].map((node) => ({
          id: node.id,
          name: node.name,
          connectedAt: node.connectedAt,
          patterns: [...node.patterns],
        })),
      ),

    acquireLease: (name, lease, { holder, owner, ttlMs }) =>
      atomically(name, (namespace, now): LeaseAnswer => {
        expire(namespace.leases, now);
        const current = namespace.leases.get(lease);
        if (current !== undefined && current.owner !== owner) {
          return { _tag: 'Held', expiresInMs: current.expiresAt - now, holder: current.holder };
        }
        const token = current?.token ?? nextId(namespace);
        namespace.leases.set(lease, { name: lease, token, holder, owner, expiresAt: now + ttlMs });
        return { _tag: 'Granted', token };
      }),
    renewLease: (name, lease, owner, ttlMs) =>
      atomically(name, ({ leases }, now) => {
        expire(leases, now);
        const current = leases.get(lease);
        if (current?.owner !== owner) {
          return false;
        }
        current.expiresAt = now + ttlMs;
        return true;
      }),
    releaseLease: (name, lease, owner) =>
      atomically(name, ({ leases }, now) => {
        expire(leases, now);
        return leases.get(lease)?.owner === owner && leases.delete(lease);
      }),
    getLeases: (name) =>
      atomically(name, ({ leases }, now) => {
        expire(leases, now);
        return [...leases.values()].map(({ expiresAt, holder, name: lease, token }) => ({
          name: lease,
          token,
          holder,
          expiresAt,
        }));
      }),
  };
}

function expire(entries: Map<string, { readonly expiresAt: number }>, now: number): void {
  for (const [key, { expiresAt }] of entries) {
    if (expiresAt <= now) {
      entries.delete(key);
    }
  }
}
