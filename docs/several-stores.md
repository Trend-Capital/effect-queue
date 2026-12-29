# Several stores

A program can keep some queues in another store than the rest: orders in Postgres, where they are dispatched in the
transaction that makes them, and emails in Redis. Name the other store, and bind queues to it:

<!-- check
const program = Effect.void;
-->

```ts
import { QueueStore } from '@trendcapital/effect-queue';

const Emails = QueueStore.named('emails');

const OrderQueue = JobQueue.define({ name: 'order-ship', payload: Order }); // in the default store
const EmailQueue = JobQueue.define({ name: 'email-send', payload: Email, store: Emails });

const Stores = Layer.merge(
  PostgresBackend.layer(), // the default store
  QueueStore.layer(Emails, RedisBackend.layer()),
);

program.pipe(Effect.provide(Stores), Effect.provide(PostgresClient), Effect.provide(RedisClient));
```

- Whatever uses `EmailQueue`, a dispatch as much as a worker, requires `Emails` where it otherwise requires `QueueBackend`.
  So a missing layer is a type error, and a program with one store has nothing to do with any of this.
- `JobQueue.group` takes a `store` too. Schedules, flows, leases and sandboxes go by the store of their queue.
- A store is known by its name: call it the same in every program that uses it.
- A handler that is typed on its own names the store of its job, for `runChildren`:
  `(job: JobContext<Email, typeof Emails.Identifier>) => …`.
- `QueueWorkflowEngine` uses the default store. So does `QueueMonitor`, unless you provide it
  another: `QueueMonitor.overviews().pipe(Effect.provideServiceEffect(QueueBackend, Emails))`.
- A [flow](flows.md) can have its jobs in several stores, with a `StoreLink`.

## Flows over several stores

A job can wait for jobs in another store. The types then ask for a `StoreLink` between the two:

<!-- check
const Emails = QueueStore.named('emails');
const OrderQueue = JobQueue.define({ name: 'order-ship', payload: Order });
const EmailQueue = JobQueue.define({ name: 'email-send', payload: Email, store: Emails });
const Stores = Layer.merge(PostgresBackend.layer(), QueueStore.layer(Emails, RedisBackend.layer()));
-->

```ts
import { JobFlow, QueueBackend, StoreLink } from '@trendcapital/effect-queue';

const placeOrder = JobFlow.dispatch(
  JobFlow.job(OrderQueue, order, { children: [JobFlow.job(EmailQueue, email)] }), // EmailQueue is in Emails
);

const Link = StoreLink.layer([QueueBackend, Emails]).pipe(Layer.provideMerge(Stores));

placeOrder.pipe(Effect.provide(Link), Effect.provide(PostgresClient), Effect.provide(RedisClient));
```

- **The dispatch stays one atomic step, in the store of the root**, and on Postgres a part of your transaction. That step also
  stores what the other store is to know. `StoreLink.layer` takes it there and brings the outcomes back.
- `StoreLink.layer` does that for all programs, so one that runs is enough and any number may. They need no leader. A program that only
  dispatches, and may not even reach the other store, takes `StoreLink.layerDispatchOnly([QueueBackend, Emails])`.
- **A child is added once and its outcome counts once**, whatever crashes, is cut off or stops for an hour. A parent never runs before
  its children are done.
- **How late.** Usually 2 to 12 ms each way. After a crash of the program at the worst moment, about a minute. A store that is down
  holds up only the flows that need it, and they go on within 15 seconds of its return.
- `runChildren`, all of `onFailure`, `getChildren`, `getFlow`, `retryJob` on the child, and `cancel` with `children: true` work as
  in one store, a moment later. `getFlow` goes on into the other stores with `StoreLink.layer`.

What is different:

- If the id of a child exists in the other store, the dispatch cannot know. The child then counts as failed, as its `onFailure` says,
  and the job that has the id is left alone.
- The `failedReason` of a parent says where the child was: `child job <id> on email-send in the store emails failed: <reason>`.
- A child that was sent counts as one that runs, because its parent's store cannot know better: `removeUnprocessedChildren` leaves it, and
  `remove(id, { children: true })` removes nothing. Cancel the flow first.
- A child that is retried reports again for up to seven days after it failed. Its failed parent goes on when it has completed, and
  not already when it is retried.
- `job.record.parent` of such a child is a job of the link's own, on a queue that begins with `~for/`. The children that are on their
  way are on `~to/<store>` in the store of the parents: `QueueMonitor` shows how many.
- **Give each store one name in every program that shares it.** The link finds its work by the names.
- If a store loses its data, the children there that had not ended are added again. A `MemoryBackend` loses it with every restart, so link
  one only in a program of which one copy runs.
- Upgrade every process first. An older one that cancels a flow does not cancel the children in other stores.
- `JobFlow.dispatchMany` takes only roots in one store. A `JobStep` of a workflow has to be in the default store.
- On Redis the link keeps two connections open to each store for each other store.
