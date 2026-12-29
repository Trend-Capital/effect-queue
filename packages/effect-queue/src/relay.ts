// `@trendcapital/effect-queue/relay`: messages and leases between processes. Its stores for Redis and Postgres are in `@trendcapital/effect-queue/redis`
// and `@trendcapital/effect-queue/postgres`, so that this entry loads neither.
export { Relay } from './relay/relay.service.ts';
export type { RelayOptions, RelayShape } from './relay/relay.service.ts';
export type {
  Lease,
  LeaseOptions,
  RelayEvent,
  RelayGap,
  RelayMessage,
  RelayStream,
  RelayUnreadable,
  SubscribeOptions,
} from './relay/relay.type.ts';
export * as Topic from './relay/topic.definition.ts';
export type { TopicOptions, TopicParams, TopicSchema } from './relay/topic.definition.ts';
export { LeaseHeldError, LeaseLostError } from './relay/lease.relay.ts';
export * as MemoryRelay from './relay/relay-store.memory.ts';
export { RelayError, RelayStore } from './relay/relay-store.service.ts';
export type {
  LeaseAnswer,
  NewRelayMessage,
  RelayChange,
  RelayConnection,
  RelayConnectOptions,
  RelayInbound,
  RelayLeaseRecord,
  RelayNode,
  RelayRecord,
  RelayStoreShape,
} from './relay/relay-store.service.ts';
