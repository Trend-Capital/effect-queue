// `@trendcapital/effect-queue-nestjs/relay`: publish and subscribe between processes, and leases. Kept off the root entry, which most apps need alone.
export { RelayModule } from './relay.module.ts';
export type { RelayModuleOptions } from './relay.module.ts';
export { RelayService } from './relay.service.ts';
export type { HeldRelayLease, PromiseRelayLease, RelaySubscription } from './relay.service.ts';
export { OnTopic, OnTopicGap } from './topic.decorator.ts';
