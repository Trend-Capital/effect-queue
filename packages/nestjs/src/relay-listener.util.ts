import { Relay } from '@trendcapital/effect-queue/relay';
import type { RelayEvent } from '@trendcapital/effect-queue/relay';
import { Effect } from 'effect';
import type { EventSource } from './event-source.type.ts';
import type { ProviderLookup } from './provider-lookup.service.ts';
import { TOPIC_KEY } from './topic.decorator.ts';
import type { TopicMark } from './topic.decorator.ts';

/** The topics that methods of the app listen to with `@OnTopic` and `@OnTopicGap`. */
export function relaySources(providers: ProviderLookup): ReadonlyArray<EventSource<RelayEvent<never, unknown>>> {
  const byTopic = Map.groupBy(providers.markedMethods<TopicMark>(TOPIC_KEY), ({ mark }) => mark.topic);
  return [...byTopic].map(([topic, methods]) => {
    const { pattern } = topic;
    const hasGapListener = methods.some(({ mark }) => mark.event === 'Gap');
    return {
      name: `topic ${pattern}`,
      open: Relay.use((relay) => relay.subscribe(topic)),
      listeners: methods.map(({ call, mark, name }) => ({
        description: `@On${mark.event === 'Gap' ? 'TopicGap' : 'Topic'} ${name}`,
        accepts: (event) => event._tag === mark.event,
        call,
      })),
      onEvent: (event) =>
        event._tag === 'Unreadable'
          ? Effect.logWarning(
              'A message does not fit the schema of its topic, so nobody is told of it',
              event.error,
            ).pipe(Effect.annotateLogs({ topic: event.topic }))
          : event._tag === 'Gap' && !hasGapListener
            ? Effect.logWarning('Messages of a topic may have been missed').pipe(
                Effect.annotateLogs({ topic: pattern, reason: event.reason }),
              )
            : Effect.void,
    };
  });
}
