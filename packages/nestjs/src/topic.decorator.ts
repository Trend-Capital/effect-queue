import type { RelayGap, RelayMessage, Topic, TopicSchema } from '@trendcapital/effect-queue/relay';
import { markMethod } from './method-mark.util.ts';
import type { MethodMarker } from './method-mark.util.ts';

const TOPIC_KEY = 'effect-queue:topic';

type AnyTopic = Topic.Topic<never, TopicSchema, never>;

export type TopicMark = { readonly topic: AnyTopic; readonly event: 'Message' | 'Gap' };

/**
 * Calls the method for each message of the topic, whatever process it comes from, with the `RelayMessage`. It goes on a method of
 * any provider or controller that is a singleton.
 *
 * ```ts
 * @OnTopic(CacheChanged)
 * public onCacheChanged({ params }: RelayMessage<{ key: string }, null>): void { ... }
 * ```
 *
 * The first messages are the retained values of the topic. The messages of a topic come one at a time, in order: the next one
 * waits until all methods are done with this one. What a method throws is logged.
 */
export function OnTopic<Params, P extends TopicSchema, Open extends keyof Params>(
  topic: Topic.Topic<Params, P, Open>,
): MethodMarker<[message: RelayMessage<Params, P['Type']>]> {
  return mark(topic, 'Message');
}

/**
 * Calls the method when messages of the topic may have been missed: this process was out of touch with the store for too long, or
 * its methods too slow. A cache that `@OnTopic` keeps up to date has to be read anew then. Without it a gap is logged.
 */
export function OnTopicGap<Params, P extends TopicSchema, Open extends keyof Params>(
  topic: Topic.Topic<Params, P, Open>,
): MethodMarker<[gap: RelayGap]> {
  return mark(topic, 'Gap');
}

function mark<Event>(topic: object, event: TopicMark['event']): MethodMarker<[event: Event]> {
  // The parameters and the payload were matched with those of the method, and do not matter any more.
  const value: TopicMark = { topic: topic as AnyTopic, event };
  return markMethod(TOPIC_KEY, value);
}

export { TOPIC_KEY };
