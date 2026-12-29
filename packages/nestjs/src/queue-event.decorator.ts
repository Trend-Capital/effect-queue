import type { QueueEvent, QueueEventType } from '@trendcapital/effect-queue';
import { markMethod } from './method-mark.util.ts';
import type { MethodMarker } from './method-mark.util.ts';
import type { QueueReference } from './token.util.ts';

const QUEUE_EVENT_KEY = 'effect-queue:queue-event';

export type QueueEventMark = { readonly group: QueueReference; readonly type: `${QueueEventType}` };

/**
 * Calls the method for each event of this type on the queue, whatever process it comes from, with the `QueueEvent`. It goes on
 * a method of any provider or controller that is a singleton.
 *
 * ```ts
 * @OnQueueEvent(Work, 'completed')
 * public async onCompleted({ jobId }: QueueEvent): Promise<void> { ... }
 * ```
 *
 * Every instance of the app gets every event from when it has started. The events of a queue come one at a time, in order: the
 * next one waits until all methods are done with this one. What a method throws is logged. An event that comes while no
 * instance runs is missed, so what must happen belongs in a job.
 */
export function OnQueueEvent(group: QueueReference, type: `${QueueEventType}`): MethodMarker<[event: QueueEvent]> {
  const mark: QueueEventMark = { group, type };
  return markMethod(QUEUE_EVENT_KEY, mark);
}

export { QUEUE_EVENT_KEY };
