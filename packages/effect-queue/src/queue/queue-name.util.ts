import { isReporterQueue, isStandInQueue } from '../backend/link.util.ts';

export const MAX_QUEUE_NAME_LENGTH = 255;

// oxlint-disable-next-line no-control-regex -- control characters are what this looks for
const CONTROL_CHARACTER = /[\u0000-\u001f\u007f]/;

/**
 * Why `name` cannot name a queue, or undefined when it can. A name has to be storable by every backend and must not
 * reach into another queue's keys: the Redis backend wraps it in braces, which a brace in the name would close early.
 */
export function invalidQueueName(name: string): string | undefined {
  if (typeof name !== 'string' || name.length === 0) {
    return 'name must be a non-empty string';
  }
  if (name.length > MAX_QUEUE_NAME_LENGTH) {
    return `name must be at most ${MAX_QUEUE_NAME_LENGTH} characters, got ${name.length}`;
  }
  if (isStandInQueue(name) || isReporterQueue(name)) {
    return `name must not begin with ${name.slice(0, name.indexOf('/') + 1)}, which is for queues of effect-queue itself`;
  }
  if (!name.isWellFormed()) {
    return 'name must be a well-formed string';
  }
  if (CONTROL_CHARACTER.test(name)) {
    return 'name must not contain control characters';
  }
  if (name.includes('{') || name.includes('}')) {
    return 'name must not contain { or }';
  }
  return undefined;
}
