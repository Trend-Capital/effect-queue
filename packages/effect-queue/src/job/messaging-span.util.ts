/** `messaging.system.name` on every span: the name that OpenTelemetry has none of its own for. */
const MESSAGING_SYSTEM = 'effect_queue';

/** What the span of a dispatch is made from. */
export type SentJobs = {
  /** Undefined for a batch that goes to several. */
  readonly queue: string | undefined;
  /** The only job, if the dispatch was not a batch. */
  readonly jobId?: string | undefined;
  /** How many jobs a batch has. */
  readonly count?: number | undefined;
  /** The job type's name, if every job has the same. */
  readonly jobName?: string | undefined;
};

type SpanAttributes = Readonly<Record<string, string | number>>;

/** The name of a span by OpenTelemetry's conventions for messaging: what is done, and to which queue. */
export function spanName(operation: 'send' | 'process', queue: string | undefined): string {
  return queue === undefined ? operation : `${operation} ${queue}`;
}

/** The attributes of a `send` span, by the same conventions. What they have no name for starts with `effect_queue.`. */
export function sendAttributes({ count, jobId, jobName, queue }: SentJobs): SpanAttributes {
  return {
    ...operationAttributes('send', queue),
    ...(jobId === undefined ? {} : { 'messaging.message.id': jobId }),
    ...(count === undefined ? {} : { 'messaging.batch.message_count': count }),
    ...(jobName === undefined ? {} : { 'effect_queue.job.name': jobName }),
  };
}

/** The attributes of a `process` span: one attempt at one job. */
export function processAttributes(
  queue: string,
  jobId: string,
  attempt: number,
  jobName: string | undefined,
): SpanAttributes {
  return {
    ...operationAttributes('process', queue),
    'messaging.message.id': jobId,
    'effect_queue.job.attempt': attempt,
    ...(jobName === undefined ? {} : { 'effect_queue.job.name': jobName }),
  };
}

function operationAttributes(operation: 'send' | 'process', queue: string | undefined): SpanAttributes {
  return {
    'messaging.system.name': MESSAGING_SYSTEM,
    'messaging.operation.name': operation,
    'messaging.operation.type': operation,
    ...(queue === undefined ? {} : { 'messaging.destination.name': queue }),
  };
}
