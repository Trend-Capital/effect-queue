import { Effect } from 'effect';
import type { Redis } from 'effect/persistence';
import { packTags, unpackMetadata } from '../../job/job-metadata.util.ts';
import type { JobTags } from '../../job/job-metadata.util.ts';
import { packJobOptions, unpackJobOptions } from '../../job/job-options-codec.util.ts';
import type { ChildWait, JobRecord, Retention, StoredJobOptions } from '../../job/job.type.ts';
import { JobState } from '../../job/job.type.ts';
import { slotOf } from '../../redis/hash-slot.util.ts';
import { dueCode, whole } from '../backend.util.ts';
import { isReporterQueue, isStandInQueue } from '../link.util.ts';
import { QueueBackendError } from '../queue-backend.service.ts';
import type { NewJob } from '../queue-backend.service.ts';
import type { RetentionArgs } from '../redis.lua.ts';

/** Between a job's options and its tags. */
export const TAGS = ';tags=';

/** Where the keys of queues are on a server that lets a script touch those of one hash slot only. */
export type RedisLayout = {
  readonly isCluster: boolean;
  readonly hashTag: ((queue: string) => string | undefined) | undefined;
};

export type RedisInternals = ReturnType<typeof makeRedisInternals>;

/** What the backend and its slices are built from. The Lua they share is in `redis.lua.ts`. */
export function makeRedisInternals(
  redis: Redis.Redis['Service'],
  { hashTag, isCluster, rootPrefix }: RedisLayout & { readonly rootPrefix: string },
) {
  // On a cluster, the first braces in a key decide its slot. So all keys of a queue are in one, and queues with the same
  // hash tag share it.
  const prefixOf = (queue: string) => {
    const tag = hashTag?.(queue);
    if (tag === undefined) {
      return `${rootPrefix}:{${queue}}:`;
    }
    if (tag === '' || /[{}]/.test(tag)) {
      throw new Error(`The hash tag of queue "${queue}" is empty or has a brace: "${tag}"`);
    }
    return `${rootPrefix}:{${tag}}{${queue}}:`;
  };

  /** Fails if a script cannot reach the keys of all these queues, before anything is written. */
  const checkTogether = (queues: ReadonlyArray<string>): Effect.Effect<void, QueueBackendError> => {
    const [first, ...others] = hashTag === undefined && !isCluster ? [] : new Set(queues);
    if (first === undefined) {
      return Effect.void;
    }
    const prefix = prefixOf(first);
    const stranger = others.find((queue) => {
      const other = prefixOf(queue);
      // A script makes the prefix of another queue from its own, by the name in the last braces.
      return rootOf(other) !== rootOf(prefix) || (isCluster && slotOf(other) !== slotOf(prefix));
    });
    return stranger === undefined
      ? Effect.void
      : Effect.fail(
          new QueueBackendError({
            message:
              `The queues "${first}" and "${stranger}" are in different hash slots, so a flow cannot have jobs on both. ` +
              (isLinkQueue(first) || isLinkQueue(stranger)
                ? 'In a store that is linked to others, a flow and the queues that begin with "~" need the same tag'
                : 'Give them the same tag') +
              ' with the `hashTag` option of RedisBackend.layer',
            isPermanent: true,
          }),
        );
  };

  function run<A, R>(
    effect: Effect.Effect<A, Redis.RedisError, R>,
    action: string,
  ): Effect.Effect<A, QueueBackendError, R> {
    return Effect.mapError(
      effect,
      (error) => new QueueBackendError({ message: `Redis backend failed to ${action}`, cause: error.cause }),
    );
  }

  return { redis, rootPrefix, isCluster, prefixOf, checkTogether, run };
}

function isLinkQueue(queue: string): boolean {
  return isStandInQueue(queue) || isReporterQueue(queue);
}

function rootOf(prefix: string): string {
  return prefix.slice(0, prefix.lastIndexOf('{'));
}

/**
 * What a job's `meta` ends in: its options and then its tags, if it has any. They go together so that whatever stores or
 * replaces a job, or keeps a dispatch for later, does so with both.
 */
export function packStored(job: NewJob): string {
  return packJobOptions(job.options) + packStoredTags(job);
}

export function packStoredTags(tags: JobTags): string {
  return tags.metadata === undefined && tags.name === undefined ? '' : TAGS + packTags(tags);
}

/** A job's priority and whether it is last-in, first-out as one number, which is below zero for one that is. */
export function priorityCode({ isLifo, priority }: Pick<NewJob, 'priority' | 'isLifo'>): number {
  return isLifo === true ? -1 - Math.floor(priority) : Math.floor(priority);
}

/** The most jobs that a script gets as arguments. JavaScript cannot call the client with many more, nor Redis take them. */
const MAX_JOBS_AS_ARGS = 5_000;

/**
 * Ten script arguments per job, in the order the `addJobs` Lua function reads them. Those of very many jobs are one argument:
 * a JSON array with all of them as text, after an empty one.
 */
export function jobArgs(jobs: ReadonlyArray<NewJob>): ReadonlyArray<string | number> {
  const args = jobs.flatMap((job) => [
    job.id,
    job.data,
    packStored(job),
    priorityCode(job),
    dueCode(job),
    job.traceContext ?? '',
    job.deduplication?.id ?? '',
    job.deduplication?.mode ?? '',
    whole(job.deduplication?.ttlMs ?? 0),
    job.deduplication?.isExtended === true ? 1 : 0,
  ]);
  return jobs.length <= MAX_JOBS_AS_ARGS ? args : ['', JSON.stringify(args.map(String))];
}

export function retentionArgs(retention: Retention): RetentionArgs {
  if (retention === true) {
    return ['remove', -1, -1];
  }
  if (retention === false) {
    return ['keep', -1, -1];
  }
  const count = retention.count === undefined ? -1 : Math.max(0, Math.floor(retention.count));
  const age = retention.age === undefined ? -1 : whole(retention.age);
  return ['limit', count, age];
}

export function toFieldMap(fields: ReadonlyArray<unknown>): Map<string, string> {
  const map = new Map<string, string>();
  for (let i = 0; i + 1 < fields.length; i += 2) {
    map.set(String(fields[i]), String(fields[i + 1]));
  }
  return map;
}

/** The key of a wait, as the scripts take it: without the characters that they put between fields. */
export function packWaitKey(key: string): string {
  return encodeURIComponent(key.toWellFormed());
}

/** Reads the waits of a job, a line for each: the first place, the number of children, then the key. */
function parseWaits(waits: string): ReadonlyArray<ChildWait> {
  return waits.split('\n').map((wait) => {
    const [from, count, key = ''] = wait.split(';');
    return { key: decodeURIComponent(key), from: Number(from), count: Number(count) };
  });
}

/** The options read last. Most jobs of a queue have the same ones. */
let lastOptions: { readonly packed: string; readonly options: StoredJobOptions } | undefined;

export function parseOptions(packed: string): StoredJobOptions {
  if (lastOptions?.packed !== packed) {
    lastOptions = { packed, options: unpackJobOptions(packed) };
  }
  return lastOptions.options;
}

export function parseJob(fields: ReadonlyArray<unknown>): JobRecord {
  const map = toFieldMap(fields);
  const text = (field: string) => map.get(field);
  const number = (field: string) => Number(map.get(field) ?? 0);
  const optionalNumber = (field: string) => (map.has(field) ? Number(map.get(field)) : undefined);
  const [, priority, , createdAt, stored = ''] = /^(\d+);(-?\d+);(\d+);(.*)$/s.exec(text('meta') ?? '') ?? [];
  const tagsAt = stored.indexOf(TAGS);
  return {
    id: text('id') ?? '',
    data: text('data') ?? 'null',
    state: (text('state') ?? JobState.WAITING) as JobState,
    priority: Number(priority),
    options: parseOptions(tagsAt === -1 ? stored : stored.slice(0, tagsAt)),
    attemptsMade: number('made'),
    attemptsStarted: number('started'),
    stalledCount: number('stalls'),
    createdAt: Number(createdAt),
    processAt: optionalNumber('processAt'),
    processedAt: optionalNumber('processedAt'),
    finishedAt: optionalNumber('finishedAt'),
    result: text('result'),
    failedReason: text('failedReason'),
    error: text('error'),
    progress: text('progress'),
    traceContext: text('trace'),
    deduplicationId: text('dedup'),
    metadata: tagsAt === -1 ? undefined : unpackMetadata(stored.slice(tagsAt + TAGS.length)),
    parent: map.has('parentQueue') ? { queue: text('parentQueue') ?? '', id: text('parentId') ?? '' } : undefined,
    waits: map.has('waits') ? parseWaits(text('waits') ?? '') : undefined,
  };
}
