import { Effect } from 'effect';
import type { Redis } from 'effect/persistence';
import { packTags, unpackMetadata } from '../../job/job-metadata.util.ts';
import type { JobTags } from '../../job/job-metadata.util.ts';
import { packJobOptions, unpackJobOptions } from '../../job/job-options-codec.util.ts';
import type { ChildWait, JobRecord, Retention, StoredJobOptions } from '../../job/job.type.ts';
import { JobState } from '../../job/job.type.ts';
import { dueCode } from '../backend.util.ts';
import { QueueBackendError } from '../queue-backend.service.ts';
import type { NewJob } from '../queue-backend.service.ts';
import type { RetentionArgs } from '../redis.lua.ts';

/** Between a job's options and its tags. */
export const TAGS = ';tags=';

export type RedisInternals = ReturnType<typeof makeRedisInternals>;

/** What the backend and its slices are built from. The Lua they share is in `redis.lua.ts`. */
export function makeRedisInternals(redis: Redis.Redis['Service'], rootPrefix: string) {
  // The braces form a hash tag, so a queue's keys would share a slot on a cluster.
  const prefixOf = (queue: string) => `${rootPrefix}:{${queue}}:`;

  function run<A, R>(
    effect: Effect.Effect<A, Redis.RedisError, R>,
    action: string,
  ): Effect.Effect<A, QueueBackendError, R> {
    return Effect.mapError(
      effect,
      (error) => new QueueBackendError({ message: `Redis backend failed to ${action}`, cause: error.cause }),
    );
  }

  return { redis, rootPrefix, prefixOf, run };
}

/**
 * Scripts pass these values to Redis commands that only take integers, and a script that errors partway is not
 * rolled back. So every number is made a whole, non-negative value before it reaches Lua.
 */
export function whole(value: number): number {
  return Number.isFinite(value) ? Math.max(0, Math.ceil(value)) : 0;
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

/** Ten script arguments per job, in the order the `addJobs` Lua function reads them. */
export function jobArgs(jobs: ReadonlyArray<NewJob>): ReadonlyArray<string | number> {
  return jobs.flatMap((job) => [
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
