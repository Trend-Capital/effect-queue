import { Duration, Effect, Exit, Layer, Option, Scope, Stream } from 'effect';
import type { Fiber } from 'effect';
import { Redis } from 'effect/persistence';
import type { QueueEvent, QueueEventType } from '../job/job.type.ts';
import { JobState } from '../job/job.type.ts';
import { IsRedisCluster } from '../redis/cluster-mode.service.ts';
import { stalledReason } from './backend.util.ts';
import type { AttemptNote } from './contract/history.type.ts';
import type { ResultOperations } from './contract/results.type.ts';
import { packNote } from './history.util.ts';
import { LockLostError, QueueBackend, QueueBackendError } from './queue-backend.service.ts';
import type { ClaimResult, QueueBackendShape, StateGroupPage } from './queue-backend.service.ts';
import * as Lua from './redis.lua.ts';
import type { ClaimArgs, SettlementArgs } from './redis.lua.ts';
import { cancelOperations } from './redis/cancel.redis.ts';
import { controlOperations } from './redis/control.redis.ts';
import { copyOperations } from './redis/copy.redis.ts';
import { countOperations } from './redis/counts.redis.ts';
import { makeRedisFlows } from './redis/flow.redis.ts';
import { historyOperations } from './redis/history.redis.ts';
import { jobArgs, makeRedisInternals, parseJob, retentionArgs, toFieldMap, whole } from './redis/internal.redis.ts';
import type { RedisInternals } from './redis/internal.redis.ts';
import { limitOperations } from './redis/limits.redis.ts';
import { linkOperations } from './redis/link.redis.ts';
import { overviewOperations } from './redis/overview.redis.ts';
import { registerQueues } from './redis/register.redis.ts';
import { resultOperations } from './redis/results.redis.ts';
import { scheduleOperations } from './redis/schedule.redis.ts';
import { searchOperations } from './redis/search.redis.ts';
import { wakeOperations } from './redis/wake.redis.ts';
import { workerOperations } from './redis/workers.redis.ts';
import { defaultOrder } from './search.util.ts';

const EVENT_BLOCK_MS = 5_000;
/** Jobs and state groups deleted by one `obliterate` script: about a millisecond of the server's time. */
const OBLITERATE_BATCH = 500;
/** Jobs settled by one script: about a millisecond of the server's time. */
const SETTLE_BATCH = 100;
/** How often a batch lets other fibers go first, to give a worker the time to ask for its next jobs. */
const BATCH_YIELDS = 4;
const EVENT_BATCH = 100;
/** State groups looked at by one `listState` script. */
const STATE_SCAN = 1_000;
const EVENT_RETRY_DELAY = Duration.seconds(1);
/** How long after the end of a blocking read its reply may take, before its connection counts as dead. */
const REPLY_GRACE_MS = 5_000;
/** A stream entry id: milliseconds, optionally with a sequence. */
const EVENT_ID = /^\d+(-\d+)?$/;

export type RedisBackendOptions = {
  /** Prepended to every key. Defaults to `eq`. With a hash tag in it, as `{eq}`, all queues are in one slot of a cluster. */
  readonly prefix?: string | undefined;
  /**
   * Puts queues in one hash slot of a cluster by giving them the same tag, or undefined to leave a queue in its own. The jobs
   * of a flow have to be on queues in one slot. The tag is part of the keys, so every process has to use the same ones, and
   * a queue that gets another one starts out empty.
   */
  readonly hashTag?: ((queue: string) => string | undefined) | undefined;
  /**
   * Whether scripts can only touch the keys of one hash slot. `RedisCluster.layer` tells the backend so itself. Set it for a
   * cluster client of your own, and for Dragonfly with `--lock_on_hashtags`.
   */
  readonly isCluster?: boolean | undefined;
};

/**
 * `QueueBackend` on Effect's portable `Redis` service. Provide `BunRedis.layer` (from `@effect/platform-bun`) or
 * `NodeRedis.layer` (from `@effect/platform-node`) to choose the client.
 *
 * Each worker's blocking wait and each event stream holds one connection from `Redis.reserve`, so size the client's
 * `maxConnections` (default 10) to cover them. All waits for results of the process share one subscription, which is a
 * connection of its own.
 */
export function layer(options: RedisBackendOptions = {}): Layer.Layer<QueueBackend, never, Redis.Redis> {
  return Layer.effect(
    QueueBackend,
    Effect.gen(function* () {
      const internals = makeRedisInternals(yield* Redis.Redis, {
        rootPrefix: options.prefix ?? 'eq',
        hashTag: options.hashTag,
        isCluster: options.isCluster ?? (yield* IsRedisCluster),
      });
      return registerQueues({ ...makeRedisBackend(internals), ...(yield* resultOperations(internals)) }, internals);
    }),
  );
}

function makeRedisBackend(internals: RedisInternals): Omit<QueueBackendShape, keyof ResultOperations> {
  const { prefixOf, redis, run } = internals;
  const flows = makeRedisFlows(internals);

  /** What waits to be sent, by queue. */
  const batches = new Map<string, Array<Settlement>>();

  /**
   * Settles a job together with the others that finish at about the same time, and with the claim that a worker sends for
   * the slots they leave. One script for all of them saves most of the work: for the server, the client and this process.
   */
  function settle(
    queue: string,
    action: string,
    state: JobState,
    jobId: string,
    args: SettlementArgs,
  ): Effect.Effect<JobState, QueueBackendError | LockLostError> {
    return Effect.withFiber((fiber) =>
      Effect.callback<JobState, QueueBackendError | LockLostError>((resume) => {
        const settlement = { args, jobId, state, action, resume };
        const waiting = batches.get(queue);
        if (waiting !== undefined) {
          waiting.push(settlement);
          return;
        }
        const batch = [settlement];
        batches.set(queue, batch);
        sendUnclaimed(queue, batch, fiber, BATCH_YIELDS);
      }),
    );
  }

  /** Sends a batch that no claim has taken along by the time the fibers that are ready have had `yields` turns. */
  function sendUnclaimed(
    queue: string,
    batch: ReadonlyArray<Settlement>,
    fiber: Fiber.Fiber<unknown, unknown>,
    yields: number,
  ): void {
    fiber.currentDispatcher.scheduleTask(() => {
      if (batches.get(queue) !== batch) {
        return;
      }
      if (yields > 1) {
        sendUnclaimed(queue, batch, fiber, yields - 1);
        return;
      }
      batches.delete(queue);
      Effect.runForkWith(fiber.context)(sendBatch(queue, batch, undefined));
    }, 0);
  }

  function sendBatch(
    queue: string,
    batch: ReadonlyArray<Settlement>,
    claim: PendingClaim | undefined,
  ): Effect.Effect<void> {
    if (batch.length <= SETTLE_BATCH) {
      return sendScript(queue, batch, claim);
    }
    // The claim goes with the last ones, so that it finds what all of them left behind. Scripts can overtake each other on a
    // pool of connections, so the last ones are those that stop claims: none may get by before the stop.
    const ordered = batch.toSorted((a, b) => rateLimitOf(a) - rateLimitOf(b));
    const sends = Array.from({ length: Math.ceil(batch.length / SETTLE_BATCH) }, (_, i) =>
      sendScript(
        queue,
        ordered.slice(i * SETTLE_BATCH, (i + 1) * SETTLE_BATCH),
        (i + 1) * SETTLE_BATCH >= batch.length ? claim : undefined,
      ),
    );
    return Effect.all(sends, { concurrency: 'unbounded', discard: true });
  }

  function sendScript(
    queue: string,
    settlements: ReadonlyArray<Settlement>,
    claim: PendingClaim | undefined,
  ): Effect.Effect<void> {
    return settleAndClaimScript(
      prefixOf(queue),
      settlements.map(({ args }) => args),
      claim?.args,
    ).pipe(
      // Whatever goes wrong, even a defect: a settlement without an answer would hold its job for ever.
      Effect.matchCause({
        onSuccess: (reply) => {
          settlements.forEach(({ jobId, resume, state }, i) => {
            const outcome = reply[i];
            resume(
              outcome === 0
                ? Effect.fail(new LockLostError({ jobId }))
                : Effect.succeed(outcome === 1 ? state : (String(outcome) as JobState)),
            );
          });
          claim?.resume(Effect.sync(() => parseClaim(reply[settlements.length])));
        },
        onFailure: (cause) => {
          for (const { action, resume } of settlements) {
            resume(run(Effect.failCause(cause), action));
          }
          claim?.resume(run(Effect.failCause(cause), 'claim jobs'));
        },
      }),
    );
  }

  const addScript = redis.eval(Lua.add);
  const settleAndClaimScript = redis.eval(Lua.settleAndClaim);
  const extendLocksScript = redis.eval(Lua.extendLocks);
  const updateProgressScript = redis.eval(Lua.updateProgress);
  const recoverStalledScript = redis.eval(Lua.recoverStalled);
  const getJobScript = redis.eval(Lua.getJob);
  const getJobsScript = redis.eval(Lua.getJobs);
  const getCountsScript = redis.eval(Lua.getCounts);
  const setPausedScript = redis.eval(Lua.setPaused);
  const obliterateScript = redis.eval(Lua.obliterate);
  const getStateGroupScript = redis.eval(Lua.getStateGroup);
  const putStateScript = redis.eval(Lua.putState);
  const listStateScript = redis.eval(Lua.listState);
  const removeStateScript = redis.eval(Lua.removeState);
  const getDeduplicationJobScript = redis.eval(Lua.getDeduplicationJob);
  const releaseDeduplicationScript = redis.eval(Lua.releaseDeduplication);

  return {
    time: () =>
      run(redis.send<ReadonlyArray<string | number>>('TIME'), 'read the clock').pipe(
        Effect.map(([seconds, micros]) => Number(seconds) * 1000 + Math.floor(Number(micros) / 1000)),
      ),

    add: (queue, jobs) => {
      if (jobs.length === 0) {
        return Effect.succeed([]);
      }
      return run(addScript(prefixOf(queue), jobArgs(jobs)), 'add jobs').pipe(
        Effect.map((reply) =>
          jobs.map((job, i) =>
            reply.length === 0
              ? { id: job.id, isDuplicate: false }
              : { id: String(reply[i * 2]), isDuplicate: Number(reply[i * 2 + 1]) === 1 },
          ),
        ),
      );
    },

    claim: (queue, { count = 1, limiter, lockMs, token }) =>
      Effect.suspend(() => {
        const args: ClaimArgs = [
          token,
          Math.max(1, whole(lockMs)),
          limiter === undefined ? 0 : Math.max(1, Math.floor(limiter.max)),
          limiter === undefined ? 0 : Math.max(1, whole(limiter.durationMs)),
          Math.max(1, Math.floor(count)),
        ];
        const batch = batches.get(queue) ?? [];
        batches.delete(queue);
        let answer: Effect.Effect<ClaimResult, QueueBackendError> = Effect.succeed({
          _tag: 'Empty',
          nextDelayedInMs: undefined,
        });
        const send = sendBatch(queue, batch, {
          args,
          resume: (result) => {
            answer = result;
          },
        }).pipe(Effect.andThen(Effect.suspend(() => answer)));
        // A claim that is interrupted must not take the settlements with it.
        return batch.length === 0 ? send : Effect.uninterruptible(send);
      }),

    waiter: (queue) =>
      Effect.map(run(redis.reserve, 'reserve a connection'), (connection) => ({
        await: (timeoutMs) =>
          run(
            connection.send('BLPOP', `${prefixOf(queue)}marker`, (Math.max(timeoutMs, 10) / 1000).toFixed(3)),
            'wait for work',
          ).pipe(Effect.asVoid),
      })),

    complete: (queue, { id, note, result, retention, token }) =>
      settle(queue, 'complete a job', JobState.COMPLETED, id, [
        ...noteArgs(note),
        'complete',
        id,
        token,
        result,
        ...retentionArgs(retention),
        '',
      ]),

    retry: (queue, { delayMs, id, isAttempt, note, rateLimitMs = 0, reason, token }) =>
      settle(queue, 'retry a job', whole(delayMs) > 0 ? JobState.DELAYED : JobState.WAITING, id, [
        ...noteArgs(note),
        'retry',
        id,
        token,
        reason ?? '',
        whole(delayMs),
        isAttempt ? 1 : 0,
        whole(rateLimitMs),
        '',
      ]),

    fail: (queue, { error = '', id, note, reason, retention, token }) =>
      settle(queue, 'fail a job', JobState.FAILED, id, [
        ...noteArgs(note),
        'fail',
        id,
        token,
        reason,
        ...retentionArgs(retention),
        error,
      ]),

    extendLocks: (queue, locks, lockMs) =>
      locks.length === 0
        ? Effect.succeed([])
        : run(
            extendLocksScript(
              prefixOf(queue),
              Math.max(1, whole(lockMs)),
              locks.flatMap((lock) => [lock.id, lock.token]),
            ),
            'extend locks',
          ).pipe(Effect.map((lost) => lost.map(String))),

    updateProgress: (queue, { id, progress, token }) =>
      run(updateProgressScript(prefixOf(queue), id, token, progress), 'update progress').pipe(
        Effect.flatMap((held) => (held === 1 ? Effect.void : Effect.fail(new LockLostError({ jobId: id })))),
      ),

    recoverStalled: (queue, { intervalMs, maxStalledCount }) =>
      run(
        recoverStalledScript(
          prefixOf(queue),
          Math.max(0, Math.floor(maxStalledCount)),
          Math.max(1, whole(intervalMs)),
          stalledReason(maxStalledCount),
        ),
        'recover stalled jobs',
      ).pipe(
        Effect.flatMap(([requeued, failed, cancelled, spawns]) =>
          Effect.as(flows.finishSpawns(queue, spawns.map(String)), {
            requeued: requeued.map(String),
            failed: failed.map(String),
            cancelled: cancelled.map(String),
          }),
        ),
      ),

    getJob: (queue, id) =>
      run(getJobScript(prefixOf(queue), id), 'read a job').pipe(
        Effect.map((fields) => (fields.length === 0 ? Option.none() : Option.some(parseJob(fields)))),
      ),

    getJobs: (queue, state, { limit, offset, order = defaultOrder(state) }) =>
      limit <= 0
        ? Effect.succeed([])
        : run(
            getJobsScript(
              prefixOf(queue),
              state,
              Math.max(0, Math.floor(offset)),
              Math.floor(limit),
              order !== defaultOrder(state),
            ),
            'list jobs',
          ).pipe(Effect.map((jobs) => jobs.map(parseJob))),

    getCounts: (queue) =>
      run(getCountsScript(prefixOf(queue)), 'count jobs').pipe(
        Effect.map(([waiting, delayed, active, completed, failed, waitingChildren, cancelled]) => ({
          [JobState.WAITING]: Number(waiting),
          [JobState.DELAYED]: Number(delayed),
          [JobState.ACTIVE]: Number(active),
          [JobState.COMPLETED]: Number(completed),
          [JobState.FAILED]: Number(failed),
          [JobState.WAITING_CHILDREN]: Number(waitingChildren),
          [JobState.CANCELLED]: Number(cancelled),
        })),
      ),

    pause: (queue) => run(setPausedScript(prefixOf(queue), true), 'pause the queue'),
    resume: (queue) => run(setPausedScript(prefixOf(queue), false), 'resume the queue'),
    isPaused: (queue) =>
      run(redis.send<string | null>('HGET', `${prefixOf(queue)}meta`, 'paused'), 'read the paused flag').pipe(
        Effect.map((paused) => paused === '1'),
      ),

    getDeduplicationJob: (queue, id) =>
      run(getDeduplicationJobScript(prefixOf(queue), id), 'read a deduplication key').pipe(
        Effect.map((job) => job ?? undefined),
      ),

    releaseDeduplication: (queue, id) =>
      run(releaseDeduplicationScript(prefixOf(queue), id), 'release a deduplication key').pipe(
        Effect.map((released) => released === 1),
      ),

    events: (queue, options) => {
      const streamKey = `${prefixOf(queue)}events`;
      return Stream.unwrap(
        Effect.gen(function* () {
          const after = options?.after;
          if (after !== undefined && !EVENT_ID.test(after)) {
            return yield* new QueueBackendError({ message: `Redis backend: invalid event id ${after}` });
          }
          let lastId = after ?? (yield* latestEventId(streamKey));
          const connection = yield* makeReplaceableConnection();
          // Suspended so each read sends the latest `lastId`.
          const read = Effect.suspend(() =>
            Effect.flatMap(connection.get, (reserved) =>
              run(
                reserved.send(
                  'XREAD',
                  'COUNT',
                  String(EVENT_BATCH),
                  'BLOCK',
                  String(EVENT_BLOCK_MS),
                  'STREAMS',
                  streamKey,
                  lastId,
                ),
                'read events',
              ).pipe(
                // A connection can die without a word, when a host or a proxy goes away. This one only waits for replies, so
                // it would wait on that for ever.
                Effect.timeoutOrElse({
                  duration: EVENT_BLOCK_MS + REPLY_GRACE_MS,
                  orElse: () =>
                    Effect.fail(new QueueBackendError({ message: 'Redis stopped answering an event stream' })),
                }),
              ),
            ),
          ).pipe(
            Effect.map((reply) => {
              const events = parseStreamReply(reply);
              const last = events.at(-1);
              if (last !== undefined) {
                lastId = last.id;
              }
              return events;
            }),
            // A dropped connection is replaced, and the next read resumes after the last event delivered.
            Effect.catchTag('QueueBackendError', (error) =>
              Effect.logError('Reading events failed; reconnecting', error).pipe(
                Effect.annotateLogs({ queue }),
                Effect.andThen(connection.discard),
                Effect.andThen(Effect.sleep(EVENT_RETRY_DELAY)),
                Effect.as<ReadonlyArray<QueueEvent>>([]),
              ),
            ),
          );
          return Stream.fromEffectRepeat(read).pipe(Stream.flatMap(Stream.fromIterable));
        }),
      );
    },

    getState: (queue, group, keys) =>
      keys.length === 0
        ? Effect.succeed([])
        : run(
            redis.send<ReadonlyArray<string | null>>(
              'HMGET',
              stateKeyOf(queue, group),
              ...keys.flatMap((key) => [`d:${key}`, `v:${key}`]),
            ),
            'read state',
          ).pipe(
            Effect.map((fields) =>
              keys.map((_, i) => {
                const value = fields[i * 2];
                return value == null ? undefined : { value, version: Number(fields[i * 2 + 1] ?? 0) };
              }),
            ),
          ),

    getStateGroup: (queue, group) =>
      run(getStateGroupScript(prefixOf(queue), group), 'read a state group').pipe(
        Effect.map((fields) => {
          const values = new Map<string, string>();
          const versions = new Map<string, number>();
          for (let i = 0; i < fields.length; i += 2) {
            const field = fields[i] ?? '';
            const content = fields[i + 1] ?? '';
            if (field.startsWith('d:')) {
              values.set(field.slice(2), content);
            } else {
              versions.set(field.slice(2), Number(content));
            }
          }
          return new Map([...values].map(([key, value]) => [key, { value, version: versions.get(key) ?? 0 }]));
        }),
      ),

    putState: (queue, group, { checks = [], jobs = [], writes }) =>
      run(
        putStateScript(
          prefixOf(queue),
          group,
          writes.flatMap((write) => [
            write.key,
            write.value,
            write.ifVersion === undefined ? -1 : Math.max(0, Math.floor(write.ifVersion)),
          ]),
          checks.flatMap(Lua.checkArgs),
          jobArgs(jobs),
        ),
        'write state',
      ).pipe(Effect.map((applied) => applied === 1)),

    listState: (queue, { after, key, limit, prefix = '' }) =>
      after !== undefined && !/^\d+$/.test(after)
        ? Effect.fail(new QueueBackendError({ message: `Redis backend: invalid state cursor ${after}` }))
        : run(
            listStateScript(prefixOf(queue), key, prefix, after ?? '', Math.max(1, Math.floor(limit)), STATE_SCAN),
            'list state',
          ).pipe(Effect.map(parseStatePage)),

    removeState: (queue, group, check) =>
      run(removeStateScript(prefixOf(queue), group, check === undefined ? [] : Lua.checkArgs(check)), 'remove state'),

    ...cancelOperations(internals),
    ...limitOperations(internals),
    ...copyOperations(internals),
    ...linkOperations(internals),
    ...countOperations(internals),
    ...workerOperations(internals),
    ...overviewOperations(internals),
    ...searchOperations(internals),
    ...controlOperations(internals),
    ...flows.operations,
    ...wakeOperations(internals),
    ...scheduleOperations(internals),

    ...historyOperations(internals),

    // In batches, so that a big queue never holds up the server's other clients for long.
    obliterate: (queue) =>
      // Jobs on other queues may wait for some that are yet to be put in place.
      run(redis.send<ReadonlyArray<string>>('SMEMBERS', `${prefixOf(queue)}spawns`), 'read the unfinished flows').pipe(
        Effect.flatMap((spawns) => flows.finishSpawns(queue, Array.from(spawns, String))),
        Effect.andThen(
          run(obliterateScript(prefixOf(queue), OBLITERATE_BATCH), 'obliterate the queue').pipe(
            Effect.repeat({ until: (isDone) => isDone === 1 }),
          ),
        ),
        Effect.asVoid,
      ),
  };

  function stateKeyOf(queue: string, group: string): string {
    return `${prefixOf(queue)}state:${group}`;
  }

  function latestEventId(streamKey: string): Effect.Effect<string, QueueBackendError> {
    return run(redis.send<unknown>('XREVRANGE', streamKey, '+', '-', 'COUNT', '1'), 'read the last event').pipe(
      Effect.map((reply) => {
        const entry: unknown = Array.isArray(reply) ? reply[0] : undefined;
        return Array.isArray(entry) && typeof entry[0] === 'string' ? entry[0] : '0-0';
      }),
    );
  }

  /** A reserved connection that can be thrown away and reserved again, closed with the scope it was made in. */
  function makeReplaceableConnection() {
    return Effect.gen(function* () {
      const parent = yield* Effect.scope;
      let current: { readonly connection: Redis.Connection; readonly scope: Scope.Closeable } | undefined;
      return {
        get: Effect.suspend(() => {
          if (current !== undefined) {
            return Effect.succeed(current.connection);
          }
          return Effect.gen(function* () {
            const scope = yield* Scope.fork(parent);
            const connection = yield* run(redis.reserve, 'reserve a connection').pipe(
              Scope.provide(scope),
              Effect.onError(() => Scope.close(scope, Exit.void)),
            );
            current = { connection, scope };
            return connection;
          });
        }),
        discard: Effect.suspend(() => {
          const stale = current;
          current = undefined;
          return stale === undefined ? Effect.void : Scope.close(stale.scope, Exit.void);
        }),
      };
    });
  }
}

/** A settlement on its way to the server. */
type Settlement = {
  readonly args: SettlementArgs;
  readonly jobId: string;
  /** Where it takes the job, unless the script answers something else. */
  readonly state: JobState;
  readonly action: string;
  readonly resume: (result: Effect.Effect<JobState, QueueBackendError | LockLostError>) => void;
};

/** How long a settlement stops the queue's claims, in milliseconds. */
function rateLimitOf({ args }: Settlement): number {
  const start = args[0] === 'note' ? 2 : 0;
  return args[start] === 'retry' ? Number(args[start + 6]) : 0;
}

type PendingClaim = {
  readonly args: ClaimArgs;
  readonly resume: (result: Effect.Effect<ClaimResult, QueueBackendError>) => void;
};

/** What goes before the arguments of a settlement. A plain completion has no note, and sends nothing for it. */
function noteArgs(note: AttemptNote | undefined): readonly [] | readonly ['note', string] {
  return note === undefined ? [] : ['note', packNote(note)];
}

function parseStatePage([next, ...fields]: ReadonlyArray<string>): StateGroupPage {
  const groups = Array.from({ length: fields.length / 4 }, (_, i) => {
    const [group = '', cursor = '', value = '', version] = fields.slice(i * 4, i * 4 + 4).map(String);
    return { group, cursor, value, version: Number(version) };
  });
  return { groups, next: next === '' ? undefined : String(next) };
}

function parseClaim(reply: unknown): ClaimResult {
  const [tag, ...rest] = (Array.isArray(reply) ? reply : []) as ReadonlyArray<unknown>;
  const last = rest.at(-1);
  const hasSchedule = Array.isArray(last) && last[0] === 'schedule';
  const nextScheduleInMs = hasSchedule ? Number(last[1]) : undefined;
  switch (tag) {
    case 'paused':
      return { _tag: 'Paused', nextScheduleInMs };
    case 'limited':
      return {
        _tag: 'RateLimited',
        retryInMs: Number(rest[0]),
        ...(Number(rest[1]) === 1 ? { isQueueWide: true } : {}),
        nextScheduleInMs,
      };
    case 'claimed': {
      const jobs = hasSchedule ? rest.slice(0, -1) : rest;
      const [first, ...others] = jobs.filter((fields) => Array.isArray(fields)).map(parseJob);
      return first === undefined
        ? { _tag: 'Empty', nextDelayedInMs: undefined, nextScheduleInMs }
        : { _tag: 'Claimed', jobs: [first, ...others], nextScheduleInMs };
    }
    default: {
      const next = Number(rest[0] ?? -1);
      return {
        _tag: tag === 'full' ? 'AtCapacity' : 'Empty',
        nextDelayedInMs: next < 0 ? undefined : next,
        nextScheduleInMs,
      };
    }
  }
}

/**
 * Parses an XREAD reply. RESP2 clients return `[[key, entries]]`; Bun speaks RESP3 and returns `{ key: entries }`.
 * Each entry is `[id, [field, value, ...]]` in both.
 */
function parseStreamReply(reply: unknown): ReadonlyArray<QueueEvent> {
  if (reply == null || typeof reply !== 'object') {
    return [];
  }
  const streams: ReadonlyArray<unknown> = Array.isArray(reply) ? reply : Object.entries(reply);
  return streams.flatMap((stream) => {
    const entries: unknown = Array.isArray(stream) ? stream[1] : undefined;
    return Array.isArray(entries) ? entries.flatMap(parseStreamEntry) : [];
  });
}

function parseStreamEntry(entry: unknown): ReadonlyArray<QueueEvent> {
  if (!Array.isArray(entry) || typeof entry[0] !== 'string') {
    return [];
  }
  const rawFields: unknown = entry[1];
  const fields = Array.isArray(rawFields)
    ? toFieldMap(rawFields)
    : new Map(Object.entries((rawFields ?? {}) as Record<string, unknown>).map(([k, v]) => [k, String(v)]));
  return [
    {
      id: entry[0],
      type: fields.get('type') as QueueEventType,
      jobId: fields.get('job'),
      detail: fields.get('detail'),
      // The first part of an entry's id is the server's time.
      timestamp: Number.parseInt(entry[0], 10),
    },
  ];
}
