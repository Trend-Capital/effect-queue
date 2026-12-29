import { Effect, Schedule } from 'effect';
import { generateJobId } from '../../job/job-id.util.ts';
import type { JobState } from '../../job/job.type.ts';
import { dueCode, flattenChildren, flattenFlow, LATE_REASON, sumBatches } from '../backend.util.ts';
import type { FlowEntry } from '../backend.util.ts';
import type { AddFlowsResult, ChildEntry, ChildPage, DetachResult, FlowOperations } from '../contract/flow.type.ts';
import { packNote } from '../history.util.ts';
import { LockLostError, QueueBackendError } from '../queue-backend.service.ts';
import type { AddFlowResult, ChildRecord, NewFlow, QueueBackendShape } from '../queue-backend.service.ts';
import * as Lua from './flow.lua.ts';
import type { RedisInternals } from './internal.redis.ts';
import { packStored, packWaitKey, parseJob, priorityCode } from './internal.redis.ts';

/** Jobs that one script puts in place: a few milliseconds of the server's time. */
const PLACE_BATCH = 200;
/** Jobs that one script stages, which is less work for each. */
const STAGE_BATCH = 500;
/** How long staged jobs are kept if whoever staged them is gone before they were added. */
const STAGED_TTL_MS = 600_000;
/** What the script that stages jobs answers if those from before are gone. */
const EXPIRED = -2;
/** What a script answers that was to add flows if it came after their `notAfter`. */
const LATE = -3;
/** Stands for a spawn that could not be staged, because the id of one of its jobs exists. */
const STAGE_FAILED = '?';
/** Children removed by one script, which is more work for each. */
const REMOVE_BATCH = 100;
/** Children read by one script. */
const READ_BATCH = 500;

/** The jobs of a flow that is too big for one script: the queue whose keys they are under, and their name there. */
type Spawn = { readonly home: string; readonly id: string };

type Conflict = { readonly _tag: 'Conflict'; readonly queue: string; readonly id: string };

const lost = new QueueBackendError({ message: 'Redis backend lost the jobs of a flow before they were added' });

const late = new QueueBackendError({ message: `Redis backend: ${LATE_REASON}` });

type Staged = { readonly _tag: 'Staged'; readonly spawn: Spawn; readonly duplicates: ReadonlySet<FlowEntry> };

/** The operations on flows, and what the others need of them. */
export function makeRedisFlows({ checkTogether, prefixOf, redis, run }: RedisInternals) {
  const addFlowsScript = redis.eval(Lua.addFlows);
  const stageJobs = redis.eval(Lua.stageJobs);
  const commitSpawn = redis.eval(Lua.commitSpawn);
  const putSpawn = redis.eval(Lua.putSpawn);
  const suspend = redis.eval(Lua.suspend);
  const readChildren = redis.eval(Lua.readChildren);
  const detachChild = redis.eval(Lua.detachChild);
  const removePendingChildren = redis.eval(Lua.removePendingChildren);

  /** Writes jobs where they can be added from by one short script. The roots that exist are left out, with all below them. */
  function stage(home: string, entries: ReadonlyArray<FlowEntry>): Effect.Effect<Staged | Conflict, QueueBackendError> {
    return Effect.gen(function* () {
      const id = generateJobId();
      const duplicates = new Set<FlowEntry>();
      let isDuplicate = false;
      let length = 0;
      for (let at = 0; at < entries.length; at += STAGE_BATCH) {
        const batch = entries.slice(at, at + STAGE_BATCH);
        const args = batch.flatMap(flowArgs);
        const [conflict = -1, ...rest] = yield* run(
          stageJobs(prefixOf(home), id, STAGED_TTL_MS, length, isDuplicate, args),
          'stage a flow',
        );
        if (conflict === EXPIRED) {
          return yield* lost;
        }
        const existing = batch[conflict];
        if (existing !== undefined) {
          return conflictWith(existing);
        }
        isDuplicate = rest.pop() === 1;
        length = rest.pop() ?? 0;
        rest.flatMap((i) => batch[i] ?? []).forEach((entry) => duplicates.add(entry));
      }
      return { _tag: 'Staged', spawn: { home, id }, duplicates };
    });
  }

  /** Puts the jobs of a spawn that was added in place. Returns the roots that existed by then. */
  function place({ home, id }: Spawn): Effect.Effect<ReadonlyArray<string>, QueueBackendError> {
    return Effect.gen(function* () {
      const duplicates: Array<string> = [];
      for (;;) {
        const [isLast, ...roots] = yield* run(putSpawn(prefixOf(home), id, PLACE_BATCH), 'put a flow in place');
        for (let i = 0; i + 1 < roots.length; i += 2) {
          duplicates.push(rootKey(String(roots[i]), String(roots[i + 1])));
        }
        if (isLast === 1) {
          return duplicates;
        }
      }
    });
  }

  /** The same, once it is too late to fail: if this keeps failing, it is left to the stalled sweep. */
  const placeOrLeave = (spawn: Spawn) =>
    place(spawn).pipe(
      Effect.retry({ schedule: Schedule.exponential('100 millis'), times: 4 }),
      Effect.catch((error) =>
        Effect.logWarning('Could not put every job of a flow in place; the stalled sweep will', error).pipe(
          Effect.annotateLogs({ queue: spawn.home }),
          Effect.as<ReadonlyArray<string>>([]),
        ),
      ),
    );

  const addMany = (
    flows: ReadonlyArray<NewFlow>,
    { notAfter }: { readonly notAfter?: number | undefined } = {},
  ): Effect.Effect<AddFlowsResult, QueueBackendError> =>
    Effect.gen(function* () {
      const home = flows[0]?.queue;
      const entries = flows.flatMap(flattenFlow);
      if (home === undefined) {
        return { _tag: 'Added', isDuplicate: [] };
      }
      yield* checkTogether(entries.map((entry) => entry.queue));
      const roots = entries.filter((entry) => entry.parent === undefined);
      if (entries.length <= PLACE_BATCH) {
        const [conflict = -1, ...existing] = yield* run(
          addFlowsScript(prefixOf(home), notAfter ?? '', entries.flatMap(flowArgs)),
          'add flows',
        );
        if (conflict === LATE) {
          return yield* late;
        }
        const entry = entries[conflict];
        const duplicates = new Set(existing.map((i) => entries[i]));
        return entry === undefined
          ? { _tag: 'Added', isDuplicate: roots.map((root) => duplicates.has(root)) }
          : conflictWith(entry);
      }
      const staged = yield* stage(home, entries);
      if (staged._tag === 'Conflict') {
        return staged;
      }
      const isDuplicate = (root: FlowEntry) => staged.duplicates.has(root);
      if (roots.every(isDuplicate)) {
        return { _tag: 'Added', isDuplicate: roots.map(isDuplicate) };
      }
      const taken = new Set(
        yield* Effect.uninterruptible(
          Effect.gen(function* () {
            const outcome = yield* run(commitSpawn(prefixOf(home), staged.spawn.id, notAfter ?? ''), 'add flows');
            if (outcome !== 1) {
              return yield* outcome === LATE ? late : lost;
            }
            return yield* placeOrLeave(staged.spawn);
          }),
        ),
      );
      return {
        _tag: 'Added',
        isDuplicate: roots.map((root) => isDuplicate(root) || taken.has(rootKey(root.queue, root.job.id))),
      };
    });

  const readPage: FlowOperations['getChildPage'] = (queue, id, { from, limit, withJobs = false }) =>
    run(readChildren(prefixOf(queue), id, from, limit, withJobs), 'read the children of a job').pipe(
      Effect.map(([count, holes, pending, failed, ...children]): ChildPage => ({
        children: children.map(parseChild),
        next: from + limit < count ? from + limit : undefined,
        counts: { pending, failed, completed: count - holes - pending - failed },
      })),
    );

  const operations: FlowOperations & Pick<QueueBackendShape, 'addFlow' | 'getChildren'> = {
    addFlows: addMany,

    addFlow: (flow) =>
      Effect.map(addMany([flow]), (result): AddFlowResult =>
        result._tag === 'Conflict' ? result : { _tag: result.isDuplicate[0] === true ? 'Duplicate' : 'Added' },
      ),

    getChildren: (queue, id) =>
      Effect.gen(function* () {
        const records: Array<ChildRecord> = [];
        let from: number | undefined = 0;
        while (from !== undefined) {
          const page: ChildPage = yield* readPage(queue, id, { from, limit: READ_BATCH });
          page.children.forEach(({ record }) => records.push(record));
          from = page.next;
        }
        return records;
      }),

    getChildPage: readPage,

    suspend: (queue, { children, id, key, note, token }) =>
      Effect.gen(function* () {
        const entries = flattenChildren({ queue, id }, children, 0);
        yield* checkTogether([queue, ...entries.map((entry) => entry.queue)]);
        const staged = entries.length <= PLACE_BATCH ? undefined : yield* stage(queue, entries);
        // If staging found an id that exists, that matters only to a job that is still held, and has not waited yet.
        const spawn = staged?._tag === 'Conflict' ? STAGE_FAILED : (staged?.spawn.id ?? '');
        const waitKey = packWaitKey(key);
        const packedNote = note === undefined ? '' : packNote(note) || '{}';
        const args = staged === undefined ? entries.flatMap(flowArgs) : [];
        for (;;) {
          const [outcome, ...detail] = yield* run(
            suspend(prefixOf(queue), id, token, waitKey, spawn, children.length, packedNote, args),
            'suspend a job',
          );
          switch (outcome) {
            case 'lost':
              return yield* new LockLostError({ jobId: id });
            case 'busy':
              yield* place({ id: String(detail[0]), home: String(detail[1]) });
              break;
            case 'conflict': {
              if (staged?._tag === 'Conflict') {
                return staged;
              }
              const entry = entries[Number(detail[0])];
              return entry === undefined
                ? yield* new QueueBackendError({ message: 'Redis backend found a job that was not asked for' })
                : conflictWith(entry);
            }
            case 'settled':
              if (staged?._tag === 'Staged' && detail[1] === 1) {
                yield* placeOrLeave(staged.spawn);
              }
              return { _tag: 'Settled', state: String(detail[0]) as JobState };
            default:
              return yield* lost;
          }
        }
      }),

    detachChild: (queue, id) =>
      run(detachChild(prefixOf(queue), id), 'detach a child').pipe(Effect.map((result) => result as DetachResult)),

    removePendingChildren: (queue, id) =>
      Effect.suspend(() => {
        let from = 0;
        return sumBatches(() =>
          Effect.gen(function* () {
            const [outcome, first, second] = yield* run(
              removePendingChildren(prefixOf(queue), id, from, REMOVE_BATCH),
              'remove the children of a job',
            );
            if (outcome === 'busy') {
              yield* place({ id: String(first), home: String(second) });
              return { count: 0, isLast: false };
            }
            from = Number(second);
            return { count: Number(first), isLast: from < 0 };
          }),
        );
      }),
  };

  return {
    operations,
    /** Puts the jobs in place that a crash has left behind. */
    finishSpawns: (home: string, ids: ReadonlyArray<string>) =>
      Effect.forEach(ids, (id) => place({ home, id }), { discard: true }),
  };
}

function conflictWith({ job, queue }: FlowEntry): Conflict {
  return { _tag: 'Conflict', queue, id: job.id };
}

function rootKey(queue: string, id: string): string {
  return JSON.stringify([queue, id]);
}

/** Twelve script arguments per job, as `flow.lua.ts` describes them. */
function flowArgs({ childCount, job, parent, queue }: FlowEntry): ReadonlyArray<string | number> {
  return [
    queue,
    job.id,
    job.data,
    packStored(job),
    priorityCode(job),
    dueCode(job),
    job.traceContext ?? '',
    childCount,
    parent?.queue ?? '',
    parent?.id ?? '',
    parent?.position ?? '',
    parent?.onFailure ?? '',
  ];
}

function parseChild(reply: ReadonlyArray<unknown>): ChildEntry {
  const [position, queue = '', id = '', onFailure, state, value, error] = reply.slice(0, 7).map(String);
  const job = reply[7];
  return {
    position: Number(position),
    record: {
      queue,
      id,
      onFailure: onFailure as ChildRecord['onFailure'],
      state: state as ChildRecord['state'],
      result: state === 'completed' ? value : undefined,
      failedReason: state === 'failed' ? value : undefined,
      error: error === '' ? undefined : error,
    },
    job: Array.isArray(job) && job.length > 0 ? parseJob(job) : undefined,
  };
}
