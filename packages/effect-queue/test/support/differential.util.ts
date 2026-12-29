import { expect } from '@effect/vitest';
import { Effect, Fiber, Stream } from 'effect';
import type { Scope } from 'effect';
import type { ScheduleRecord } from '../../src/backend/contract/schedule.type.ts';
import { MINUTE_MS } from '../../src/backend/counts.util.ts';
import { compareCodePoints } from '../../src/backend/schedule.util.ts';
import { JobState } from '../../src/job/job.type.ts';
import type { JobRecord, QueueEvent } from '../../src/job/job.type.ts';
import {
  answerOf,
  GROUPS,
  KEYS,
  LANES,
  makeDice,
  makeSteps,
  presentParent,
  STATES,
  UNFINISHED,
} from './differential-step.util.ts';
import type { Step, StoreRun } from './differential-step.util.ts';
import { memoryVirtualStore, VIRTUAL_START } from './virtual-clock.util.ts';
import type { VirtualStore } from './virtual-clock.util.ts';

// Runs random operations on a store and on the memory backend, at the same times, and compares all there is to see.

/** Every record that a page can have here. */
const PAGE = { offset: 0, limit: 1_000 };
/** How long to look for fewer steps that give the same difference. */
const SHRINK_MS = 60_000;

type StoreUnderTest = {
  /** A new store, whose clock starts at `VIRTUAL_START`. */
  readonly make: Effect.Effect<VirtualStore, unknown, Scope.Scope>;
  /** The event id before the first. */
  readonly firstEvent: string;
  /** See `StoreRun`. */
  readonly batching: StoreRun['batching'];
};

const MEMORY: StoreUnderTest = { make: memoryVirtualStore, firstEvent: '0', batching: 'none' };

/** Everything that a backend lets one read of a queue, without changing it. */
function readQueue({ backend }: StoreRun, queue: string, loose: ReadonlySet<number>) {
  return Effect.gen(function* () {
    const states = yield* Effect.forEach(STATES, (state) => backend.getJobs(queue, state, PAGE), { concurrency: 3 });
    const jobs = states.flat();
    const details = yield* Effect.forEach(
      jobs,
      ({ createdAt, id, parent }) =>
        Effect.all({
          parent: presentParent(backend, { createdAt, parent }),
          children: backend.getChildren(queue, id),
          childPage: backend.getChildPage(queue, id, { from: 1, limit: 2, withJobs: true }),
          attempts: backend.getAttempts(queue, id),
          log: backend.getLogs(queue, id, PAGE),
        }),
      { concurrency: 3 },
    );
    const workers = yield* backend.getWorkers([queue]);
    const schedules = yield* backend.listSchedules(queue, { limit: 100 });
    const ids = (records: ReadonlyArray<{ readonly id: string }>) => records.map((job) => job.id);
    const lanes = yield* Effect.forEach(LANES, (lane) => backend.getLane(queue, lane));
    const laneList = yield* backend.listLanes(queue, { limit: 100 });
    // The memory backend keeps such books as well, so that both are the same does not make them right.
    const scanned = LANES.map((lane) => {
      const count = (state: JobState) => jobs.filter((job) => job.state === state && job.options.lane === lane).length;
      return { lane, waiting: count(JobState.WAITING), active: count(JobState.ACTIVE) };
    });
    expect(lanes.map(({ active, lane, waiting }) => ({ lane, waiting, active }))).toEqual(scanned);
    expect(laneList.map(({ lane }) => lane)).toEqual(
      scanned.filter(({ waiting }) => waiting > 0).map(({ lane }) => lane),
    );
    /** The jobs that ended together, at a time in `loose`, by id. */
    const listOf = (records: ReadonlyArray<JobRecord>) => {
      const placeOf = ({ finishedAt }: JobRecord, i: number) =>
        loose.has(finishedAt ?? 0) ? records.findIndex((job) => job.finishedAt === finishedAt) : i;
      return records
        .map((job, i) => ({ id: job.id, place: placeOf(job, i) }))
        .toSorted((a, b) => a.place - b.place || compareCodePoints(a.id, b.id))
        .map((job) => job.id);
    };
    return {
      jobs: Object.fromEntries(jobs.map((job, i) => [job.id, { ...job, ...details[i] }])),
      lists: Object.fromEntries(STATES.map((state, i) => [state, listOf(states[i] ?? [])])),
      reversed: Object.fromEntries(
        yield* Effect.forEach(
          loose.size === 0 ? STATES : UNFINISHED,
          (state) =>
            Effect.map(
              backend.getJobs(queue, state, { offset: 1, limit: 2, order: 'desc' }),
              (page) => [state, ids(page)] as const,
            ),
          { concurrency: 3 },
        ),
      ),
      counts: yield* backend.getCounts(queue),
      priorities: yield* backend.getCountsByPriority(queue),
      tenants: ids((yield* backend.search(queue, { metadata: { tenant: 'a' }, order: 'asc', limit: 100 })).jobs),
      named: ids((yield* backend.search(queue, { name: 'x', order: 'desc', limit: 100 })).jobs),
      keys: yield* Effect.forEach(KEYS, (key) => backend.getDeduplicationJob(queue, key)),
      isPaused: yield* backend.isPaused(queue),
      lanes,
      laneList,
      lanePage: yield* backend.listLanes(queue, { after: 'l1', limit: 1 }),
      ended: yield* backend.getMinuteCounts(queue, 120_000).pipe(
        Effect.map(
          (stored) =>
            stored && {
              ...stored,
              // A store may still have some of those that it need not keep.
              minutes: stored.minutes
                .filter(({ minute }) => minute * MINUTE_MS >= stored.completeFrom)
                .toSorted((a, b) => a.minute - b.minute),
            },
        ),
      ),
      overview: yield* backend.getOverviews([queue]),
      workers,
      // What else puts a queue on the list is up to the store.
      isListed: jobs.length + workers.length + schedules.length === 0 || (yield* backend.getQueues).includes(queue),
      limits: yield* backend.getLimits(queue),
      rateLimitDelay: yield* backend.getRateLimitDelay(queue),
      cancelRequests: [...(yield* backend.getCancelRequests(queue))].sort(),
      schedules: withoutRevisions(schedules),
      due: yield* backend
        .getDueSchedules(queue, { limit: 100, spread: 0 })
        .pipe(Effect.map(({ schedules, ...due }) => ({ ...due, schedules: withoutRevisions(schedules) }))),
      groups: yield* Effect.forEach(GROUPS, (group) => backend.getSchedules(queue, [], group)).pipe(
        Effect.map((groups) =>
          groups.map(({ group }) => ({ version: group?.version, ids: [...(group?.ids ?? [])].sort() })),
        ),
      ),
      state: yield* Effect.forEach(GROUPS, (group) =>
        Effect.map(backend.getStateGroup(queue, group), (entries) => Object.fromEntries([...entries].sort())),
      ),
      stateList: (yield* backend.listState(queue, { key: 'a', limit: 10 })).groups.map(
        ({ cursor: _, ...group }) => group,
      ),
    };
  });
}

function withoutRevisions(schedules: ReadonlyArray<Partial<ScheduleRecord>>) {
  return schedules.map(({ revision: _, ...schedule }) => schedule);
}

/** The events, but at the times in `loose` only in order for each job: an operation on many jobs may take them in any. */
function inOrder(events: ReadonlyArray<QueueEvent>, loose: ReadonlySet<number>) {
  const jobOf = (event: QueueEvent) => ('jobId' in event ? (event.jobId ?? '') : '');
  return events
    .toSorted((a, b) =>
      a.timestamp === b.timestamp && loose.has(a.timestamp)
        ? compareCodePoints(jobOf(a), jobOf(b))
        : a.timestamp - b.timestamp,
    )
    .map(({ id: _, ...event }) => event);
}

/** The queue's events, up to a last one that this adds. */
function readEvents({ backend, setTime }: StoreRun, queue: string, after: string, loose: ReadonlySet<number>) {
  const end = VIRTUAL_START + 1e11;
  return Effect.gen(function* () {
    yield* setTime(end);
    yield* backend.pause(queue);
    const events = yield* Stream.unwrap(backend.subscribe(queue, { after })).pipe(
      Stream.takeUntil((event) => event.timestamp === end),
      Stream.runCollect,
      Effect.timeout('20 seconds'),
    );
    return inOrder(events, loose);
  });
}

/** Runs steps on one store, and returns what each came to with what could be read after it. */
function runSteps(
  { backend, setTime }: VirtualStore,
  queues: ReadonlyArray<string>,
  steps: ReadonlyArray<Step>,
  options: {
    readonly batching: StoreRun['batching'];
    readonly isReading: (index: number) => boolean;
    readonly firstEvent: string;
  },
): Effect.Effect<ReadonlyArray<string>, unknown, Scope.Scope> {
  const run: StoreRun = {
    backend,
    setTime,
    batching: options.batching,
    ends: [],
    awaited: new Set(),
    linked: new Set(),
  };
  return Effect.gen(function* () {
    const trace: Array<string> = [];
    const loose = new Set<number>();
    let now = VIRTUAL_START;
    for (const [i, step] of steps.entries()) {
      now = step.time ?? now;
      if (step.isLoose === true) {
        loose.add(now);
      }
      const answer = yield* answerOf(step.run(run));
      const read = options.isReading(i)
        ? yield* Effect.forEach(queues, (queue) => readQueue(run, queue, loose))
        : undefined;
      trace.push(canonical({ answer, read }));
    }
    const events = yield* Effect.forEach(queues, (queue) => readEvents(run, queue, options.firstEvent, loose));
    yield* Effect.forEach(queues, (queue) => backend.obliterate(queue));
    const ends = yield* Effect.forEach(run.ends, (end) =>
      Effect.map(answerOf(Effect.timeout(Fiber.join(end), '10 seconds')), (answer) =>
        // Whether a parent ends as removed or by a child that was depends on which of them goes first.
        JSON.stringify(answer).includes('removed') ? 'removed' : answer,
      ),
    );
    trace.push(canonical({ events, ends }));
    return trace;
  });
}

/** JSON without what is undefined, and with the keys of each object in order. */
function canonical(value: unknown): string {
  return JSON.stringify(
    value,
    (_, part: unknown) =>
      typeof part === 'object' && part !== null && !Array.isArray(part)
        ? Object.fromEntries(Object.entries(part).sort(([a], [b]) => (a < b ? -1 : 1)))
        : part,
    1,
  );
}

/**
 * Runs the steps of a seed on a store and in memory. Returns the first difference, with as few steps as it finds that give
 * it, or undefined if there is none.
 */
export function findDifference(
  store: StoreUnderTest,
  seed: number,
  count: number,
): Effect.Effect<string | undefined, unknown> {
  // Runs on Redis share the server. The names of one run are as long, and in the same order, as those of another.
  const run = Math.trunc(Math.random() * 1e9)
    .toString()
    .padStart(9, '0');
  let tries = 0;

  /** The place of the first difference if only the steps in `keep` are run. */
  const compare = (keep: ReadonlyArray<number>, isReading: (index: number) => boolean) =>
    Effect.gen(function* () {
      const suffix = `-${run}-${tries++}`;
      const queues = [`a${suffix}`, `b${suffix}`];
      // Steps have the names of the queues in them, so they are made again.
      const all = yield* Effect.scoped(
        Effect.flatMap(memoryVirtualStore, (model) =>
          makeSteps(
            makeDice(seed),
            queues,
            { ...model, batching: 'none', ends: [], awaited: new Set(), linked: new Set() },
            count,
          ),
        ),
      );
      const steps = keep.flatMap((i) => all[i] ?? []);
      const [memory = [], other = []] = yield* Effect.forEach(
        [MEMORY, store],
        ({ batching, firstEvent, make }) =>
          Effect.scoped(
            Effect.flatMap(make, (made) => runSteps(made, queues, steps, { batching, firstEvent, isReading })),
          ).pipe(Effect.map((trace) => trace.map((entry) => entry.replaceAll(suffix, '')))),
        { concurrency: 2 },
      );
      const at = memory.findIndex((entry, i) => entry !== other[i]);
      return at < 0
        ? undefined
        : {
            at,
            ...describeDifference(memory[at] ?? '', other[at] ?? ''),
            labels: steps.map((step) => step.label.replaceAll(suffix, '')),
          };
    });

  return Effect.gen(function* () {
    let keep: ReadonlyArray<number> = Array.from({ length: count }, (_, i) => i);
    const isDifferent = (yield* compare(keep, (i) => i % 4 === 3)) !== undefined;
    if (!isDifferent) {
      return undefined;
    }
    let found = yield* compare(keep, () => true);
    if (found === undefined) {
      return `seed ${seed} gives a difference only when less is read, or only sometimes`;
    }
    const deadline = Date.now() + SHRINK_MS;
    keep = keep.slice(0, found.at + 1);
    for (let size = Math.ceil(keep.length / 2); size >= 1; size = Math.floor(size / 2)) {
      for (let at = keep.length - size; at > -size && Date.now() < deadline; at -= size) {
        const fewer = keep.filter((_, i) => i < at || i >= at + size);
        const again = fewer.length === 0 ? undefined : yield* compare(fewer, () => true);
        if (again?.path === found.path) {
          keep = fewer.slice(0, again.at + 1);
          found = again;
        }
      }
    }
    return [`seed ${seed} differs in ${found.path}, after:`, ...found.labels, found.text].join('\n');
  });
}

/** Where two traces, a value per line, part: the keys that lead there, and the lines around it. */
function describeDifference(memory: string, other: string) {
  const lines = [memory.split('\n'), other.split('\n')] as const;
  const at = lines[0].findIndex((line, i) => line !== lines[1][i]);
  const path: Array<string> = [];
  let depth = Infinity;
  for (const line of lines[0].slice(0, at + 1).toReversed()) {
    const [, indent, key] = /^( *)(?:"([^"]+)": |[\]}[{])/.exec(line) ?? [undefined];
    if (indent !== undefined && indent.length < depth) {
      depth = indent.length;
      path.unshift(...(key === undefined ? [] : [key]));
    }
  }
  const around = (side: ReadonlyArray<string>) => side.slice(Math.max(0, at - 2), at + 5).join('\n');
  return { path: path.join('.'), text: `in memory:\n${around(lines[0])}\non the other:\n${around(lines[1])}` };
}
