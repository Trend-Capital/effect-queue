import type { StoredLaneLimits } from '../contract/lanes.type.ts';
import { rateLimitDelay, roomFor, windowAt } from '../limits.util.ts';
import type { RateState } from '../limits.util.ts';
import { compareCodePoints } from '../schedule.util.ts';
import type { StoredJob } from './internal.memory.ts';

const NO_RATE: RateState = { stoppedUntil: 0, startedAt: 0, count: 0 };
const MIN_LANE_SWEEP = 1_000;

/** What there is of a lane. `LaneOperations` says how lanes are served. */
export type MemoryLane = {
  readonly name: string;
  /** Its waiting jobs, sorted by score. */
  waiting: Array<StoredJob>;
  active: number;
  isPaused: boolean;
  /** Its own. */
  limits: StoredLaneLimits | undefined;
  rate: RateState;
  /** Its place among the lanes that a job can be claimed from. Undefined while it is not one of them. */
  turn: number | undefined;
  /** The lanes with the next lower and higher turn. */
  before: MemoryLane | undefined;
  after: MemoryLane | undefined;
  /** When time lets it go on, while only that holds back its waiting jobs. */
  heldUntil: number | undefined;
  /** Whether it keeps its place for now, whatever happens to its jobs. */
  isPinned: boolean;
};

export type MemoryLanes = {
  readonly byName: Map<string, MemoryLane>;
  /** The ends of the list of lanes that a job can be claimed from, by their turn. */
  first: MemoryLane | undefined;
  last: MemoryLane | undefined;
  /** Those that time holds back, sorted by when it lets them go on, then by name. */
  held: Array<MemoryLane>;
  /** The waiting jobs of all lanes, sorted by score. */
  waiting: Array<StoredJob>;
  /** The last turn that was given out. */
  turn: number;
  /** The turn of the jobs without a lane. */
  freeTurn: number;
  /** The limits of the lanes that have none of their own. */
  limits: StoredLaneLimits;
  /** How many lanes there may be before those that nothing is left of are looked for. */
  sweepSize: number;
};

export function makeLanes(): MemoryLanes {
  return {
    byName: new Map(),
    first: undefined,
    last: undefined,
    held: [],
    waiting: [],
    turn: 0,
    freeTurn: 0,
    limits: {},
    sweepSize: MIN_LANE_SWEEP,
  };
}

/** Puts a job in line in its lane. */
export function enterLane(lanes: MemoryLanes, job: StoredJob, name: string, now: number): void {
  const lane = laneOf(lanes, name, now);
  insertByScore(lane.waiting, job);
  insertByScore(lanes.waiting, job);
  placeLane(lanes, lane, now);
}

/** Takes waiting jobs out of their lanes. */
export function leaveLanes(lanes: MemoryLanes, jobs: ReadonlyArray<StoredJob>, now: number): void {
  const idsOf = new Map<MemoryLane, Set<StoredJob>>();
  for (const job of jobs) {
    const lane = lanes.byName.get(job.options.lane ?? '');
    if (lane !== undefined) {
      idsOf.set(lane, (idsOf.get(lane) ?? new Set()).add(job));
    }
  }
  if (idsOf.size === 0) {
    return;
  }
  const all = new Set(jobs);
  lanes.waiting = lanes.waiting.filter((job) => !all.has(job));
  idsOf.forEach((left, lane) => {
    lane.waiting = lane.waiting.filter((job) => !left.has(job));
    placeLane(lanes, lane, now);
  });
}

/** Counts a job of a lane as ACTIVE that was claimed out of turn. */
export function joinActive(lanes: MemoryLanes, name: string, now: number): void {
  const lane = laneOf(lanes, name, now);
  lane.active += 1;
  placeLane(lanes, lane, now);
}

/** Counts a job of a lane as ACTIVE no longer. Returns whether that lets the lane go on. */
export function leaveActive(lanes: MemoryLanes, name: string, now: number): boolean {
  const lane = lanes.byName.get(name);
  if (lane === undefined) {
    return false;
  }
  lane.active -= 1;
  return placeLane(lanes, lane, now);
}

/** Lets the lanes go on that time held back until now. */
export function releaseHeld(lanes: MemoryLanes, now: number): void {
  while ((lanes.held[0]?.heldUntil ?? Infinity) <= now) {
    const lane = lanes.held[0];
    if (lane !== undefined) {
      placeLane(lanes, lane, now);
    }
  }
}

/** Takes up to `count` jobs from the lanes in turn, and from `free`, the waiting jobs without one. */
export function takeInTurn(
  lanes: MemoryLanes,
  free: Array<StoredJob>,
  count: number,
  now: number,
): ReadonlyArray<StoredJob> {
  const taken: Array<StoredJob> = [];
  while (taken.length < count) {
    const lane = lanes.first;
    if (free.length > 0 && lanes.freeTurn < (lane?.turn ?? Infinity)) {
      taken.push(...free.splice(0, lane === undefined ? count - taken.length : 1));
      lanes.freeTurn = ++lanes.turn;
      continue;
    }
    const job = lane?.waiting.shift();
    if (lane === undefined || job === undefined) {
      break;
    }
    taken.push(job);
    lanes.waiting.splice(
      placeIn(lanes.waiting, (other) => other.score < job.score),
      1,
    );
    lane.active += 1;
    const { rate } = limitsOf(lanes, lane);
    if (rate !== undefined) {
      const window = windowAt(rate, lane.rate, now);
      lane.rate = { ...lane.rate, startedAt: window.startedAt, count: window.count + 1 };
    }
    unlink(lanes, lane);
    placeLane(lanes, lane, now);
  }
  return taken;
}

/**
 * Puts a lane where it belongs now: behind the others if a job of it can be claimed and it has no turn yet, or among those
 * that time holds back, or nowhere. Everything that happens to a lane ends with this. Returns whether it got a turn.
 */
export function placeLane(lanes: MemoryLanes, lane: MemoryLane, now: number): boolean {
  if (lane.isPinned) {
    return false;
  }
  const limits = limitsOf(lanes, lane);
  if (limits.rate === undefined) {
    lane.rate = { ...lane.rate, startedAt: 0, count: 0 };
  }
  const isWaiting = lane.waiting.length > 0 && !lane.isPaused;
  const delay = rateLimitDelay(limits, lane.rate, now);
  if (lane.heldUntil !== undefined) {
    lanes.held.splice(placeInHeld(lanes.held, lane), 1);
    lane.heldUntil = undefined;
  }
  if (isWaiting && delay > 0) {
    lane.heldUntil = now + delay;
    lanes.held.splice(placeInHeld(lanes.held, lane), 0, lane);
  }
  const canGoOn = isWaiting && delay === 0 && roomFor(limits, lane.rate, lane.active, now) > 0;
  if (canGoOn && lane.turn === undefined) {
    lane.turn = ++lanes.turn;
    lane.before = lanes.last;
    lanes.first ??= lane;
    if (lanes.last !== undefined) {
      lanes.last.after = lane;
    }
    lanes.last = lane;
    return true;
  }
  if (!canGoOn && lane.turn !== undefined) {
    unlink(lanes, lane);
  }
  if (isForgettable(lane, limits, now)) {
    lanes.byName.delete(lane.name);
  }
  return false;
}

/** Has `change` take a waiting job out of its lane and put it in line again, for which the lane does not lose its place. */
export function changeInPlace<A>(lanes: MemoryLanes, job: StoredJob, now: number, change: () => A): A {
  const lane = job.options.lane === undefined ? undefined : lanes.byName.get(job.options.lane);
  if (lane === undefined) {
    return change();
  }
  const count = lane.waiting.length;
  lane.isPinned = true;
  const result = change();
  lane.isPinned = false;
  if (lane.waiting.length !== count) {
    placeLane(lanes, lane, now);
  }
  return result;
}

/** The lane with a name. It is made if there is none: call `placeLane` with it, or it stays. */
export function laneOf(lanes: MemoryLanes, name: string, now: number): MemoryLane {
  const existing = lanes.byName.get(name);
  if (existing !== undefined) {
    return existing;
  }
  if (lanes.byName.size >= lanes.sweepSize) {
    for (const lane of lanes.byName.values()) {
      if (isForgettable(lane, limitsOf(lanes, lane), now)) {
        lanes.byName.delete(lane.name);
      }
    }
    lanes.sweepSize = Math.max(MIN_LANE_SWEEP, lanes.byName.size * 2);
  }
  const lane: MemoryLane = {
    name,
    waiting: [],
    active: 0,
    isPaused: false,
    limits: undefined,
    rate: NO_RATE,
    turn: undefined,
    before: undefined,
    after: undefined,
    heldUntil: undefined,
    isPinned: false,
  };
  lanes.byName.set(name, lane);
  return lane;
}

export function limitsOf(lanes: MemoryLanes, lane: MemoryLane | undefined): StoredLaneLimits {
  return lane?.limits ?? lanes.limits;
}

/** The lanes that have waiting jobs, by name. */
export function waitingLanes(lanes: MemoryLanes): ReadonlyArray<MemoryLane> {
  return [...lanes.byName.values()]
    .filter((lane) => lane.waiting.length > 0)
    .sort((a, b) => compareCodePoints(a.name, b.name));
}

function isForgettable(lane: MemoryLane, { rate }: StoredLaneLimits, now: number): boolean {
  return (
    lane.waiting.length === 0 &&
    lane.active === 0 &&
    !lane.isPaused &&
    lane.limits === undefined &&
    lane.rate.stoppedUntil <= now &&
    windowAt(rate, lane.rate, now).count === 0
  );
}

function unlink(lanes: MemoryLanes, lane: MemoryLane): void {
  const { after, before } = lane;
  if (before === undefined) {
    lanes.first = after;
  } else {
    before.after = after;
  }
  if (after === undefined) {
    lanes.last = before;
  } else {
    after.before = before;
  }
  lane.turn = undefined;
  lane.before = undefined;
  lane.after = undefined;
}

function insertByScore(jobs: Array<StoredJob>, job: StoredJob): void {
  jobs.splice(
    placeIn(jobs, (other) => other.score <= job.score),
    0,
    job,
  );
}

function placeInHeld(held: ReadonlyArray<MemoryLane>, lane: MemoryLane): number {
  const until = lane.heldUntil ?? 0;
  return placeIn(
    held,
    ({ heldUntil = 0, name }) => heldUntil < until || (heldUntil === until && compareCodePoints(name, lane.name) < 0),
  );
}

/** The place in a sorted list after the elements that `isBefore` holds for. */
function placeIn<A>(sorted: ReadonlyArray<A>, isBefore: (element: A) => boolean): number {
  let low = 0;
  let high = sorted.length;
  while (low < high) {
    const middle = (low + high) >>> 1;
    const other = sorted[middle];
    if (other !== undefined && isBefore(other)) {
      low = middle + 1;
    } else {
      high = middle;
    }
  }
  return low;
}
