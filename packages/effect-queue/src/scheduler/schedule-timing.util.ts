import { Cron, DateTime, Formatter } from 'effect';
import type { Duration } from 'effect';
import type { DueSchedule, Firing, ScheduleRecord, ScheduleTiming } from '../backend/contract/schedule.type.ts';
import { toMillis } from '../job/job-options.util.ts';
import { nextFireTime, parseCron } from './job-schedule.util.ts';

/** The latest time a Date can hold. */
export const MAX_TIME = 8.64e15;

/** When a stored schedule is due: a cron expression (5 fields, or 6 with seconds), or a fixed interval. */
export type ScheduleTimes = (
  | {
      readonly cron: string;
      /** IANA time zone the cron expression is read in. Defaults to UTC. */
      readonly timeZone?: string | undefined;
      readonly every?: undefined;
    }
  | {
      /** Due at every multiple of this, counted from `startAt`, or from the Unix epoch without one. */
      readonly every: Duration.Input;
      readonly cron?: undefined;
      readonly timeZone?: undefined;
    }
) & {
  /** Not due before this time. */
  readonly startAt?: DateTime.DateTime.Input | undefined;
  /** Not due after this time. */
  readonly endAt?: DateTime.DateTime.Input | undefined;
  /** How often it runs in all, over its whole life. */
  readonly limit?: number | undefined;
  /**
   * Leaves a run out that would be added later than this after it was due, because no worker was there. By default it is
   * added, however late.
   */
  readonly maxLateness?: Duration.Input | undefined;
};

/** Checks the times of a schedule and brings them in the form that is stored. Throws a RangeError. */
export function toTiming(times: ScheduleTimes): ScheduleTiming {
  const { cron, endAt, every, limit, maxLateness, startAt, timeZone } = times as ScheduleTimes & {
    readonly cron?: unknown;
    readonly every?: Duration.Input;
  };
  if (cron !== undefined && every !== undefined) {
    throw new RangeError('JobScheduler: a schedule has a cron expression or an every interval, not both');
  }
  if (cron !== undefined && typeof cron !== 'string') {
    throw new RangeError('JobScheduler: the cron of a stored schedule must be a string');
  }
  nextFireTime(times);
  if (limit !== undefined && (!Number.isSafeInteger(limit) || limit < 1)) {
    throw new RangeError(`JobScheduler: limit must be an integer of at least 1, got ${limit}`);
  }
  const maxLatenessMs = maxLateness === undefined ? undefined : toMillis(maxLateness);
  if (maxLateness !== undefined && maxLatenessMs === undefined) {
    throw new RangeError(
      `JobScheduler: maxLateness must be a finite, non-negative duration, got ${Formatter.format(maxLateness)}`,
    );
  }
  const from = toTime('startAt', startAt);
  const to = toTime('endAt', endAt);
  if (from !== undefined && to !== undefined && to < from) {
    throw new RangeError('JobScheduler: endAt must not be before startAt');
  }
  return {
    cron,
    timeZone: cron === undefined ? undefined : timeZone,
    everyMs: every === undefined ? undefined : toMillis(every),
    startAt: from,
    endAt: to,
    limit,
    maxLatenessMs,
  };
}

function toTime(name: string, input: DateTime.DateTime.Input | undefined): number | undefined {
  if (input === undefined) {
    return undefined;
  }
  const time = DateTime.make(input);
  if (time._tag === 'None') {
    throw new RangeError(`JobScheduler: ${name} must be a valid time, got ${Formatter.format(input)}`);
  }
  return DateTime.toEpochMillis(time.value);
}

/**
 * The first time after `after` that a schedule is due, by its times alone, or undefined if there is none. Throws a
 * RangeError for one that this process cannot read, such as a time zone it does not know.
 */
export function nextDue(timing: ScheduleTiming, after: number): number | undefined {
  const { cron, endAt = MAX_TIME, everyMs, startAt = 0, timeZone = 'UTC' } = timing;
  const from = Math.max(after, startAt - 1);
  let dueAt: number;
  if (everyMs !== undefined) {
    dueAt = startAt + (Math.floor((from - startAt) / everyMs) + 1) * everyMs;
  } else if (cron === undefined) {
    throw new RangeError('the schedule has neither a cron expression nor an interval');
  } else {
    const parsed = parseCron(cron, timeZone);
    try {
      dueAt = Cron.next(parsed, from).getTime();
    } catch {
      // It was checked to fire when it was stored, so this is the end of time.
      return undefined;
    }
  }
  return dueAt <= endAt ? dueAt : undefined;
}

/** `nextDue` for a schedule that has run `runs` times. */
function nextRun(timing: ScheduleTiming, runs: number, after: number): number | undefined {
  return runs >= (timing.limit ?? Infinity) ? undefined : nextDue(timing, after);
}

/**
 * What a worker does about a schedule that is due: one run, for the due time it has, and on to the first due time after
 * now. So the times that were missed in between are made up for by that one run.
 */
export function toFiring({ dueAt, id, revision, runs, timing }: DueSchedule, now: number): Firing {
  const isSkipped = now - dueAt > (timing.maxLatenessMs ?? Infinity);
  const nextAt = nextRun(timing, isSkipped ? runs : runs + 1, Math.max(now, dueAt));
  return { id, revision, dueAt, nextAt, isSkipped };
}

/** When a schedule that is paused is due next, once it no longer is. */
export function dueAfterPause({ runs, timing }: ScheduleRecord, now: number): number | undefined {
  return nextRun(timing, runs, now);
}

/** When a schedule is due next, now that it is declared with this timing. `current` is how it is stored, if it is. */
export function dueAfterPut(
  current: ScheduleRecord | undefined,
  timing: ScheduleTiming,
  now: number,
  isImmediate: boolean,
): number | 'now' | undefined {
  if (current === undefined) {
    return isImmediate && now <= (timing.endAt ?? MAX_TIME) ? 'now' : nextRun(timing, 0, now);
  }
  if (current.isPaused) {
    return undefined;
  }
  const { dueAt, runs } = current;
  if (dueAt !== undefined && runs < (timing.limit ?? Infinity) && dueAt <= (timing.endAt ?? MAX_TIME)) {
    const isSameCadence = (['cron', 'timeZone', 'everyMs', 'startAt'] as const).every(
      (part) => current.timing[part] === timing[part],
    );
    // A run that is due already is not lost by a change that comes before a worker does.
    if (isSameCadence || (dueAt <= now && dueAt >= (timing.startAt ?? 0))) {
      return dueAt;
    }
  }
  return nextRun(timing, runs, now);
}
