import { describe, expect, it } from '@effect/vitest';
import { DateTime } from 'effect';
import type { ScheduleRecord, ScheduleTiming } from '../backend/contract/schedule.type.ts';
import { DEFAULT_JOB_OPTIONS } from '../job/job.type.ts';
import { dueAfterPause, dueAfterPut, MAX_TIME, nextDue, toFiring, toTiming } from './schedule-timing.util.ts';

const at = (iso: string) => new Date(iso).getTime();
const MINUTE = 60_000;
const HOUR = 60 * MINUTE;

/** The first `count` due times after `from`. */
function walk(timing: ScheduleTiming, from: number, count: number): ReadonlyArray<string> {
  const times: Array<string> = [];
  let cursor: number | undefined = from;
  while (times.length < count) {
    cursor = nextDue(timing, cursor);
    if (cursor === undefined) {
      break;
    }
    times.push(new Date(cursor).toISOString());
  }
  return times;
}

function stored(overrides: Partial<ScheduleRecord> = {}): ScheduleRecord {
  return {
    id: 'a',
    revision: 1,
    timing: { everyMs: HOUR },
    data: 'null',
    options: DEFAULT_JOB_OPTIONS,
    priority: 0,
    group: undefined,
    isPaused: false,
    dueAt: 10 * HOUR,
    runs: 0,
    lastDueAt: undefined,
    createdAt: 0,
    ...overrides,
  };
}

describe('toTiming', () => {
  it('gives plain numbers and strings', () => {
    expect(toTiming({ cron: '0 3 * * *', timeZone: 'Europe/Berlin', limit: 3, maxLateness: '1 hour' })).toEqual({
      cron: '0 3 * * *',
      timeZone: 'Europe/Berlin',
      limit: 3,
      maxLatenessMs: HOUR,
    });
    expect(
      toTiming({
        every: '1.5 seconds',
        startAt: '2026-01-01T00:00:00Z',
        endAt: DateTime.makeUnsafe('2026-02-01T00:00:00Z'),
      }),
    ).toEqual({ everyMs: 1_500, startAt: at('2026-01-01T00:00:00Z'), endAt: at('2026-02-01T00:00:00Z') });
    expect(toTiming({ every: 5, startAt: new Date(7) }).startAt).toBe(7);
  });

  it.each([
    ['an invalid cron', { cron: 'daily' }],
    ['a cron that never fires', { cron: '0 0 30 2 *' }],
    ['an unknown time zone', { cron: '0 3 * * *', timeZone: 'Mars/Olympus' }],
    ['an interval of nothing', { every: 0 }],
    ['neither a cron nor an interval', {} as never],
    ['both a cron and an interval', { cron: '0 3 * * *', every: '1 hour' } as never],
    ['a cron that is no string', { cron: 5 } as never],
    ['a limit of 0', { every: '1 hour', limit: 0 }],
    ['a limit that is no whole number', { every: '1 hour', limit: 1.5 }],
    ['a startAt that is no time', { every: '1 hour', startAt: 'soon' }],
    ['an endAt that is no time', { every: '1 hour', endAt: Number.NaN }],
    ['an endAt before the startAt', { every: '1 hour', startAt: 2, endAt: 1 }],
    ['an infinite maxLateness', { every: '1 hour', maxLateness: Infinity }],
  ] as const)('rejects %s', (_, times) => {
    expect(() => toTiming(times)).toThrow(RangeError);
  });
});

describe('nextDue', () => {
  it('counts an interval from startAt, which is due itself, and from the Unix epoch without one', () => {
    expect(nextDue({ everyMs: 7 }, 0)).toBe(7);
    expect(nextDue({ everyMs: 7 }, 14)).toBe(21);
    const timing = { everyMs: 1_000, startAt: 5_300 };
    expect(nextDue(timing, 0)).toBe(5_300);
    expect(nextDue(timing, 5_299)).toBe(5_300);
    expect(nextDue(timing, 5_300)).toBe(6_300);
    expect(nextDue(timing, 99_999)).toBe(100_300);
  });

  it('starts a cron at startAt, and ends at endAt, both included', () => {
    const timing = { cron: '0 * * * *', startAt: at('2026-05-01T10:00:00Z'), endAt: at('2026-05-01T12:00:00Z') };
    expect(walk(timing, 0, 10)).toEqual([
      '2026-05-01T10:00:00.000Z',
      '2026-05-01T11:00:00.000Z',
      '2026-05-01T12:00:00.000Z',
    ]);
    expect(nextDue({ everyMs: HOUR, endAt: 2 * HOUR }, HOUR)).toBe(2 * HOUR);
    expect(nextDue({ everyMs: HOUR, endAt: 2 * HOUR }, 2 * HOUR)).toBeUndefined();
  });

  it('is due once a day over both changes of the clocks', () => {
    // Berlin skips 02:00 to 03:00 on 2026-03-29 and has it twice on 2026-10-25.
    const timing = { cron: '30 2 * * *', timeZone: 'Europe/Berlin' };
    expect(walk(timing, at('2026-03-28T00:00:00Z'), 3)).toEqual([
      '2026-03-28T01:30:00.000Z',
      '2026-03-29T01:30:00.000Z',
      '2026-03-30T00:30:00.000Z',
    ]);
    expect(walk(timing, at('2026-10-24T00:00:00Z'), 3)).toEqual([
      '2026-10-24T00:30:00.000Z',
      '2026-10-25T00:30:00.000Z',
      '2026-10-26T01:30:00.000Z',
    ]);
  });

  it('has no hole and no double in every hour of the day the clocks go back', () => {
    const times = walk({ cron: '0 * * * *', timeZone: 'Europe/Berlin' }, at('2026-10-24T22:30:00Z'), 5);
    expect(times).toEqual([
      '2026-10-24T23:00:00.000Z',
      '2026-10-25T00:00:00.000Z',
      '2026-10-25T01:00:00.000Z',
      '2026-10-25T02:00:00.000Z',
      '2026-10-25T03:00:00.000Z',
    ]);
  });

  it('is never due once Dates end', () => {
    expect(nextDue({ everyMs: HOUR }, MAX_TIME - 1)).toBe(MAX_TIME);
    expect(nextDue({ everyMs: HOUR }, MAX_TIME)).toBeUndefined();
    expect(nextDue({ everyMs: MAX_TIME }, 1)).toBe(MAX_TIME);
    expect(nextDue({ cron: '0 0 1 1 *' }, MAX_TIME)).toBeUndefined();
    expect(nextDue({ cron: '0 0 1 1 *', startAt: at('9999-06-01T00:00:00Z') }, 0)).toBe(at('+010000-01-01T00:00:00Z'));
  });

  it('throws for what this process cannot read', () => {
    expect(() => nextDue({ cron: '0 3 * * *', timeZone: 'Mars/Olympus' }, 0)).toThrow(RangeError);
    expect(() => nextDue({}, 0)).toThrow(RangeError);
  });
});

describe('toFiring', () => {
  const due = { id: 'a', revision: 4, runs: 0, dueAt: 10 * HOUR, timing: { everyMs: HOUR } };

  it('goes on to the next due time', () => {
    expect(toFiring(due, 10 * HOUR + 5)).toEqual({
      id: 'a',
      revision: 4,
      dueAt: 10 * HOUR,
      nextAt: 11 * HOUR,
      isSkipped: false,
    });
  });

  it('makes up for all the runs that were missed with one', () => {
    expect(toFiring(due, 15 * HOUR + 1)).toMatchObject({ dueAt: 10 * HOUR, nextAt: 16 * HOUR, isSkipped: false });
    expect(toFiring(due, 15 * HOUR)).toMatchObject({ nextAt: 16 * HOUR });
  });

  it('skips a run that is later than maxLateness', () => {
    const timing = { everyMs: HOUR, maxLatenessMs: MINUTE, limit: 1 };
    expect(toFiring({ ...due, timing }, 10 * HOUR + MINUTE)).toMatchObject({ isSkipped: false, nextAt: undefined });
    // It did not run, so it does not count towards the limit.
    expect(toFiring({ ...due, timing }, 10 * HOUR + MINUTE + 1)).toMatchObject({ isSkipped: true, nextAt: 11 * HOUR });
  });

  it('ends at the limit and after endAt', () => {
    const limited = { ...due, timing: { everyMs: HOUR, limit: 3 } };
    expect(toFiring({ ...limited, runs: 1 }, 10 * HOUR).nextAt).toBe(11 * HOUR);
    expect(toFiring({ ...limited, runs: 2 }, 10 * HOUR).nextAt).toBeUndefined();
    expect(toFiring({ ...due, timing: { everyMs: HOUR, endAt: 11 * HOUR - 1 } }, 10 * HOUR).nextAt).toBeUndefined();
  });

  it('goes on from the due time if the clock is behind it', () => {
    expect(toFiring(due, 10 * HOUR - 5).nextAt).toBe(11 * HOUR);
  });
});

describe('dueAfterPut', () => {
  const now = 10 * HOUR - 5 * MINUTE;

  it('is the first due time for a new schedule, or now if it is to run immediately', () => {
    expect(dueAfterPut(undefined, { everyMs: HOUR }, now, false)).toBe(10 * HOUR);
    expect(dueAfterPut(undefined, { everyMs: HOUR }, now, true)).toBe('now');
    expect(dueAfterPut(undefined, { everyMs: HOUR, endAt: now - 1 }, now, true)).toBeUndefined();
  });

  it('stays when nothing about the times changed, also when it has passed', () => {
    expect(dueAfterPut(stored(), { everyMs: HOUR }, now, true)).toBe(10 * HOUR);
    expect(dueAfterPut(stored(), { everyMs: HOUR, maxLatenessMs: 5 }, 20 * HOUR, false)).toBe(10 * HOUR);
    // Such as that of a first run that was to be immediate.
    expect(dueAfterPut(stored({ dueAt: now - 3 }), { everyMs: HOUR }, now, false)).toBe(now - 3);
  });

  it('follows new times from now on, but keeps a run that is due already', () => {
    expect(dueAfterPut(stored(), { everyMs: 2 * MINUTE }, now, false)).toBe(now + MINUTE);
    expect(dueAfterPut(stored({ dueAt: now - 1 }), { everyMs: 2 * MINUTE }, now, false)).toBe(now - 1);
    expect(dueAfterPut(stored({ dueAt: now - 1 }), { everyMs: HOUR, startAt: now + 7 }, now, false)).toBe(now + 7);
  });

  it('is none for a schedule that is paused or has ended, until its end moves', () => {
    expect(dueAfterPut(stored({ isPaused: true, dueAt: undefined }), { everyMs: HOUR }, now, true)).toBeUndefined();
    const ended = stored({ dueAt: undefined, runs: 2, timing: { everyMs: HOUR, limit: 2 } });
    expect(dueAfterPut(ended, { everyMs: HOUR, limit: 2 }, now, true)).toBeUndefined();
    expect(dueAfterPut(ended, { everyMs: HOUR, limit: 3 }, now, false)).toBe(10 * HOUR);
    expect(dueAfterPut(stored({ runs: 2 }), { everyMs: HOUR, limit: 2 }, now, false)).toBeUndefined();
    expect(dueAfterPut(stored(), { everyMs: HOUR, endAt: 10 * HOUR - 1 }, now, false)).toBeUndefined();
  });
});

describe('dueAfterPause', () => {
  it('leaves out what was missed, and heeds the limit', () => {
    expect(dueAfterPause(stored({ isPaused: true, dueAt: undefined }), 99.5 * HOUR)).toBe(100 * HOUR);
    expect(dueAfterPause(stored({ runs: 1, timing: { everyMs: HOUR, limit: 1 } }), 0)).toBeUndefined();
  });
});
