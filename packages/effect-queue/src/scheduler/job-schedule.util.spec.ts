import { describe, expect, it } from '@effect/vitest';
import { Cron, Duration } from 'effect';
import { nextFireTime } from './job-schedule.util.ts';

const at = (iso: string) => new Date(iso).getTime();

describe('nextFireTime', () => {
  it('fires on epoch-aligned intervals, strictly after the given time', () => {
    const next = nextFireTime({ every: '1 minute' });
    expect(next(at('2026-11-10T10:00:30Z'))).toBe(at('2026-11-10T10:01:00Z'));
    expect(next(at('2026-11-10T10:01:00Z'))).toBe(at('2026-11-10T10:02:00Z'));
  });

  it('follows a cron expression in UTC by default', () => {
    const next = nextFireTime({ cron: '0 3 * * *' });
    expect(next(at('2026-11-10T10:00:00Z'))).toBe(at('2026-11-11T03:00:00Z'));
    expect(next(at('2026-11-11T03:00:00Z'))).toBe(at('2026-11-12T03:00:00Z'));
  });

  it('reads a cron expression in the given time zone', () => {
    const next = nextFireTime({ cron: '0 3 * * *', timeZone: 'Europe/Berlin' });
    expect(next(at('2026-11-10T10:00:00Z'))).toBe(at('2026-11-11T02:00:00Z'));
  });

  it('supports a seconds field', () => {
    const next = nextFireTime({ cron: '*/10 * * * * *' });
    expect(next(at('2026-11-10T10:00:01Z'))).toBe(at('2026-11-10T10:00:10Z'));
  });

  it('fires on the next boundary when asked exactly on, just before and just after one', () => {
    const next = nextFireTime({ every: '2 seconds' });
    const boundary = at('2026-11-10T10:00:02Z');
    expect(next(boundary)).toBe(boundary + 2_000);
    expect(next(boundary - 1)).toBe(boundary);
    expect(next(boundary + 1)).toBe(boundary + 2_000);
    expect(next(boundary + 1_999)).toBe(boundary + 2_000);
  });

  it('aligns odd intervals to the Unix epoch, not to the time it is asked', () => {
    for (const interval of [1, 7, 333, 1_500, 90_000, 86_400_000]) {
      const next = nextFireTime({ every: interval });
      for (const after of [0, 1, 999, at('2026-11-10T10:00:00.123Z'), at('2031-02-28T23:59:59.999Z')]) {
        const firesAt = next(after);
        expect(firesAt % interval).toBe(0);
        expect(firesAt).toBeGreaterThan(after);
        expect(firesAt - after).toBeLessThanOrEqual(interval);
      }
    }
  });

  it('gives every process the same fire time, whenever it asks within one interval', () => {
    const next = nextFireTime({ every: '1 minute' });
    const fireTimes = [0, 1, 17_000, 59_999].map((offset) => next(at('2026-11-10T10:00:00Z') + offset));
    expect(new Set(fireTimes)).toEqual(new Set([at('2026-11-10T10:01:00Z')]));
  });

  it('accepts an interval as a number of milliseconds, a string or a Duration', () => {
    const after = at('2026-11-10T10:00:00.001Z');
    const expected = at('2026-11-10T10:00:01.500Z');
    expect(nextFireTime({ every: 1_500 })(after)).toBe(expected);
    expect(nextFireTime({ every: '1.5 seconds' })(after)).toBe(expected);
    expect(nextFireTime({ every: Duration.millis(1_500) })(after)).toBe(expected);
  });

  it('rounds a fractional interval up to whole milliseconds', () => {
    const next = nextFireTime({ every: '333.3 millis' });
    expect(next(0)).toBe(334);
    expect(next(334)).toBe(668);
  });

  it('enumerates consecutive fire times when fed its own result', () => {
    const everyTenSeconds = nextFireTime({ every: '10 seconds' });
    const weekdayMornings = nextFireTime({ cron: '30 8 * * 1-5' });
    const walk = (next: (after: number) => number, from: number, steps: number) => {
      const fireTimes: Array<number> = [];
      let cursor = from;
      for (let i = 0; i < steps; i++) {
        cursor = next(cursor);
        fireTimes.push(cursor);
      }
      return fireTimes.map((time) => new Date(time).toISOString());
    };
    expect(walk(everyTenSeconds, at('2026-11-10T10:00:05Z'), 3)).toEqual([
      '2026-11-10T10:00:10.000Z',
      '2026-11-10T10:00:20.000Z',
      '2026-11-10T10:00:30.000Z',
    ]);
    // 2026-11-13 is a Friday, so the run after it skips the weekend.
    expect(walk(weekdayMornings, at('2026-11-12T09:00:00Z'), 3)).toEqual([
      '2026-11-13T08:30:00.000Z',
      '2026-11-16T08:30:00.000Z',
      '2026-11-17T08:30:00.000Z',
    ]);
  });

  it('follows a day-of-month expression across months and years', () => {
    const next = nextFireTime({ cron: '25 9 7 * *' });
    expect(next(at('2026-11-10T10:00:00Z'))).toBe(at('2026-12-07T09:25:00Z'));
    expect(next(at('2026-12-07T09:25:00Z'))).toBe(at('2027-01-07T09:25:00Z'));
    expect(next(at('2026-12-07T09:24:59.999Z'))).toBe(at('2026-12-07T09:25:00Z'));
  });

  it('fires strictly after a time that is itself a cron fire time', () => {
    const next = nextFireTime({ cron: '*/5 * * * *' });
    expect(next(at('2026-11-10T10:05:00Z'))).toBe(at('2026-11-10T10:10:00Z'));
    expect(next(at('2026-11-10T10:04:59.999Z'))).toBe(at('2026-11-10T10:05:00Z'));
    expect(next(at('2026-11-10T10:05:00.001Z'))).toBe(at('2026-11-10T10:10:00Z'));
  });

  it('keeps the local hour when the time zone springs forward', () => {
    // Europe/Berlin moves from UTC+1 to UTC+2 on 2026-03-29.
    const next = nextFireTime({ cron: '0 3 * * *', timeZone: 'Europe/Berlin' });
    expect(next(at('2026-03-27T12:00:00Z'))).toBe(at('2026-03-28T02:00:00Z'));
    expect(next(at('2026-03-28T02:00:00Z'))).toBe(at('2026-03-29T01:00:00Z'));
    expect(next(at('2026-03-29T01:00:00Z'))).toBe(at('2026-03-30T01:00:00Z'));
  });

  it('keeps the local hour when the time zone falls back', () => {
    // Europe/Berlin moves from UTC+2 back to UTC+1 on 2026-10-25.
    const next = nextFireTime({ cron: '0 3 * * *', timeZone: 'Europe/Berlin' });
    expect(next(at('2026-10-23T12:00:00Z'))).toBe(at('2026-10-24T01:00:00Z'));
    expect(next(at('2026-10-24T01:00:00Z'))).toBe(at('2026-10-25T02:00:00Z'));
    expect(next(at('2026-10-25T02:00:00Z'))).toBe(at('2026-10-26T02:00:00Z'));
  });

  it('runs once at a time of day that happens twice, and at the next one that exists for one that does not', () => {
    // Europe/Berlin has 02:00 to 03:00 twice on 2026-10-25, and not at all on 2026-03-29.
    const next = nextFireTime({ cron: '30 2 * * *', timeZone: 'Europe/Berlin' });
    expect(next(at('2026-10-24T12:00:00Z'))).toBe(at('2026-10-25T00:30:00Z'));
    expect(next(at('2026-10-25T00:30:00Z'))).toBe(at('2026-10-26T01:30:00Z'));
    expect(next(at('2026-03-28T12:00:00Z'))).toBe(at('2026-03-29T01:30:00Z'));
    expect(next(at('2026-03-29T01:30:00Z'))).toBe(at('2026-03-30T00:30:00Z'));
  });

  it.each(['*/20 * * * *', '*/20 */1 * * *', '*/20 0-23 * * *'])(
    'goes on through the hour that happens twice for every hour of the day: %s',
    (cron) => {
      const next = nextFireTime({ cron, timeZone: 'Europe/Berlin' });
      for (const start of ['2026-10-24T22:00:00Z', '2026-03-28T22:00:00Z']) {
        let cursor = at(start);
        for (let i = 0; i < 24; i++) {
          expect(next(cursor)).toBe(cursor + 20 * 60_000);
          cursor = next(cursor);
        }
      }
    },
  );

  it('reads the same expression differently in different time zones', () => {
    const after = at('2026-11-10T10:00:00Z');
    expect(nextFireTime({ cron: '0 9 * * *', timeZone: 'America/New_York' })(after)).toBe(at('2026-11-10T14:00:00Z'));
    expect(nextFireTime({ cron: '0 9 * * *', timeZone: 'Asia/Tokyo' })(after)).toBe(at('2026-11-11T00:00:00Z'));
    expect(nextFireTime({ cron: '0 9 * * *', timeZone: 'UTC' })(after)).toBe(at('2026-11-11T09:00:00Z'));
  });

  it('uses a Cron value as given, with its own time zone', () => {
    const everyQuarterHour = Cron.parseUnsafe('*/15 * * * *');
    expect(nextFireTime({ cron: everyQuarterHour })(at('2026-11-10T10:01:00Z'))).toBe(at('2026-11-10T10:15:00Z'));
    const berlin = Cron.parseUnsafe('0 3 * * *', 'Europe/Berlin');
    expect(nextFireTime({ cron: berlin })(at('2026-11-10T10:00:00Z'))).toBe(at('2026-11-11T02:00:00Z'));
    // `timeZone` only applies to a string expression.
    expect(nextFireTime({ cron: berlin, timeZone: 'Asia/Tokyo' })(at('2026-11-10T10:00:00Z'))).toBe(
      at('2026-11-11T02:00:00Z'),
    );
  });

  it('fires every second for a six-field wildcard expression', () => {
    const next = nextFireTime({ cron: '* * * * * *' });
    expect(next(at('2026-11-10T10:00:00.500Z'))).toBe(at('2026-11-10T10:00:01Z'));
    expect(next(at('2026-11-10T10:00:01Z'))).toBe(at('2026-11-10T10:00:02Z'));
  });

  it.each([
    ['an empty expression', ''],
    ['four fields', '* * * *'],
    ['seven fields', '* * * * * * *'],
    ['an out-of-range hour', '0 24 * * *'],
    ['an out-of-range month', '0 0 1 13 *'],
    ['a word', 'daily'],
  ])('rejects a cron with %s', (_, cron) => {
    expect(() => nextFireTime({ cron })).toThrow(RangeError);
  });

  it.each([
    ['a negative interval', -1_000],
    ['a NaN interval', Number.NaN],
    ['an infinite interval', Infinity],
    ['a sub-millisecond zero', '0 seconds'],
  ] as const)('rejects %s', (_, every) => {
    expect(() => nextFireTime({ every })).toThrow(RangeError);
  });

  it.each([
    ['30 February', '0 0 30 2 *'],
    ['the 31st of months that have 30 days', '0 0 31 4,6,9,11 *'],
    ['30 February on a certain weekday', '0 0 30 2 */2'],
  ])('rejects a cron that only names %s, as a string and as a Cron value', (_, cron) => {
    expect(() => nextFireTime({ cron })).toThrow(RangeError);
    expect(() => nextFireTime({ cron, timeZone: 'Europe/Berlin' })).toThrow(RangeError);
    expect(() => nextFireTime({ cron: Cron.parseUnsafe(cron) })).toThrow(/cron never fires/);
  });

  it('accepts a cron that fires rarely', () => {
    const leapDay = nextFireTime({ cron: '0 0 29 2 *' });
    expect(leapDay(at('2026-11-10T10:00:00Z'))).toBe(at('2028-02-29T00:00:00Z'));
    // With `and`, both the day and the weekday have to match: a leap day on a Monday comes every 28 years.
    for (let weekday = 0; weekday < 7; weekday++) {
      const cron = Cron.make({ minutes: [0], hours: [0], days: [29], months: [2], weekdays: [weekday], and: true });
      expect(() => nextFireTime({ cron })).not.toThrow();
    }
    // 30 February does not exist, but the Mondays of February do.
    expect(nextFireTime({ cron: '0 0 30 2 1' })(at('2026-11-10T10:00:00Z'))).toBe(at('2027-02-01T00:00:00Z'));
  });

  it('rejects a schedule that cannot fire', () => {
    expect(() => nextFireTime({ cron: 'not a cron' })).toThrow(RangeError);
    expect(() => nextFireTime({ cron: '0 3 * * *', timeZone: 'Mars/Olympus' })).toThrow(RangeError);
    expect(() => nextFireTime({ every: '0 millis' })).toThrow(RangeError);
    expect(() => nextFireTime({ every: 'forever' as never })).toThrow(RangeError);
  });
});
