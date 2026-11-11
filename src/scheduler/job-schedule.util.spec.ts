import { describe, expect, it } from 'bun:test';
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

  it('rejects a schedule that cannot fire', () => {
    expect(() => nextFireTime({ cron: 'not a cron' })).toThrow(RangeError);
    expect(() => nextFireTime({ cron: '0 3 * * *', timeZone: 'Mars/Olympus' })).toThrow(RangeError);
    expect(() => nextFireTime({ every: '0 millis' })).toThrow(RangeError);
    expect(() => nextFireTime({ every: 'forever' as never })).toThrow(RangeError);
  });
});
