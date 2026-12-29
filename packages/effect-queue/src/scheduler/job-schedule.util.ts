import { Cron, Formatter, Result } from 'effect';
import type { Duration } from 'effect';
import { toMillis } from '../job/job-options.util.ts';

/** When a scheduler fires: a cron expression (5 fields, or 6 with seconds), or a fixed interval. */
export type JobSchedule =
  | {
      readonly cron: string | Cron.Cron;
      /** IANA time zone the cron expression is read in, for a string `cron`. Defaults to UTC. */
      readonly timeZone?: string | undefined;
      readonly every?: undefined;
    }
  | {
      /** Fires every interval, aligned to the Unix epoch, so every process agrees on the fire times. */
      readonly every: Duration.Input;
      readonly cron?: undefined;
      readonly timeZone?: undefined;
    };

/**
 * Returns a function from a time to the schedule's next fire time strictly after it, both epoch milliseconds.
 * Throws a RangeError for a schedule that cannot fire, before anything runs.
 */
export function nextFireTime(schedule: JobSchedule): (after: number) => number {
  if (schedule.every !== undefined) {
    const interval = toMillis(schedule.every);
    if (interval === undefined || interval < 1) {
      throw new RangeError(
        `JobScheduler: every must be a finite duration of at least 1ms, got ${Formatter.format(schedule.every)}`,
      );
    }
    return (after) => (Math.floor(after / interval) + 1) * interval;
  }
  // The types rule this out, but a schedule built from untyped config can still arrive with neither.
  if ((schedule.cron as unknown) === undefined) {
    throw new RangeError('JobScheduler: a schedule needs a cron expression or an every interval');
  }
  const cron = typeof schedule.cron === 'string' ? parseCron(schedule.cron, schedule.timeZone ?? 'UTC') : schedule.cron;
  try {
    // Every cron that can fire does so within 28 years of 1970, even one that needs a certain weekday on 29 February.
    Cron.next(cron, 0);
  } catch {
    throw new RangeError(`JobScheduler: cron never fires: ${Cron.format(cron)}`);
  }
  return (after) => Cron.next(cron, after).getTime();
}

/**
 * Reads a cron expression. A time of day that the clocks go over twice is due once, the first time, unless the
 * expression is for every hour of the day: that one goes by the hours that pass, so it is due in both.
 */
export function parseCron(expression: string, timeZone: string): Cron.Cron {
  const cron = parseWith(expression, timeZone, 'earlier');
  const isEveryHour = cron.hours.size === 0 || cron.hours.size === 24;
  return isEveryHour ? parseWith(expression, timeZone, 'both') : cron;
}

function parseWith(expression: string, timeZone: string, onDstOverlap: 'earlier' | 'both'): Cron.Cron {
  let parsed: Result.Result<Cron.Cron, Cron.CronParseError>;
  try {
    parsed = Cron.parse(expression, timeZone, { onDstOverlap });
  } catch (error) {
    throw new RangeError(`JobScheduler: invalid time zone ${timeZone}: ${String(error)}`);
  }
  if (Result.isFailure(parsed)) {
    throw new RangeError(`JobScheduler: invalid cron expression ${expression}: ${parsed.failure.message}`);
  }
  return parsed.success;
}
