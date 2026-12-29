const SECOND = 1_000;
const MINUTE = 60 * SECOND;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;

const whole = new Intl.NumberFormat('en');
const compact = new Intl.NumberFormat('en', { notation: 'compact', maximumFractionDigits: 1 });
const dateTime = new Intl.DateTimeFormat(undefined, { dateStyle: 'medium', timeStyle: 'medium' });
const clock = new Intl.DateTimeFormat(undefined, { hour: '2-digit', minute: '2-digit' });
const clockWithMs = new Intl.DateTimeFormat(undefined, {
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  fractionalSecondDigits: 3,
  hourCycle: 'h23',
});
const dayAndClock = new Intl.DateTimeFormat(undefined, { weekday: 'short', hour: '2-digit', minute: '2-digit' });

export function number(value: number): string {
  return whole.format(value);
}

/** In full below 100,000. */
export function short(value: number): string {
  return value < 100_000 ? whole.format(value) : compact.format(value);
}

/** `1 job`, `2 jobs`. */
export function many(count: number, one: string, more = `${one}s`): string {
  return `${number(count)} ${count === 1 ? one : more}`;
}

/** `850 ms`, `12 s`, `3 min 20 s`, `2 d 4 h`: two units at the most. */
export function duration(ms: number): string {
  if (ms < SECOND) {
    return `${Math.max(0, Math.round(ms))} ms`;
  }
  if (ms < 10 * SECOND) {
    return `${Number((ms / SECOND).toFixed(1))} s`;
  }
  const units = [
    [DAY, 'd'],
    [HOUR, 'h'],
    [MINUTE, 'min'],
    [SECOND, 's'],
  ] as const;
  const first = units.findIndex(([size]) => ms >= size);
  const parts: Array<string> = [];
  let rest = ms;
  for (const [size, name] of units.slice(first, first + 2)) {
    const count = Math.floor(rest / size);
    rest -= count * size;
    if (count > 0) {
      parts.push(`${number(count)} ${name}`);
    }
  }
  return parts.join(' ');
}

/** `3 min ago`, `in 2 h`, `now`: one unit, as it changes all the time. */
export function relative(at: number, now: number): string {
  const distance = Math.abs(now - at);
  if (distance < SECOND) {
    return 'now';
  }
  const rough = duration(distance).split(' ').slice(0, 2).join(' ').replace(/\.\d+/, '');
  return at < now ? `${rough} ago` : `in ${rough}`;
}

export function absolute(at: number): string {
  return dateTime.format(at);
}

export function clockTime(at: number, hasDay = false): string {
  return (hasDay ? dayAndClock : clock).format(at);
}

/** To the millisecond, for the lines of a log. */
export function preciseTime(at: number): string {
  return clockWithMs.format(at);
}

/** What `<input type="datetime-local">` shows a time as. */
export function toLocalInput(at: number): string {
  const date = new Date(at);
  return new Date(at - date.getTimezoneOffset() * MINUTE).toISOString().slice(0, 16);
}
