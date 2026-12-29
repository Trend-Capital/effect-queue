/** The id of the job of one run. The part after the last colon is a number, so no two schedules share one. */
export function scheduleJobId(id: string, dueAt: number): string {
  return `${id}:${dueAt}`;
}

/** Where a page of `limit` starts that is `spread`, from 0 to 1, into a list of `count`. The page is full if it can be. */
export function pageStart(count: number, limit: number, spread: number): number {
  return Math.floor(Math.max(0, count - limit) * spread);
}

/** The order of Redis and of Postgres' "C" collation. JavaScript's own is another one beyond the basic plane. */
export function compareCodePoints(left: string, right: string): number {
  const a = Array.from(left);
  const b = Array.from(right);
  for (let i = 0; i < Math.min(a.length, b.length); i++) {
    const difference = (a[i]?.codePointAt(0) ?? 0) - (b[i]?.codePointAt(0) ?? 0);
    if (difference !== 0) {
      return difference;
    }
  }
  return a.length - b.length;
}
