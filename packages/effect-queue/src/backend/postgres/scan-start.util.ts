/** A look from the beginning that takes longer than this on the server has to pass over what is no longer there. */
export const SLOW_MS = 5;
/** While it does, looks from the beginning may take one part in this many of the time. */
const DUTY = 20;
const MIN_PAUSE_MS = 100;
/** Bounds what is remembered of queues that are used no more. */
export const MAX_KEYS = 1_000;

type Start<Place> = { readonly place: Place; readonly fullAgainAt: number };

export type Look<Place> = {
  readonly at: number;
  readonly tookMs: number;
  /** Where the next look can start, if this one found anything. */
  readonly next: Place | undefined;
};

/**
 * Remembers where to start to look in an ordered index of jobs, by key.
 *
 * The jobs at the front of such an index are the ones that are taken first, and Postgres keeps the entries of those that
 * are gone for as long as any transaction on the server may still see them. So while one stays open for long, every look
 * from the beginning passes over more of them. Once that is slow, most looks start where the last one found something.
 * What has come in front of that since is found by the next look from the beginning, of which there are fewer the longer
 * they take. As long as they are fast, every look is one.
 */
export function makeStarts<Place>() {
  const starts = new Map<string, Start<Place>>();
  return {
    /** Where to start the next look. Undefined for the beginning. */
    next: (key: string, at: number): Place | undefined => {
      const start = starts.get(key);
      return start === undefined || at >= start.fullAgainAt ? undefined : start.place;
    },

    /** How long until a look starts from the beginning again, if the next one does not. */
    untilFull: (key: string, at: number): number | undefined => {
      const start = starts.get(key);
      return start === undefined || at >= start.fullAgainAt ? undefined : start.fullAgainAt - at;
    },

    /** Notes what a look came to that started at `next`. */
    note: (key: string, { at, next, tookMs }: Look<Place>): void => {
      const start = starts.get(key);
      const isFullLook = start === undefined || at >= start.fullAgainAt;
      if (!isFullLook) {
        if (next !== undefined) {
          starts.set(key, { place: next, fullAgainAt: start.fullAgainAt });
        }
        return;
      }
      starts.delete(key);
      if (tookMs > SLOW_MS && next !== undefined) {
        if (starts.size >= MAX_KEYS) {
          starts.clear();
        }
        starts.set(key, { place: next, fullAgainAt: at + Math.max(MIN_PAUSE_MS, tookMs * DUTY) });
      }
    },
  };
}
