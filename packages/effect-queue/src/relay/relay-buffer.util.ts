/** What the buffer needs to know of a message. */
type Item = { readonly id: number; readonly topic: string; readonly isRetained: boolean };

/** Why messages are missing: `overflow` of the subscription's buffer, or the store was out of reach for too long. */
export type GapReason = 'overflow' | 'interrupted';

export type Taken<T> =
  | { readonly _tag: 'Item'; readonly item: T; readonly isRetained: boolean }
  | { readonly _tag: 'Gap'; readonly reason: GapReason; readonly dropped: number | undefined };

/** A run of ids of which the subscriber may have missed messages: those above `from` and below `to`. */
type Gap<T> = {
  from: number;
  /** The next message it does get; infinite until there is one. */
  to: number;
  reason: GapReason;
  dropped: number;
  /** The last message known to be missing. */
  lastDropped: number;
  /** Whether a retained value may be among them, so that it has to be asked for again. */
  needsRetained: boolean;
  /** The retained values that were missed, by topic. They stay here once they are given out, so as not to come again. */
  readonly restored: Map<string, T>;
};

/**
 * What waits for one subscriber. It holds up to `capacity` live messages, and drops the oldest for a new one.
 *
 * It keeps three promises. What it gives out of one topic is in the order of publishing, each message once. Wherever
 * messages are missing it says so, in that place. And if the missing ones include the retained value of a topic, that value
 * follows once the store has been asked for it, so a subscriber always ends up with the current value of every topic.
 */
export type RelayBuffer<T> = {
  /** A live message. */
  readonly offer: (item: T) => void;
  /** The store answered a subscription: everything after `asOf` comes as a live message. */
  readonly subscribed: (asOf: number, retained: ReadonlyArray<T>) => void;
  /** Messages may be missing from here on, until the store has answered again. The subscriber hears of it then. */
  readonly lost: () => void;
  readonly take: () => ReadonlyArray<Taken<T>>;
  /** Whether the store has to be asked for the retained values again. */
  readonly needsRetained: () => boolean;
};

export function makeRelayBuffer<T extends Item>(capacity: number): RelayBuffer<T> {
  let isLive = false;
  /** The last message that was offered, or the point that the subscription started from. */
  let lastId = 0;
  /** Everything up to here was given out, or was never for this subscriber. */
  let takenId = 0;
  let initial: ReadonlyArray<T> = [];
  /** Messages, and the gaps between them. `head` is the first that is still there. */
  let queue: Array<T | Gap<T>> = [];
  let head = 0;
  let count = 0;
  /** Gaps that the subscriber knows of, whose retained values are still to come. */
  let told: Array<Gap<T>> = [];
  /** Retained values for those. */
  let late: Array<T> = [];
  /** The gap that no message has come after. */
  let openGap: Gap<T> | undefined;
  /**
   * The gap of an interruption that the store has not answered since. A subscriber that was told already, and looked up what
   * it missed, would never hear of what is published until then.
   */
  let unanswered: Gap<T> | undefined;

  function makeGap(from: number, reason: GapReason): Gap<T> {
    return { from, to: Infinity, reason, dropped: 0, lastDropped: 0, needsRetained: false, restored: new Map() };
  }

  function push(entry: T | Gap<T>): void {
    // The start of the array is given back once it is the bigger half.
    if (head > 1_000 && head * 2 > queue.length) {
      queue = queue.slice(head);
      head = 0;
    }
    queue.push(entry);
  }

  function dropOldest(): void {
    const first = queue[head];
    const gap = first !== undefined && isGap(first) ? first : makeGap(takenId, 'overflow');
    if (gap === first) {
      head++;
    }
    const dropped = queue[head] as T;
    head++;
    count--;
    gap.dropped++;
    gap.lastDropped = dropped.id;
    gap.needsRetained ||= dropped.isRetained;
    const next = queue[head];
    if (next !== undefined && isGap(next)) {
      // Nothing is left between the two.
      head++;
      gap.reason = next.reason;
      gap.dropped += next.dropped;
      gap.lastDropped = Math.max(gap.lastDropped, next.lastDropped);
      gap.needsRetained ||= next.needsRetained;
      for (const [topic, item] of next.restored) {
        gap.restored.set(topic, item);
      }
      if (openGap === next) {
        openGap = gap;
      }
      if (unanswered === next) {
        unanswered = gap;
      }
    }
    const after = queue[head] as T | undefined;
    gap.to = after === undefined ? Infinity : after.id;
    head--;
    queue[head] = gap;
  }

  return {
    offer: (item) => {
      if (item.id <= lastId) {
        return;
      }
      lastId = item.id;
      if (openGap !== undefined) {
        openGap.to = item.id;
        openGap = undefined;
      }
      push(item);
      count++;
      if (count > capacity) {
        dropOldest();
      }
    },

    subscribed: (asOf, retained) => {
      unanswered = undefined;
      if (!isLive) {
        isLive = true;
        initial = retained;
        // Those that came while the store was being asked. The ones up to `asOf` were published before.
        const entries = queue.slice(head);
        const [first] = entries;
        const isGapped = first !== undefined && isGap(first) && first.lastDropped > asOf;
        queue = entries.filter((entry) => (isGap(entry) ? isGapped : entry.id > asOf));
        head = 0;
        count = queue.filter((entry) => !isGap(entry)).length;
        lastId = Math.max(lastId, asOf);
        takenId = asOf;
        if (isGapped) {
          first.from = asOf;
        }
        return;
      }
      const gaps = [...told, ...queue.slice(head).filter((entry) => isGap(entry))];
      for (const item of retained) {
        const gap = gaps.find(({ from, to }) => from < item.id && item.id < to);
        if (gap === undefined || (gap.restored.get(item.topic)?.id ?? 0) >= item.id) {
          continue;
        }
        gap.restored.set(item.topic, item);
        if (told.includes(gap)) {
          late.push(item);
        }
      }
      for (const gap of gaps) {
        // What was dropped after `asOf` is not in this answer.
        gap.needsRetained = gap.lastDropped > asOf && gap.needsRetained;
        // Up to here nothing is left to be asked for. What waits behind the gap may still be dropped.
        gap.from = Math.max(gap.from, Math.min(asOf, gap.to - 1));
      }
      takenId = Math.max(takenId, ...told.map(({ from }) => from));
      told = told.filter((gap) => gap.needsRetained);
    },

    lost: () => {
      if (!isLive) {
        queue = [];
        head = 0;
        count = 0;
        return;
      }
      if (openGap === undefined || queue.at(-1) !== openGap) {
        // One that the subscriber knows of already covers the same ids: this one takes its place.
        const known = openGap;
        told = told.filter((gap) => gap !== known);
        openGap = makeGap(known?.from ?? lastId, 'interrupted');
        push(openGap);
      }
      openGap.reason = 'interrupted';
      openGap.needsRetained = true;
      // Nothing is known of how far it goes, only that a later answer covers it.
      openGap.lastDropped = Math.max(openGap.lastDropped, openGap.from);
      unanswered = openGap;
    },

    take: () => {
      if (!isLive) {
        return [];
      }
      const taken: Array<Taken<T>> = [...initial, ...late].map((item) => ({ _tag: 'Item', item, isRetained: true }));
      initial = [];
      late = [];
      for (; head < queue.length; head++) {
        const entry = queue[head] as T | Gap<T>;
        if (entry === unanswered) {
          takenId = Math.max(takenId, entry.from);
          return taken;
        }
        if (!isGap(entry)) {
          count--;
          taken.push({ _tag: 'Item', item: entry, isRetained: false });
          continue;
        }
        taken.push({
          _tag: 'Gap',
          reason: entry.reason,
          dropped: entry.reason === 'overflow' ? entry.dropped : undefined,
        });
        for (const item of entry.restored.values()) {
          taken.push({ _tag: 'Item', item, isRetained: true });
        }
        takenId = Math.max(takenId, entry.from);
        if (entry.needsRetained) {
          told.push(entry);
        }
      }
      queue = [];
      head = 0;
      count = 0;
      takenId = Math.max(takenId, lastId);
      return taken;
    },

    needsRetained: () => told.some((gap) => gap.needsRetained),
  };
}

function isGap<T extends Item>(entry: T | Gap<T>): entry is Gap<T> {
  return 'restored' in entry;
}
