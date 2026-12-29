import { describe, expect, it } from '@effect/vitest';
import { makeRelayBuffer } from './relay-buffer.util.ts';
import type { RelayBuffer } from './relay-buffer.util.ts';

type Message = { readonly id: number; readonly topic: string; readonly isRetained: boolean };

function message(id: number, topic = 'a', isRetained = false): Message {
  return { id, topic, isRetained };
}

function live(capacity: number, asOf = 0): RelayBuffer<Message> {
  const buffer = makeRelayBuffer<Message>(capacity);
  buffer.subscribed(asOf, []);
  return buffer;
}

/** `7` for a live message, `r7` for a retained one, `overflow:2` or `interrupted` for a gap. */
function take(buffer: RelayBuffer<Message>): ReadonlyArray<string> {
  return buffer
    .take()
    .map((taken) =>
      taken._tag === 'Item'
        ? `${taken.isRetained ? 'r' : ''}${taken.item.id}`
        : `${taken.reason}${taken.dropped === undefined ? '' : `:${taken.dropped}`}`,
    );
}

describe('makeRelayBuffer', () => {
  it('gives the retained values, then what was published after them, each once', () => {
    const buffer = makeRelayBuffer<Message>(10);
    buffer.offer(message(4));
    buffer.offer(message(5));
    buffer.offer(message(6));
    expect(take(buffer)).toEqual([]);
    buffer.subscribed(5, [message(5)]);
    buffer.offer(message(6));
    buffer.offer(message(7));
    expect(take(buffer)).toEqual(['r5', '6', '7']);
    expect(take(buffer)).toEqual([]);
  });

  it('drops the oldest messages when it is full, and says how many first', () => {
    const buffer = live(2);
    for (const id of [1, 2, 3, 4, 5]) {
      buffer.offer(message(id));
    }
    expect(take(buffer)).toEqual(['overflow:3', '4', '5']);
    expect(buffer.needsRetained()).toBe(false);
    buffer.offer(message(6));
    expect(take(buffer)).toEqual(['6']);
  });

  it('says where messages may be missing after an interruption', () => {
    const buffer = live(10);
    buffer.offer(message(1));
    buffer.lost();
    buffer.lost();
    buffer.subscribed(5, []);
    buffer.offer(message(6));
    expect(take(buffer)).toEqual(['1', 'interrupted', '6']);
  });

  it('says so again when it is interrupted twice with nothing in between', () => {
    const buffer = live(10);
    buffer.lost();
    buffer.subscribed(5, [message(5)]);
    expect(take(buffer)).toEqual(['interrupted', 'r5']);
    buffer.lost();
    buffer.subscribed(9, [message(8)]);
    expect(take(buffer)).toEqual(['interrupted', 'r8']);
  });

  it('tells of an interruption once the store has answered, as what is published until then does not come', () => {
    const buffer = live(2);
    buffer.offer(message(1));
    buffer.lost();
    expect(take(buffer)).toEqual(['1']);
    expect(take(buffer)).toEqual([]);
    for (const id of [4, 5, 6]) {
      buffer.offer(message(id));
    }
    expect(take(buffer)).toEqual([]);
    buffer.subscribed(3, []);
    expect(take(buffer)).toEqual(['interrupted', '5', '6']);
  });

  it('puts a retained value that was missed behind its gap', () => {
    const buffer = live(10);
    buffer.offer(message(1, 'a', true));
    buffer.offer(message(2, 'b', true));
    buffer.lost();
    buffer.offer(message(8, 'b', true));
    buffer.subscribed(8, [message(5, 'a', true), message(8, 'b', true)]);
    expect(take(buffer)).toEqual(['1', '2', 'interrupted', 'r5', '8']);
  });

  it('asks for the retained values again after dropping one', () => {
    const buffer = live(1);
    buffer.offer(message(1, 'a', true));
    buffer.offer(message(2, 'b', true));
    expect(buffer.needsRetained()).toBe(false);
    expect(take(buffer)).toEqual(['overflow:1', '2']);
    expect(buffer.needsRetained()).toBe(true);
    buffer.subscribed(2, [message(1, 'a', true), message(2, 'b', true)]);
    expect(take(buffer)).toEqual(['r1']);
    expect(buffer.needsRetained()).toBe(false);
  });

  it('asks once more when a value was dropped after the store answered', () => {
    const buffer = live(1);
    buffer.offer(message(5, 'a', true));
    buffer.offer(message(6, 'b', true));
    expect(take(buffer)).toEqual(['overflow:1', '6']);
    buffer.subscribed(4, [message(3, 'a', true)]);
    expect(take(buffer)).toEqual(['r3']);
    expect(buffer.needsRetained()).toBe(true);
    buffer.subscribed(6, [message(5, 'a', true), message(6, 'b', true)]);
    expect(take(buffer)).toEqual(['r5']);
    expect(buffer.needsRetained()).toBe(false);
  });

  it('keeps its promises whatever happens in whatever order', () => {
    for (let seed = 1; seed <= 20_000; seed++) {
      expect(simulate(seed), `seed ${seed}`).toBeUndefined();
    }
  });
});

/** A store, its connection and a subscriber that take random steps. Returns the promise that was broken, if one was. */
function simulate(seed: number): string | undefined {
  let state = seed;
  const random = (below: number): number => {
    state = (Math.imul(state, 1_103_515_245) + 12_345) & 0x7fffffff;
    return Math.floor((state / 0x80000000) * below);
  };
  const buffer = makeRelayBuffer<Message>(1 + random(4));
  const topics = ['a', 'b', 'c', 'd'];
  const retained = new Map<string, Message>();
  const published: Array<Message> = [];
  /** What is on its way to the process, in order. */
  const wire: Array<{ message: Message } | { asOf: number; retained: ReadonlyArray<Message>; token: number }> = [];
  let token = 0;
  let isAsked = false;
  let isLive = false;
  let start = 0;
  let id = 0;
  let isConnected = true;
  /** The last message there was when the subscriber heard of a gap: it knows that it may lack those up to here. */
  let announced = 0;
  let last = 0;
  const seen = new Map<string, number>();
  const given = new Set<number>();

  function ask(): void {
    token++;
    isAsked = true;
    const asOf = id;
    const values = [...retained.values()];
    if (random(2) === 0) {
      // Like Postgres, whose answers can come after messages that were published later.
      publish();
    }
    wire.push({ asOf, retained: values.filter((value) => retained.get(value.topic) === value), token });
  }
  function publish(): void {
    id += 1 + random(2);
    // `d` is a topic that keeps no value.
    const topic = topics[random(topics.length)] ?? 'a';
    const next = message(id, topic, topic !== 'd');
    published.push(next);
    if (next.isRetained) {
      retained.set(next.topic, next);
    }
    if (isConnected) {
      wire.push({ message: next });
    }
  }
  function deliver(): void {
    const next = wire.shift();
    if (next === undefined) {
      return;
    }
    if ('message' in next) {
      buffer.offer(next.message);
    } else if (next.token === token) {
      isAsked = false;
      if (!isLive) {
        isLive = true;
        start = next.asOf;
      }
      buffer.subscribed(next.asOf, next.retained);
    }
  }
  function consume(): string | undefined {
    for (const taken of buffer.take()) {
      if (taken._tag === 'Gap') {
        announced = id;
        continue;
      }
      const { id: next, topic } = taken.item;
      if (given.has(next)) {
        return `${next} was given twice`;
      }
      if (next <= (seen.get(topic) ?? 0)) {
        return `${next} came after ${seen.get(topic)}`;
      }
      if (!taken.isRetained) {
        if (published.some((other) => other.id > Math.max(last, start, announced) && other.id < next)) {
          return `messages between ${last} and ${next} are missing without a gap`;
        }
        last = next;
      }
      given.add(next);
      seen.set(topic, next);
    }
    if (buffer.needsRetained() && !isAsked && isConnected) {
      ask();
    }
    return undefined;
  }

  ask();
  for (let step = 0; step < 60; step++) {
    const broken = [
      () => {
        publish();
      },
      () => {
        publish();
      },
      deliver,
      deliver,
      consume,
      () => {
        if (random(4) === 0) {
          isConnected = false;
        }
      },
      () => {
        if (!isConnected) {
          // What was on its way still arrives, and then it is told.
          while (wire.length > 0) {
            deliver();
          }
          buffer.lost();
          // Nothing comes yet of what is published before the store has been asked.
          const broken = random(2) === 0 ? consume() : undefined;
          if (random(2) === 0) {
            publish();
          }
          isConnected = true;
          ask();
          return broken;
        }
        return undefined;
      },
    ][random(7)]?.();
    if (typeof broken === 'string') {
      return broken;
    }
  }
  if (!isConnected) {
    while (wire.length > 0) {
      deliver();
    }
    isConnected = true;
    buffer.lost();
    ask();
  }
  for (let round = 0; round < 10; round++) {
    while (wire.length > 0) {
      deliver();
    }
    const broken = consume();
    if (broken !== undefined) {
      return broken;
    }
  }
  const stale = [...retained.values()].find((value) => (seen.get(value.topic) ?? 0) < value.id);
  return stale === undefined ? undefined : `the current value ${stale.id} of ${stale.topic} never came`;
}
