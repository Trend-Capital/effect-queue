import { describe, expect, it } from '@effect/vitest';
import { generateJobId, invalidJobId, MAX_JOB_ID_LENGTH } from './job-id.util.ts';

const ALPHABET = '0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz';

function timeOf(id: string): number {
  return Array.from(id.slice(0, 8)).reduce((time, char) => time * ALPHABET.length + ALPHABET.indexOf(char), 0);
}

describe('generateJobId', () => {
  it('produces 22 letters and digits', () => {
    for (let i = 0; i < 1_000; i++) {
      expect(generateJobId()).toMatch(/^[0-9A-Za-z]{22}$/);
    }
  });

  it('sorts by creation time', () => {
    const ids = [0, 9, 10, 35, 36, 61, 62, 1_000, 1_700_000_000_000, 4_000_000_000_000].map((now) =>
      generateJobId(now),
    );
    // By code unit, as `toSorted` and Redis compare.
    expect(ids.toSorted()).toEqual(ids);
  });

  it('encodes the creation time in the first 8 characters', () => {
    for (const now of [0, 1, 1_700_000_000_000, ALPHABET.length ** 8 - 1]) {
      expect(timeOf(generateJobId(now))).toBe(now);
    }
  });

  it('defaults to the current time', () => {
    const before = Date.now();
    const time = timeOf(generateJobId());
    expect(time).toBeGreaterThanOrEqual(before);
    expect(time).toBeLessThanOrEqual(Date.now());
  });

  it('never repeats an id, even within one millisecond', () => {
    const ids = Array.from({ length: 20_000 }, () => generateJobId(1_700_000_000_000));
    expect(new Set(ids).size).toBe(ids.length);
    expect(new Set(ids.map((id) => id.slice(0, 8))).size).toBe(1);
  });

  it('uses every character equally often in the random part', () => {
    const counts = new Map<string, number>();
    for (let i = 0; i < 20_000; i++) {
      for (const char of generateJobId().slice(8)) {
        counts.set(char, (counts.get(char) ?? 0) + 1);
      }
    }
    // 280,000 characters over 62: about 4,516 each, with a standard deviation of 67.
    expect(counts.size).toBe(ALPHABET.length);
    expect(Math.min(...counts.values())).toBeGreaterThan(4_000);
    expect(Math.max(...counts.values())).toBeLessThan(5_000);
  });
});

describe('invalidJobId', () => {
  it.each([
    ['a generated id', generateJobId()],
    ['an id with separators, spaces and braces', 'order:42 / {retry} #1'],
    ['an id with non-ASCII and control characters', 'naïve-😀\n\t'],
    ['an id of the maximum length', 'j'.repeat(MAX_JOB_ID_LENGTH)],
  ])('accepts %s', (_, id) => {
    expect(invalidJobId(id)).toBeUndefined();
  });

  it.each([
    ['an empty id', '', /non-empty/],
    ['an id with a lone surrogate', 'a\ud800', /well-formed/],
    ['an id over the maximum length', 'j'.repeat(MAX_JOB_ID_LENGTH + 1), /at most 512 characters, got 513/],
    ['an id with a NUL character', 'a\u0000b', /NUL/],
    ['an id that is not a string', 7 as never, /non-empty/],
  ])('rejects %s', (_, id, reason) => {
    expect(invalidJobId(id)).toMatch(reason);
  });
});
