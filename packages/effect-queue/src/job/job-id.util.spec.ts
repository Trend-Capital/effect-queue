import { describe, expect, it } from '@effect/vitest';
import { generateJobId, invalidJobId, MAX_JOB_ID_LENGTH } from './job-id.util.ts';

describe('generateJobId', () => {
  it('produces a version 7 UUID', () => {
    expect(generateJobId()).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
  });

  it('sorts by creation time', () => {
    const ids = [generateJobId(1_000), generateJobId(2_000), generateJobId(1_700_000_000_000)];
    expect(ids.toSorted()).toEqual(ids);
  });

  it('encodes the creation time in the first 48 bits', () => {
    for (const now of [0, 1, 1_700_000_000_000, 2 ** 48 - 1]) {
      const id = generateJobId(now);
      expect(Number.parseInt(id.replaceAll('-', '').slice(0, 12), 16)).toBe(now);
      expect(id).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
    }
  });

  it('defaults to the current time', () => {
    const before = Date.now();
    const timestamp = Number.parseInt(generateJobId().replaceAll('-', '').slice(0, 12), 16);
    expect(timestamp).toBeGreaterThanOrEqual(before);
    expect(timestamp).toBeLessThanOrEqual(Date.now());
  });

  it('never repeats an id, even within one millisecond', () => {
    const ids = Array.from({ length: 20_000 }, () => generateJobId(1_700_000_000_000));
    expect(new Set(ids).size).toBe(ids.length);
    expect(new Set(ids.map((id) => id.slice(0, 13))).size).toBe(1);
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
