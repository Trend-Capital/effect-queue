import { describe, expect, it } from '@effect/vitest';
import { Effect } from 'effect';
import { bytesOver, idOfKey, invalidJobTraits, keyOfType } from './job-definition.util.ts';
import { invalidJobId } from './job-id.util.ts';

describe('idOfKey', () => {
  it.effect('is the key itself where that can be a job id', () =>
    Effect.gen(function* () {
      for (const key of ['order-1', 'a', 'ü/🙂', 'x'.repeat(512)]) {
        expect(yield* idOfKey(key)).toBe(key);
      }
    }),
  );

  it.effect('is a hash where it cannot, one per key', () =>
    Effect.gen(function* () {
      const keys = ['x'.repeat(513), 'x'.repeat(514), 'nul\u0000', '\ud800', '\ud801', '\ufffd\u0000', 'sha256:a'];
      const ids = yield* Effect.forEach(keys, idOfKey);
      expect(new Set(ids).size).toBe(keys.length);
      for (const id of ids) {
        expect(id).toMatch(/^sha256:[0-9a-f]{64}$/);
        expect(invalidJobId(id ?? '')).toBeUndefined();
      }
      expect(yield* Effect.forEach(keys, idOfKey)).toEqual(ids);
      // Not the id of a key that looks like it.
      expect(yield* idOfKey(ids[0] ?? '')).not.toBe(ids[0]);
    }),
  );

  it.effect('is undefined for no key', () =>
    Effect.gen(function* () {
      expect(yield* idOfKey('')).toBeUndefined();
      expect(yield* idOfKey(undefined as unknown as string)).toBeUndefined();
    }),
  );
});

describe('keyOfType', () => {
  it('keeps the keys of two types apart, whatever they are called', () => {
    expect(keyOfType('lead-process', '42')).toBe('lead-process/42');
    const keys = [keyOfType('a/b', 'c'), keyOfType('a', 'b/c'), keyOfType('a%2Fb', 'c')];
    expect(new Set(keys).size).toBe(3);
    expect(keyOfType('a', '')).toBe('');
  });
});

describe('bytesOver', () => {
  it.each([
    ['ascii', 'abc', 3],
    ['two bytes a character', 'üü', 4],
    ['three bytes a character', '€€', 6],
    ['four bytes for two code units', '🙂', 4],
  ])('counts UTF-8 bytes: %s', (_, text, bytes) => {
    expect(bytesOver(text, bytes)).toBeUndefined();
    expect(bytesOver(text, bytes - 1)).toBe(bytes);
  });
});

describe('invalidJobTraits', () => {
  it('refuses a predicate without an error schema, and a limit that is no size', () => {
    expect(invalidJobTraits({})).toBeUndefined();
    expect(invalidJobTraits({ maxPayloadBytes: 1 })).toBeUndefined();
    expect(invalidJobTraits({ retryable: () => true })).toMatch(/^retryable needs an error schema/);
    for (const maxPayloadBytes of [0, -1, 1.5, Number.NaN, Infinity]) {
      expect(invalidJobTraits({ maxPayloadBytes })).toMatch(/^maxPayloadBytes/);
    }
  });
});
