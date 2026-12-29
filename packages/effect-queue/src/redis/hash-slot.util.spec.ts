import { describe, expect, it } from '@effect/vitest';
import { hashedPart, slotOf } from './hash-slot.util.ts';

describe('slotOf', () => {
  // As `CLUSTER KEYSLOT` answers them.
  it.each([
    ['123456789', 12739],
    ['foo', 12182],
    ['', 0],
    ['eq:{emails}:', 3728],
    ['eq:{emails}:meta', 3728],
    ['eq:{schöne-Grüße-🎉}:', 12969],
  ])('hashes %j as Redis does', (key, slot) => {
    expect(slotOf(key)).toBe(slot);
  });

  it('hashes only what is between the first braces', () => {
    expect(hashedPart('eq:{tag}{queue}:meta')).toBe('tag');
    expect(hashedPart('{eq}:{queue}:meta')).toBe('eq');
    expect(hashedPart('a{b')).toBe('a{b');
    expect(hashedPart('a{}b{c}')).toBe('a{}b{c}');
    expect(hashedPart('a}{b}')).toBe('b');
  });
});
