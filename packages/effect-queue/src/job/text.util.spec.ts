import { describe, expect, it } from '@effect/vitest';
import { byteLength, cutText } from './text.util.ts';

describe('cutText', () => {
  it('keeps a text that fits, to the last byte', () => {
    expect(cutText('', 100)).toBe('');
    expect(cutText('x'.repeat(100), 100)).toBe('x'.repeat(100));
    expect(cutText('é'.repeat(50), 100)).toBe('é'.repeat(50));
  });

  it('says how much it cut, and stays within the limit', () => {
    const cut = cutText('x'.repeat(101), 100);
    expect(cut).toBe(`${'x'.repeat(60)}… [41 characters cut]`);
    expect(byteLength(cut)).toBeLessThanOrEqual(100);
    expect(byteLength(cutText('x'.repeat(10_000_000), 100))).toBeLessThanOrEqual(100);
  });

  it('never cuts through a character', () => {
    for (let limit = 60; limit < 72; limit++) {
      for (const character of ['é', '€', '😀']) {
        const cut = cutText(character.repeat(100), limit);
        expect(cut).toMatch(new RegExp(`^(${character})+… \\[\\d+ characters cut\\]$`, 'u'));
        expect(cut.isWellFormed()).toBe(true);
        expect(byteLength(cut)).toBeLessThanOrEqual(limit);
      }
    }
  });
});
