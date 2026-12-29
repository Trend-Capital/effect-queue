import { describe, expect, it } from '@effect/vitest';
import { makeStarts } from './scan-start.util.ts';

describe('makeStarts', () => {
  it('starts from the beginning for as long as that is fast', () => {
    const starts = makeStarts<number>();
    starts.note('q', { at: 0, tookMs: 5, next: 7 });
    expect(starts.next('q', 1)).toBeUndefined();
  });

  it('goes on from where a slow look found something, and starts over after twenty times as long', () => {
    const starts = makeStarts<number>();
    starts.note('q', { at: 0, tookMs: 50, next: 7 });
    expect(starts.next('q', 1)).toBe(7);
    starts.note('q', { at: 1, tookMs: 1, next: 9 });
    expect(starts.next('q', 999)).toBe(9);
    expect(starts.next('q', 1_000)).toBeUndefined();
    expect(starts.next('other', 1)).toBeUndefined();
  });

  it('keeps its place when a look finds nothing after it', () => {
    const starts = makeStarts<number>();
    starts.note('q', { at: 0, tookMs: 50, next: 7 });
    starts.note('q', { at: 1, tookMs: 1, next: undefined });
    expect(starts.next('q', 2)).toBe(7);
  });

  it('looks from the beginning again once it is told to', () => {
    const starts = makeStarts<number>();
    starts.note('q', { at: 0, tookMs: 50, next: 7 });
    starts.forget('q');
    expect(starts.next('q', 1)).toBeUndefined();
  });

  it('has no place to go on from when a look from the beginning finds nothing, or is fast again', () => {
    const starts = makeStarts<number>();
    starts.note('q', { at: 0, tookMs: 50, next: undefined });
    expect(starts.next('q', 1)).toBeUndefined();
    starts.note('q', { at: 0, tookMs: 50, next: 7 });
    starts.note('q', { at: 1_000, tookMs: 1, next: 8 });
    expect(starts.next('q', 1_001)).toBeUndefined();
  });
});
