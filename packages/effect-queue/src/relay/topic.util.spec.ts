import { describe, expect, it } from '@effect/vitest';
import { decodeSegment, encodeSegment, literalPrefix, patternOfShape, patternRegex, shapeOf } from './topic.util.ts';

describe('topics', () => {
  it('encodes any text into one segment and back', () => {
    for (const text of ['', '%', '.', '*', '>', '|', 'a.b', '$x', "it's (~!) ä 😀", '\u0000\n', '{x}', '%2E']) {
      const segment = encodeSegment(text);
      expect(segment).toMatch(/^[A-Za-z0-9_:%-]+$/);
      expect(decodeSegment(segment)).toBe(text);
    }
    expect(encodeSegment('\ud800')).toBe(encodeSegment('\ufffd'));
  });

  it('finds the same patterns by their shape as by comparing them all', () => {
    const words = ['a', 'b', '%2E'];
    const kinds = [...words, '*'];
    const patterns = [
      ...kinds,
      ...kinds.flatMap((x) => kinds.map((y) => `${x}.${y}`)),
      ...kinds.flatMap((x) => kinds.flatMap((y) => kinds.map((z) => `${x}.${y}.${z}`))),
      '>',
      ...kinds.map((x) => `${x}.>`),
      ...kinds.flatMap((x) => kinds.map((y) => `${x}.${y}.>`)),
    ];
    const topics = [
      ...words,
      ...words.flatMap((x) => words.map((y) => `${x}.${y}`)),
      ...words.flatMap((x) => words.flatMap((y) => words.map((z) => `${x}.${y}.${z}`))),
      'a.b.a.b',
    ];
    const shapes = new Set(patterns.flatMap((pattern) => shapeOf(pattern) ?? []));
    expect(shapes.size).toBe(18);
    for (const topic of topics) {
      const found = [...shapes].flatMap((shape) => patternOfShape(shape, topic.split('.')) ?? []);
      const known = new Set(patterns);
      const compared = patterns.filter(
        (pattern) => shapeOf(pattern) !== undefined && new RegExp(patternRegex(pattern)).test(topic),
      );
      expect(found.filter((pattern) => known.has(pattern)).toSorted()).toEqual(compared.toSorted());
      expect(compared.every((pattern) => topic.startsWith(literalPrefix(pattern)))).toBe(true);
    }
  });
});
