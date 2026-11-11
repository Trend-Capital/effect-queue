import { describe, expect, it } from 'bun:test';
import { generateJobId } from './job-id.util.ts';

describe('generateJobId', () => {
  it('produces a version 7 UUID', () => {
    expect(generateJobId()).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
  });

  it('sorts by creation time', () => {
    const ids = [generateJobId(1_000), generateJobId(2_000), generateJobId(1_700_000_000_000)];
    expect(ids.toSorted()).toEqual(ids);
  });
});
