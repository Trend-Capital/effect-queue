import { describe, expect, it } from '@effect/vitest';
import { withDefaults } from './job-defaults.util.ts';

describe('withDefaults', () => {
  it('lets given options win, but not options that are present and undefined', () => {
    expect(withDefaults({ attempts: 3, priority: 5 }, { attempts: undefined, priority: 0 })).toEqual({
      attempts: 3,
      priority: 0,
    });
    expect(withDefaults({ attempts: 3 }, undefined)).toEqual({ attempts: 3 });
  });
});
