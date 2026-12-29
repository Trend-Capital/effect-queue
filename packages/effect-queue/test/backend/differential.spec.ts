import { describe, expect, it } from '@effect/vitest';
import { Effect } from 'effect';
import { findDifference } from '../support/differential.util.ts';
import { postgresVirtualStore, redisVirtualStore } from '../support/virtual-clock.util.ts';

const STORES = {
  redis: { make: redisVirtualStore, firstEvent: '0-0', batching: 'all' },
  postgres: { make: postgresVirtualStore, firstEvent: '0-0', batching: 'completions' },
} as const;

// To look for longer: `DIFFERENTIAL_FROM=5000 DIFFERENTIAL_SEEDS=2000 bun run test <this file>`.
const FROM = Number(process.env['DIFFERENTIAL_FROM'] ?? 1);
const SEEDS = Number(process.env['DIFFERENTIAL_SEEDS'] ?? 40);
const STEPS = Number(process.env['DIFFERENTIAL_STEPS'] ?? 80);

describe.each(Object.entries(STORES))('random operations on %s', (_, store) => {
  it.live(
    'come to the same as in memory: every answer, all that can be read, and the events',
    () =>
      Effect.gen(function* () {
        const seeds = Array.from({ length: SEEDS }, (__, i) => FROM + i);
        const found = yield* Effect.forEach(seeds, (seed) => findDifference(store, seed, STEPS), { concurrency: 4 });
        expect(found.filter((difference) => difference !== undefined).join('\n\n')).toBe('');
      }),
    120_000 + SEEDS * 2_000,
  );
});
