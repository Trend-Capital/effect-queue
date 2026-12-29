import { describe, expect, it } from '@effect/vitest';
import { Effect } from 'effect';
import path from 'node:path';
import { POSTGRES_URL } from '../support/postgres.util.ts';
import { REDIS_URL } from '../support/redis.util.ts';
import { buildChaos, chaosBackend, runChaos } from './chaos-run.util.ts';

const directory = path.join(import.meta.dirname, '../../.cache/chaos');

/** The short version. `bun run test:chaos` does as many seeds as you like, for as long as you like. */
describe.concurrent('processes that work on every kind of queue while they are killed, stopped and cut off', () => {
  const build = Effect.runSync(Effect.cached(buildChaos(directory)));

  it.live.each([
    { store: 'redis', url: REDIS_URL },
    { store: 'postgres', url: POSTGRES_URL },
  ] as const)(
    'lose no job and leave nothing behind on $store',
    ({ store, url }) =>
      Effect.gen(function* () {
        yield* build;
        const lines: Array<string> = [];
        const { violations } = yield* runChaos({
          seed: 1,
          store,
          url,
          runtimes: ['bun', 'node'],
          processes: 3,
          seconds: 10,
          directory,
          log: (line) => lines.push(line),
        });
        expect(violations.length === 0 ? [] : [...violations, ...lines]).toEqual([]);
      }).pipe(Effect.scoped, Effect.provide(chaosBackend(store, url))),
    150_000,
  );
});
