/**
 * Runs the chaos test from the command line, for as many seeds as asked for:
 *
 *   bun run test:chaos --store redis --runtime node --seconds 60 --seeds 1-20
 *
 * `--container <name>` also kills the store's Docker container and starts it again: only for one that nobody else uses,
 * and that keeps its data. The exit code is 1 if anything did not hold.
 */
import { BunRuntime } from '@effect/platform-bun';
import { Effect } from 'effect';
import path from 'node:path';
import { parseArgs } from 'node:util';
import { buildChaos, chaosBackend, runChaos } from './chaos-run.util.ts';
import type { ChaosRuntime } from './chaos-run.util.ts';
import type { ChaosStore } from './chaos.fixture.ts';

const { values } = parseArgs({
  options: {
    store: { type: 'string', default: 'redis' },
    runtime: { type: 'string', default: 'bun,node' },
    seconds: { type: 'string', default: '60' },
    seeds: { type: 'string', default: '1' },
    processes: { type: 'string', default: '4' },
    container: { type: 'string' },
    url: { type: 'string' },
    quiet: { type: 'boolean', default: false },
  },
});
const store = values.store as ChaosStore;
const url = values.url ?? process.env[store === 'redis' ? 'REDIS_URL' : 'POSTGRES_URL'];
if (url === undefined) {
  throw new Error('No store: set REDIS_URL or POSTGRES_URL, or pass --url');
}
const [first = 1, last = first] = values.seeds.split('-').map(Number);
const directory = path.join(import.meta.dirname, '../../.cache/chaos');
const write = (line: string) => process.stdout.write(`${line}\n`);

BunRuntime.runMain(
  Effect.gen(function* () {
    yield* buildChaos(directory);
    let failed = 0;
    for (let seed = first; seed <= last; seed++) {
      const { facts, run, violations } = yield* Effect.provide(
        Effect.scoped(
          runChaos({
            seed,
            store,
            url,
            runtimes: values.runtime.split(',') as ReadonlyArray<ChaosRuntime>,
            processes: Number(values.processes),
            seconds: Number(values.seconds),
            container: values.container,
            directory,
            log: values.quiet ? () => {} : write,
          }),
        ),
        chaosBackend(store, url),
      );
      failed += violations.length === 0 ? 0 : 1;
      write(`seed ${seed} (${run}): ${violations.length === 0 ? 'held' : 'FAILED'}`);
      write([...violations.map((line) => `  ${line}`), values.quiet ? '' : JSON.stringify(facts, null, 1)].join('\n'));
    }
    if (failed > 0) {
      yield* Effect.sync(() => {
        process.exitCode = 1;
      });
    }
  }),
);
