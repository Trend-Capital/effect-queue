import { loadEnv } from 'vite';
import { defineConfig } from 'vitest/config';
import { upstreamSuite } from './packages/effect-queue/test/upstream/upstream-suite.util.ts';

if (process.versions.bun === undefined) {
  throw new Error('Run the tests with `bun run test`: BunRedis and BunWorker need the Bun runtime.');
}

/** `UPSTREAM_ENGINE=effect` runs Effect's engine tests on Effect's own in-memory engine: the baseline. */
const isBaseline = process.env['UPSTREAM_ENGINE'] === 'effect';

const LIBRARY = 'packages/effect-queue';
const WORKFLOW_SPECS = `${LIBRARY}/test/workflow/**/*.spec.ts`;
/** They stop and start servers, so `bun run test:redis-systems` runs them, in containers of their own. */
const SYSTEM_SPECS = `${LIBRARY}/test/redis-system/**/*.spec.ts`;
const hasOwnServers = process.env['REDIS_SYSTEM_CONTAINER'] !== undefined;

export default defineConfig({
  test: {
    env: loadEnv('test', import.meta.dirname, ''),
    // The projects run one after another (`groupOrder`), so that each one's choice about parallel files holds.
    projects: [
      {
        extends: true,
        test: {
          name: 'effect-queue',
          include: [`${LIBRARY}/{src,test}/**/*.spec.ts`],
          exclude: [WORKFLOW_SPECS, ...(hasOwnServers ? [] : [SYSTEM_SPECS])],
          // One file at a time: several of these tests measure short real intervals (a 200 ms lock, a 100 ms
          // retention age) against a shared Redis and Postgres, and fail now and then when other files load the
          // machine.
          fileParallelism: false,
          sequence: { groupOrder: 0 },
        },
      },
      {
        extends: true,
        // Written to wait on state rather than on time, so their files can run side by side.
        test: { name: 'workflow', include: [WORKFLOW_SPECS], sequence: { groupOrder: 1 } },
      },
      {
        extends: true,
        test: { name: 'nestjs', include: ['packages/nestjs/{src,test}/**/*.spec.ts'], sequence: { groupOrder: 1 } },
      },
      {
        extends: true,
        test: {
          name: 'dashboard',
          include: ['packages/dashboard/{src,test}/**/*.spec.ts'],
          sequence: { groupOrder: 1 },
        },
      },
      {
        extends: true,
        test: { name: 'lint', include: ['{lint,scripts}/**/*.spec.ts'], sequence: { groupOrder: 1 } },
      },
      {
        extends: true,
        plugins: isBaseline ? [] : [upstreamSuite()],
        test: {
          name: 'upstream',
          include: [`${LIBRARY}/test/upstream/effect/**/*.test.ts`],
          // The longest of these tests takes about 50 ms. Three of the expected failures only end at the timeout.
          testTimeout: 2_000,
          sequence: { groupOrder: 2 },
        },
      },
    ],
  },
});
