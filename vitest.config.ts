import { loadEnv } from 'vite';
import { defineConfig } from 'vitest/config';

if (process.versions.bun === undefined) {
  throw new Error('Run the tests with `bun run test`: BunRedis and BunWorker need the Bun runtime.');
}

export default defineConfig({
  test: {
    env: loadEnv('test', import.meta.dirname, ''),
    include: ['src/**/*.spec.ts', 'test/**/*.spec.ts'],
    // One file at a time: several of these tests measure short real intervals (a 200 ms lock, a 100 ms retention
    // age) against a shared Redis and Postgres, and fail now and then when other files load the machine.
    fileParallelism: false,
  },
});
