// `@trendcapital/effect-queue-nestjs/testing`: a store and a clock for the tests of an app, and jobs for the tests of a processor. For any test runner.
export { makeTestJob } from './test-job.util.ts';
export type { TestJob, TestJobOptions } from './test-job.util.ts';
export { getTestQueues, TestQueues, useTestStore } from './test-queues.service.ts';
