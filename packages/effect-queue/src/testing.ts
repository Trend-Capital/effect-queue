// `@trendcapital/effect-queue/testing`: a store and a clock for the tests of programs that use queues. It needs no test runner.
export * as TestQueue from './testing/test-queue.service.ts';
export type { DispatchedJob, GroupDispatchedJob } from './testing/test-queue.service.ts';
export type { FailureOptions, StoreOperation } from './testing/test-store.util.ts';
