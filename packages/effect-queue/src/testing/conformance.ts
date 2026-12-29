// `@trendcapital/effect-queue/testing/conformance`: the tests that every `QueueBackend` has to pass, for whoever writes one.
import type { Layer } from 'effect';
import type { QueueBackend } from '../backend/queue-backend.service.ts';
import { cancelConformance } from './conformance/cancel.conformance.ts';
import { controlConformance } from './conformance/control.conformance.ts';
import { copyConformance } from './conformance/copy.conformance.ts';
import { coreConformance } from './conformance/core.conformance.ts';
import { countsConformance } from './conformance/counts.conformance.ts';
import { flowConformance } from './conformance/flow.conformance.ts';
import { historyConformance } from './conformance/history.conformance.ts';
import { lanesConformance } from './conformance/lanes.conformance.ts';
import { limitsConformance } from './conformance/limits.conformance.ts';
import { linkConformance } from './conformance/link.conformance.ts';
import { overviewConformance } from './conformance/overview.conformance.ts';
import { resultsConformance } from './conformance/results.conformance.ts';
import { scheduleConformance } from './conformance/schedule.conformance.ts';
import { searchConformance } from './conformance/search.conformance.ts';
import { makeSuite } from './conformance/suite.util.ts';
import type { Suite, TestRunner } from './conformance/suite.util.ts';
import { wakeConformance } from './conformance/wake.conformance.ts';
import { workersConformance } from './conformance/workers.conformance.ts';

export type { TestRunner } from './conformance/suite.util.ts';

/**
 * The parts of the contract, each with its own tests.
 *
 * Three are required: no worker runs without them.
 *
 * - `core`: jobs, claims and locks, settlements, retention, deduplication, events, state, and `addFlow`.
 * - `cancel`: a worker asks for the cancel requests of the jobs it holds.
 * - `wake`: a worker that was woken and is full passes that on.
 *
 * The others are each for one thing that an application does. A backend without one is of use to those that do not do it.
 * Its methods have to be there, as the type says, and best fail with a `QueueBackendError` that says so.
 *
 * - `control`: changing, promoting, retrying, removing, draining and cleaning jobs by hand.
 * - `copy`: adding a job like one that is stored, which dashboards do.
 * - `counts`: how many jobs ended, by the minute.
 * - `flow`: `JobFlow.dispatchMany`, children that a running job adds, and reading and detaching children.
 * - `history`: the attempts and the log of a job. A worker writes to the log for handlers that do.
 * - `lanes`: serving the lanes of a queue in turn, and their limits. Without it, `add` has to refuse a job with a `lane`.
 * - `limits`: limits for a whole queue, and `RateLimitedError`.
 * - `link`: `StoreLink`, for flows whose jobs are in several stores.
 * - `overview`: the list of queues, their overviews, and events of the application's own.
 * - `results`: `execute` and `awaitResult`.
 * - `schedule`: stored schedules. A claim must not answer with `nextScheduleInMs` without them.
 * - `search`: finding jobs by metadata, and counts by priority.
 * - `workers`: the list of live workers.
 */
export type ConformancePart =
  | 'core'
  | 'cancel'
  | 'wake'
  | 'control'
  | 'copy'
  | 'counts'
  | 'flow'
  | 'history'
  | 'lanes'
  | 'limits'
  | 'link'
  | 'overview'
  | 'results'
  | 'schedule'
  | 'search'
  | 'workers';

const SUITES: Record<ConformancePart, (suite: Suite) => void> = {
  core: coreConformance,
  cancel: cancelConformance,
  wake: wakeConformance,
  control: controlConformance,
  copy: copyConformance,
  counts: countsConformance,
  flow: flowConformance,
  history: historyConformance,
  lanes: lanesConformance,
  limits: limitsConformance,
  link: linkConformance,
  overview: overviewConformance,
  results: resultsConformance,
  schedule: scheduleConformance,
  search: (suite) => searchConformance(suite),
  workers: workersConformance,
};

export const CONFORMANCE_PARTS = Object.keys(SUITES) as ReadonlyArray<ConformancePart>;

export type ConformanceOptions = {
  /** Names the backend in the titles of the tests. */
  readonly name: string;
  /** Builds the backend, once per test. Tests run on queues with names of their own, so they can share a store. */
  readonly layer: Layer.Layer<QueueBackend, unknown>;
  /**
   * The `describe`, `it` and `expect` of the test runner: those of Vitest, `bun:test` or Jest, or those of `node:test`
   * with the `expect` of the package of that name.
   */
  readonly runner: TestRunner;
  /** All of them by default. One file per part lets a runner run them side by side. */
  readonly parts?: ReadonlyArray<ConformancePart> | undefined;
};

/**
 * Registers the tests that a backend has to pass. Call it at the top of a test file:
 *
 * ```ts
 * import { testQueueBackend } from '@trendcapital/effect-queue/testing/conformance';
 * import { describe, expect, it } from 'vitest';
 *
 * testQueueBackend({ name: 'my store', layer: MyBackend.layer, runner: { describe, expect, it } });
 * ```
 *
 * They run in real time against a real store, and take a minute or two. The backend must have the time from one clock,
 * its store's, and `time` must return it.
 */
export function testQueueBackend({ layer, name, parts = CONFORMANCE_PARTS, runner }: ConformanceOptions): void {
  const suite = makeSuite(name, layer, runner);
  for (const part of parts) {
    SUITES[part](suite);
  }
}
